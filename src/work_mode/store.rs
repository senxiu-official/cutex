//! Local store. Revision is also the as-of cursor. No copy of task payloads.
//! A save creates an immutable draft. Activation can refer to any validated
//! draft in the same project. Re-activating an old version creates a new head.
use super::{
    decision::{Snapshot, Stamp},
    policy::{valid, Policy, Project},
};
use crate::store::{db::StoreDb, domain::WORK_MODES};
use anyhow::{ensure, Result};
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::sync::Arc;

const SCHEMA: &str = "
CREATE TABLE work_mode_revisions (
    project TEXT NOT NULL, revision INTEGER NOT NULL CHECK(revision>0),
    action TEXT NOT NULL, entry TEXT NOT NULL, digest BLOB NOT NULL,
    PRIMARY KEY(project,revision), UNIQUE(project,action)
) WITHOUT ROWID;";

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub enum Change {
    Save(Policy),
    Activate { version: u64 },
    Disable,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Command {
    pub action_id: String,
    pub expected_revision: u64,
    pub expected_roster: u64,
    pub expected_director_epoch: Option<u64>,
    pub change: Change,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Receipt {
    pub scope: Project,
    pub revision: u64,
    pub active: Option<u64>,
    pub actor: String,
    pub at: String,
    pub action_id: String,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Entry {
    pub receipt: Receipt,
    pub command: Command,
}
impl Entry {
    fn decode(row: &rusqlite::Row<'_>, scope: &Project) -> Result<Self> {
        let entry = Self::verified_project_row(row, &scope.project)?;
        ensure!(entry.receipt.scope.host == scope.host, "policy_corrupt");
        Ok(entry)
    }

    fn verified_project_row(row: &rusqlite::Row<'_>, project: &str) -> Result<Self> {
        let raw: String = row.get(0)?;
        let digest: Vec<u8> = row.get(1)?;
        ensure!(
            Sha256::digest(raw.as_bytes())[..] == digest,
            "policy_corrupt"
        );
        let entry: Entry = serde_json::from_str(&raw)?;
        ensure!(
            entry.receipt.scope.project == project
                && valid(&entry.receipt.scope.host)
                && entry.receipt.revision == u64::try_from(row.get::<_, i64>(2)?)?
                && entry.command.action_id == row.get::<_, String>(3)?
                && entry.receipt.action_id == entry.command.action_id,
            "policy_corrupt"
        );
        Ok(entry)
    }
}
fn find(
    db: &Connection,
    scope: &Project,
    query: &str,
    arg: impl rusqlite::ToSql,
) -> Result<Option<Entry>> {
    let mut st = db.prepare(query)?;
    let mut rows = st.query(params![scope.project, arg])?;
    rows.next()?
        .map(|row| Entry::decode(row, scope))
        .transpose()
}
fn at(db: &Connection, scope: &Project, version: u64) -> Result<Entry> {
    const SQL: &str = "SELECT entry,digest,revision,action FROM work_mode_revisions WHERE project=?1 AND revision=?2";
    let version = i64::try_from(version).map_err(|_| anyhow::anyhow!("version_not_found"))?;
    find(db, scope, SQL, version)?.ok_or_else(|| anyhow::anyhow!("version_not_found"))
}
const HEAD: &str = "SELECT entry,digest,revision,action FROM work_mode_revisions WHERE project=?1 ORDER BY revision DESC LIMIT ?2";
fn head(db: &Connection, scope: &Project) -> Result<Option<Entry>> {
    find(db, scope, HEAD, 1)
}

// Only the current disabled status may cross a host rename. Never expose
// another host's draft, receipt, history or action replay via this path.
fn current_status(db: &Connection, scope: &Project) -> Result<(u64, Option<u64>)> {
    let mut stmt = db.prepare(HEAD)?;
    let mut rows = stmt.query(params![scope.project, 1])?;
    let Some(row) = rows.next()? else {
        return Ok((0, None));
    };
    let r = Entry::verified_project_row(row, &scope.project)?.receipt;
    ensure!(
        r.active.is_none() || r.scope.host == scope.host,
        "policy_corrupt"
    );
    Ok((r.revision, r.active))
}
fn draft(db: &Connection, scope: &Project, version: u64) -> Result<Policy> {
    let Change::Save(policy) = at(db, scope, version)?.command.change else {
        anyhow::bail!("not_a_draft")
    };
    policy.validate()?;
    Ok(policy)
}

pub(super) struct Repository(Option<Arc<StoreDb>>);
impl Repository {
    pub(super) fn open(create: bool) -> Result<Self> {
        let dir = crate::config::paths::runtime_dir()?.join("work-modes");
        let path = dir.join("policy.sqlite3");
        let new = !dir.try_exists()?;
        if new && !create {
            return Ok(Self(None));
        }
        ensure!(new || path.try_exists()?, "policy_missing");
        crate::management::client_tokens::ensure_private_dir(&dir)?;
        drop(crate::platform::file_lock::open_private(&path, true)?);
        let db = StoreDb::open_at(&WORK_MODES, &path)?;
        Self::attach(db, new)
    }
    pub(super) fn attach(db: Arc<StoreDb>, new: bool) -> Result<Self> {
        if new {
            db.write(|tx| Ok(tx.sql().execute_batch(SCHEMA)?))?;
        }
        ensure!(
            db.read(|tx| Ok(tx.sql().table_exists(None, "work_mode_revisions")?))?,
            "policy_missing"
        );
        Ok(Self(Some(db)))
    }
    pub(super) fn snapshot(&self, scope: &Project, revision: Option<u64>) -> Result<Snapshot> {
        let (rev, active, policy) = if let Some(db) = &self.0 {
            db.read(|tx| {
                let sql = tx.sql();
                let (rev, active) = match revision {
                    Some(0) => (0, None),
                    Some(v) => (v, at(sql, scope, v)?.receipt.active),
                    None => current_status(sql, scope)?,
                };
                let p = active.map(|n| draft(sql, scope, n)).transpose()?;
                Ok((rev, active, p))
            })?
        } else {
            ensure!(revision.is_none_or(|n| n == 0), "version_not_found");
            (0, None, None)
        };
        Snapshot::new(
            Stamp {
                scope: scope.clone(),
                revision: rev,
                active,
            },
            policy,
        )
    }
    pub(super) fn history(
        &self,
        scope: &Project,
        before: Option<u64>,
        limit: u8,
    ) -> Result<Vec<Receipt>> {
        ensure!((1..=50).contains(&limit), "invalid_limit");
        let Some(db) = &self.0 else { return Ok(vec![]) };
        db.read(|tx| {
            let mut stmt = tx.sql().prepare(
                "SELECT entry,digest,revision,action FROM work_mode_revisions WHERE project=?1 AND revision<=?2
                 ORDER BY revision DESC LIMIT ?3",
            )?;
            let mut rows = stmt.query(params![
                scope.project,
                before.map_or(i64::MAX, |n| i64::try_from(n.saturating_sub(1))
                    .unwrap_or(i64::MAX)),
                limit
            ])?;
            let mut results = Vec::new();
            while let Some(row) = rows.next()? {
                results.push(Entry::decode(row, scope)?.receipt);
            }
            Ok(results)
        })
    }
    pub(super) fn detail(&self, scope: &Project, version: u64) -> Result<Entry> {
        self.0
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("version_not_found"))?
            .read(|tx| at(tx.sql(), scope, version))
    }

    // Called only under the authority mutation fence. check is pure roster
    // validation against that same snapshot, never a call to another store.
    pub(super) fn write(
        &self,
        scope: &Project,
        command: Command,
        roster: u64,
        epoch: Option<u64>,
        check: impl Fn(&Policy) -> Result<()>,
    ) -> Result<Receipt> {
        ensure!(
            valid(&command.action_id) && valid(&scope.project) && valid(&scope.host),
            "invalid_command"
        );
        if let Change::Save(p) = &command.change {
            p.validate()?;
        }
        let db = self
            .0
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("policy_missing"))?;
        const FIND_ACTION: &str = "SELECT entry,digest,revision,action FROM work_mode_revisions WHERE project=?1 AND action=?2";
        const APPEND: &str = "INSERT INTO work_mode_revisions(project,revision,action,entry,digest)
                           VALUES(?1,?2,?3,?4,?5)";
        db.write(|tx| {
            let db = tx.sql();
            if let Some(old) = find(db, scope, FIND_ACTION, &command.action_id)? {
                ensure!(old.command == command, "action_conflict");
                return Ok(old.receipt);
            }
            let current = head(db, scope)?.map(|x| x.receipt);
            let rev = current.as_ref().map_or(0, |x| x.revision);
            ensure!(rev == command.expected_revision, "revision_conflict");
            ensure!(roster == command.expected_roster, "roster_changed");
            ensure!(epoch == command.expected_director_epoch, "director_changed");
            let active = match &command.change {
                Change::Save(p) => {
                    check(p)?;
                    current.and_then(|x| x.active)
                }
                Change::Activate { version } => {
                    check(&draft(db, scope, *version)?)?;
                    Some(*version)
                }
                Change::Disable => None,
            };
            let receipt = Receipt {
                scope: scope.clone(),
                revision: rev
                    .checked_add(1)
                    .ok_or_else(|| anyhow::anyhow!("revision_exhausted"))?,
                active,
                actor: "owner".into(),
                at: chrono::Utc::now().to_rfc3339(),
                action_id: command.action_id.clone(),
            };
            let raw = serde_json::to_string(&Entry {
                receipt: receipt.clone(),
                command,
            })?;
            let digest = Sha256::digest(raw.as_bytes()).to_vec();
            db.execute(
                APPEND,
                params![
                    scope.project,
                    i64::try_from(receipt.revision)?,
                    receipt.action_id,
                    raw,
                    digest
                ],
            )?;
            Ok(receipt)
        })
    }
}

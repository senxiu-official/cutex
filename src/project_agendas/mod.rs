//! Optional project agendas. All durable data and action receipts live in a
//! separate database; a backend predating this domain can rewrite its own
//! delegations without touching these records.
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{ensure, Result};
use rusqlite::{
    params, Connection, OpenFlags, OptionalExtension, Transaction, TransactionBehavior,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
mod actions;
pub(crate) mod artifact_refs;
pub(crate) mod context;
pub(crate) mod result_notices;
pub(crate) mod transport;
mod feed;
#[cfg(test)]
pub(crate) use feed::reconcile_candidates;
mod lineage;
pub(crate) mod selection;
pub(crate) use feed::{daemon_start, start_if_enabled};
mod projection;
pub(crate) use projection::Source;
pub(crate) mod tools;
mod views;
pub use actions::{Action, Actor, Authority, AskRef, BindingConflict, ChangeRef, Role};

const MIGRATION: &str = include_str!("schema.sql");
const CHECKSUM: &str = "056a151e4c82977c653586aaa5c63c8242e6691bb85e5e620b3c98c990f97b1c";
const MIGRATIONS: &[(&str, &str)] = &[
    (MIGRATION, CHECKSUM),
    (
        include_str!("projection.sql"),
        "edfef8fd2e169ea2928a89f2529da1708977364546f30bed93b18bd882c4e27b",
    ),
    (
        include_str!("result-notices.sql"),
        "50cbd6db6e6a93ce7fa0f64c591ee059fb592c0f7d4a36977b9c44e7d1076694",
    ),
    (include_str!("authority.sql"), "7aaa7972c9451f6488889bc2c9c9ca5409e48b10937d37562f488b9867b5cf38"),
];
const ARTIFACT_EXTENSION: &str = include_str!("artifact-refs.sql");
pub const FEATURE: &str = "project-agendas-v1";
pub const DEFAULT_ENABLED: bool = false;

fn is_false(value: &bool) -> bool {
    !value
}

pub(crate) fn error_message(code: &str) -> &'static str {
    match code {
        "agenda_not_found" | "not_found" => "The requested item could not be found.",
        "agenda_delegation_unavailable" => "This delegation is unavailable for this agenda. Check the host and full delegation ID.",
        "agenda_delegation_project_unknown" => "This delegation has no verified requester project and cannot be attached to an agenda.",
        "agenda_artifact_unavailable" => "This artifact or version is unavailable in the selected project.",
        "agenda_forbidden" | "forbidden" => "The caller does not have permission for this agenda operation.",
        "agenda_ambiguous" => "More than one agenda matches that name. Use the agenda ID.",
        "agenda_disabled" => "Project agendas are disabled for this project.",
        "agenda_busy" => "Project agenda storage is busy. Retry the same action.",
        "action_id_conflict" => "This action ID was used for a different request.",
        "revision_conflict" => "The record has changed. Refresh it before making a new decision.",
        "project_required" => "Specify the project for this operation.",
        "invalid_request" | "invalid_arguments" => "The agenda request contains invalid arguments.",
        "invalid_method" => "This HTTP method is unavailable for this agenda resource.",
        "agenda_notes_too_large" => "Agenda notes exceed 16,384 UTF-8 bytes.",
        "agenda_ref_label_too_long" => "The reference label exceeds 80 characters.",
        "agenda_ref_target_too_long" => "The reference target exceeds its length limit.",
        "agenda_ref_limit" => "This agenda already contains 64 references.",
        "agenda_authority_changed" => "The authority used for this action has changed.",
        "owner_reopen_required" => "Reopening this agenda requires the owner or a Personal Assistant with agenda write access.",
        "project_archived" => "This project is archived.",
        _ => "The agenda operation is unavailable.",
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub enum Choice {
    #[default]
    Inherit,
    On,
    Off,
}

impl Choice {
    fn key(self) -> &'static str {
        match self {
            Self::Inherit => "inherit",
            Self::On => "on",
            Self::Off => "off",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct Settings {
    pub choice: Choice,
    pub revision: i64,
}

impl Settings {
    pub fn enabled(&self, release_default: bool) -> bool {
        match self.choice {
            Choice::Inherit => release_default,
            Choice::On => true,
            Choice::Off => false,
        }
    }
}

#[derive(Clone)]
pub struct Store {
    root: PathBuf,
    opportunistic: bool,
}

impl Store {
    pub fn for_host() -> Result<Self> {
        Ok(Self::at(
            crate::config::paths::runtime_dir()?.join("project-agendas"),
        ))
    }

    pub fn at(root: PathBuf) -> Self {
        Self { root, opportunistic: false }
    }

    fn file(&self) -> PathBuf {
        self.root.join("agendas.sqlite3")
    }

    pub(super) fn opportunistic(mut self) -> Self {
        self.opportunistic = true;
        self
    }

    fn configure(&self, db: &Connection) -> Result<()> {
        db.busy_timeout(if self.opportunistic { Duration::ZERO } else { Duration::from_secs(5) })?;
        db.pragma_update(None, "foreign_keys", true)?;
        Ok(())
    }

    fn verify(db: &Connection, version: usize) -> Result<()> {
        ensure!(version <= MIGRATIONS.len(), "agenda_schema_unsupported");
        for (index, (_, checksum)) in MIGRATIONS.iter().take(version).enumerate() {
            let fingerprint: String = db.query_row(
                "SELECT checksum FROM agenda_migrations WHERE version=?1",
                [(index + 1) as i64],
                |r| r.get(0),
            )?;
            ensure!(fingerprint == *checksum, "agenda_schema_mismatch");
        }
        Ok(())
    }
    fn version(db: &Connection) -> Result<usize> {
        let number: i64 = db.pragma_query_value(None, "user_version", |r| r.get(0))?;
        Ok(usize::try_from(number)?)
    }

    fn has_artifact_extension(db: &Connection) -> Result<bool> {
        Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='trigger' AND name='agenda_artifact_refs_removed')", [], |r| r.get(0))?)
    }

    /// A never-enabled host needs neither a write nor an empty database
    /// to emit the pre-agenda runtime payload.
    fn reader(&self) -> Result<Option<Connection>> {
        let path = self.file();
        if !path.try_exists()? {
            return Ok(None);
        }
        let db = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )?;
        self.configure(&db)?;
        let version = Self::version(&db)?;
        Self::verify(&db, version)?;
        if version < MIGRATIONS.len() {
            ensure!(!self.opportunistic,"agenda_migration_pending");
            drop(db);
            drop(self.writer()?);
            return self.reader();
        }
        if !self.opportunistic && !Self::has_artifact_extension(&db)? {
            drop(db);
            drop(self.writer()?);
            return self.reader();
        }
        Ok(Some(db))
    }

    fn writer(&self) -> Result<Connection> {
        if self.opportunistic {
            // Optional annotations cannot delay the original delivery or perform migrations.
            let db = Connection::open_with_flags(self.file(), OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NOFOLLOW)?;
            self.configure(&db)?;
            ensure!(Self::version(&db)? == MIGRATIONS.len(), "agenda_migration_pending");
            Self::verify(&db,MIGRATIONS.len())?;
            return Ok(db);
        }
        crate::management::client_tokens::ensure_private_dir(&self.root)?;
        let path = self.file();
        // Create with owner-private permissions even when the process umask is broad.
        crate::platform::ensure_private_sqlite(&path)?;
        let mut db = Connection::open_with_flags(
            &path,
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )?;
        self.configure(&db)?;
        let version = Self::version(&db)?;
        if version < MIGRATIONS.len() {
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let locked_version = Self::version(&tx)?;
            Self::verify(&tx, locked_version)?;
            for (index, (sql, checksum)) in MIGRATIONS.iter().enumerate().skip(locked_version) {
                ensure!(
                    format!("{:x}", Sha256::digest(sql.as_bytes())) == *checksum,
                    "agenda_schema_mismatch"
                );
                let number = (index + 1) as i64;
                tx.execute_batch(sql)?;
                tx.execute(
                    "INSERT INTO agenda_migrations VALUES(?1,?2)",
                    params![number, checksum],
                )?;
                tx.pragma_update(None, "user_version", number)?;
            }
            tx.commit()?;
        } else {
            Self::verify(&db, version)?;
        }
        if !Self::has_artifact_extension(&db)? {
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            tx.execute_batch(ARTIFACT_EXTENSION)?;
            tx.commit()?;
        }
        let mode: String = db.query_row("PRAGMA journal_mode=WAL", [], |r| r.get(0))?;
        ensure!(mode.eq_ignore_ascii_case("wal"), "agenda_wal_unavailable");
        db.pragma_update(None, "synchronous", "FULL")?;
        Ok(db)
    }

    fn prepare_writer(&self) -> Result<Connection> {
        let conn = self.writer()?;
        conn.busy_timeout(Duration::ZERO)?;
        Ok(conn)
    }

    pub fn settings(&self, project: &str) -> Result<Settings> {
        match self.reader()? {
            Some(db) => read_settings(&db, project),
            None => Ok(Settings::default()),
        }
    }

    pub(crate) fn delete_inventory(&self, project: &str) -> Result<Option<u64>> {
        let Some(db) = self.reader()? else {
            return Ok(None);
        };
        let count: i64 = db.query_row(
            "SELECT
            (SELECT COUNT(*) FROM agendas WHERE project=?1) +
            (SELECT COUNT(*) FROM agenda_origins WHERE project=?1) +
            (SELECT COUNT(*) FROM agenda_work WHERE project=?1) +
            (SELECT COUNT(*) FROM agenda_history WHERE project=?1) +
            (SELECT COUNT(*) FROM agenda_result_batches WHERE project=?1) +
            (SELECT COUNT(*) FROM agenda_member_results WHERE project=?1) +
            (SELECT COUNT(*) FROM agenda_result_receipts WHERE project=?1) +
            (SELECT COUNT(*) FROM agenda_work_events WHERE project=?1) +
            (SELECT COUNT(*) FROM agenda_selections WHERE project=?1) +
            (SELECT COUNT(*) FROM agenda_candidates WHERE project=?1) +
            (SELECT COUNT(*) FROM agenda_members WHERE project=?1) +
            (SELECT COUNT(*) FROM agenda_refs WHERE project=?1) +
            (SELECT COUNT(*) FROM agenda_artifact_refs WHERE project=?1) +
            (SELECT COUNT(*) FROM agenda_detached_artifacts WHERE project=?1) +
            (SELECT COUNT(*) FROM agenda_events WHERE project=?1) +
            (SELECT COUNT(*) FROM agenda_bindings WHERE project=?1) +
            (SELECT COUNT(*) FROM agenda_actions WHERE project=?1) +
            (SELECT COUNT(*) FROM agenda_settings WHERE project=?1) +
            (SELECT COUNT(*) FROM agenda_project_order WHERE project=?1)",
            [project],
            |r| r.get(0),
        )?;
        Ok((count > 0).then_some(count as u64))
    }

    pub(crate) fn remove_deleted_project(&self, project: &str) -> Result<()> {
        if self.delete_inventory(project)?.is_none() {
            return Ok(());
        }
        let mut db = self.writer()?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        {
            let mut q=tx.prepare("SELECT actor,operation,action_id FROM agenda_selections WHERE project=?1")?;
            let mut rows=q.query([project])?;
            while let Some(row)=rows.next()? {
                self.clear_pending(&row.get::<_,String>(0)?,&row.get::<_,String>(1)?,&row.get::<_,String>(2)?);
            }
        }
        for table in [
            "agenda_origins",
            "agenda_work",
            "agenda_history",
            "agenda_result_batches",
            "agenda_member_results",
            "agenda_result_receipts",
            "agenda_work_events",
            "agenda_selections",
            "agenda_candidates",
            "agenda_members",
            "agenda_bindings",
            "agenda_refs",
            "agenda_detached_artifacts",
            "agendas",
            "agenda_events",
            "agenda_actions",
            "agenda_project_order",
            "agenda_settings",
        ] {
            tx.execute(&format!("DELETE FROM {table} WHERE project=?1"), [project])?;
        }
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn recover_completed_deletions() -> Result<()> {
        use crate::agent_management::AgentManagementStore;
        use crate::management::v2::project_delete::journal;
        let store = Self::for_host()?;
        if !store.file().try_exists()? { return Ok(()); }
        let roster = AgentManagementStore::open_default()?.snapshot_shared()?;
        for (project, tombstone) in &roster.project_tombstones {
            if tombstone.removed_by_human_management
                && matches!(journal::read(&roster,project)?,Some(journal::Journal::Complete{receipt,..}) if &receipt.project_id==project)
            {
                store.remove_deleted_project(project.as_str())?;
            }
        }
        Ok(())
    }

    /// Authorization is supplied by the owner Management route. The saved
    /// choice, even if equal to today's release default, is intentional.
    pub fn set_choice(
        &self,
        project: &str,
        action: &str,
        expected: i64,
        choice: Choice,
    ) -> Result<Settings> {
        ensure!(
            !project.is_empty() && !action.is_empty() && action.len() <= 160,
            "invalid_request"
        );
        let mut db = self.writer()?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let digest = crate::approvals::request_digest(&json!(["setChoice", expected, choice]));
        if let Some(reply) = replay(&tx, project, &Actor { id:"owner", authority:Authority::Owner }, action, &digest)? {
            return Ok(serde_json::from_value(reply)?);
        }
        let current = read_settings(&tx, project)?;
        ensure!(current.revision == expected, "revision_conflict");
        let next = if choice == current.choice {
            current
        } else {
            let next = Settings {
                choice,
                revision: current.revision + 1,
            };
            tx.execute("INSERT INTO agenda_settings(project,choice,revision) VALUES(?1,?2,?3)
                ON CONFLICT(project) DO UPDATE SET choice=excluded.choice,revision=excluded.revision",
                params![project, choice.key(), next.revision])?;
            append(&tx, project, None, "owner", "choiceChanged", &json!(next))?;
            if next.enabled(DEFAULT_ENABLED) && !current.enabled(DEFAULT_ENABLED) {
                tx.execute("DELETE FROM agenda_history WHERE project=?1", [project])?;
            }
            next
        };
        save_receipt(&tx, project, &Actor { id:"owner", authority:Authority::Owner }, action, &digest, &json!(next))?;
        tx.commit()?;
        Ok(next)
    }
}

fn read_settings(db: &Connection, project: &str) -> Result<Settings> {
    let found: Option<(String, i64)> = db
        .query_row(
            "SELECT choice,revision FROM agenda_settings WHERE project=?1",
            [project],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    match found {
        None => Ok(Settings::default()),
        Some((choice, revision)) => Ok(Settings {
            choice: serde_json::from_value(Value::String(choice))?,
            revision,
        }),
    }
}

fn replay(
    db: &Connection,
    project: &str,
    actor: &Actor<'_>,
    id: &str,
    digest: &str,
) -> Result<Option<Value>> {
    let prior: Option<(String, String, Option<String>)> = db
        .query_row(
            "SELECT digest,response,authority FROM agenda_actions WHERE project=?1 AND actor=?2 AND id=?3",
            params![project, actor.id, id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    let Some((prior_digest, response, authority)) = prior else {
        return Ok(None);
    };
    ensure!(authority == Some(serde_json::to_string(&actor.authority)?), "agenda_authority_changed");
    ensure!(prior_digest == digest, "action_id_conflict");
    Ok(Some(serde_json::from_str(&response)?))
}

fn save_receipt(
    tx: &Transaction<'_>,
    project: &str,
    actor: &Actor<'_>,
    id: &str,
    digest: &str,
    value: &Value,
) -> Result<()> {
    tx.execute(
        "INSERT INTO agenda_actions(project,actor,id,digest,response,authority) VALUES(?1,?2,?3,?4,?5,?6)",
        params![project, actor.id, id, digest, serde_json::to_string(value)?,serde_json::to_string(&actor.authority)?],
    )?;
    Ok(())
}

fn append(
    tx: &Transaction<'_>,
    project: &str,
    agenda: Option<&str>,
    actor: &str,
    kind: &str,
    payload: &Value,
) -> Result<()> {
    tx.execute(
        "INSERT INTO agenda_events(project,agenda,at,actor,kind,payload) VALUES(?1,?2,?3,?4,?5,?6)",
        params![
            project,
            agenda,
            crate::asks::now_rfc3339(chrono::Utc::now()),
            actor,
            kind,
            serde_json::to_string(payload)?
        ],
    )?;
    Ok(())
}

#[cfg(test)]
mod tests;
#[cfg(test)]
pub(crate) mod protocol_tests;

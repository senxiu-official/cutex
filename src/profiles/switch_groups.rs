//! Owner-managed host-local account groups for explicit session switches.
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::store::{ApplyBatch, Expect, KeyedStore, KvStore, Scope, StoreDb, StoreError};

use super::model::{CliKind, StoredAccount};

const STORE: &str = "profile-switch-groups";
const CURRENT: &str = "current";

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Group {
    pub(crate) id: Uuid,
    pub(crate) name: String,
    pub(crate) profile_ids: Vec<String>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Snapshot {
    pub(crate) revision: u64,
    pub(crate) groups: Vec<Group>,
}

impl Snapshot {
    fn without_deleted_accounts(mut self) -> anyhow::Result<Self> {
        for group in &mut self.groups {
            let mut members = Vec::with_capacity(group.profile_ids.len());
            for id in std::mem::take(&mut group.profile_ids) {
                if !crate::management::v2::feature_profiles::is_reserved(&id)
                    && super::store::account_by_id(&id)?.is_some()
                {
                    members.push(id);
                }
            }
            group.profile_ids = members;
        }
        Ok(self)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Update {
    pub(crate) action_id: String,
    expected_revision: u64,
    operation: Operation,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase", rename_all_fields = "camelCase", deny_unknown_fields)]
enum Operation {
    Create { name: String, profile_ids: Vec<String> },
    Update { id: Uuid, name: String, profile_ids: Vec<String> },
    Delete { id: Uuid },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
enum Row {
    Current(Snapshot),
    Receipt { update: Update, result: Snapshot },
}

fn store() -> anyhow::Result<KvStore<String, Row>> {
    let db = StoreDb::open(&crate::store::domain::SESSION_ACTIVITY, &crate::config::paths::config_dir()?)?;
    KvStore::open(db, crate::store::spec(STORE), &[])
}

fn current(row: Option<&crate::store::Versioned<String, Row>>) -> anyhow::Result<Snapshot> {
    match row.map(|row| &row.value) {
        Some(Row::Current(snapshot)) => Ok(snapshot.clone()),
        None => Ok(Snapshot::default()),
        Some(Row::Receipt { .. }) => anyhow::bail!("unexpected profile switch group snapshot row"),
    }
}

pub(crate) fn read() -> anyhow::Result<Snapshot> {
    let row = store()?.get(&Scope::Host, &CURRENT.to_owned())?;
    current(row.as_ref())
}

pub(crate) fn read_visible() -> anyhow::Result<Snapshot> {
    read()?.without_deleted_accounts()
}

pub(crate) enum Outcome {
    Saved(Snapshot),
    Refused(&'static str),
}

fn apply_operation(
    snapshot: &mut Snapshot,
    accounts: &[StoredAccount],
    operation: &Operation,
) -> Result<(), &'static str> {
    let (id, name, profile_ids) = match operation {
        Operation::Create { name, profile_ids } => (Uuid::new_v4(), name, profile_ids),
        Operation::Update { id, name, profile_ids } => (*id, name, profile_ids),
        Operation::Delete { id } => {
            let index = snapshot.groups.iter().position(|group| group.id == *id)
                .ok_or("profile_switch_group_not_found")?;
            snapshot.groups.remove(index);
            return Ok(());
        }
    };
    let trimmed_name = name.trim();
    if trimmed_name.is_empty() || trimmed_name.chars().count() > 128 || name.chars().any(char::is_control) {
        return Err("invalid_arguments");
    }
    let mut seen = std::collections::HashSet::new();
    for profile_id in profile_ids {
        if !seen.insert(profile_id) {
            return Err("invalid_arguments");
        }
        let account = accounts.iter().find(|account| account.id == *profile_id)
            .ok_or("profile_not_found")?;
        if account.cli_kind != CliKind::Codex {
            return Err("profile_switch_cli_mismatch");
        }
        if snapshot.groups.iter().any(|group| group.id != id && group.profile_ids.contains(profile_id)) {
            return Err("profile_switch_group_member_conflict");
        }
    }
    let group = Group { id, name: trimmed_name.into(), profile_ids: profile_ids.clone() };
    match operation {
        Operation::Create { .. } => snapshot.groups.push(group),
        Operation::Update { .. } => {
            let existing = snapshot.groups.iter_mut().find(|group| group.id == id)
                .ok_or("profile_switch_group_not_found")?;
            *existing = group;
        }
        Operation::Delete { .. } => unreachable!("handled above"),
    }
    Ok(())
}

pub(crate) fn update(update: Update) -> anyhow::Result<Outcome> {
    if update.action_id.trim().is_empty() || update.action_id.len() > 128
        || update.action_id.chars().any(char::is_control)
    {
        return Ok(Outcome::Refused("invalid_arguments"));
    }
    let store = store()?;
    let key = CURRENT.to_owned();
    let action_key = format!("action:{}", crate::asks::sha256_hex(update.action_id.as_bytes()));
    let _accounts = super::lifecycle::lock();
    for _ in 0..8 {
        if let Some(receipt) = store.get(&Scope::Host, &action_key)? {
            let Row::Receipt { update: saved, result } = receipt.value else {
                anyhow::bail!("unexpected profile switch group receipt row");
            };
            return Ok(if update == saved { Outcome::Saved(result) } else { Outcome::Refused("idempotency_conflict") });
        }
        let row = store.get(&Scope::Host, &key)?;
        let mut snapshot = current(row.as_ref())?.without_deleted_accounts()?;
        if snapshot.revision != update.expected_revision {
            return Ok(Outcome::Refused("revision_conflict"));
        }
        let members = match &update.operation {
            Operation::Create { profile_ids, .. } | Operation::Update { profile_ids, .. } => profile_ids.as_slice(),
            Operation::Delete { .. } => &[],
        };
        let mut accounts = Vec::with_capacity(members.len());
        for id in members {
            if crate::management::v2::feature_profiles::is_reserved(id) {
                return Ok(Outcome::Refused("profile_not_found"));
            }
            if let Some(account) = super::store::account_by_id(id)? {
                accounts.push(account);
            }
        }
        if let Err(code) = apply_operation(&mut snapshot, &accounts, &update.operation) {
            return Ok(Outcome::Refused(code));
        }
        snapshot.revision = snapshot.revision.checked_add(1)
            .ok_or_else(|| anyhow::anyhow!("profile switch group revision exhausted"))?;
        let expect = row.as_ref().map_or(Expect::Absent, |row| Expect::Revision(row.revision));
        let batch = ApplyBatch::new(Scope::Host)
            .put(key.clone(), Row::Current(snapshot.clone()), expect)
            .put(action_key.clone(), Row::Receipt { update: update.clone(), result: snapshot.clone() }, Expect::Absent);
        match store.apply(batch) {
            Ok(_) => return Ok(Outcome::Saved(snapshot)),
            Err(StoreError::Conflict { .. }) => continue,
            Err(error) => return Err(error.into()),
        }
    }
    anyhow::bail!("profile switch group update busy")
}

use serde::{Deserialize, Serialize};

use crate::store::{ApplyBatch, Expect, KeyedStore, KvStore, Scope, StoreDb, StoreError};

const STORE: &str = "session-fork-reminder";
const CURRENT: &str = "current";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "camelCase", deny_unknown_fields)]
pub enum Policy {
    Off {},
    First {},
    FirstN {
        #[serde(default = "default_limit")]
        limit: std::num::NonZeroU32,
    },
    Always {},
}

impl Default for Policy {
    fn default() -> Self {
        Self::Always {}
    }
}

fn default_limit() -> std::num::NonZeroU32 {
    std::num::NonZeroU32::new(3).unwrap()
}

impl Policy {
    fn limit(self) -> Option<u64> {
        match self {
            Self::First {} => Some(1),
            Self::FirstN { limit } => Some(u64::from(limit.get())),
            Self::Off {} | Self::Always {} => None,
        }
    }

    pub fn is_limited(self) -> bool {
        self.limit().is_some()
    }

    pub(crate) fn from_dismissed(dismissed: bool) -> Self {
        if dismissed { Self::Off {} } else { Self::Always {} }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct State {
    // Old rows only contain the boolean. Keep it for rolling back to old binaries.
    pub reminder_dismissed: bool,
    pub updated_at: Option<String>,
    pub updated_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    policy: Option<Policy>,
    #[serde(default)]
    revision: uuid::Uuid,
    #[serde(default)]
    pub delivered_count: u64,
}

impl State {
    pub(crate) fn policy(&self) -> Policy {
        self.policy.unwrap_or_else(|| Policy::from_dismissed(self.reminder_dismissed))
    }

    pub(crate) fn remaining(&self) -> Option<u64> {
        self.policy().limit().map(|limit| limit.saturating_sub(self.delivered_count))
    }

    pub(crate) fn active(&self) -> bool {
        !matches!(self.policy(), Policy::Off {}) && self.remaining() != Some(0)
    }

    pub(crate) fn revision(&self) -> uuid::Uuid {
        self.revision
    }

    fn new(policy: Policy, actor: &str) -> Self {
        Self {
            reminder_dismissed: matches!(policy, Policy::Off {}),
            updated_at: Some(chrono::Utc::now().to_rfc3339()),
            updated_by: Some(actor.into()),
            policy: Some(policy),
            revision: uuid::Uuid::new_v4(),
            delivered_count: 0,
        }
    }
}

pub(crate) enum Outcome {
    Saved(State),
    ActionConflict,
    Unsupported,
}

fn store() -> anyhow::Result<KvStore<String, State>> {
    let db = StoreDb::open(&crate::store::domain::SESSION_ACTIVITY, &crate::config::paths::config_dir()?)?;
    Ok(KvStore::open(db, crate::store::spec(STORE), &[])?)
}

pub(crate) fn read(id: &str) -> anyhow::Result<State> {
    let scope = Scope::Session(id.into());
    Ok(store()?.get(&scope, &CURRENT.into())?.map_or_else(State::default, |row| row.value))
}

pub(super) fn initialize(id: &str, policy: Policy) -> anyhow::Result<()> {
    if matches!(policy, Policy::Always {}) {
        return Ok(());
    }
    let batch = ApplyBatch::new(Scope::Session(id.into()))
        .put(CURRENT.into(), State::new(policy, crate::management::users::OWNER), Expect::Absent);
    match store()?.apply(batch) {
        Ok(_) | Err(StoreError::Conflict { .. }) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

pub(crate) fn set(id: &str, action_id: &str, policy: Policy, actor: &str, limited_supported: bool) -> anyhow::Result<Outcome> {
    let store = store()?;
    let scope = Scope::Session(id.into());
    let current_key = CURRENT.to_owned();
    let action_key = format!("action:{}", crate::asks::sha256_hex(action_id.as_bytes()));
    for _ in 0..8 {
        if let Some(receipt) = store.get(&scope, &action_key)? {
            return Ok(if receipt.value.policy() == policy {
                Outcome::Saved(receipt.value)
            } else {
                Outcome::ActionConflict
            });
        }
        if policy.is_limited() && !limited_supported {
            return Ok(Outcome::Unsupported);
        }
        let current = store.get(&scope, &current_key)?;
        let expected = current.as_ref().map_or(Expect::Absent, |row| Expect::Revision(row.revision));
        let state = current.map_or_else(State::default, |row| row.value);
        let next = if state.policy() == policy {
            state
        } else {
            State::new(policy, actor)
        };
        let batch = ApplyBatch::new(scope.clone())
            .put(current_key.clone(), next.clone(), expected)
            .put(action_key.clone(), next.clone(), Expect::Absent);
        match store.apply(batch) {
            Ok(_) => return Ok(Outcome::Saved(next)),
            Err(StoreError::Conflict { .. }) => continue,
            Err(error) => return Err(error.into()),
        }
    }
    anyhow::bail!("fork reminder update busy")
}

/// Count a runtime-accepted identity notification once, against the policy
/// that put its fork reminder into the notification.
pub(crate) fn record_delivery(id: &str, revision: uuid::Uuid, message_id: &str) -> anyhow::Result<()> {
    let store = store()?;
    let scope = Scope::Session(id.into());
    let key = CURRENT.to_owned();
    let delivery_key = format!("delivery:{message_id}");
    for _ in 0..8 {
        if store.get(&scope, &delivery_key)?.is_some() {
            return Ok(());
        }
        let current = store.get(&scope, &key)?;
        let expected = current.as_ref().map_or(Expect::Absent, |row| Expect::Revision(row.revision));
        let mut state = current.map_or_else(State::default, |row| row.value);
        if state.revision != revision || matches!(state.policy(), Policy::Off {}) {
            return Ok(());
        }
        state.delivered_count = state.delivered_count.saturating_add(1);
        state.reminder_dismissed = !state.active();
        // A legacy row has no explicit policy, and its count is unbounded.
        // Keep count and deduplication receipt in the same transaction.
        let batch = ApplyBatch::new(scope.clone())
            .put(key.clone(), state, expected)
            .put(delivery_key.clone(), State::default(), Expect::Absent);
        match store.apply(batch) {
            Ok(_) => return Ok(()),
            Err(StoreError::Conflict { .. }) => continue,
            Err(error) => return Err(error.into()),
        }
    }
    anyhow::bail!("fork reminder delivery record busy")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_rows_map_to_always_and_off() {
        for (dismissed, expected) in [(false, Policy::Always {}), (true, Policy::Off {})] {
            let state: State = serde_json::from_value(serde_json::json!({
                "reminderDismissed":dismissed,"updatedAt":null,"updatedBy":null,
            })).unwrap();
            assert_eq!(state.policy(), expected);
            assert_eq!(state.delivered_count, 0);
        }
    }

    #[test]
    fn delivery_counts_survive_reopen_and_policy_changes_are_fenced() {
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let id = format!("cutex.{}", uuid::Uuid::new_v4());
        let policy = Policy::FirstN { limit: default_limit() };
        initialize(&id, policy).unwrap();
        let initial = read(&id).unwrap();
        assert_eq!(initial.remaining(), Some(3));
        for message in ["one", "two", "one", "three"] {
            record_delivery(&id, initial.revision(), message).unwrap();
        }
        let exhausted = read(&id).unwrap();
        assert_eq!(exhausted.delivered_count, 3);
        assert_eq!(exhausted.remaining(), Some(0));
        assert!(!exhausted.active());
        let Outcome::Saved(same) = set(&id, "same", policy, "owner", true).unwrap() else { panic!() };
        assert_eq!(same, exhausted);
        let Outcome::Saved(changed) = set(&id, "change", Policy::First {}, "owner", true).unwrap() else { panic!() };
        assert_eq!(changed.remaining(), Some(1));
        assert_ne!(changed.revision(), initial.revision());
        record_delivery(&id, initial.revision(), "late").unwrap();
        assert_eq!(read(&id).unwrap(), changed);
        let Outcome::Saved(replayed) = set(&id, "same", policy, "owner", false).unwrap() else { panic!() };
        assert_eq!(replayed, exhausted);
        assert_eq!(read(&id).unwrap(), changed);
    }
}

//! Project Profile policy lives with the authoritative roster and its mutation fence.
use serde::{Deserialize, Serialize};

use super::{AgentManagementError, AgentManagementSnapshot, AgentManagementStore, ProjectId};
use crate::profiles::{identity, model::AccountsStore};

pub const FEATURE: &str = "project-profile-scope-v1";
pub const OUTSIDE: &str = "project_profile_out_of_scope";
pub const CONFLICT: &str = "project_profile_scope_revision_conflict";

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Policy {
    pub revision: u64,
    pub allowed_profile_ids: Vec<String>,
    pub default_profile_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Update {
    pub expected_revision: u64,
    pub allowed_profile_ids: Vec<String>,
    pub default_profile_id: Option<String>,
}

fn key(project: &ProjectId) -> String {
    format!("project_profile_scope_v1:{}", project.as_str())
}

pub fn read(
    state: &AgentManagementSnapshot,
    project: &ProjectId,
) -> Result<Policy, AgentManagementError> {
    decode(state.extra.get(&key(project)))
}

fn decode(value: Option<&serde_json::Value>) -> Result<Policy, AgentManagementError> {
    value
        .map(|value| {
            serde_json::from_value(value.clone()).map_err(|_| AgentManagementError::InvalidStore)
        })
        .transpose()
        .map(|stored| stored.unwrap_or_default())
}

pub(crate) fn check_assignment(
    state: &AgentManagementSnapshot,
    project: &ProjectId,
    reference: Option<&str>,
) -> Result<Option<String>, AgentManagementError> {
    let policy = read(state, project)?;
    Ok((!policy.allows_current(reference)).then(|| policy.current_refusal()))
}

pub fn owner_default(project: &ProjectId) -> anyhow::Result<Option<String>> {
    let state = super::AgentManagementStore::open_default()?.snapshot_shared()?;
    let policy = read(&state, project)?;
    Ok(policy.current_default().map(str::to_owned))
}

pub(crate) fn has_policies(state: &AgentManagementSnapshot) -> bool {
    state
        .extra
        .keys()
        .any(|key| key.starts_with("project_profile_scope_v1:"))
}

pub(crate) fn remove(state: &mut AgentManagementSnapshot, project: &ProjectId) {
    state.extra.remove(&key(project));
}

impl Policy {
    pub fn restricted(&self) -> bool {
        !self.allowed_profile_ids.is_empty()
    }

    pub fn allows_id(&self, id: &str) -> bool {
        !self.restricted() || self.allowed_profile_ids.iter().any(|allowed| allowed == id)
    }

    pub(crate) fn allows_current(&self, reference: Option<&str>) -> bool {
        !self.restricted()
            || reference
                .and_then(identity::id_for_reference)
                .is_some_and(|id| self.allows_id(&id))
    }

    pub(crate) fn current_default(&self) -> Option<&str> {
        let id = self.default_profile_id.as_deref()?;
        (self.allows_id(id) && identity::current_name_for_id(id).is_some()).then_some(id)
    }

    pub(crate) fn current_refusal(&self) -> String {
        format_refusal(
            self.allowed_profile_ids
                .iter()
                .filter_map(|id| identity::current_name_for_id(id))
                .collect(),
        )
    }

    pub fn refusal(&self, profiles: &AccountsStore) -> String {
        format_refusal(
            profiles
                .accounts
                .iter()
                .filter(|account| self.allows_id(&account.id))
                .map(|account| account.name.clone())
                .collect(),
        )
    }
}

fn format_refusal(names: Vec<String>) -> String {
    if names.is_empty() {
        "No available accounts in this project.".into()
    } else {
        format!("Choose an available account: {}.", names.join(", "))
    }
}

pub(crate) fn save(
    store: &AgentManagementStore,
    project: &ProjectId,
    request: Update,
) -> Result<(), AgentManagementError> {
    store.edit_extra(&key(project), |row| {
        update(row, request, |id| {
            identity::current_name_for_id(id).is_some()
        })
        .map(drop)
    })
}

fn update(
    row: &mut Option<serde_json::Value>,
    mut request: Update,
    exists: impl Fn(&str) -> bool,
) -> Result<(Policy, bool), AgentManagementError> {
    let old = decode(row.as_ref())?;
    request.allowed_profile_ids.sort();
    request.allowed_profile_ids.dedup();
    if old.allowed_profile_ids == request.allowed_profile_ids
        && old.default_profile_id == request.default_profile_id
    {
        return Ok((old, false));
    }
    if old.revision != request.expected_revision {
        return Err(AgentManagementError::Conflict(CONFLICT));
    }
    if request
        .allowed_profile_ids
        .iter()
        .any(|id| id.trim() != id || (!exists(id) && !old.allowed_profile_ids.contains(id)))
    {
        return Err(AgentManagementError::InvalidRequest(
            "project_profile_unknown",
        ));
    }
    if request.default_profile_id.as_ref().is_some_and(|id| {
        id.trim() != id
            || (!exists(id) && old.default_profile_id.as_ref() != Some(id))
            || (!request.allowed_profile_ids.is_empty()
                && !request.allowed_profile_ids.contains(id))
    }) {
        return Err(AgentManagementError::InvalidRequest(
            "project_profile_invalid_default",
        ));
    }
    let policy = Policy {
        revision: old
            .revision
            .checked_add(1)
            .ok_or(AgentManagementError::InvalidStore)?,
        allowed_profile_ids: request.allowed_profile_ids,
        default_profile_id: request.default_profile_id,
    };
    *row = Some(serde_json::to_value(&policy).map_err(|_| AgentManagementError::InvalidStore)?);
    Ok((policy, true))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn project_profile_scope_tracks_ids_and_replays_identical_updates() {
        let project = ProjectId::new("profile-scope").unwrap();
        let mut state = AgentManagementSnapshot::empty();
        let mut profiles = AccountsStore::default();
        profiles.accounts = [
            json!({"id":"p1","name":"Alpha"}),
            json!({"id":"p2","name":"Beta"}),
        ]
        .into_iter()
        .map(|row| serde_json::from_value(row).unwrap())
        .collect();
        let initial = read(&state, &project).unwrap();
        assert!(initial.allows_id("p2"));
        let mut row = None;
        let exists = |id: &str| profiles.accounts.iter().any(|account| account.id == id);
        let configured = || Update {
            expected_revision: 0,
            allowed_profile_ids: vec!["p1".into()],
            default_profile_id: Some("p1".into()),
        };
        let (policy, changed) = update(&mut row, configured(), exists).unwrap();
        assert!(changed);
        assert_eq!(
            update(&mut row, configured(), exists).unwrap(),
            (policy.clone(), false)
        );
        assert!(policy.allows_id("p1"));
        assert!(!policy.allows_id("p2"));
        assert_eq!(
            policy.refusal(&profiles),
            "Choose an available account: Alpha."
        );
        assert_eq!(policy.default_profile_id.as_deref(), Some("p1"));
        profiles.accounts[0].name = "Renamed".into();
        assert_eq!(
            policy.refusal(&profiles),
            "Choose an available account: Renamed."
        );
        profiles.accounts.remove(0);
        profiles.accounts[0].name = "Alpha".into();
        assert_eq!(
            policy.refusal(&profiles),
            "No available accounts in this project."
        );
        let stale = Update {
            expected_revision: 0,
            allowed_profile_ids: Vec::new(),
            default_profile_id: None,
        };
        assert_eq!(
            update(&mut row, stale, |id| profiles
                .accounts
                .iter()
                .any(|account| account.id == id))
            .unwrap_err(),
            AgentManagementError::Conflict(CONFLICT)
        );
        state.extra.insert(key(&project), row.unwrap());
        assert_eq!(read(&state, &project).unwrap(), policy);
        remove(&mut state, &project);
        assert_eq!(read(&state, &project).unwrap(), initial);
    }
}

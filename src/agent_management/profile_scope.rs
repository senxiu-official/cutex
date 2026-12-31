//! Project Profile policy lives with the authoritative roster and its mutation fence.
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

use super::{AgentManagementError, AgentManagementSnapshot, AgentManagementStore, ProjectId};
use crate::profiles::{identity, model::AccountsStore};

pub const FEATURE: &str = "project-profile-scope-v1";
pub const ULTRAFAST_FEATURE: &str = "project-profile-ultrafast-policy-v1";
pub const OUTSIDE: &str = "project_profile_out_of_scope";
pub const CONFLICT: &str = "project_profile_scope_revision_conflict";
pub const ULTRAFAST_NOT_ALLOWED: &str = "project_profile_ultrafast_policy_not_allowed";

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum UltrafastPolicy {
    Never,
    DirectorOptional,
    Always,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum UltrafastPolicySource {
    Project,
    Profile,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ResolvedUltrafastPolicy {
    pub policy: UltrafastPolicy,
    pub source: UltrafastPolicySource,
}

impl ResolvedUltrafastPolicy {
    pub fn outcome(self, applied: bool) -> Option<serde_json::Value> {
        self.outcome_with_failure((!applied).then_some(UltrafastFailure::Unavailable))
    }

    pub fn outcome_with_failure(self, failure: Option<UltrafastFailure>) -> Option<serde_json::Value> {
        (self.policy == UltrafastPolicy::Always).then(|| {
            let mut value = serde_json::json!({"policy":self.policy,"source":self.source,"applied":failure.is_none()});
            if let Some(failure) = failure {
                value["reason"] = serde_json::json!(failure);
            }
            value
        })
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum UltrafastFailure {
    #[serde(rename = "service_tier_unavailable")]
    Unavailable,
    #[serde(rename = "service_tier_unverified")]
    Unverified,
    #[serde(rename = "service_tier_update_unconfirmed")]
    UpdateUnconfirmed,
}

pub(crate) fn valid_ultrafast_outcome(value: &serde_json::Value) -> bool {
    value["policy"] == "always"
        && matches!(value["source"].as_str(), Some("project" | "profile"))
        && match value["applied"].as_bool() {
            Some(true) => value.as_object().is_some_and(|object| object.len() == 3),
            Some(false) => value.as_object().is_some_and(|object| object.len() == 4)
                && serde_json::from_value::<UltrafastFailure>(value["reason"].clone()).is_ok(),
            None => false,
        }
}

struct LaunchObservation {
    session: String,
    generation: u64,
    outcome: serde_json::Value,
}

thread_local! {
    static LAUNCH_OBSERVATION: std::cell::RefCell<Option<Option<LaunchObservation>>> = const { std::cell::RefCell::new(None) };
}

/// Lifecycle entries capture only their own occurrence. A replay reuses its
/// saved annotation and cannot infer an outcome from later policy changes.
pub fn capture_launch_outcome<T>(run: impl FnOnce() -> T) -> T {
    struct Restore(Option<Option<LaunchObservation>>);
    impl Drop for Restore {
        fn drop(&mut self) {
            LAUNCH_OBSERVATION.replace(self.0.take());
        }
    }
    let _restore = Restore(LAUNCH_OBSERVATION.replace(Some(None)));
    run()
}

pub(crate) fn observe_launch(session: &str, generation: u64, outcome: serde_json::Value) {
    LAUNCH_OBSERVATION.with_borrow_mut(|observed| {
        if let Some(observed) = observed.as_mut() {
            *observed = Some(LaunchObservation { session: session.into(), generation, outcome });
        }
    });
}

pub fn observed_launch(session: &str, generation: u64) -> Option<serde_json::Value> {
    LAUNCH_OBSERVATION.with_borrow(|observed| {
        observed.as_ref()?.as_ref()
            .filter(|record| record.session == session && record.generation == generation)
            .map(|record| record.outcome.clone())
    })
}

pub(crate) fn ultrafast_receipt_key(action: &super::AgentActionId) -> String {
    // '~' cannot occur in a public action ID or collide with its tool receipt.
    format!("~project-ultrafast:{}", action.as_str())
}

pub(crate) fn resolve_ultrafast_id(
    state: &AgentManagementSnapshot,
    project: &ProjectId,
    id: Option<&str>,
) -> Result<ResolvedUltrafastPolicy, AgentManagementError> {
    let (_, project_state) = super::project_entry(state, project).ok_or(AgentManagementError::ProjectNotAuthorized)?;
    Ok(read(state, project)?.ultrafast_for_id(id, project_state.allow_director_ultrafast))
}

/// Use the exact account used by this occurrence, including a one-time
/// launch override. The saved session profile may have changed since spawn.
pub fn session_ultrafast(
    session: &str,
    profile_id: Option<&str>,
) -> anyhow::Result<Option<ResolvedUltrafastPolicy>> {
    let Ok(session) = crate::role_revision::CutexSessionId::new(session) else { return Ok(None) };
    let store = AgentManagementStore::open_default()?;
    let state = store.directory_snapshot_shared()?;
    let project = state.current_project_memberships.get(&session)
        .map(|membership| membership.project_id.clone())
        .unwrap_or_else(|| state.agents.get(&session).and_then(|agent| super::current_project_id(&state, agent)));
    project.as_ref().filter(|project| super::project_entry(&state, project).is_some())
        .map(|project| resolve_ultrafast_id(&state, project, profile_id))
        .transpose().map_err(Into::into)
}

pub fn observe_unsupported_launch(record: &crate::session::model::CutexSessionRecord) -> anyhow::Result<()> {
    if !LAUNCH_OBSERVATION.with_borrow(Option::is_some) {
        return Ok(());
    }
    let id = record.app_server_runtime.as_ref().and_then(|binding| binding.current_launched_profile_ref().id)
        .or_else(|| record.profile.as_deref().and_then(identity::id_for_reference));
    if let Some(outcome) = session_ultrafast(&record.cutex_session_id, id.as_deref())?
        .and_then(|policy| policy.outcome(false))
    {
        observe_launch(&record.cutex_session_id, record.runtime_generation, outcome);
    }
    Ok(())
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Policy {
    pub revision: u64,
    pub allowed_profile_ids: Vec<String>,
    pub default_profile_id: Option<String>,
    #[serde(skip)]
    pub ultrafast_policies: BTreeMap<String, UltrafastPolicy>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Update {
    pub expected_revision: u64,
    pub allowed_profile_ids: Vec<String>,
    pub default_profile_id: Option<String>,
    #[serde(default)]
    pub ultrafast_policies: Option<BTreeMap<String, UltrafastPolicy>>,
}

fn key(project: &ProjectId) -> String {
    format!("project_profile_scope_v1:{}", project.as_str())
}

fn ultrafast_key(project: &ProjectId) -> String {
    format!("project_profile_ultrafast_v1:{}", project.as_str())
}

pub fn read(
    state: &AgentManagementSnapshot,
    project: &ProjectId,
) -> Result<Policy, AgentManagementError> {
    decode(state.extra.get(&key(project)), state.extra.get(&ultrafast_key(project)))
}

fn decode(scope: Option<&serde_json::Value>, ultrafast: Option<&serde_json::Value>) -> Result<Policy, AgentManagementError> {
    let mut policy: Policy = scope
        .map(|value| {
            serde_json::from_value(value.clone()).map_err(|_| AgentManagementError::InvalidStore)
        })
        .transpose()
        .map(|stored| stored.unwrap_or_default())?;
    policy.ultrafast_policies = ultrafast
        .map(|value| serde_json::from_value(value.clone()).map_err(|_| AgentManagementError::InvalidStore))
        .transpose()?.unwrap_or_default();
    Ok(policy)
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
    state.extra.remove(&ultrafast_key(project));
}

impl Policy {
    pub(crate) fn ultrafast_for_id(&self, id: Option<&str>, allow_director: bool) -> ResolvedUltrafastPolicy {
        if let Some(override_policy) = id
            .filter(|id| self.allows_id(id))
            .and_then(|id| self.ultrafast_policies.get(id))
        {
            return ResolvedUltrafastPolicy { policy: *override_policy, source: UltrafastPolicySource::Profile };
        }
        let default = if allow_director { UltrafastPolicy::DirectorOptional } else { UltrafastPolicy::Never };
        ResolvedUltrafastPolicy { policy: default, source: UltrafastPolicySource::Project }
    }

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
    let mut admission = None;
    store.edit_extra_pair(&key(project), &ultrafast_key(project), |row, ultrafast| {
        let old = decode(row.as_ref(), ultrafast.as_ref())?;
        let mut added: Vec<_> = request.allowed_profile_ids.iter()
            .filter(|id| !old.allowed_profile_ids.contains(id)).cloned().collect();
        if request.default_profile_id != old.default_profile_id {
            added.extend(request.default_profile_id.iter().cloned());
        }
        if let Some(policies) = &request.ultrafast_policies {
            added.extend(policies.iter().filter(|(id, policy)| old.ultrafast_policies.get(*id) != Some(*policy)).map(|(id, _)| id.clone()));
        }
        if old.restricted() && request.allowed_profile_ids.is_empty() {
            let accounts = crate::profiles::store::read_account_selection()
                .map_err(|_| AgentManagementError::PersistenceUnavailable)?;
            added.extend(accounts.ids.into_iter().filter(|id| !old.allows_id(id)));
        }
        admission = Some(crate::profiles::cleanup_admission::admit(added).map_err(|error|
            if error.is::<crate::profiles::cleanup_admission::Busy>() {
                AgentManagementError::Conflict("profile_cleanup_in_progress")
            } else { AgentManagementError::PersistenceUnavailable })?);
        update(row, ultrafast, request, |id| {
            identity::current_name_for_id(id).is_some()
        })
        .map(drop)
    })
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CleanupReference {
    pub project_id: ProjectId,
    pub revision: u64,
    pub removes_default: bool,
    pub removes_explicit_access: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub removes_ultrafast_policy: bool,
    pub unrestricted_after_removal: bool,
    pub access_after_removal: &'static str,
}

pub(crate) fn cleanup_references(id: &str) -> Result<Vec<CleanupReference>, AgentManagementError> {
    let store = AgentManagementStore::open_default().map_err(|_| AgentManagementError::PersistenceUnavailable)?;
    let state = store.snapshot_shared()?;
    let mut references = Vec::new();
    for key in state.extra.keys() {
        let Some(project) = key.strip_prefix("project_profile_scope_v1:") else { continue; };
        let project_id = ProjectId::new(project).map_err(|_| AgentManagementError::InvalidStore)?;
        let policy = read(&state, &project_id)?;
        let removes_default = policy.default_profile_id.as_deref() == Some(id);
        let removes_explicit_access = policy.allowed_profile_ids.iter().any(|allowed| allowed == id);
        let removes_ultrafast_policy = policy.ultrafast_policies.contains_key(id);
        if removes_default || removes_explicit_access || removes_ultrafast_policy {
            let unrestricted_after_removal = removes_explicit_access && policy.allowed_profile_ids.len() == 1;
            references.push(CleanupReference { project_id, revision: policy.revision, removes_default, removes_explicit_access, removes_ultrafast_policy,
                unrestricted_after_removal,
                access_after_removal: if unrestricted_after_removal || !policy.restricted() { "unrestricted" } else { "allowlist" } });
        }
    }
    references.sort_by(|a, b| a.project_id.as_str().cmp(b.project_id.as_str()));
    Ok(references)
}

pub(crate) fn revoke_for_cleanup(id: &str, reference: &CleanupReference) -> Result<(), AgentManagementError> {
    let store = AgentManagementStore::open_default().map_err(|_| AgentManagementError::PersistenceUnavailable)?;
    store.edit_extra_pair(&key(&reference.project_id), &ultrafast_key(&reference.project_id), |row, ultrafast| {
        let mut current = decode(row.as_ref(), ultrafast.as_ref())?;
        if current.revision != reference.revision {
            return Err(AgentManagementError::Conflict(CONFLICT));
        }
        current.allowed_profile_ids.retain(|allowed| allowed != id);
        current.ultrafast_policies.remove(id);
        if current.default_profile_id.as_deref() == Some(id) {
            current.default_profile_id = None;
        }
        current.revision = current.revision.checked_add(1).ok_or(AgentManagementError::InvalidStore)?;
        write(row, ultrafast, &current)
    })
}

fn write(row: &mut Option<serde_json::Value>, ultrafast: &mut Option<serde_json::Value>, policy: &Policy) -> Result<(), AgentManagementError> {
    *row = Some(serde_json::to_value(policy).map_err(|_| AgentManagementError::InvalidStore)?);
    *ultrafast = (!policy.ultrafast_policies.is_empty()).then(|| serde_json::to_value(&policy.ultrafast_policies))
        .transpose().map_err(|_| AgentManagementError::InvalidStore)?;
    Ok(())
}

fn update(
    row: &mut Option<serde_json::Value>,
    ultrafast: &mut Option<serde_json::Value>,
    mut request: Update,
    exists: impl Fn(&str) -> bool,
) -> Result<(Policy, bool), AgentManagementError> {
    let old = decode(row.as_ref(), ultrafast.as_ref())?;
    request.allowed_profile_ids.sort();
    request.allowed_profile_ids.dedup();
    let allows_override = |id: &str| request.allowed_profile_ids.is_empty()
        || request.allowed_profile_ids.iter().any(|allowed| allowed == id);
    let ultrafast_policies = match request.ultrafast_policies {
        Some(policies) => {
            if policies.keys().any(|id| id.is_empty() || id.trim() != id || !allows_override(id)
                || (!exists(id) && !old.ultrafast_policies.contains_key(id)))
            {
                return Err(AgentManagementError::InvalidRequest(ULTRAFAST_NOT_ALLOWED));
            }
            policies
        }
        None => old.ultrafast_policies.iter().filter(|(id, _)| allows_override(id))
            .map(|(id, policy)| (id.clone(), *policy)).collect(),
    };
    if old.allowed_profile_ids == request.allowed_profile_ids
        && old.default_profile_id == request.default_profile_id
        && old.ultrafast_policies == ultrafast_policies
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
        ultrafast_policies,
    };
    write(row, ultrafast, &policy)?;
    Ok((policy, true))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn cleanup_revokes_only_reviewed_project_access_and_blocks_new_grants() {
        use crate::profiles::lifecycle::{NewProfile, NewProfileKind, create_profile};

        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let make = |name: &str| create_profile(&NewProfile {
            name: name.into(), kind: NewProfileKind::Claude, preset: None, base_url: None, model: None, api_key: None,
        }).unwrap();
        let target = make("cleanup-project-target");
        let other = make("cleanup-project-other");
        let store = AgentManagementStore::open_default().unwrap();
        let project = ProjectId::new("cleanup-project").unwrap();
        save(&store, &project, Update { expected_revision: 0, allowed_profile_ids: vec![target.id.clone(), other.id.clone()],
            default_profile_id: Some(target.id.clone()), ultrafast_policies: Some([(target.id.clone(), UltrafastPolicy::Always)].into()) }).unwrap();

        let _cleanup = crate::profiles::cleanup_admission::begin(&target.id).unwrap();
        let new_project = ProjectId::new("cleanup-late-grant").unwrap();
        let late = save(&store, &new_project, Update { expected_revision: 0,
            allowed_profile_ids: vec![target.id.clone()], default_profile_id: None, ultrafast_policies: None }).unwrap_err();
        assert!(matches!(late, AgentManagementError::Conflict("profile_cleanup_in_progress")));

        let references = cleanup_references(&target.id).unwrap();
        assert_eq!(references.len(), 1);
        assert!(references[0].removes_default && references[0].removes_explicit_access);
        assert!(references[0].removes_ultrafast_policy);
        revoke_for_cleanup(&target.id, &references[0]).unwrap();
        assert!(matches!(revoke_for_cleanup(&target.id, &references[0]), Err(AgentManagementError::Conflict(CONFLICT))));
        let state = store.snapshot_shared().unwrap();
        let policy = read(&state, &project).unwrap();
        assert_eq!(policy.allowed_profile_ids, [other.id]);
        assert!(policy.default_profile_id.is_none());
        assert!(policy.ultrafast_policies.is_empty());
        let broaden = save(&store, &project, Update { expected_revision: policy.revision,
            allowed_profile_ids: Vec::new(), default_profile_id: None, ultrafast_policies: None }).unwrap_err();
        assert!(matches!(broaden, AgentManagementError::Conflict("profile_cleanup_in_progress")));
    }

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
        let mut ultrafast = None;
        let exists = |id: &str| profiles.accounts.iter().any(|account| account.id == id);
        let configured = || Update {
            expected_revision: 0,
            allowed_profile_ids: vec!["p1".into()],
            default_profile_id: Some("p1".into()),
            ultrafast_policies: None,
        };
        let (policy, changed) = update(&mut row, &mut ultrafast, configured(), exists).unwrap();
        assert!(changed);
        assert_eq!(
            update(&mut row, &mut ultrafast, configured(), exists).unwrap(),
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
            ultrafast_policies: None,
        };
        assert_eq!(
            update(&mut row, &mut ultrafast, stale, |id| profiles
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

    #[test]
    fn ultrafast_policy_preserves_legacy_saves_and_uses_current_account_id() {
        let mut scope = None;
        let mut ultrafast = None;
        let known = |id: &str| id == "a" || id == "b";
        let mut save = |revision, allowed: Vec<String>, policies| {
            update(&mut scope, &mut ultrafast, Update {
                expected_revision: revision, allowed_profile_ids: allowed,
                default_profile_id: None, ultrafast_policies: policies,
            }, known)
        };
        let allowed = vec!["a".into(), "b".into()];
        let (policy, _) = save(0, allowed.clone(), Some([("a".into(), UltrafastPolicy::Always)].into())).unwrap();
        assert_eq!(policy.ultrafast_for_id(Some("a"), false).policy, UltrafastPolicy::Always);
        assert_eq!(policy.ultrafast_for_id(Some("b"), true).policy, UltrafastPolicy::DirectorOptional);
        assert_eq!(policy.ultrafast_for_id(Some("b"), false).policy, UltrafastPolicy::Never);
        assert_eq!(save(1, allowed, None).unwrap(), (policy, false));
        let (policy, _) = save(1, vec!["b".into()], None).unwrap();
        assert!(policy.ultrafast_policies.is_empty());
        assert_eq!(save(2, vec!["b".into()], Some([("a".into(), UltrafastPolicy::Always)].into())).unwrap_err(),
            AgentManagementError::InvalidRequest(ULTRAFAST_NOT_ALLOWED));
        assert!(scope.unwrap().get("ultrafastPolicies").is_none());
    }
}

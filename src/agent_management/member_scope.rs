use serde::{Deserialize, Deserializer, Serialize};

use super::{
    current_project_id, project_entry, AgentActionId, AgentManagementError,
    AgentManagementSnapshot, ProjectId, ProjectLifecycle,
};
use crate::role_revision::CutexSessionId;

pub(crate) const ROUTING_GUIDANCE: &str = "Before delegating, compare the task with each candidate’s scope and recent context. If none fits, prefer creating a member with a scope over assigning an unrelated idle member. After assigning work clearly outside a member’s scope, update it with member_settings.";
pub(crate) const SET_SCOPE_HINT: &str = "No scope set. Scope is one line on what this member is for. Directors use it to route work and can set it with member_settings.";

pub(crate) const MAX_SCOPE_CHARS: usize = 80;
const SCOPE_KEY: &str = "project_member_scope_v1:";
const INITIAL_KEY: &str = "project_member_initial_scope_v1:";

pub(crate) fn deserialize_update<'de, D>(
    deserializer: D,
) -> Result<Option<Option<String>>, D::Error>
where
    D: Deserializer<'de>,
{
    Option::<String>::deserialize(deserializer).map(Some)
}

pub(crate) fn clean(value: Option<&str>) -> Result<Option<String>, AgentManagementError> {
    let Some(value) = value else { return Ok(None) };
    if value
        .chars()
        .any(|c| c.is_control() || matches!(c, '\u{2028}' | '\u{2029}'))
    {
        return Err(AgentManagementError::InvalidRequest("invalid_scope"));
    }
    let value = value.trim();
    if value.chars().take(MAX_SCOPE_CHARS + 1).count() > MAX_SCOPE_CHARS {
        return Err(AgentManagementError::InvalidRequest("invalid_scope"));
    }
    Ok((!value.is_empty()).then(|| value.to_owned()))
}

fn active_project(state: &AgentManagementSnapshot, project: &ProjectId) -> bool {
    project_entry(state, project)
        .is_some_and(|(_, record)| record.lifecycle == ProjectLifecycle::Active)
}

pub(crate) fn is_director(
    state: &AgentManagementSnapshot,
    project: &ProjectId,
    caller: &str,
) -> bool {
    active_project(state, project)
        && state
            .projects
            .get(project)
            .is_some_and(|seat| seat.authorized_director_session.as_str() == caller)
}

fn active_member(
    state: &AgentManagementSnapshot,
    project: &ProjectId,
    id: &CutexSessionId,
) -> bool {
    active_project(state, project)
        && state.agents.get(id).is_some_and(|agent| {
            agent.retired_at.is_none() && current_project_id(state, agent).as_ref() == Some(project)
        })
        && state.reversible_archive_projection.get(id) != Some(&true)
}

pub(crate) fn local_active_session(id: &CutexSessionId) -> bool {
    use crate::session::model::CutexSessionArchiveState;
    crate::session::store::shared_session_row(id.as_str())
        .ok()
        .flatten()
        .is_some_and(|row| {
            row.retired_at.is_none()
                && row.archive_state == CutexSessionArchiveState::Active
                && crate::runtime::lifecycle::cutex_session_host_is_local(
                    &row.host_id,
                    &crate::platform::host::current_host_name(),
                )
        })
}

// Membership revisions change on detach and reattach, including on older daemons.
fn stored_scope<'a>(
    state: &'a AgentManagementSnapshot,
    project: &ProjectId,
    id: &CutexSessionId,
) -> Option<&'a str> {
    let stored = state.extra.get(&format!("{SCOPE_KEY}{}", id.as_str()))?;
    let membership = state.current_project_memberships.get(id);
    if stored.get("project_id")?.as_str()? != project.as_str()
        || stored.get("membership_revision")?.as_u64() != membership.map(|row| row.revision)
        || stored.get("membership_updated_at")?.as_str()
            != membership.map(|row| row.updated_at.as_str())
    {
        return None;
    }
    stored.get("scope")?.as_str()
}

pub(crate) fn inherited(
    state: &AgentManagementSnapshot,
    project: &ProjectId,
    id: &CutexSessionId,
) -> Option<String> {
    // Close-before-create may retire the predecessor before successor adoption.
    let current = match state.current_project_memberships.get(id) {
        Some(row) => row.project_id.as_ref(),
        None => state.agents.get(id)?.project_id.as_ref(),
    };
    (current == Some(project)).then_some(())?;
    stored_scope(state, project, id).map(str::to_owned)
}

pub(crate) fn remember_initial(
    state: &mut AgentManagementSnapshot,
    action: &AgentActionId,
    scope: Option<&str>,
) {
    state
        .extra
        .insert(format!("{INITIAL_KEY}{action}"), serde_json::json!(scope));
}

pub(crate) fn initial(
    state: &AgentManagementSnapshot,
    action: &AgentActionId,
) -> Option<Option<String>> {
    let value = state.extra.get(&format!("{INITIAL_KEY}{action}"))?;
    Some(value.as_str().map(str::to_owned))
}

pub(crate) fn directory_scope<'a>(
    state: &'a AgentManagementSnapshot,
    project: &ProjectId,
    caller: &str,
    id: &CutexSessionId,
) -> Option<Option<&'a str>> {
    if id.as_str() == caller
        || !is_director(state, project, caller)
        || !active_member(state, project, id)
    {
        return None;
    }
    let caller = CutexSessionId::new(caller).ok()?;
    (local_active_session(&caller) && local_active_session(id))
        .then(|| stored_scope(state, project, id))
}

/// Directory peers in the same current project can see an assigned scope.
/// An empty scope is actionable only for the Director.
pub(crate) fn listing_scope<'a>(
    state: &'a AgentManagementSnapshot,
    project: &ProjectId,
    caller: &str,
    id: &CutexSessionId,
) -> Option<Option<&'a str>> {
    if is_director(state, project, caller) {
        return directory_scope(state, project, caller, id);
    }
    let caller = CutexSessionId::new(caller).ok()?;
    if &caller == id || !active_member(state, project, id) {
        return None;
    }
    if !operator_can_read(state, project, &caller, id)
        && (!active_member(state, project, &caller) || !local_active_session(&caller) || !local_active_session(id)) {
        return None;
    }
    stored_scope(state, project, id).map(Some)
}

/// A grant adds detail to a member row that the caller could already see.
/// `member_settings` only authorizes the current Director, so this grants no
/// scope-missing reminder or write authorization.
pub(crate) fn operator_can_read(
    state: &AgentManagementSnapshot,
    project: &ProjectId,
    caller: &CutexSessionId,
    member: &CutexSessionId,
) -> bool {
    caller != member
        && super::current_operator_grant(state, project, caller).is_some()
        && active_member(state, project, member)
        && local_active_session(caller)
        && local_active_session(member)
}

/// Add a hint to a tool reply after provider validation and persistence.
pub(crate) fn attach_creation_hint(response: &mut serde_json::Value) {
    if response["outcome"]["status"] != "complete" { return; }
    let Some(receipt) = response.pointer_mut("/outcome/receipt") else { return };
    let Some(project) = receipt["project_id"].as_str().and_then(|id| ProjectId::new(id).ok()) else { return };
    let result = &mut receipt["result"];
    let field = match result["kind"].as_str() {
        Some("created") => "agent",
        Some("replaced") => "successor",
        _ => return,
    };
    let Some(id) = result[field]["cutex_session_id"].as_str().and_then(|id| CutexSessionId::new(id).ok()) else { return };
    let Ok(state) = crate::asks::directory::Directory::director_snapshot_shared() else { return };
    if active_member(&state, &project, &id) && stored_scope(&state, &project, &id).is_none() {
        result["scopeHint"] = serde_json::json!(SET_SCOPE_HINT);
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Row {
    pub project_id: ProjectId,
    pub session_id: CutexSessionId,
    pub scope: Option<String>,
}

pub(crate) fn rows(state: &AgentManagementSnapshot) -> Vec<Row> {
    state
        .agents
        .values()
        .filter_map(|agent| {
            let project = current_project_id(state, agent)?;
            let id = &agent.cutex_session_id;
            let scope = stored_scope(state, &project, id)?;
            (active_member(state, &project, id) && local_active_session(id)).then(|| Row {
                project_id: project,
                session_id: id.clone(),
                scope: Some(scope.to_owned()),
            })
        })
        .collect()
}

/// Called under the roster mutation fence. Callers validate live locality
/// before entering the writable roster transaction.
pub(crate) fn set(
    state: &mut AgentManagementSnapshot,
    project: &ProjectId,
    id: &CutexSessionId,
    scope: Option<String>,
) -> Result<bool, AgentManagementError> {
    if !active_member(state, project, id) {
        return Err(AgentManagementError::Conflict("member_not_found"));
    }
    if stored_scope(state, project, id) == scope.as_deref() {
        return Ok(false);
    }
    let key = format!("{SCOPE_KEY}{}", id.as_str());
    if let Some(scope) = scope {
        let membership = state.current_project_memberships.get(id);
        state.extra.insert(
            key,
            serde_json::json!({
                "project_id": project,
                "membership_revision": membership.map(|row| row.revision),
                "membership_updated_at": membership.map(|row| &row.updated_at),
                "scope": scope,
            }),
        );
    } else {
        state.extra.remove(&key);
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn member_scope_requires_single_line_plain_text_and_counts_unicode() {
        assert_eq!(clean(None).unwrap(), None);
        assert_eq!(clean(Some("  ")).unwrap(), None);
        assert_eq!(
            clean(Some("  后端发行  ")).unwrap().as_deref(),
            Some("后端发行")
        );
        assert!(clean(Some(&"字".repeat(MAX_SCOPE_CHARS))).is_ok());
        assert!(clean(Some(&"字".repeat(MAX_SCOPE_CHARS + 1))).is_err());
        assert_eq!(clean(Some("👩‍💻")).unwrap().as_deref(), Some("👩‍💻"));
        for bad in [
            "one\ntwo",
            "a\tb",
            "two\u{2028}lines",
            "two\u{2029}paragraphs",
        ] {
            assert!(clean(Some(bad)).is_err(), "{bad:?}");
        }
    }
}

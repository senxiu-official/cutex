use crate::agent_management::{
    self as roster, profile_scope, AgentManagementError, AgentManagementStore, ProjectId,
    ProjectLifecycle,
};
use crate::http::server::{write_json_response, SimpleHttpRequest};
use serde_json::json;
use std::net::TcpStream;

pub(super) fn project(path: &str) -> Option<ProjectId> {
    let id = path
        .strip_prefix("/v2/projects/")?
        .strip_suffix("/profile-scope")?;
    ProjectId::new(super::profile_quota::percent_decode(id)?).ok()
}

fn outside_members(
    state: &roster::AgentManagementSnapshot,
    project: &ProjectId,
    policy: &profile_scope::Policy,
) -> anyhow::Result<Vec<String>> {
    if !policy.restricted() {
        return Ok(Vec::new());
    }
    let mut outside = Vec::new();
    for member in state.agents.values().filter(|member| {
        member.retired_at.is_none()
            && roster::current_project_id(state, member).as_ref() == Some(project)
    }) {
        let id = member.cutex_session_id.as_str();
        let record = crate::session::store::shared_session_row(id)?;
        let profile = record
            .as_ref()
            .map_or(member.spec.profile.as_deref(), |record| {
                record.profile.as_deref()
            });
        if !policy.allows_current(profile) {
            outside.push(id.to_owned());
        }
    }
    Ok(outside)
}

pub(super) fn handle(
    stream: &mut TcpStream,
    request: &SimpleHttpRequest,
    project: &ProjectId,
) -> anyhow::Result<()> {
    let error = |stream: &mut TcpStream, status, reason, code, message| {
        super::server::write_v2_error(stream, status, reason, code, message, false, json!({}))
    };
    if !matches!(request.method.as_str(), "GET" | "PUT") {
        return error(
            stream,
            405,
            "Method Not Allowed",
            "method_not_allowed",
            "Use GET or PUT",
        );
    }
    let store = AgentManagementStore::open_default()?;
    if request.method == "PUT" {
        let Ok(body) = serde_json::from_slice::<profile_scope::Update>(&request.body) else {
            return error(
                stream,
                400,
                "Bad Request",
                "invalid_request",
                "Send a revision, allowed Profile IDs and a default Profile ID or null",
            );
        };
        let _fence = store.lock_mutations()?;
        let updated = (|| {
            let state = store.snapshot_shared()?;
            let (_, record) = roster::project_entry(&state, project)
                .ok_or(AgentManagementError::ProjectNotAuthorized)?;
            if record.lifecycle != ProjectLifecycle::Active {
                return Err(AgentManagementError::Conflict("project_archived"));
            }
            profile_scope::save(&store, project, body)
        })();
        match updated {
            Ok(()) => {}
            Err(AgentManagementError::Conflict(code)) => {
                return error(
                    stream,
                    409,
                    "Conflict",
                    code,
                    "Read the current project Profile settings and try again",
                )
            }
            Err(AgentManagementError::InvalidRequest(code)) => {
                return error(
                    stream,
                    400,
                    "Bad Request",
                    code,
                    "Choose available Profile IDs on this host",
                )
            }
            Err(AgentManagementError::ProjectNotAuthorized) => {
                return error(
                    stream,
                    404,
                    "Not Found",
                    "project_not_found",
                    "Project not found",
                )
            }
            Err(other) => return Err(other.into()),
        }
    }
    let state = store.snapshot_shared()?;
    if roster::project_entry(&state, project).is_none() {
        return error(
            stream,
            404,
            "Not Found",
            "project_not_found",
            "Project not found",
        );
    }
    let policy = profile_scope::read(&state, project)?;
    let outside = outside_members(&state, project, &policy)?;
    write_json_response(
        stream,
        200,
        "OK",
        &json!({"revision":policy.revision,
        "allowedProfileIds":policy.allowed_profile_ids,"defaultProfileId":policy.default_profile_id,
        "ultrafastPolicies":policy.ultrafast_policies,
        "outOfScopeMemberSessionIds":outside}),
    )
}

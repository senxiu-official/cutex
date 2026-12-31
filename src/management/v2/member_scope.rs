use serde::Deserialize;
use serde_json::json;
use std::net::TcpStream;

use crate::agent_management::{
    member_scope, AgentManagementError, AgentManagementStore, ProjectId,
};
use crate::role_revision::CutexSessionId;

use super::server::{write_agent_management_control_error, write_v2_error};
use crate::http::server::write_json_response;

pub const PATH: &str = "/v2/agent-management/member-scopes";

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Update {
    project_id: ProjectId,
    session_id: CutexSessionId,
    #[serde(default, deserialize_with = "member_scope::deserialize_update")]
    scope: Option<Option<String>>,
}

pub(super) fn read(stream: &mut TcpStream) -> anyhow::Result<()> {
    let store = AgentManagementStore::open_default()?;
    let state = store.directory_snapshot_shared()?;
    write_json_response(
        stream,
        200,
        "OK",
        &json!({"members": member_scope::rows(&state)}),
    )
}

pub(super) fn update(stream: &mut TcpStream, body: &[u8]) -> anyhow::Result<()> {
    let Ok(request) = serde_json::from_slice::<Update>(body) else {
        return bad_scope(stream);
    };
    let Some(requested) = request.scope else {
        return bad_scope(stream);
    };
    let Ok(scope) = member_scope::clean(requested.as_deref()) else {
        return bad_scope(stream);
    };
    let store = AgentManagementStore::open_default()?;
    let _authority_fence = store.lock_mutations()?;
    let result = if !member_scope::local_active_session(&request.session_id) {
        Err(AgentManagementError::Conflict("member_not_found"))
    } else {
        store.with_operation_state(true, |mut state, facts| {
            let changed = member_scope::set(
                &mut state,
                &request.project_id,
                &request.session_id,
                scope.clone(),
            )?;
            if changed {
                use crate::agent_bus::operation_notices::{Actor, Change, Fact};
                let revision = state.store_revision + 1;
                facts.push(Fact::member(format!("member-scope:{}:{revision}", request.session_id.as_str()),
                    chrono::Utc::now().timestamp(), Some(revision), Actor::Owner, Change::PermissionsChanged,
                    request.session_id.as_str().into(), Some(request.project_id.as_str().into())));
            }
            Ok((state, (), changed))
        })
    };
    match result {
        Ok(()) => write_json_response(
            stream,
            200,
            "OK",
            &json!(member_scope::Row {
                project_id: request.project_id,
                session_id: request.session_id,
                scope,
            }),
        ),
        Err(AgentManagementError::Conflict("member_not_found")) => write_v2_error(
            stream, 409, "Conflict", "member_not_found", "No active local member matches this project and session",
            false, json!({}),
        ),
        Err(error) => write_agent_management_control_error(stream, error),
    }
}

fn bad_scope(stream: &mut TcpStream) -> anyhow::Result<()> {
    write_v2_error(
        stream,
        400,
        "Bad Request",
        "invalid_scope",
        "Expected projectId, sessionId and scope (null or up to 80 characters of single-line text)",
        false,
        json!({}),
    )
}

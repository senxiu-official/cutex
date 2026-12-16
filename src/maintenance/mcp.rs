use chrono::Utc;
use serde::Deserialize;
use serde_json::{json, Value};
use uuid::Uuid;

use super::{Actor, ActorKind, Command, Error, Permission, Store};

pub(crate) const PATH: &str = "/api/mcp/v1/host-maintenance";
const STATUS: &str = "host_maintenance_status";
const START: &str = "host_maintenance_start";
const COMMAND: &str = "host_maintenance_command";
pub(crate) const NAMES: &[&str] = &[STATUS, START, COMMAND];

pub(crate) fn is_delegation_delivery(path: &str, raw: &[u8]) -> bool {
    path == crate::asks::tools::PATH
        && serde_json::from_slice::<Value>(raw).is_ok_and(|body| {
            body["tool"] == crate::asks::tools::DELEGATION_DELIVER
        })
}

pub(crate) fn is_completion_write(path: &str, raw: &[u8]) -> bool {
    let tools = match path {
        crate::asks::tools::PATH => &[
            crate::owner_notify::tool::OWNER_NOTIFY,
            crate::artifacts::tools::ARTIFACT_PUBLISH,
        ][..],
        crate::personal_assistants::tools::PATH => &["pa_memory_write"],
        _ => return false,
    };
    serde_json::from_slice::<Value>(raw)
        .ok()
        .and_then(|body| body["tool"].as_str().map(|tool| tools.contains(&tool)))
        .unwrap_or(false)
}

pub(crate) fn needs_dispatch_permit(path: &str, raw: &[u8]) -> bool {
    use crate::agent_bus::{agent_auth, native_subagent};
    if path == "/api/messages/send" {
        return true;
    }
    if !agent_auth::MCP_ROUTE_PATHS.contains(&path) && path != crate::pan::api::BUS_PATH {
        return false;
    }
    if matches!(
        path,
        PATH | native_subagent::PATH
            | agent_auth::BROWSER_FENCE_PATH
            | crate::asks::short_ids::PATH
            | crate::agent_bus::web_search::PATH
    ) {
        return false;
    }
    let request: Value = serde_json::from_slice(raw).unwrap_or_default();
    let tool = request["tool"].as_str().unwrap_or_default();
    !(native_subagent::allowed(tool)
        || matches!(
            tool,
            "alarm_list"
                | "schedule_list"
                | "delegation_wait"
                | "action_status"
                | "agent_logs"
                | "workflow_list"
                | "workflow_read"
                | "agent_note_read"
        ))
}

pub(crate) fn definitions() -> Vec<Value> {
    vec![
        json!({
            "name": STATUS,
            "description": "Read maintenance status and verified release plans for this host.",
            "inputSchema": {"type": "object", "additionalProperties": false},
            "annotations": {"readOnlyHint": true}
        }),
        json!({
            "name": START,
            "description": "Start a verified maintenance plan. Keep the same requestId when retrying the same request.",
            "inputSchema": {
                "type": "object", "additionalProperties": false,
                "required": ["requestId", "planId", "expectedBackend", "mode"],
                "properties": {
                    "requestId": {"type": "string"},
                    "planId": {"type": "string"},
                    "expectedBackend": {"type": "string"},
                    "mode": {"enum": ["backendOnly", "runtimeUpgrade"]},
                    "deadline": {"type": "string", "format": "date-time"}
                }
            }
        }),
        json!({
            "name": COMMAND,
            "description": "Request cancellation or interrupt one exact active turn, with the corresponding owner grant.",
            "inputSchema": {
                "type": "object", "additionalProperties": false,
                "required": ["operationId", "requestId", "expectedRevision", "action"],
                "properties": {
                    "operationId": {"type": "string", "format": "uuid"},
                    "requestId": {"type": "string"},
                    "expectedRevision": {"type": "integer", "minimum": 0},
                    "action": {"enum": ["interruptAgent", "cancel"]},
                    "target": {
                        "type": "object", "additionalProperties": false,
                        "required": ["sessionId", "generation", "turnId"],
                        "properties": {
                            "sessionId": {"type": "string"},
                            "generation": {"type": "integer", "minimum": 1},
                            "turnId": {"type": "string"}
                        }
                    }
                }
            }
        }),
    ]
}

fn actor(session_id: &str, name: &str) -> Actor {
    Actor {
        kind: ActorKind::Session,
        id: session_id.into(),
        display_name: name.into(),
    }
}

pub(crate) fn catalog_grant(session_id: &str) -> anyhow::Result<(u64, bool)> {
    let Some(store) = Store::configured()? else { return Ok((0, false)) };
    let state = store.read()?;
    Ok((state.grants.get(session_id).map_or(0, |grant| grant.revision),
        state.allowed(&actor(session_id, session_id), Permission::Start)))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Call {
    tool: String,
    arguments: Value,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct OperationId {
    operation_id: Uuid,
}

fn run(session_id: &str, name: &str, body: &[u8]) -> anyhow::Result<Value> {
    let store = Store::configured()?.ok_or_else(super::unavailable)?;
    let actor = actor(session_id, name);
    let input: Call = serde_json::from_slice(body)?;
    let now = Utc::now();
    match input.tool.as_str() {
        STATUS
            if input
                .arguments
                .as_object()
                .is_some_and(|object| object.is_empty()) =>
        {
            let state = store.read()?;
            if !state.allowed(&actor, Permission::Start) {
                return Err(denied().into());
            }
            Ok(super::status(&state, &actor, store.supervisor_status(now)?))
        }
        START => {
            let input = serde_json::from_value(input.arguments)?;
            let receipt = store.update(|state| {
                let plans = super::eligible_plans(store.supervisor_status(now)?);
                state.start(actor, input, &plans, now)
            })?;
            Ok(json!(receipt))
        }
        COMMAND => {
            let mut args = input.arguments;
            let id: OperationId = serde_json::from_value(args.clone())?;
            if let Some(object) = args.as_object_mut() {
                object.remove("operationId");
            }
            let input: Command = serde_json::from_value(args)?;
            let receipt =
                store.update(|state| state.command(actor, id.operation_id, input, now))?;
            Ok(json!(receipt))
        }
        _ => Err(Error::new(
            400,
            "invalid_request",
            "strict maintenance tool request required",
        )
        .into()),
    }
}

fn denied() -> Error {
    Error::new(
        403,
        "permission_denied",
        "maintenance permission is required",
    )
}

pub(crate) fn reply(session: Option<(&str, &str)>, body: &[u8]) -> Value {
    let result = session
        .ok_or_else(|| denied().into())
        .and_then(|(session, name)| run(session, name, body));
    match result {
        Ok(value) => json!({"ok": true, "result": value}),
        Err(error) => {
            let fallback = if error.is::<serde_json::Error>() {
                Error::new(
                    400,
                    "invalid_request",
                    "strict maintenance tool request required",
                )
            } else {
                super::unavailable()
            };
            let error = error.downcast_ref::<Error>().unwrap_or(&fallback);
            json!({"ok": false, "status": "no_write", "code": error.code, "detail": error.message})
        }
    }
}

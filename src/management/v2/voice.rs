//! Owner-only, ephemeral Codex voice control. Do not forward user RPC
//! envelopes or store SDP in the generic native operation/event repositories.
mod calls;
mod protocol;
#[cfg(test)]
mod tests;

use crate::http::server::{self as http, SimpleHttpRequest};
use crate::management::server::{ManagementNativeRequestHandler, ManagementRequestContext};
use crate::session::model::{CutexSessionArchiveState, CutexSessionRuntimeBackend};
use serde::Deserialize;
use serde_json::{json, Value};
use std::net::TcpStream;
use uuid::Uuid;

pub(crate) use calls::consume;
pub(crate) use calls::end_for_policy;

// v2 promises live-only captions and a fixed conversation-only prompt.
// The selected runtime still has to pass protocol::compatible at start.
pub(super) const FEATURE: (&str, &str) = ("codex-voice-webrtc-v2", "codexVoiceWebrtcV2");

// The maintenance supervisor may run in a separate process. Recheck durable
// state on the lease worker even when the owner is not polling or speaking.
fn ongoing_hold(id: &str) -> anyhow::Result<Option<&'static str>> {
    use crate::asks::pause_admission::{self, Gate};
    match crate::maintenance::reserve_recipient_dispatch(id) {
        Ok(permit) => drop(permit),
        Err(e) if e.is::<crate::maintenance::Hold>() => return Ok(Some("maintenance")),
        Err(e) => return Err(e),
    }
    let Some(row) = crate::session::store::shared_session_row(id)? else {
        return Ok(Some("offline"));
    };
    if row.archive_state != CutexSessionArchiveState::Active {
        return Ok(Some("archived"));
    }
    if row.workspace_migration_id.is_some() {
        return Ok(Some("migrating"));
    }
    let store = crate::asks::store::AskStore::open_default()?;
    match pause_admission::gate(&store, id)? {
        Gate::Open => Ok(None),
        Gate::Paused => Ok(Some("paused")),
        Gate::Deferred => Err(pause_admission::Deferred.into()),
    }
}

pub(super) fn session(path: &str) -> Option<String> {
    super::server::decode_session_id(path.strip_prefix("/v2/sessions/")?.strip_suffix("/voice")?)
}

#[derive(Deserialize)]
#[serde(
    tag = "action",
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
enum Request {
    Status {},
    ListVoices {
        runtime_generation: u64,
    },
    List {
        runtime_generation: u64,
        after_position: Option<u64>,
        limit: Option<u32>,
    },
    Start {
        runtime_generation: u64,
        voice_session_id: String,
        sdp: String,
    },
    Poll {
        runtime_generation: u64,
        voice_session_id: String,
        after: u64,
    },
    Stop {
        runtime_generation: u64,
        voice_session_id: String,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Error(u16, &'static str);
type Result<T> = std::result::Result<T, Error>;
const INVALID: Error = Error(400, "invalid_voice_request");
const BUSY: Error = Error(409, "voice_busy");
const UNAVAILABLE: Error = Error(409, "voice_unavailable");
const MISMATCH: Error = Error(409, "voice_session_mismatch");
const STALE: Error = Error(412, "stale_runtime_generation");
const FAILED: Error = Error(502, "voice_native_failed");

pub(super) fn handle(
    stream: &mut TcpStream,
    request: &SimpleHttpRequest,
    context: ManagementRequestContext,
    id: &str,
) -> anyhow::Result<()> {
    let response = parse(request).and_then(|op| execute(context, id, op));
    let headers = http::extra_response_headers();
    http::set_extra_response_headers(format!("{headers}Cache-Control: no-store\r\n"));
    let result = match response {
        Ok(value) => http::write_json_response(stream, 200, "OK", &value),
        Err(Error(status, code)) => {
            let reason = match status {
                400 => "Bad Request",
                404 => "Not Found",
                409 => "Conflict",
                412 => "Precondition Failed",
                _ => "Bad Gateway",
            };
            super::server::write_v2_error(
                stream,
                status,
                reason,
                code,
                "Voice request failed",
                false,
                json!({}),
            )
        }
    };
    http::set_extra_response_headers(headers);
    result
}

fn parse(request: &SimpleHttpRequest) -> Result<Request> {
    if request.method != "POST" || request.body.len() > 72 * 1024 || request.path.contains('?') {
        return Err(INVALID);
    }
    serde_json::from_slice(&request.body).map_err(|_| INVALID)
}

struct Runtime {
    generation: u64,
    thread: String,
    version: Option<String>,
    reason: Option<&'static str>,
}

fn runtime(context: ManagementRequestContext, id: &str, expected: Option<u64>) -> Result<Runtime> {
    let record = crate::session::store::shared_session_row(id)
        .map_err(|_| UNAVAILABLE)?
        .ok_or(Error(404, "session_not_found"))?;
    let generation = record.runtime_generation;
    if expected.is_some_and(|g| g != generation) {
        return Err(STALE);
    }
    let thread = record.codex_session_id.clone().unwrap_or_default();
    let mut version = None;
    let reason = if !matches!(
        record.runtime_backend,
        CutexSessionRuntimeBackend::Host
            | CutexSessionRuntimeBackend::HostForeground
            | CutexSessionRuntimeBackend::Docker
    ) || record.claude_session.is_some()
        || record.dsh_session.is_some()
    {
        Some("unsupported_runtime")
    } else if record.archive_state != CutexSessionArchiveState::Active {
        Some("archived")
    } else if record.workspace_migration_id.is_some() {
        Some("migrating")
    } else if thread.is_empty()
        || !(context.load_runtime_status)(id)
            .map_err(|_| UNAVAILABLE)?
            .is_some_and(|live| {
                live.connected
                    && live.cutex_session_id == id
                    && live.runtime_generation == generation
                    && live.thread_id == thread
            })
    {
        Some("offline")
    } else if let Some((supported, running_version)) = protocol::running_pin(&record) {
        version = running_version;
        (!supported).then_some("unsupported_pin")
    } else {
        Some("unsupported_pin")
    };
    if let (Some(_), Some(code)) = (expected, reason) {
        return Err(Error(409, code));
    }
    Ok(Runtime {
        generation,
        thread,
        version,
        reason,
    })
}

fn controller(s: String) -> Result<String> {
    let id = Uuid::parse_str(&s).map_err(|_| INVALID)?;
    if id.get_version_num() != 4
        || id.get_variant() != uuid::Variant::RFC4122
        || id.to_string() != s
    {
        return Err(INVALID);
    }
    Ok(s)
}

fn execute(context: ManagementRequestContext, id: &str, op: Request) -> Result<Value> {
    let forward = context.forward_native_request;
    match op {
        Request::Status {} => {
            let r = runtime(context, id, None)?;
            Ok(
                json!({"available":r.reason.is_none(),"reason":r.reason,"runtimeGeneration":r.generation,
                "runtimeVersion":r.version,"active":calls::active(id,r.generation)}),
            )
        }
        Request::ListVoices {
            runtime_generation: g,
        } => {
            runtime(context, id, Some(g))?;
            protocol::voices(&rpc(
                forward,
                id,
                g,
                "thread/realtime/listVoices",
                json!({}),
            )?)
        }
        Request::List {
            runtime_generation: g,
            after_position,
            limit,
        } => {
            let limit = limit.unwrap_or(32);
            if !(1..=64).contains(&limit) {
                return Err(INVALID);
            }
            let r = runtime(context, id, Some(g))?;
            protocol::transcripts(
                &rpc(
                    forward,
                    id,
                    g,
                    "thread/realtime/list",
                    json!({
                        "threadId":r.thread,"order":"position","afterPosition":after_position,"limit":limit
                    }),
                )?,
                limit,
            )
        }
        Request::Start {
            runtime_generation: g,
            voice_session_id,
            sdp,
        } => {
            let controller = controller(voice_session_id)?;
            if !protocol::valid_sdp(&sdp) {
                return Err(INVALID);
            }
            let _permit = crate::maintenance::reserve_recipient_dispatch(id).map_err(|e| {
                if e.is::<crate::maintenance::Hold>() {
                    Error(409, "maintenance")
                } else {
                    UNAVAILABLE
                }
            })?;
            let _admission =
                crate::profiles::cleanup_admission::admit_session(id).map_err(|e| {
                    if e.is::<crate::profiles::cleanup_admission::Busy>() {
                        Error(409, "account_cleanup")
                    } else {
                        UNAVAILABLE
                    }
                })?;
            let r = runtime(context, id, Some(g))?;
            calls::start(forward, id, g, controller, r.thread, sdp)
        }
        Request::Poll {
            runtime_generation: g,
            voice_session_id,
            after,
        } => {
            let controller = controller(voice_session_id)?;
            if let Some(terminal) = calls::policy_close(id, g, &controller, after) {
                return terminal;
            }
            let live = (context.load_runtime_status)(id).map_err(|_| UNAVAILABLE)?;
            if live.as_ref().is_some_and(|s| s.runtime_generation != g) {
                return Err(STALE);
            }
            calls::poll(
                id,
                g,
                &controller,
                after,
                live.as_ref().is_some_and(|s| s.connected),
            )
        }
        Request::Stop {
            runtime_generation: g,
            voice_session_id,
        } => calls::stop(id, g, &controller(voice_session_id)?),
    }
}

enum RpcFailure {
    Admission(Error),
    Rejected,
    Unknown,
    Stale,
}

impl From<RpcFailure> for Error {
    fn from(value: RpcFailure) -> Error {
        match value {
            RpcFailure::Admission(error) => error,
            RpcFailure::Stale => STALE,
            _ => FAILED,
        }
    }
}

fn rpc(
    forward: ManagementNativeRequestHandler,
    id: &str,
    g: u64,
    method: &'static str,
    params: Value,
) -> std::result::Result<Value, RpcFailure> {
    use crate::management::server::ManagementNativeForwardError as Native;
    let mut response = forward(
        id,
        json!({"id":Uuid::new_v4().to_string(),"method":method,
        "params":params,"_cutexVoiceGeneration":g}),
    )
    .map_err(|e| match e {
        Native::OutcomeUnknown(_) => RpcFailure::Unknown,
        Native::StaleRuntimeGeneration { .. } => RpcFailure::Stale,
        // Only project known local admission codes. No provider or transport text.
        Native::BeforeForward(reason) => RpcFailure::Admission(match reason.as_str() {
            "agent_paused" => Error(409, "paused"),
            "workspace_migration_in_progress" => Error(409, "migrating"),
            "profile_switch_busy" => Error(409, "account_switch"),
            "admission_deferred" => Error(409, "admission_deferred"),
            "archive_unavailable" => Error(409, "archive_unavailable"),
            "offline" => Error(409, "offline"),
            "voice_unavailable" => UNAVAILABLE,
            _ => FAILED,
        }),
        _ => RpcFailure::Rejected,
    })?;
    if response.get("error").is_some_and(|v| !v.is_null()) {
        return Err(RpcFailure::Rejected);
    }
    if !response["result"].is_object() {
        return Err(RpcFailure::Unknown);
    }
    Ok(response["result"].take())
}

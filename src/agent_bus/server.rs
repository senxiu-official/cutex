//! Blocking HTTP route handling for the local cutex agent bus.

use std::collections::BTreeSet;
use std::net::TcpStream;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Condvar;
use std::sync::Mutex;
use std::sync::OnceLock;
use std::time::Duration;
use std::time::Instant;

use anyhow::anyhow;
use anyhow::Context;
use chrono::Utc;
use serde_json::Value;
use crate::app_server::external_input::ImageCapability;

use crate::agent_bus::audit::append_agent_bus_audit_record;
use crate::agent_bus::groups::agent_from_register_request;
use crate::agent_bus::groups::update_agent_groups;
use crate::agent_bus::identity::normalize_agent_groups;
use crate::agent_bus::model::AgentBusAckRequest;
use crate::agent_bus::model::AgentBusAgent;
use crate::agent_bus::model::AgentBusGroupUpdateRequest;
use crate::agent_bus::model::AgentBusHeartbeatRequest;
use crate::agent_bus::model::AgentBusMessage;
use crate::agent_bus::model::AgentBusPollResponse;
use crate::agent_bus::model::AgentBusSendRequest;
use crate::agent_bus::model::AgentBusUnregisterRequest;
use crate::agent_bus::model::TASK_SERVICE_REMOVED_MESSAGE;
use crate::agent_bus::model::{
    JobServiceCompletionQuery, JobServiceCompletionReceipt, JOB_SERVICE_COMPLETION_MAX_BODY_BYTES,
};
use crate::agent_bus::queue::ack_agent_messages;
use crate::agent_bus::queue::poll_agent_messages;
use crate::agent_bus::routing::project_current_durable_session_ids;
use crate::agent_bus::routing::visible_agents_for_request;
use crate::agent_bus::routing::AgentTargetResolutionCode;
use crate::agent_bus::routing::AgentTargetResolutionError;
use crate::agent_bus::store::agent_is_local_to_bus;
use crate::agent_bus::store::persist_agent_bus_registry;
use crate::agent_bus::store::prune_stale_agents;
use crate::agent_bus::store::{save_registry, with_registry_writer};
use crate::agent_bus::model::AgentBusRegistry;
use crate::agent_bus::store::AgentBusState;
use crate::agent_management::{
    AgentActionId, AgentManagementInvocation, AgentManagementOutcome, AgentManagementRequest,
    AgentManagementResponse, AgentManagementSchema, AGENT_MANAGEMENT_MAX_BODY_BYTES,
};
use crate::http::query::query_bool;
use crate::http::query::query_value;
use crate::http::server::read_simple_http_request;
use crate::http::server::require_service_bridge_token;
use crate::http::server::write_http_response;
use crate::http::server::write_json_response;
use crate::platform::host::current_host_name;
use crate::platform::now_epoch_secs;
use crate::role_revision::RuntimeAgentId;
use crate::session::store::load_cutex_session_store_shared;
use crate::management::v2::control_timing::{Path as ControlPath, Stage as ControlStage, Trace as ControlTrace};

const RESET: &str = "\x1b[0m";
const YELLOW: &str = "\x1b[33m";
const MAX_POLL_WAIT: Duration = Duration::from_secs(5);

// Borrow only fixed-name metadata; never copy/retain arguments for tracing.
// Large requests are still measured, under the bounded `control_other` label.
fn control_request_path(body: &[u8], management: bool) -> ControlPath {
    #[derive(serde::Deserialize)]
    struct Metadata<'a> {
        #[serde(default, borrow)] tool: Option<&'a str>,
        #[serde(default, borrow)] operation: Option<&'a str>,
    }
    if body.len() > 1024 * 1024 { return ControlPath::ControlOther; }
    let Ok(metadata) = serde_json::from_slice::<Metadata<'_>>(body) else { return ControlPath::ControlOther; };
    if management {
        if metadata.operation == Some("create") { ControlPath::McpAgentCreate } else { ControlPath::ControlOther }
    } else {
        ControlPath::from_tool(metadata.tool.unwrap_or(""))
    }
}

fn write_control_response(stream: &mut TcpStream, trace: &mut ControlTrace, value: &Value) -> anyhow::Result<()> {
    trace.stage(ControlStage::ResponseWrite);
    trace.status(500);
    write_json_response(stream, 200, "OK", value)?;
    // Logical tool outcome, distinct from the Bus's HTTP-200 envelope.
    let refused = value["ok"] == false || value["http_status"].as_u64().is_some_and(|status| status >= 400)
        || matches!(value["outcome"]["status"].as_str(), Some("no_write" | "owner_action_required" | "response_uncertain" | "approval_required"));
    trace.status(if refused { 400 } else { 200 });
    Ok(())
}

// Delivery is nested under tool dispatch. Give its actual persistence/wake
// work a separate fixed path rather than counting a second logical tool call.
fn timed_fanout<T>(operation: impl FnOnce() -> anyhow::Result<T>) -> anyhow::Result<T> {
    let mut trace = ControlTrace::new(ControlPath::BusFanout);
    trace.stage(ControlStage::Fanout);
    let result = operation();
    trace.status(if result.is_ok() { 200 } else { 500 });
    result
}

struct AgentBusPollSignal {
    generation: Mutex<u64>,
    available: Condvar,
}

static AGENT_BUS_POLL_SIGNAL: OnceLock<AgentBusPollSignal> = OnceLock::new();

fn agent_bus_poll_signal() -> &'static AgentBusPollSignal {
    AGENT_BUS_POLL_SIGNAL.get_or_init(|| AgentBusPollSignal {
        generation: Mutex::new(0),
        available: Condvar::new(),
    })
}

pub fn notify_agent_bus_message_available() {
    let signal = agent_bus_poll_signal();
    if let Ok(mut generation) = signal.generation.lock() {
        *generation = generation.wrapping_add(1);
        signal.available.notify_all();
    }
}

#[derive(Clone, Copy)]
pub struct AgentBusRequestHandlers {
    pub pa_read_image_capability: fn(&str, &str, u64) -> ImageCapability,
    pub personal_assistant_project_activity: crate::personal_assistants::project_activity::Loader,
    pub personal_assistant_runtime_status: fn(&str) -> anyhow::Result<Option<crate::personal_assistants::runtime_policy::RuntimeObservation>>,
    pub pa_management_context: fn() -> crate::management::server::ManagementRequestContext,
    pub personal_assistant_director_runtime: fn(
        &Arc<Mutex<AgentBusState>>,
        crate::personal_assistants::director_runtime::Authorization,
    ) -> anyhow::Result<Value>,
    pub plan_pa_project_director: crate::personal_assistants::project_admin::ProjectDirectorPlanner,
    pub personal_assistant_standalone_archive: crate::personal_assistants::standalone::ArchiveExecutor,
    pub personal_assistant_project_helper: fn(
        &Arc<Mutex<AgentBusState>>,
        &crate::personal_assistants::project_admin::VerifiedCaller,
        &crate::personal_assistants::project_admin::Request,
    ) -> anyhow::Result<Value>,
    pub managed_archive: fn(&AgentManagementInvocation, &crate::agent_management::ManagedAgentArchiveRequest)
        -> Result<crate::agent_management::AgentArchiveReceipt, crate::agent_management::AgentManagementError>,
    pub reconcile_registration_agent: fn(
        &mut AgentBusAgent,
        &mut RegistrationCommit<'_>,
        Option<&super::ready_reconnect::ReadyReconnect>,
    ) -> anyhow::Result<RegistrationDisposition>,
    pub reconcile_agent: fn(&AgentBusAgent) -> anyhow::Result<()>,
    pub redrive_ordinary_messages: fn(&Arc<Mutex<AgentBusState>>) -> anyhow::Result<usize>,
    pub send_payload_response:
        fn(&Arc<Mutex<AgentBusState>>, AgentBusSendRequest) -> anyhow::Result<Value>,
    pub agent_management: fn(
        &Arc<Mutex<AgentBusState>>,
        AgentManagementInvocation,
        AgentManagementRequest,
    ) -> anyhow::Result<Value>,
    pub member_settings: fn(
        AgentManagementInvocation,
        crate::management::v2::member_settings::Args,
    ) -> anyhow::Result<Value>,
    pub automatic_managed_online: fn(
        &Arc<Mutex<AgentBusState>>,
        crate::agent_management::AutomaticManagedOnline,
    ) -> anyhow::Result<Value>,
    pub job_service_completion: fn(
        &Arc<Mutex<AgentBusState>>,
        &crate::agent_bus::identity::JobServiceSystemPrincipal,
        crate::agent_bus::job_completion::IncomingCompletion,
    ) -> anyhow::Result<JobServiceCompletionReceipt>,
    pub job_service_completion_query: fn(
        &crate::agent_bus::identity::JobServiceSystemPrincipal,
        JobServiceCompletionQuery,
    ) -> anyhow::Result<JobServiceCompletionReceipt>,
    /// Agent Management start messages just ACKed (delivered, or finished
    /// undelivered): tells the requester when one ended undelivered.
    pub management_start_acked: fn(&Arc<Mutex<AgentBusState>>, &[String]),
}

/// Roster publication continuation. Registration reconciliation invokes it
/// while any borrowed session reservation is still alive.
pub type RegistrationCommit<'a> = dyn FnMut(&AgentBusAgent) -> anyhow::Result<()> + 'a;

/// Whether reconciliation published this occurrence or declined it without
/// changing either the durable session store or the Agent Bus roster.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RegistrationDisposition {
    Committed,
    Deferred,
}

fn authenticated_pan_caller(
    request: &crate::agent_bus::agent_auth::BusRequest,
    state: &Arc<Mutex<AgentBusState>>,
) -> Option<crate::pan::Caller> {
    let principal = request.agent()?;
    let sender = agent_management_sender(request, state).ok()?;
    // The authenticated principal already binds the durable session ID. Read
    // that row directly and check its current runtime/protocol occurrence;
    // resolving a thread against every session adds no authority here.
    let record = crate::session::store::shared_session_row(&principal.cutex_session_id).ok()??;
    let roster = AgentBusState::roster(state, Some(&principal.runtime_agent_id)).ok()?.agents.get(&principal.runtime_agent_id)?.clone();
    (record.cutex_session_id == principal.cutex_session_id
        && record.archive_state == crate::session::model::CutexSessionArchiveState::Active
        && record.current_runtime_agent_id.as_deref() == Some(sender.runtime_agent_id.as_str())
        && (record.app_server_thread_id() == Some(sender.roster_session_id.as_str())
            || (record.claude_session.is_none() && record.cutex_session_id == sender.roster_session_id))
        && record.runtime_generation > 0
        && !crate::agent_management::agent_execution_blocked(&record)
        && persistent_agent_occurrence(&record, &roster))
        .then(|| crate::pan::Caller::agent(&principal.cutex_session_id))
}

pub fn handle_agent_bus_request(
    stream: &mut TcpStream,
    state: &Arc<Mutex<AgentBusState>>,
    token: Option<&str>,
    job_service_token: Option<&str>,
    handlers: AgentBusRequestHandlers,
    service_identity: Option<super::service_identity::ServiceIdentity>,
) -> anyhow::Result<()> {
    let request = read_simple_http_request(stream)?;
    if let Some((path, query)) = request.path.split_once('?') {
        if request.method == "GET" && matches!(path, super::service_identity::PROOF_PATH | super::service_identity::DAEMON_PROOF_PATH) {
            if let (Some(identity), Some(token)) = (service_identity, token.filter(|value| !value.is_empty())) {
                let local = stream.local_addr()?;
                if local.ip().is_loopback() && stream.peer_addr()?.ip().is_loopback() {
                    if let Some(proof) = identity.answer(token, query, local.port(), path) {
                        return write_http_response(stream, 200, "OK", "text/plain", proof.as_bytes());
                    }
                }
            }
            return write_http_response(stream, 400, "Bad Request", "text/plain", b"Agent Bus identity proof unavailable");
        }
    }
    // Removed routes answer before authentication and before any state access.
    if let Some(message) = removed_route(&request.path) {
        return write_json_response(
            stream,
            410,
            "Gone",
            &serde_json::json!({
                "ok": false,
                "code": "tool_removed",
                "message": message,
                "retryable": false,
            }),
        );
    }
    let request = match crate::agent_bus::agent_auth::BusRequest::authenticate(request, token) {
        Ok(request) => request,
        Err(rejection) => {
            return write_http_response(
                stream,
                401,
                "Unauthorized",
                "text/plain",
                rejection.message().as_bytes(),
            )
        }
    };
    // A per-agent credential reaches only the MCP adapter's fenced routes.
    if !request.agent_route_permitted() {
        return write_http_response(
            stream,
            403,
            "Forbidden",
            "text/plain",
            b"agent credentials are limited to the cutex MCP routes",
        );
    }
    // Route checks compare against the verified agent credential for agent
    // callers and the root token otherwise.
    let token = request.route_token(token);
    let path_only = request
        .path
        .split('?')
        .next()
        .unwrap_or(request.path.as_str());
    if request.headers.contains_key(crate::agent_bus::native_subagent::CHILD_HEADER)
        && path_only!=crate::agent_bus::native_subagent::PATH {
        return write_json_response(stream,403,"Forbidden",&crate::agent_bus::native_subagent::refusal());
    }
    // The dedicated session keeps its restricted surface even after disable or
    // role changes. A copied generic tool name cannot dispatch project work.
    if let Some(principal) = request.agent() {
        if path_only != crate::agent_bus::agent_auth::TOOLSET_PATH
            && path_only != crate::personal_assistants::tools::PATH
        {
            let record = crate::session::store::shared_session_row(&principal.cutex_session_id)?;
            if crate::personal_assistants::host::assistant_session(&principal.cutex_session_id, record.as_deref())
                && !record.as_deref().is_some_and(crate::personal_assistants::runtime_policy::tools_enabled) {
                return write_json_response(stream, 403, "Forbidden",
                    &serde_json::json!({"error":{"code":"assistant_route_denied"}}));
            }
        }
    }
    let completion_write = crate::maintenance::mcp::is_completion_write(path_only, &request.body);
    let _maintenance_dispatch = if request.method == "POST"
        && (request.agent().is_some() || request.headers.contains_key(crate::agent_bus::mcp::THREAD_HEADER))
        && !crate::maintenance::mcp::is_delegation_delivery(path_only, &request.body)
        && (completion_write || crate::maintenance::mcp::needs_dispatch_permit(path_only, &request.body))
    {
        let permit = if completion_write {
            crate::maintenance::reserve_completion_write()
        } else {
            crate::maintenance::reserve_dispatch()
        };
        match permit {
            Ok(permit) => Some(permit),
            Err(error) => {
                let hold = error.downcast_ref::<crate::maintenance::Hold>();
                let (code, operation) = hold.map_or(("maintenance_supervisor_unavailable", None),
                    |hold| ("maintenance_in_progress", hold.operation_id));
                return write_json_response(stream, 200, "OK", &serde_json::json!({
                    "ok": false, "status": "no_write", "code": code,
                    "operationId": operation, "retryable": true,
                }));
            }
        }
    } else {
        None
    };
    if request.method == "POST" && path_only == crate::personal_assistants::tools::PATH {
        let caller = request.agent().map(|p| p.cutex_session_id.as_str());
        let verified = validate_mcp_caller_fence(&request, state).ok().flatten();
        let Some(caller) = caller.filter(|id| verified.as_ref().is_some_and(|v| v.caller_cutex_session.as_str() == *id)) else {
            return write_json_response(stream, 403, "Forbidden",
                &serde_json::json!({"error":{"code":"current_agent_required"}}));
        };
        let invocation = verified.as_ref().expect("verified caller above");
        let generation = request.headers.get(crate::agent_bus::mcp::GENERATION_HEADER)
            .and_then(|s|s.parse::<u64>().ok()).unwrap_or(0);
        let thread = request.headers.get(crate::agent_bus::mcp::THREAD_HEADER).map(String::as_str).unwrap_or("");
        return match crate::personal_assistants::tools::call_body_current(invocation, generation, thread, &request.body, handlers.personal_assistant_runtime_status, handlers.personal_assistant_project_activity,
            handlers.pa_management_context,
            handlers.plan_pa_project_director,
            handlers.personal_assistant_standalone_archive,
            |authority| (handlers.personal_assistant_director_runtime)(state, authority),
            |caller, payload| {
            if matches!(payload.operation, crate::personal_assistants::project_admin::Operation::CreateHelper { .. }) {
                let core = crate::agent_management::project_helper_create_request(caller,payload)?;
                let waiter = approval_waiter(&request,stream,invocation);
                let mut approval_note = None;
                if let Some(response) = agent_launch_policy_refusal(invocation,&core,waiter.as_ref(),&mut approval_note) {
                    let mut value=serde_json::to_value(response)?;
                    if let Some(note)=approval_note { value["approval"]=note; }
                    return Ok(value);
                }
            }
            (handlers.personal_assistant_project_helper)(state,caller,payload)
        }) {
            Ok(mut value) => {
                let mut blocks=Vec::new();
                if value["ownerImages"].as_array().is_some_and(|items|!items.is_empty()) {
                    let call:Value=serde_json::from_slice(&request.body)?;
                    if matches!(call["tool"].as_str(), Some("director_request_image_read" | "pa_communication_read")) {
                        let session=invocation.caller_cutex_session.as_str();
                        let capability = (handlers.pa_read_image_capability)(session, thread, generation);
                        if let Some(code) = capability.reason_code() {
                            value["imageReasonCode"] = serde_json::json!(code);
                            value["imageStatus"] = serde_json::json!(match capability {
                                ImageCapability::ModelUnsupported => "This model cannot view images.",
                                ImageCapability::RuntimeUnsupported => "This runtime cannot transmit images.",
                                ImageCapability::Unknown => "Image support is currently unknown.",
                                ImageCapability::Supported => unreachable!(),
                            });
                        } else if call["tool"] == "director_request_image_read" {
                            let mut read=crate::personal_assistants::crosshost_requests::director_images::read_for_director(
                                &crate::personal_assistants::Store::open_default()?,session,
                                call["arguments"]["requestId"].as_str().unwrap_or_default(),
                                call["arguments"]["imageIndex"].as_u64().unwrap_or(u64::MAX) as usize,true)?;
                            blocks=read["paImageBlocks"].as_array_mut().map(std::mem::take).unwrap_or_default();
                        } else {
                            blocks=crate::personal_assistants::communications::read_image_blocks(session,
                                call["arguments"]["communicationId"].as_str().unwrap_or_default())?;
                        }
                    }
                }
                let mut output=serde_json::json!({"ok":true,"result":value});
                if !blocks.is_empty(){output["paImageBlocks"]=serde_json::Value::Array(blocks);}
                write_json_response(stream,200,"OK",&output)
            },
            Err(error) => {
                let (status, body) = crate::personal_assistants::tools::error_response(&error);
                write_json_response(stream, status, "Personal Assistant request refused", &body)
            }
        };
    }
    if request.method == "POST" && path_only == crate::pan::api::BUS_PATH {
        let caller = authenticated_pan_caller(&request, state);
        let result = match caller {
            Some(caller) => crate::pan::Service::host().and_then(|s| crate::pan::api::cli(&s, caller, &request.body)),
            None => Err(crate::pan::Error::new("unauthorized", "Pan CLI requires a current authenticated agent", false)),
        };
        return match result { Ok(v) => write_json_response(stream, 200, "OK", &v), Err(e) => crate::pan::api::error_response(stream, &e) };
    }
    match (request.method.as_str(), path_only) {
        ("GET", "/") => write_http_response(stream, 200, "OK", "text/plain", b"ok"),
        ("GET", "/api/diagnostics/control") => {
            if !matches!(request.caller(), crate::agent_bus::agent_auth::BusCaller::Root) {
                return write_http_response(stream, 403, "Forbidden", "text/plain", b"root credential required");
            }
            let mut body = serde_json::json!({"scope":"agent_bus_process","timing":crate::management::v2::control_timing::snapshot(),
                "asksStoreLocks":crate::asks::store::diagnostics::snapshot()});
            // Bus-row ledger writes of this process (054 S25); switch off: absent.
            if let Some(ledger) = crate::management::v2::input_ledger_timing::diagnostics() {
                body["inputLedger"] = ledger;
            }
            write_json_response(stream, 200, "OK", &body)
        }
        ("GET", "/api/agents") => {
            require_service_bridge_token(&request, token, "Agent Bus")?;
            if let Some(invocation) = validate_mcp_caller_fence(&request, state)? {
                if request.path != "/api/agents?all_groups=false&all_hosts=false" {
                    anyhow::bail!("unsupported MCP list scope");
                }
                let sessions = load_cutex_session_store_shared()?;
                let boundary = crate::agent_bus::boundary::AgentBoundary::load()?;
                let state = AgentBusState::roster(state, Some(&invocation.caller_runtime_agent_id))?;
                let mut agents = mcp_visible_agents(&state, &invocation, &boundary, &sessions);
                agents.retain(|a| agent_is_local_to_bus(a, &current_host_name()));
                drop(state);
                let mut result = crate::agent_bus::mcp::list::project(
                    &invocation.caller_runtime_agent_id,
                    agents,
                    &sessions,
                );
                mark_external_grants(
                    &mut result,
                    &boundary,
                    invocation.caller_cutex_session.as_str(),
                );
                return write_json_response(stream, 200, "OK", &result);
            }
            if prune_stale_agents(state)? {
                persist_agent_bus_registry(state)?;
            }
            let requester = query_value(&request.path, "agent_id");
            let all_groups =
                query_bool(&request.path, "all_groups") || query_bool(&request.path, "allGroups");
            let mut agents = {
                let state = AgentBusState::roster(state, requester.as_deref())?;
                let mut agents =
                    visible_agents_for_request(&state, requester.as_deref(), all_groups);
                agents.sort_by(|a, b| a.name.cmp(&b.name).then_with(|| a.id.cmp(&b.id)));
                agents
            };
            if let Ok(sessions) = load_cutex_session_store_shared() {
                project_current_durable_session_ids(&mut agents, &sessions);
            }
            // Job Service adapter identity lookup under a per-agent
            // credential: the caller's own entry only, never the roster.
            if let Some(principal) = request.job_identity_lookup() {
                let own = crate::agent_bus::agent_auth::job_identity_view(agents, principal);
                return write_json_response(stream, 200, "OK", &serde_json::to_value(own)?);
            }
            write_json_response(stream, 200, "OK", &serde_json::to_value(agents)?)
        }
        // Role-filtered tool list for the MCP adapter (`tools/list`).
        ("POST", crate::agent_bus::agent_auth::TOOLSET_PATH) => {
            require_service_bridge_token(&request, token, "Agent Bus")?;
            let body = serde_json::from_slice::<serde_json::Value>(&request.body).ok();
            let revision_only = body.as_ref().is_some_and(|body| {
                body.as_object().is_some_and(|object| object.len() == 1)
                    && body["catalogRevisionOnly"] == true
            });
            if body.is_some_and(|body| {
                body.as_object().is_some_and(|object| object.len() == 1)
                    && body["maintenanceGrantRevisionOnly"] == true
            }) {
                let revision = request.agent().and_then(|principal| {
                    let store = crate::maintenance::Store::configured().ok().flatten()?;
                    let state = store.read().ok()?;
                    Some(state.grants.get(&principal.cutex_session_id).map_or(0, |grant| grant.revision))
                });
                let owner_variables = request.agent().is_some_and(|principal|
                    crate::owner_variables::enabled(&principal.cutex_session_id)
                        && crate::agent_bus::tool_policy::owner_variables_allowed(&principal.cutex_session_id));
                return write_json_response(stream, 200, "OK", &serde_json::json!({
                    "ok": request.agent().is_some(), "maintenanceGrantRevision": revision,
                    "ownerVariablesEnabled": owner_variables,
                }));
            }
            write_json_response(stream, 200, "OK", &mcp_toolset_response(&request, revision_only))
        }
        ("POST", crate::maintenance::mcp::PATH) => {
            let caller = request.agent().and_then(|principal| {
                let invocation = validate_mcp_caller_fence(&request, state).ok().flatten()?;
                (invocation.caller_cutex_session.as_str() == principal.cutex_session_id)
                    .then_some(principal.cutex_session_id.as_str())
            });
            write_json_response(stream, 200, "OK", &crate::maintenance::mcp::reply(
                caller.map(|id| (id, id)), &request.body,
            ))
        }
        // No relay state is touched in the Bus process. Management forwards
        // the original cxa1 bearer, never a privileged replacement credential.
        ("POST", crate::agent_bus::agent_auth::BROWSER_FENCE_PATH) => {
            let valid_body = serde_json::from_slice::<serde_json::Value>(&request.body)
                .is_ok_and(|v| v.as_object().is_some_and(|v| v.is_empty()));
            if request.agent().is_none() || !valid_body {
                return write_json_response(stream,403,"Forbidden",&serde_json::json!({"error":{"code":"permission_denied"}}));
            }
            match validate_mcp_caller_fence_for(&request,state,true) {
                Ok(Some(invocation)) => write_json_response(stream,200,"OK",&serde_json::json!({
                    "cutexSessionId":invocation.caller_cutex_session.as_str(),
                    "runtimeAgentId":invocation.caller_runtime_agent_id,
                    "threadId":request.headers.get(crate::agent_bus::mcp::THREAD_HEADER),
                    "runtimeGeneration":request.headers.get(crate::agent_bus::mcp::GENERATION_HEADER).and_then(|v|v.parse::<u64>().ok()),
                })),
                _ => write_json_response(stream,403,"Forbidden",&serde_json::json!({"error":{"code":"permission_denied"}})),
            }
        }
        // External inference has no legacy or root-token route. Read the
        // current occurrence again after the live Management observation.
        #[cfg(feature = "external-subagents")]
        ("POST", crate::external_subagents::tools::PATH) => {
            require_service_bridge_token(&request, token, "Agent Bus")?;
            let denied = serde_json::json!({"ok":false,"code":"parent_required"});
            let Some(invocation) = validate_mcp_caller_fence(&request,state).ok().flatten()
                .filter(|_| request.agent().is_some() && !request.headers.contains_key(crate::agent_bus::native_subagent::CHILD_HEADER))
            else { return write_json_response(stream,200,"OK",&denied); };
            let generation=request.headers[crate::agent_bus::mcp::GENERATION_HEADER].parse()?;
            let thread=&request.headers[crate::agent_bus::mcp::THREAD_HEADER];
            let response=crate::external_subagents::tools::handle(
                invocation.caller_cutex_session.as_str(),&invocation.caller_runtime_agent_id,
                generation,thread,&request.body,handlers.personal_assistant_runtime_status,
                ||validate_mcp_caller_fence(&request,state).ok().flatten().is_some());
            write_json_response(stream,200,"OK",&response)
        }
        // Asks (委托) MCP tools (asks design §6): the fence gives the caller.
        ("POST", crate::asks::tools::PATH | crate::asks::short_ids::PATH | crate::agent_bus::native_subagent::PATH) => {
            let mut timing = ControlTrace::new(if path_only == crate::asks::short_ids::PATH {
                ControlPath::McpResolveIds
            } else { control_request_path(&request.body, false) });
            timing.stage(ControlStage::Validation);
            timing.status(401);
            require_service_bridge_token(&request, token, "Agent Bus")?;
            timing.status(0);
            timing.stage(ControlStage::ContextRead);
            let result = match validate_mcp_caller_fence(&request, state) {
                Ok(Some(invocation)) => {
                    let caller = invocation.caller_cutex_session.as_str().to_string();
                    let runtime = invocation.caller_runtime_agent_id.clone();
                    let child_read=path_only==crate::agent_bus::native_subagent::PATH;
                    if child_read {
                        let child=request.headers.get(crate::agent_bus::native_subagent::CHILD_HEADER).context("child identity missing")?;
                        let generation=request.headers.get(crate::agent_bus::mcp::GENERATION_HEADER).context("generation missing")?.parse()?;
                        let principal=crate::agent_bus::native_subagent::ChildPrincipal {parent_session_id:caller.clone(),generation,child_id:child.clone()};
                        let body:Value=serde_json::from_slice(&request.body)?;
                        let tool=body["tool"].as_str().unwrap_or("");
                        if !crate::agent_bus::native_subagent::allowed(tool) {return write_control_response(stream,&mut timing,&crate::agent_bus::native_subagent::refusal());}
                        if crate::agent_bus::native_subagent::verify_in_management(&principal).is_err()
                            || validate_mcp_caller_fence(&request,state).ok().flatten().is_none() {
                            return write_control_response(stream,&mut timing,&serde_json::json!({"ok":false,"code":"native_child_unverified","detail":"native child ancestry or current generation could not be verified"}));
                        }
                        if tool=="service_list" {
                            let result=crate::services::agent_api::handle(&caller,&serde_json::to_vec(&serde_json::json!({"op":"list","args":body["arguments"]}))?,None);
                            return write_control_response(stream,&mut timing,&result);
                        }
                    }

                    if request.path == crate::asks::tools::PATH
                        && request.headers.get(crate::agent_bus::mcp::action_receipts::HEADER).is_some_and(|v| v == "async-v1") {
                        let body: Value = serde_json::from_slice(&request.body)?;
                        if body["tool"] == "agent_delegate" {
                            let action_id = body["arguments"]["action_id"].as_str()
                                .or_else(|| body["action_id"].as_str()).unwrap_or("").to_owned();
                            let query = crate::agent_bus::mcp::action_receipts::Query { action_id, tool:"agent_delegate".into() };
                            let digest = crate::approvals::request_digest(&body);
                            let state = Arc::clone(state);
                            let response = crate::agent_bus::mcp::action_receipts::start(&caller,query,digest,move || {
                                let invocation = validate_mcp_caller_fence(&request,&state)?
                                    .ok_or_else(|| anyhow!("MCP occurrence no longer valid"))?;
                                let facade = crate::asks::tools::facade_level(request.headers.get(crate::asks::tools::FACADE_HEADER).map(String::as_str));
                                let result = crate::agent_bus::mcp::action_receipts::dispatch::delegate(
                                    invocation.caller_cutex_session.as_str(),&request.body,facade)?;
                                Ok(attach_pa_director_start(&state, handlers, &request, &invocation, result))
                            });
                            return write_control_response(stream,&mut timing,&response);
                        }
                    }
                    timing.stage(ControlStage::StoreRead);
                    match crate::asks::store::AskStore::open_default() {
                        Ok(store) => {
                            let world = crate::asks::scheduler::HostWorld::load();
                            timing.stage(ControlStage::Dispatch);
                            let send = |tell: &crate::asks::tools::TellSend<'_>| -> anyhow::Result<serde_json::Value> {
                                let relayed_at = if let Some(source) = tell.owner_source {
                                    let generation = request.headers.get(super::mcp::GENERATION_HEADER)
                                        .and_then(|value| value.parse().ok()).unwrap_or(0);
                                    let thread = request.headers.get(super::mcp::THREAD_HEADER)
                                        .map(String::as_str).unwrap_or("");
                                    if let Err(refused) = verify_tell_owner_source(
                                        &invocation, generation, thread, source, handlers.personal_assistant_runtime_status,
                                    ) {
                                        return Ok(refused);
                                    }
                                    Some(chrono::Utc::now())
                                } else {
                                    None
                                };
                                let payload = crate::agent_bus::model::AgentBusSendRequest {
                                    to: tell.to.to_string(),
                                    all_groups: true,
                                    kind: crate::agent_bus::model::AgentBusEnvelopeKind::Message,
                                    from: None,
                                    from_agent_id: Some(runtime.clone()),
                                    from_session_id: Some(caller.clone()),
                                    to_session_id: None,
                                    content: tell.text.to_string(),
                                    // A note starts no turn; a wake starts the
                                    // recipient's next turn (Codex and Claude).
                                    delivery_mode: Some(if tell.wake {
                                        crate::agent_bus::delivery::AgentDeliveryMode::AfterTurn
                                    } else {
                                        crate::agent_bus::delivery::AgentDeliveryMode::Passive
                                    }),
                                    queue_only: None,
                                    trigger_turn: None,
                                    sender_kind: None,
                                    display_source: None,
                                    submit_mode: None,
                                    control_type: None,
                                    control_payload: None,
                                    external_action_id: None,
                                    external_message_id: Some(tell.external_id.to_string()),
                                    sender_facts: Some(tell.facts.clone()),
                                };
                                match timed_fanout(|| (handlers.send_payload_response)(state, payload)) {
                                    // 054 decision 2: still refused, nothing queued; the
                                    // caller gets the reason code and the record id.
                                    Err(error) => match tell_target_unavailable(&error, &caller, tell.external_id, tell.text, tell.wake) {
                                        Some(refused) => Ok(refused),
                                        None => Err(error),
                                    },
                                    sent => {
                                        if sent.as_ref().is_ok_and(|result| result["ok"] != false) {
                                            if let Some(at) = relayed_at {
                                                crate::asks::wake::note_owner_activity_at(tell.to, at);
                                            }
                                        }
                                        sent
                                    }
                                }
                            };
                            let wake_chain = |from: &str, to: &str, turn: &str| {
                                let owner_activity = store.latest_pair_owner_activity(from, to).ok()?;
                                crate::management::v2::agent_bus_state::agent_bus_message_repository()
                                    .and_then(|repository| repository.wake_into_turn(from, to, turn, owner_activity))
                                    .ok()
                                    .flatten()
                            };
                            let clock = chrono::Utc::now;
                            let sleep =
                                || std::thread::sleep(std::time::Duration::from_millis(250));
                            let ctx = crate::asks::tools::ToolContext {
                                store: &store,
                                world: &world,
                                caller: &caller,
                                now: chrono::Utc::now(),
                                send: &send,
                                wake_chain: &wake_chain,
                                clock: &clock,
                                sleep: &sleep,
                                wait: crate::agent_bus::tool_policy::delegation_wait_enabled(
                                    &caller,
                                ),
                                facade: crate::asks::tools::facade_level(
                                    request
                                        .headers
                                        .get(crate::asks::tools::FACADE_HEADER)
                                        .map(String::as_str),
                                ),
                            };
                            if child_read {
                                crate::asks::tools::handle_native_child_read(&ctx,&request.body)
                            } else if request.path == crate::asks::short_ids::PATH {
                                timing.stage(ControlStage::ContextRead);
                                let mut result = crate::asks::short_ids::handle(&ctx, &request.body);
                                if result["ok"] != true {
                                    if let Some((alias, replacement)) = crate::asks::tools::deprecated_alias(&request.body) {
                                        super::deprecated_tools::annotate(&mut result, &caller, alias, replacement);
                                    }
                                }
                                result
                            } else {
                                let mut result = crate::asks::tools::handle_with_relay_verifier(&ctx, &request.body, &|source| {
                                    let generation = request.headers.get(super::mcp::GENERATION_HEADER)
                                        .and_then(|v| v.parse().ok()).unwrap_or(0);
                                    let thread = request.headers.get(super::mcp::THREAD_HEADER)
                                        .map(String::as_str).unwrap_or("");
                                    verify_tell_owner_source(&invocation, generation, thread, source,
                                        handlers.personal_assistant_runtime_status).is_ok()
                                });
                                if let Some((alias, replacement)) = crate::asks::tools::deprecated_alias(&request.body) {
                                    super::deprecated_tools::annotate(&mut result, &caller, alias, replacement);
                                }
                                attach_pa_director_start(state, handlers, &request, &invocation, result)
                            }
                        }
                        Err(_) => {
                            serde_json::json!({"ok": false, "status": "no_write", "code": "persistence_unavailable",
                            "detail": "the delegation store is unavailable; nothing was done"})
                        }
                    }
                }
                _ => serde_json::json!({"ok": false, "status": "no_write", "code": "unauthorized",
                    "detail": "delegation tools require the current persistent agent runtime"}),
            };
            write_control_response(stream, &mut timing, &result)
        }
        // web_search (profile-search-tool): one search-only request to the
        // caller's own profile provider. Agents and the owner's quick chats.
        ("POST", crate::agent_bus::web_search::PATH) => {
            require_service_bridge_token(&request, token, "Agent Bus")?;
            let result = match validate_mcp_caller_fence_for(&request, state, true) {
                Ok(Some(invocation)) => {
                    let thread = request.headers.get(crate::agent_bus::mcp::THREAD_HEADER).cloned().unwrap_or_default();
                    let generation = request
                        .headers
                        .get(crate::agent_bus::mcp::GENERATION_HEADER)
                        .and_then(|value| value.parse::<u64>().ok())
                        .unwrap_or_default();
                    crate::agent_bus::web_search::handle(invocation.caller_cutex_session.as_str(), &thread, generation, &request.body)
                }
                _ => serde_json::json!({"ok": false, "status": "no_write", "code": "unauthorized",
                    "detail": "web_search requires the current persistent runtime"}),
            };
            write_json_response(stream, 200, "OK", &result)
        }
        // service_* MCP tools: the authenticated caller owns what it registers.
        ("POST", "/api/services/v1") => {
            require_service_bridge_token(&request, token, "Agent Bus")?;
            let result = match validate_mcp_caller_fence(&request, state) {
                Ok(Some(invocation)) => crate::services::agent_api::handle(
                    invocation.caller_cutex_session.as_str(),
                    &request.body,
                    approval_waiter(&request, stream, &invocation),
                ),
                _ => serde_json::json!({"ok": false, "code": "unauthorized",
                    "detail": "services tools require the current persistent agent runtime"}),
            };
            write_json_response(stream, 200, "OK", &result)
        }
        ("POST", super::claude_occurrence::PATH) => {
            if token.is_none_or(|token| token.trim().is_empty()) {
                return write_json_response(stream, 403, "Forbidden", &serde_json::json!({"error":"service_token_required"}));
            }
            require_service_bridge_token(&request, token, "Agent Bus")?;
            let payload: super::claude_occurrence::Request = serde_json::from_slice(&request.body)?;
            let outcome = super::claude_occurrence::update(state, &payload)?;
            if outcome == "registered" {
                if let Err(error) = timed_fanout(|| (handlers.redrive_ordinary_messages)(state)) {
                    eprintln!("warning: Claude ordinary-message redrive failed: {error:#}");
                }
            }
            write_json_response(stream, 200, "OK", &serde_json::json!({"outcome": outcome}))
        }
        ("POST", "/api/agents/register") => {
            require_service_bridge_token(&request, token, "Agent Bus")?;
            #[derive(serde::Deserialize)]
            #[serde(rename_all = "camelCase")]
            struct Registration {
                #[serde(flatten)]
                agent: crate::agent_bus::model::AgentBusRegisterRequest,
                ready_reconnect_ticket: Option<uuid::Uuid>,
            }
            let Registration { agent: payload, ready_reconnect_ticket } =
                serde_json::from_slice(&request.body)
                    .context("Failed to parse agent register JSON")?;
            // Claude owners require the full durable occurrence fence. Legacy
            // ID-only observers must not overwrite the shared owner's roster.
            anyhow::ensure!(!payload.id.starts_with("claude."), "Claude registration requires an exact occurrence");
            let now = now_epoch_secs();
            let agent = agent_from_register_request(payload, now);
            let refresh = AgentBusState::roster(state, Some(&agent.id))?
                .agents
                .get(&agent.id)
                .is_some_and(|known| known.pid == agent.pid);
            let disposition = register_agent_transaction(
                state,
                agent,
                |agent, commit| super::ready_reconnect::consume(ready_reconnect_ticket, |permit| {
                    (handlers.reconcile_registration_agent)(agent, commit, permit)
                }),
                save_registry,
            )?;
            if disposition == RegistrationDisposition::Deferred {
                return write_json_response(
                    stream,
                    409,
                    "Conflict",
                    &serde_json::json!({
                        "ok": false,
                        "error": {
                            "code": "registration_busy",
                            "message": "the durable session is settling another operation; retry registration"
                        }
                    }),
                );
            }
            if registration_redrive_due(refresh, now) {
                if let Err(error) = timed_fanout(|| (handlers.redrive_ordinary_messages)(state)) {
                    eprintln!("warning: durable ordinary-message redrive failed: {error:#}");
                }
            }
            write_json_response(stream, 200, "OK", &serde_json::json!({"ok": true}))
        }
        ("POST", "/api/agents/groups") => {
            require_service_bridge_token(&request, token, "Agent Bus")?;
            if prune_stale_agents(state)? {
                persist_agent_bus_registry(state)?;
            }
            let payload: AgentBusGroupUpdateRequest = serde_json::from_slice(&request.body)
                .context("Failed to parse agent group update JSON")?;
            let groups = normalize_agent_groups(payload.groups);
            let (agent_id, agent_name, groups, agent) =
                update_agent_groups(state, &payload.target, &groups, payload.mode)?;
            persist_agent_bus_registry(state)?;
            if let Err(err) = (handlers.reconcile_agent)(&agent) {
                eprintln!(
                    "{YELLOW}warning:{RESET} failed to reconcile cutex session registry: {err:#}"
                );
            }
            write_json_response(
                stream,
                200,
                "OK",
                &serde_json::json!({
                    "ok": true,
                    "agent_id": agent_id,
                    "agent_name": agent_name,
                    "groups": groups,
                }),
            )
        }
        ("POST", "/api/agents/heartbeat") => {
            require_service_bridge_token(&request, token, "Agent Bus")?;
            let payload: AgentBusHeartbeatRequest = serde_json::from_slice(&request.body)
                .context("Failed to parse agent heartbeat JSON")?;
            let now = now_epoch_secs();
            {
                let mut state = AgentBusState::roster(state, Some(&payload.id))?;
                if let Some(agent) = state.agents.get_mut(&payload.id) {
                    agent.last_seen_epoch_secs = now;
                }
            }
            write_json_response(stream, 200, "OK", &serde_json::json!({"ok": true}))
        }
        ("POST", "/api/agents/unregister") => {
            require_service_bridge_token(&request, token, "Agent Bus")?;
            #[cfg(feature = "stock-launch-test-hook")]
            crate::app_server::private_restart_phase("bus.unregister.lock.begin");
            let payload: AgentBusUnregisterRequest = serde_json::from_slice(&request.body)
                .context("Failed to parse agent unregister JSON")?;
            let removed = unregister_agent_transaction(state, &payload.id, save_registry)?;
            if removed {
                notify_agent_bus_message_available();
            }
            #[cfg(feature = "stock-launch-test-hook")]
            crate::app_server::private_restart_phase("bus.unregister.reply");
            write_json_response(
                stream,
                200,
                "OK",
                &serde_json::json!({"ok": true, "removed": removed}),
            )
        }
        ("POST", "/api/messages/send") => {
            require_service_bridge_token(&request, token, "Agent Bus")?;
            if prune_stale_agents(state)? {
                persist_agent_bus_registry(state)?;
            }
            let mut payload: AgentBusSendRequest = serde_json::from_slice(&request.body)
                .context("Failed to parse agent message JSON")?;
            // Sender facts are established in process, never by an HTTP caller.
            payload.sender_facts = None;
            if let Some(invocation) = validate_mcp_caller_fence(&request, state)? {
                if payload.from_agent_id.as_ref() != request.headers.get("x-cutex-agent-id")
                    || payload.from.is_some()
                    || payload.from_session_id.is_some()
                    || payload.to_session_id.is_some()
                    || payload
                        .sender_kind
                        .as_ref()
                        .is_some_and(|kind| !kind.is_agent())
                    || payload.control_type.is_some()
                    || payload.control_payload.is_some()
                    || payload.submit_mode.is_some()
                    || payload.display_source.is_some()
                    || payload.external_action_id.is_some()
                    || payload.kind != crate::agent_bus::model::AgentBusEnvelopeKind::Message
                {
                    anyhow::bail!("unauthorized MCP sender or operation");
                }
                // Reuse the existing identity-bound send validation. A runtime
                // rebind cannot reinterpret this Core caller as another Agent.
                payload.from_session_id =
                    Some(invocation.caller_cutex_session.as_str().to_string());
                // Cooperation boundary: inside the caller's project / creator
                // tree (or a linked domain, or an external agent grant in
                // either direction) groups no longer restrict delivery;
                // outside it nothing is sent.
                let boundary = crate::agent_bus::boundary::AgentBoundary::load()?;
                if !boundary.host_wide() {
                    let caller = invocation.caller_cutex_session.as_str();
                    let inside =
                        crate::agent_bus::routing::is_full_durable_cutex_session_id(&payload.to)
                            && boundary.may_message(caller, &payload.to);
                    if inside && !boundary.may_see(&payload.to, caller) {
                        // A granted external agent cannot list the project's
                        // agents: tell it whom to answer.
                        payload.sender_facts = Some(crate::agent_bus::model::AgentSenderFacts {
                            reply_only: true,
                            ..Default::default()
                        });
                    }
                    if !inside {
                        return write_json_response(
                            stream,
                            403,
                            "Forbidden",
                            &serde_json::json!({
                                "ok": false,
                                "code": "recipient_outside_boundary",
                                "message": "Message was not sent: the recipient is outside your project. Agents of other projects are isolated unless the owner links the projects.",
                            }),
                        );
                    }
                    payload.all_groups = true;
                }
            }
            // 054 decision 2: a refused send to a target without an endpoint
            // is recorded in the target's ledger (switch on only).
            let refused_tell = crate::management::v2::agent_bus_state::input_ledger_active().then(|| {
                let id = payload.external_message_id.clone().unwrap_or_else(|| format!("tell-{}", uuid::Uuid::new_v4().simple()));
                let wake = payload.resolved_delivery_mode() != crate::agent_bus::delivery::AgentDeliveryMode::Passive;
                // The ledger keeps an 80-character preview only.
                let preview: String = payload.content.chars().take(200).collect();
                (payload.from_session_id.clone(), payload.from_agent_id.clone(), id, preview, wake)
            });
            let response = match timed_fanout(|| (handlers.send_payload_response)(state, payload)) {
                Ok(response) => response,
                Err(error) => {
                    let refused = refused_tell.as_ref().and_then(|(session, agent, id, text, wake)| {
                        let sender = session.clone().or_else(|| sender_session_of(state, agent.as_deref()?))?;
                        tell_target_unavailable(&error, &sender, id, text, *wake)
                    });
                    if let Some(refused) = refused {
                        return write_json_response(stream, 409, "Conflict", &refused);
                    }
                    if let Some(response) = write_agent_target_resolution_error(stream, &error) {
                        return response;
                    }
                    return Err(error);
                }
            };
            write_json_response(stream, 200, "OK", &response)
        }
        // Owner stuck-message support (Management `agent-bus-stuck-messages`):
        // root bus credential only (per-agent credentials never reach here).
        ("GET", "/api/messages/content") => {
            require_service_bridge_token(&request, token, "Agent Bus")?;
            let id = crate::http::query::query_value(&request.path, "messageId")
                .filter(|id| !id.is_empty() && id.len() <= 256)
                .ok_or_else(|| anyhow!("messageId is required (at most 256 bytes)"))?;
            let text = crate::agent_bus::queue::queued_message_content(state, &id)?;
            write_json_response(stream, 200, "OK", &serde_json::json!({"ok": true, "messageId": id, "text": text}))
        }
        ("GET", "/api/messages/queued") => {
            require_service_bridge_token(&request, token, "Agent Bus")?;
            let queued = crate::agent_bus::queue::queued_agent_messages(state)?;
            write_json_response(
                stream,
                200,
                "OK",
                &serde_json::json!({"ok": true, "messages": queued}),
            )
        }
        ("POST", "/api/messages/withdraw") => {
            require_service_bridge_token(&request, token, "Agent Bus")?;
            let payload: Value = serde_json::from_slice(&request.body)
                .context("Failed to parse message withdraw JSON")?;
            let message_ids = payload
                .get("messageIds")
                .and_then(Value::as_array)
                .filter(|ids| !ids.is_empty() && ids.len() <= 256)
                .and_then(|ids| {
                    ids.iter()
                        .map(|id| {
                            id.as_str()
                                .filter(|id| !id.is_empty() && id.len() <= 512)
                                .map(str::to_string)
                        })
                        .collect::<Option<Vec<_>>>()
                })
                .ok_or_else(|| anyhow!("messageIds: 1-256 nonempty message ids are required"))?;
            let reason = payload
                .get("reason")
                .and_then(Value::as_str)
                .map(|reason| crate::agent_bus::audit::content_preview(reason, 200));
            let withdrawn = crate::agent_bus::queue::withdraw_agent_messages(state, &message_ids)?;
            if let Err(err) = append_agent_bus_audit_record(serde_json::json!({
                "event": "withdrawn",
                "timestamp": Utc::now().to_rfc3339(),
                "message_ids": message_ids,
                "withdrawn": withdrawn
                    .iter()
                    .map(|(agent_id, message_id)| serde_json::json!({"agent_id": agent_id, "message_id": message_id}))
                    .collect::<Vec<_>>(),
                "reason": reason,
            })) {
                eprintln!("{YELLOW}warning:{RESET} failed to write agent audit log: {err:#}");
            }
            write_json_response(
                stream,
                200,
                "OK",
                &serde_json::json!({
                    "ok": true,
                    "withdrawn": withdrawn
                        .iter()
                        .map(|(agent_id, message_id)| serde_json::json!({"agentId": agent_id, "messageId": message_id}))
                        .collect::<Vec<_>>(),
                }),
            )
        }
        ("POST", "/api/messages/redrive") => {
            require_service_bridge_token(&request, token, "Agent Bus")?;
            let redriven = timed_fanout(|| (handlers.redrive_ordinary_messages)(state))?;
            write_json_response(
                stream,
                200,
                "OK",
                &serde_json::json!({"ok": true, "redriven": redriven}),
            )
        }
        ("POST", "/api/job-service/v1/completions") => {
            let Some(route_token) = job_service_token.filter(|value| !value.is_empty()) else {
                return write_http_response(
                    stream,
                    503,
                    "Service Unavailable",
                    "text/plain",
                    b"Job Service completion credential unavailable",
                );
            };
            if require_service_bridge_token(&request, Some(route_token), "Job Service completion")
                .is_err()
            {
                return write_http_response(
                    stream,
                    401,
                    "Unauthorized",
                    "text/plain",
                    b"Unauthorized Job Service completion request",
                );
            }
            if request.body.len() > JOB_SERVICE_COMPLETION_MAX_BODY_BYTES {
                return write_http_response(
                    stream,
                    413,
                    "Payload Too Large",
                    "text/plain",
                    b"Job Service completion request exceeds route limit",
                );
            }
            let payload: crate::agent_bus::job_completion::IncomingCompletion =
                serde_json::from_slice(&request.body)
                    .context("strict Job Service completion parsing failed")?;
            let Some(_dispatch) = crate::maintenance::reserve_background_dispatch()? else {
                super::maintenance_delivery::hold_job(&payload)?;
                return write_json_response(stream, 503, "Service Unavailable", &serde_json::json!({
                    "ok": false, "code": "maintenance_in_progress", "retryable": true,
                }));
            };
            let principal = crate::agent_bus::identity::job_service_system_principal();
            let response = (handlers.job_service_completion)(state, &principal, payload)?;
            write_json_response(stream, 200, "OK", &serde_json::to_value(response)?)
        }
        ("POST", "/api/job-service/v1/completions/query") => {
            let Some(route_token) = job_service_token.filter(|value| !value.is_empty()) else {
                return write_http_response(
                    stream,
                    503,
                    "Service Unavailable",
                    "text/plain",
                    b"Job Service completion credential unavailable",
                );
            };
            if require_service_bridge_token(&request, Some(route_token), "Job Service completion")
                .is_err()
            {
                return write_http_response(
                    stream,
                    401,
                    "Unauthorized",
                    "text/plain",
                    b"Unauthorized Job Service completion request",
                );
            }
            if request.body.len() > JOB_SERVICE_COMPLETION_MAX_BODY_BYTES {
                return write_http_response(
                    stream,
                    413,
                    "Payload Too Large",
                    "text/plain",
                    b"Job Service completion query exceeds route limit",
                );
            }
            let payload: JobServiceCompletionQuery = serde_json::from_slice(&request.body)
                .context("strict Job Service completion query parsing failed")?;
            let principal = crate::agent_bus::identity::job_service_system_principal();
            let response = (handlers.job_service_completion_query)(&principal, payload)?;
            write_json_response(stream, 200, "OK", &serde_json::to_value(response)?)
        }
        ("POST", crate::agent_bus::mcp::archive_mcp::PATH) => {
            require_agent_management_bridge_token(&request, token)?;
            if request.body.len() > AGENT_MANAGEMENT_MAX_BODY_BYTES { return write_json_response(stream,413,"Payload Too Large",&serde_json::json!({"ok":false,"status":"no_write"})); }
            let payload: crate::agent_management::ManagedAgentArchiveRequest = serde_json::from_slice(&request.body)?;
            let invocation = match validate_mcp_caller_fence(&request, state) {
                Ok(Some(invocation)) => invocation,
                _ => return write_json_response(stream,403,"Forbidden",&serde_json::json!({"ok":false,"action_id":payload.action_id,"status":"no_write","outcomeUnknown":false,"error":{"code":"stale_or_missing_mcp_occurrence"}})),
            };
            let response = crate::agent_bus::mcp::archive_mcp::response(&payload, (handlers.managed_archive)(&invocation, &payload));
            write_json_response(stream, 200, "OK", &response)
        }
        ("POST", "/api/internal/asks/managed-online") => {
            // No MCP/agent credential can manufacture scheduler authority.
            if !matches!(request.caller(), crate::agent_bus::agent_auth::BusCaller::Root) {
                return write_http_response(stream,403,"Forbidden","text/plain",b"root credential required");
            }
            require_agent_management_bridge_token(&request, token)?;
            anyhow::ensure!(request.body.len() <= 8192, "automatic online body too large");
            let context = serde_json::from_slice(&request.body)?;
            let response = (handlers.automatic_managed_online)(state, context)?;
            write_json_response(stream,200,"OK",&response)
        }
        ("POST", crate::management::v2::member_settings::BUS_PATH) => {
            let mut timing = ControlTrace::new(control_request_path(&request.body, true));
            timing.stage(ControlStage::Validation);
            require_agent_management_bridge_token(&request, token)?;
            if request.body.len() > 8192 {
                return write_control_response(stream, &mut timing, &serde_json::json!({"ok":false,"code":"body_too_large"}));
            }
            let reply = match (validate_mcp_caller_fence(&request, state),
                serde_json::from_slice::<crate::management::v2::member_settings::Args>(&request.body)) {
                (Ok(Some(invocation)), Ok(args)) => (handlers.member_settings)(invocation, args),
                (Ok(Some(_)), Err(_)) => Ok(serde_json::json!({"ok":false,"code":"invalid_arguments"})),
                _ => Ok(serde_json::json!({"ok":false,"code":"unauthorized"})),
            }?;
            return write_control_response(stream, &mut timing, &reply);
        }
        ("POST", "/api/agent-management/v1/actions") => {
            let mut timing = ControlTrace::new(control_request_path(&request.body, true));
            timing.stage(ControlStage::Validation);
            if request.body.len() > AGENT_MANAGEMENT_MAX_BODY_BYTES {
                let response = agent_management_no_write(
                    AgentActionId::new("invalid-body").expect("fixed action ID"),
                    "body_too_large",
                    "Agent Management request exceeds route limit",
                );
                return write_control_response(stream, &mut timing, &serde_json::to_value(response)?);
            }
            // Sparse agent_create / member_replace (P2): resolved into the full
            // request below, once the MCP caller is known.
            let sparse = if crate::agent_management::is_sparse_body(&request.body) {
                match serde_json::from_slice::<crate::agent_management::SparseAgentManagementRequest>(
                    &request.body,
                ) {
                    Ok(sparse) => Some(sparse),
                    Err(error) => {
                        let response = agent_management_no_write(
                            AgentActionId::new("invalid-body").expect("fixed action ID"),
                            "invalid_arguments",
                            &bounded_detail(format!("invalid agent arguments: {error}")),
                        );
                        return write_control_response(stream, &mut timing,
                            &serde_json::to_value(response)?,
                        );
                    }
                }
            } else {
                None
            };
            let parsed = match &sparse {
                // Placeholder until resolution; never executed as is.
                Some(sparse) => Ok(sparse_placeholder(sparse)),
                None => serde_json::from_slice::<AgentManagementRequest>(&request.body),
            };
            let payload: AgentManagementRequest = match parsed {
                Ok(payload) => payload,
                Err(_) => {
                    let response = agent_management_no_write(
                        AgentActionId::new("invalid-body").expect("fixed action ID"),
                        "invalid_body",
                        "strict Agent Management request parsing failed",
                    );
                    return write_control_response(stream, &mut timing,
                        &serde_json::to_value(response)?,
                    );
                }
            };
            if require_agent_management_bridge_token(&request, token).is_err() {
                let response = agent_management_no_write(
                    payload.action_id.clone(),
                    "unauthorized",
                    "Agent Management requires authenticated Agent Bus access",
                );
                return write_control_response(stream, &mut timing, &serde_json::to_value(response)?);
            }
            // An agent on an older facade may still send director_rotate.
            if let Some(response) = removed_agent_management_operation(&payload) {
                return write_control_response(stream, &mut timing, &serde_json::to_value(response)?);
            }
            timing.stage(ControlStage::ContextRead);
            match validate_mcp_caller_fence(&request, state) {
                Ok(Some(invocation)) => {
                    timing.stage(ControlStage::Dispatch);
                    if crate::agent_bus::mcp::action_receipts::dispatch::is_create(&payload,sparse.as_ref())
                        && request.headers.get(crate::agent_bus::mcp::action_receipts::HEADER).is_some_and(|v| v == "async-v1") {
                        let query = crate::agent_bus::mcp::action_receipts::Query {
                            action_id:payload.action_id.as_str().to_owned(), tool:"agent_create".into() };
                        let caller = invocation.caller_cutex_session.as_str().to_owned();
                        let digest = crate::approvals::request_digest(&serde_json::from_slice::<Value>(&request.body)?);
                        let state = Arc::clone(state);
                        let response = crate::agent_bus::mcp::action_receipts::start(&caller,query,digest,move || {
                            let invocation = validate_mcp_caller_fence(&request,&state)?
                                .ok_or_else(|| anyhow!("MCP occurrence no longer valid"))?;
                            let facade = crate::asks::tools::facade_level(request.headers.get(crate::asks::tools::FACADE_HEADER).map(String::as_str));
                            crate::agent_bus::mcp::action_receipts::dispatch::create(
                                &state,invocation,payload,sparse,handlers,facade,
                                |invocation,payload| agent_launch_policy_refusal(invocation,payload,None,&mut None)
                                    .map(|response| serde_json::to_value(response).expect("serializable policy response")))
                        });
                        return write_control_response(stream,&mut timing,&response);
                    }
                    if !matches!(
                        payload.operation,
                        crate::agent_management::AgentOperation::QueryManaged
                            | crate::agent_management::AgentOperation::Create { .. }
                            | crate::agent_management::AgentOperation::Online { .. }
                            | crate::agent_management::AgentOperation::Offline { .. }
                            | crate::agent_management::AgentOperation::Restart { .. }
                            | crate::agent_management::AgentOperation::Close { .. }
                            | crate::agent_management::AgentOperation::Replace { .. }
                    ) {
                        return write_control_response(stream, &mut timing,
                            &serde_json::to_value(agent_management_no_write(
                                payload.action_id.clone(),
                                "unauthorized",
                                "MCP operation is not enabled",
                            ))?,
                        );
                    }
                    // r274.1: the request's allow_unlisted holds for its launch
                    // review (`profiles::model_check`); member_runtime online /
                    // restart check the member's model here.
                    let _model_scope = crate::profiles::model_check::RequestScope::enter_agent(
                        sparse.as_ref().map_or_else(|| payload.operation.allow_unlisted(), |sparse| sparse.operation.agent().allow_unlisted),
                    );
                    if let (None, crate::agent_management::AgentOperation::Online { cutex_session_id, allow_unlisted }
                        | crate::agent_management::AgentOperation::Restart { cutex_session_id, allow_unlisted }) = (&sparse, &payload.operation)
                    {
                        if let Err(refusal) = crate::profiles::model_check::check_runtime_start(cutex_session_id.as_str(), *allow_unlisted) {
                            return write_control_response(stream, &mut timing,
                                &serde_json::to_value(agent_management_no_write(
                                    payload.action_id.clone(),
                                    "invalid_model",
                                    &bounded_detail(refusal),
                                ))?,
                            );
                        }
                    }
                    // Sparse: resolve, authorize and bind the resolution to
                    // the action id first (R2), so the launch policy and its
                    // approval gate see the frozen first resolution (R4).
                    let mut sparse_sha256 = None;
                    let payload = match &sparse {
                        Some(sparse) => match crate::agent_management::admit(
                            &invocation.caller_cutex_session,
                            sparse,
                        ) {
                            Ok(admitted) => {
                                sparse_sha256 = Some(admitted.sparse_sha256);
                                admitted.request
                            }
                            Err(refusal) => {
                                let response = agent_management_no_write(
                                    payload.action_id.clone(),
                                    refusal.code,
                                    &bounded_detail(refusal.detail),
                                );
                                let mut response = serde_json::to_value(response)?;
                                crate::agent_management::attach_name_hint(&mut response, &sparse.operation.agent().name);
                                return write_control_response(stream, &mut timing, &response);
                            }
                        },
                        None => payload,
                    };
                    let waiter = approval_waiter(&request, stream, &invocation);
                    // Q21: the owner approved this launch while the call held.
                    let mut approval_note = None;
                    timing.stage(ControlStage::ApprovalWait);
                    if let Some(refusal) = agent_launch_policy_refusal(
                        &invocation,
                        &payload,
                        waiter.as_ref(),
                        &mut approval_note,
                    ) {
                        return write_control_response(stream, &mut timing,
                            &serde_json::to_value(refusal)?,
                        );
                    }
                    timing.stage(ControlStage::Dispatch);
                    // Only façades whose result parser takes the note get it
                    // (older ones refuse unknown fields on a receipt).
                    let approval_note = approval_note.filter(|_| {
                        crate::approvals::facade_takes_approval_note(
                            request
                                .headers
                                .get(crate::asks::tools::FACADE_HEADER)
                                .map(String::as_str),
                        )
                    });
                    let Some(sparse_sha256) = sparse_sha256 else {
                        let online = match &payload.operation {
                            crate::agent_management::AgentOperation::Online { cutex_session_id, .. } => Some(cutex_session_id.clone()),
                            _ => None,
                        };
                        let resume_as = invocation.clone();
                        let mut response = (handlers.agent_management)(state, invocation, payload)?;
                        crate::profiles::model_check::attach_warning(&mut response);
                        attach_launch_approval_note(&mut response, approval_note);
                        // r276: the creator starting an agent whose create never
                        // finished (runtime start failed) finishes that create too,
                        // so its task is delivered.
                        if let Some(agent) = online.filter(|_| response["outcome"]["status"] == "complete") {
                            let resumed = crate::agent_bus::mcp::action_receipts::dispatch::resume_unfinished_create(
                                state, &resume_as, &agent, handlers,
                                |invocation, payload| agent_launch_policy_refusal(invocation, payload, None, &mut None)
                                    .map(|response| serde_json::to_value(response).expect("serializable policy response")));
                            if let (Some(resumed), Some(result)) = (resumed, response.pointer_mut("/outcome/receipt/result").filter(|result| result.is_object())) {
                                result["resumed_create"] = resumed;
                            }
                        }
                        return write_control_response(stream, &mut timing, &response);
                    };
                    let full_sha256 = crate::agent_management::full_sha256(&payload);
                    // agent-create-task-delegation: the task goes to the new
                    // agent as a delegation from the caller, not a start message.
                    let delegated = sparse
                        .as_ref()
                        .and_then(|sparse| crate::agent_management::delegated_task(sparse, &payload))
                        .map(str::to_string);
                    let title = sparse.as_ref().and_then(|s| s.operation.delegation_title());
                    let caller = invocation.caller_cutex_session.clone();
                    let action_id = payload.action_id.clone();
                    let facade = crate::asks::tools::facade_level(
                        request.headers.get(crate::asks::tools::FACADE_HEADER).map(String::as_str),
                    );
                    // r276: keep the task until it is delegated (see dispatch::create).
                    let pending = match &delegated {
                        Some(task) => Some(crate::agent_management::AgentManagementStore::open_default().and_then(|store| {
                            crate::asks::create_task::remember_pending(&store, action_id.as_str(), crate::asks::create_task::PendingTask {
                                caller: caller.as_str().to_owned(), task: task.clone(), title: title.map(str::to_owned), facade,
                                recorded_at: chrono::Utc::now().to_rfc3339() })?;
                            Ok(store)
                        })?),
                        None => None,
                    };
                    let mut response = (handlers.agent_management)(state, invocation, payload)?;
                    if let Some(task) = delegated {
                        crate::asks::create_task::attach(&mut response, caller.as_str(), &task, title, action_id.as_str(), facade);
                    }
                    if let Some(store) = pending {
                        if let Err(error) = crate::asks::create_task::settle_pending(&store, action_id.as_str(), &response) {
                            eprintln!("\x1b[33mwarning:\x1b[0m agent_create {}: pending task not cleared: {error:#}", action_id.as_str());
                        }
                    }
                    // Design 041: why this profile was picked for "auto:<provider>".
                    crate::management::v2::profile_auto_pick::attach_to_reply(
                        &mut response,
                        action_id.as_str(),
                    );
                    crate::profiles::model_check::attach_warning(&mut response);
                    if let Some(sparse) = &sparse {
                        crate::agent_management::attach_name_hint(&mut response, &sparse.operation.agent().name);
                    }
                    // The caller binds the receipt to the request it sent.
                    if let Some(digest) = response.pointer_mut("/outcome/receipt/request_sha256") {
                        if full_sha256.is_some_and(|full| digest.as_str() == Some(full.as_str())) {
                            *digest = serde_json::Value::String(sparse_sha256.as_str().to_string());
                        }
                    }
                    attach_launch_approval_note(&mut response, approval_note);
                    crate::agent_management::member_scope::attach_creation_hint(&mut response);
                    return write_control_response(stream, &mut timing, &response);
                }
                Err(_) => {
                    return write_control_response(stream, &mut timing,
                        &serde_json::to_value(agent_management_no_write(
                            payload.action_id.clone(),
                            "unauthorized",
                            "MCP current runtime binding rejected",
                        ))?,
                    )
                }
                _ => {}
            }
            if sparse.is_some() {
                // Sparse requests resolve from the fenced MCP caller only.
                let response = agent_management_no_write(
                    payload.action_id.clone(),
                    "unauthorized",
                    "sparse agent arguments require the cutex MCP tools",
                );
                return write_control_response(stream, &mut timing, &serde_json::to_value(response)?);
            }
            let sender = match agent_management_sender(&request, state) {
                Ok(sender) => sender,
                Err(_) => {
                    let response = agent_management_no_write(
                        payload.action_id.clone(),
                        "unauthorized",
                        "Agent Bus sender authentication failed",
                    );
                    return write_control_response(stream, &mut timing,
                        &serde_json::to_value(response)?,
                    );
                }
            };
            let invocation = match resolve_agent_management_invocation(&sender) {
                Ok(invocation) => invocation,
                Err(error) => {
                    let response = agent_management_no_write(
                        payload.action_id.clone(),
                        error.code(),
                        error.detail(),
                    );
                    return write_control_response(stream, &mut timing,
                        &serde_json::to_value(response)?,
                    );
                }
            };
            timing.stage(ControlStage::Dispatch);
            let response = (handlers.agent_management)(state, invocation, payload)?;
            write_control_response(stream, &mut timing, &response)
        }
        ("GET", "/api/messages/poll") => {
            require_service_bridge_token(&request, token, "Agent Bus")?;
            let agent_id = query_value(&request.path, "agent_id")
                .ok_or_else(|| anyhow!("Missing agent_id query parameter"))?;
            let ack_mode = query_value(&request.path, "ack")
                .as_deref()
                .is_some_and(|value| matches!(value, "1" | "true" | "yes"));
            let wait = poll_wait_duration(&request.path);
            let known = query_value(&request.path, "watermark").filter(|_| ack_mode && wait.is_zero());
            let permit = if known.is_some() { crate::maintenance::reserve_background_dispatch()? } else { None };
            let (agent_name, response, _dispatch) = if let (Some(known), Some(permit)) = (&known, permit) {
                let (name, response) = poll_watermarked(state, &agent_id, known, query_bool(&request.path, "recheck"))?;
                (name, response, Some(permit))
            } else {
                let (name, messages, dispatch) = poll_agent_messages_with_wait(state, &agent_id, ack_mode, wait)?;
                (name, AgentBusPollResponse { messages, watermark: None, unchanged: false }, dispatch)
            };
            // A periodic Claude recheck can return the full batch without a
            // new audit row when the watermark is unchanged.
            if !response.messages.is_empty() && (known.is_none() || known != response.watermark) {
                // Identical repeated polls (un-ACKed messages re-polled every
                // few seconds) are coalesced (`agent_bus_audit`).
                let message_ids = response.messages
                    .iter()
                    .map(|message| message.id.clone())
                    .collect::<Vec<_>>();
                if let Err(err) = crate::agent_bus::audit::record_agent_bus_poll(
                    &agent_id,
                    &agent_name,
                    ack_mode,
                    &message_ids,
                    crate::platform::now_epoch_secs(),
                ) {
                    eprintln!("{YELLOW}warning:{RESET} failed to write agent audit log: {err:#}");
                }
            }
            write_json_response(
                stream,
                200,
                "OK",
                &serde_json::to_value(response)?,
            )
        }
        ("POST", "/api/messages/ack") => {
            require_service_bridge_token(&request, token, "Agent Bus")?;
            let payload: AgentBusAckRequest = serde_json::from_slice(&request.body)
                .context("Failed to parse agent message ack JSON")?;
            let management_starts =
                queued_management_starts(state, &payload.agent_id, &payload.message_ids);
            let acked = ack_agent_messages(state, &payload.agent_id, &payload.message_ids)?;
            if acked > 0 && !management_starts.is_empty() {
                (handlers.management_start_acked)(state, &management_starts);
            }
            if acked > 0 {
                crate::agent_bus::audit::reset_agent_bus_poll_coalescing(&payload.agent_id);
                if let Err(err) = append_agent_bus_audit_record(serde_json::json!({
                    "event": "acked",
                    "timestamp": Utc::now().to_rfc3339(),
                    "agent_id": payload.agent_id,
                    "count": acked,
                    "message_ids": payload.message_ids,
                })) {
                    eprintln!("{YELLOW}warning:{RESET} failed to write agent audit log: {err:#}");
                }
            }
            write_json_response(
                stream,
                200,
                "OK",
                &serde_json::json!({
                    "ok": true,
                    "acked": acked,
                }),
            )
        }
        _ => write_http_response(stream, 404, "Not Found", "text/plain", b"not found"),
    }
}

/// Ids among `ids` of Agent Management start messages still queued for
/// `agent_id` (read before the ACK removes them).
fn queued_management_starts(
    state: &Arc<Mutex<AgentBusState>>,
    agent_id: &str,
    ids: &[String],
) -> Vec<String> {
    let Ok(state) = state.lock() else {
        return Vec::new();
    };
    state
        .messages
        .get(agent_id)
        .map(|queue| {
            queue
                .iter()
                .filter(|message| {
                    ids.contains(&message.id)
                        && message.from == crate::agent_management::AGENT_MANAGEMENT_SYSTEM_SENDER
                        && message.control_type.as_deref()
                            == Some(crate::agent_management::AGENT_MANAGEMENT_START_CONTROL_TYPE)
                })
                .map(|message| message.id.clone())
                .collect()
        })
        .unwrap_or_default()
}

/// The durable session of a sending runtime agent: its registration, else the
/// session record whose current runtime it is.
fn sender_session_of(state: &Arc<Mutex<AgentBusState>>, agent: &str) -> Option<String> {
    let registered = AgentBusState::roster(state, Some(agent)).ok()?.agents.get(agent).and_then(|agent| agent.cutex_session_id.clone());
    registered.or_else(|| {
        let sessions = crate::session::store::load_cutex_session_store_shared().ok()?;
        let record = sessions.sessions.values().find(|record| record.current_runtime_agent_id.as_deref() == Some(agent))?;
        Some(record.cutex_session_id.clone())
    })
}

pub(crate) fn verify_tell_owner_source(
    invocation: &AgentManagementInvocation,
    generation: u64,
    thread: &str,
    source: &crate::personal_assistants::owner_instruction::SourceRef,
    load_status: impl FnOnce(&str) -> anyhow::Result<Option<crate::personal_assistants::runtime_policy::RuntimeObservation>>,
) -> Result<(), serde_json::Value> {
    use crate::personal_assistants::{owner_instruction, project_admin::VerifiedCaller};
    let verify = || -> anyhow::Result<()> {
        let caller = VerifiedCaller::verify(invocation.clone(), generation, thread)?;
        let current = load_status(caller.session_id().as_str())?
            .filter(|status| status.cutex_session_id == caller.session_id().as_str()
                && status.connected && status.runtime_generation == generation && status.thread_id == thread)
            .and_then(|status| status.active_turn_id);
        anyhow::ensure!(current.is_some() && current == source.turn_id, "owner source is outside the current turn");
        let verified = owner_instruction::verify(&caller, source)?;
        anyhow::ensure!(verified.runtime_generation() == Some(generation), "owner source is from another runtime generation");
        Ok(())
    };
    verify().map_err(|_| crate::asks::tools::refuse_tell_owner_source())
}

/// 054 owner decision 2: a tell / send to a durable session without a runtime
/// endpoint stays refused and queues nothing, but the target's ledger gets
/// `rejected{targetUnavailable}` (surface none) naming the sender, and the
/// caller gets the reason code and that record's id. `None`: another error,
/// or the ledger is off (the r273.1 refusal is unchanged then).
pub(crate) fn tell_target_unavailable(
    error: &anyhow::Error,
    sender: &str,
    message_id: &str,
    text: &str,
    wake: bool,
) -> Option<serde_json::Value> {
    if !crate::management::v2::agent_bus_state::input_ledger_active() {
        return None;
    }
    let target = error.downcast_ref::<AgentTargetResolutionError>()?;
    if target.code() != AgentTargetResolutionCode::TargetUnavailable {
        return None;
    }
    let session = target.target_cutex_session_id()?;
    let sessions = crate::session::store::load_cutex_session_store_shared().ok();
    let name = crate::management::v2::agent_bus_state::AgentParty::of_session(sessions.as_deref(), sender).name;
    let id = crate::management::v2::agent_bus_state::input_ledger_tell_refused(session, message_id, sender, name.as_deref(), text, wake)?;
    Some(serde_json::json!({
        "ok": false,
        "status": "no_write",
        "code": target.code().label(),
        "reasonCode": "targetUnavailable",
        "messageId": id,
        "message": format!("{target}: the agent is offline; nothing was queued"),
    }))
}

fn write_agent_target_resolution_error(
    stream: &mut TcpStream,
    error: &anyhow::Error,
) -> Option<anyhow::Result<()>> {
    let target = error.downcast_ref::<AgentTargetResolutionError>()?;
    let (status, reason) = match target.code() {
        AgentTargetResolutionCode::NotFound => (404, "Not Found"),
        AgentTargetResolutionCode::Ambiguous | AgentTargetResolutionCode::TargetUnavailable => {
            (409, "Conflict")
        }
    };
    Some(write_json_response(
        stream,
        status,
        reason,
        &serde_json::json!({
            "ok": false,
            "code": target.code().label(),
            "message": target.to_string(),
        }),
    ))
}

/// Routes removed in r219 that still answer for one release (HTTP 410,
/// code `tool_removed`, not retryable). Drop in r220.
fn removed_route(path: &str) -> Option<&'static str> {
    let path = path.split('?').next().unwrap_or(path);
    match path {
        "/api/rotation/v1/release" => Some("release rotation was removed in r219"),
        // Task Service: `/api/task/actions`, `/api/task/actions/reconcile`,
        // `/api/task/v2/*` and anything else under `/api/task`.
        "/api/task" => Some(TASK_SERVICE_REMOVED_MESSAGE),
        _ if path.starts_with("/api/task/") => Some(TASK_SERVICE_REMOVED_MESSAGE),
        _ => None,
    }
}

/// r219: operations removed from Agent Management. Answered `tool_removed`
/// (no write) before the caller fence, launch policy or provider run, so an
/// agent on an older MCP facade gets the same refusal as the new tombstone.
/// Drop in r220 with the other tombstones.
fn removed_agent_management_operation(
    request: &AgentManagementRequest,
) -> Option<AgentManagementResponse> {
    matches!(
        request.operation,
        crate::agent_management::AgentOperation::DirectorRotate { .. }
    )
    .then(|| {
        agent_management_no_write(
            request.action_id.clone(),
            "tool_removed",
            crate::agent_management::DIRECTOR_ROTATE_REMOVED,
        )
    })
}

fn agent_management_no_write(
    action_id: AgentActionId,
    code: &str,
    detail: &str,
) -> AgentManagementResponse {
    AgentManagementResponse {
        schema: AgentManagementSchema::V1,
        action_id,
        outcome: AgentManagementOutcome::NoWrite {
            code: code.to_string(),
            detail: detail.to_string(),
        },
    }
}

#[derive(Clone, Debug)]
struct AgentManagementRosterSender {
    runtime_agent_id: RuntimeAgentId,
    roster_session_id: String,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum AgentManagementInvocationError {
    PersistenceUnavailable,
    StaleRuntimeIdentity,
}

impl AgentManagementInvocationError {
    fn code(self) -> &'static str {
        match self {
            Self::PersistenceUnavailable => "persistence_unavailable",
            Self::StaleRuntimeIdentity => "stale_runtime_identity",
        }
    }

    fn detail(self) -> &'static str {
        match self {
            Self::PersistenceUnavailable => "Agent Management durable session state is unavailable",
            Self::StaleRuntimeIdentity => {
                "ambient runtime does not resolve to one active durable Cutex session"
            }
        }
    }
}

fn require_agent_management_bridge_token(
    request: &crate::http::server::SimpleHttpRequest,
    token: Option<&str>,
) -> anyhow::Result<()> {
    let route_token = token
        .filter(|value| !value.is_empty())
        .ok_or_else(|| anyhow!("Agent Management requires a configured Agent Bus token"))?;
    require_service_bridge_token(request, Some(route_token), "Agent Bus")
}

/// Agents an MCP caller may see: its cooperation boundary (project, creator
/// tree, linked domains; see `agent_bus::boundary`) or, when the owner chose
/// host-wide visibility, its Agent Bus groups as before.
fn mcp_visible_agents(
    state: &AgentBusState,
    invocation: &AgentManagementInvocation,
    boundary: &crate::agent_bus::boundary::AgentBoundary,
    sessions: &crate::session::model::CutexSessionStore,
) -> Vec<AgentBusAgent> {
    if boundary.host_wide() {
        return visible_agents_for_request(state, Some(&invocation.caller_runtime_agent_id), false);
    }
    let mut agents: Vec<AgentBusAgent> = state.agents.values().cloned().collect();
    project_current_durable_session_ids(&mut agents, sessions);
    let caller = invocation.caller_cutex_session.as_str();
    agents.retain(|agent| {
        agent.id == invocation.caller_runtime_agent_id
            || agent
                .cutex_session_id
                .as_deref()
                .is_some_and(|session| boundary.may_see(caller, session))
    });
    agents
}

/// Rows of external agents granted to the caller's project carry
/// `"external_grant": true` (they are not project members).
fn mark_external_grants(
    listing: &mut serde_json::Value,
    boundary: &crate::agent_bus::boundary::AgentBoundary,
    caller: &str,
) {
    let Some(rows) = listing["agents"].as_array_mut() else {
        return;
    };
    for row in rows {
        let granted = row["cutex_session_id"]
            .as_str()
            .is_some_and(|session| boundary.external_grant(caller, session));
        if granted {
            row["external_grant"] = serde_json::Value::Bool(true);
        }
    }
}

/// Durable session of the runtime a root-token caller declares (adapters
/// launched before per-agent credentials).
fn session_for_declared_runtime(
    request: &crate::agent_bus::agent_auth::BusRequest,
) -> anyhow::Result<Option<String>> {
    let Some(runtime) = request
        .headers
        .get("x-cutex-agent-id")
        .filter(|value| !value.trim().is_empty())
    else {
        return Ok(None);
    };
    let sessions = load_cutex_session_store_shared()?;
    let mut matches = sessions.sessions.values().filter(|record| {
        !crate::agent_management::agent_execution_blocked(&record) && record.current_runtime_agent_id.as_deref() == Some(runtime.as_str())
    });
    Ok(match (matches.next(), matches.next()) {
        (Some(record), None) => Some(record.cutex_session_id.clone()),
        _ => None,
    })
}

/// `POST /api/mcp/v1/toolset`: the caller's roles and the cutex tools it is
/// shown (`agent_bus::tool_policy`).
fn mcp_toolset_response(request: &crate::agent_bus::agent_auth::BusRequest, revision_only: bool) -> serde_json::Value {
    let session = match request.agent() {
        Some(principal) => Some(principal.cutex_session_id.clone()),
        None => session_for_declared_runtime(request).ok().flatten(),
    };
    let Some(session) = session else {
        return serde_json::json!({"ok": false, "code": "caller_unresolved"});
    };
    match crate::agent_bus::tool_policy::roles_for_session(&session) {
        Ok(roles) => {
            let policy = crate::agent_bus::tool_policy::catalog_policy(&session, roles);
            let record = crate::session::store::shared_session_row(&session).ok().flatten();
            let grant = record.as_ref().and_then(|record| {
                request.agent().filter(|principal| {
                    record.agent_enabled
                        && record.current_runtime_agent_id.as_deref() == Some(principal.runtime_agent_id.as_str())
                        && crate::runtime::lifecycle::cutex_session_host_is_local(&record.host_id, &current_host_name())
                }).and_then(|_| crate::maintenance::mcp::catalog_grant(&session).ok())
            });
            #[cfg(feature = "external-subagents")]
            let external = record.as_ref().filter(|rec| request.agent().is_some_and(|agent|
                rec.current_runtime_agent_id.as_deref()==Some(agent.runtime_agent_id.as_str())))
                .map(|rec| crate::external_subagents::tools::surface(rec,roles.director)).unwrap_or_default();
            let version = crate::agent_bus::mcp::account::CATALOG_VERSION;
            #[cfg(feature = "external-subagents")]
            let catalog = if external.is_empty() {
                serde_json::to_vec(&(version, &policy, grant))
            } else {
                serde_json::to_vec(&(version, &policy, grant, &external))
            };
            #[cfg(not(feature = "external-subagents"))]
            let catalog = serde_json::to_vec(&(version, &policy, grant));
            let catalog_revision = crate::asks::sha256_hex(&catalog.expect("catalog policy is serializable"));
            if revision_only {
                return serde_json::json!({"ok":true,"catalogRevision":catalog_revision,
                    "maintenanceGrantRevision":grant.map(|(revision, _)| revision)});
            }
            let mut result = policy.listing(&session);
            #[cfg(feature = "external-subagents")]
            if let Some(tools) = result["tools"].as_array_mut() {
                tools.extend(external.into_iter().map(serde_json::Value::from));
            }
            result["catalogRevision"] = serde_json::json!(catalog_revision);
            if let Some((revision, visible)) = grant {
                result["maintenanceGrantRevision"] = serde_json::json!(revision);
                if visible {
                    if let Some(tools) = result["tools"].as_array_mut() {
                        tools.extend(crate::maintenance::mcp::NAMES.iter().map(|name| serde_json::json!(name)));
                    }
                }
            }
            if let Some(record) = record {
                result["parentThreadId"] = serde_json::json!(record.app_server_thread_id());
                match crate::personal_assistants::runtime_policy::normal_agent(&record) {
                    Ok(true)=>match crate::personal_assistants::runtime_policy::for_record(&record).and_then(|row|crate::personal_assistants::runtime_policy::workspace(&row)) {
                        Ok(path)=>result["personalAssistantWorkspace"]=serde_json::json!(path),
                        Err(_)=>return serde_json::json!({"ok":false,"code":"assistant_identity_unavailable"}),
                    },
                    Ok(false)=>{},
                    Err(_)=>return serde_json::json!({"ok":false,"code":"assistant_identity_unavailable"}),
                }
            }
            result
        },
        Err(_) => serde_json::json!({"ok": false, "code": "roles_unavailable"}),
    }
}

fn bounded_detail(mut detail: String) -> String {
    const MAX: usize = 4000;
    if detail.len() > MAX {
        let mut end = MAX;
        while !detail.is_char_boundary(end) {
            end -= 1;
        }
        detail.truncate(end);
        detail.push('…');
    }
    detail
}

/// Owner decisions 2026-10-07 for agent-initiated launches (create,
/// replace): the new agent never exceeds the caller's permission
/// envelope (`agent_management::envelope::clamp_or_refuse`), and a profile
/// the owner marked as needing approval waits for that approval. Returns the
/// no-write response to answer instead of executing. Exact replays of an
/// admitted action and Human-reviewed bootstrap intents keep their admission.
/// A complete Agent Management result after an approval-wait carries the
/// approved-after-wait note (Q21), so the agent knows the owner reviewed
/// the launch and does not retry it. Failed / refused results do not.
fn attach_launch_approval_note(response: &mut serde_json::Value, note: Option<serde_json::Value>) {
    if let Some(note) = note {
        if response.pointer("/outcome/status").and_then(serde_json::Value::as_str) == Some("complete") {
            crate::approvals::attach_approval_note(response, note);
        }
    }
}

/// The request digest of an agent-profile approval (one launch request).
pub(crate) fn agent_profile_approval_digest(request: &AgentManagementRequest) -> String {
    crate::approvals::request_digest(&serde_json::json!({
        "project_id": request.project_id,
        "operation": request.operation,
    }))
}

pub(crate) fn agent_profile_approval_request(
    requester_cutex_session_id: &str,
    requester_name: Option<String>,
    project_id: Option<String>,
    operation: &str,
    spec: &crate::agent_management::ManagedAgentSpec,
    profile: &str,
    request_sha256: String,
) -> crate::approvals::ApprovalRequest {
    crate::approvals::ApprovalRequest {
        kind: crate::approvals::ApprovalKind::AgentProfile,
        reason: "profile_requires_approval".into(),
        requester_cutex_session_id: requester_cutex_session_id.to_string(),
        requester_name,
        project_id,
        summary: format!(
            "{operation} agent {} with profile {profile} ({} / {})",
            spec.name, spec.sandbox_mode, spec.approval_policy
        ),
        details: serde_json::json!({
            "operation": operation,
            "name": spec.name,
            "profile": profile,
            "model": spec.model,
            "cwd": spec.cwd,
            "sandboxMode": spec.sandbox_mode,
            "approvalPolicy": spec.approval_policy,
        }),
        request_sha256,
    }
}

/// `approval_note` receives the approved-after-wait note when the owner
/// approved the launch while this call held for the decision.
fn attach_pa_director_start(
    state: &Arc<Mutex<AgentBusState>>,
    handlers: AgentBusRequestHandlers,
    request: &super::agent_auth::BusRequest,
    invocation: &AgentManagementInvocation,
    mut result: Value,
) -> Value {
    use crate::personal_assistants::{director_runtime, project_admin::VerifiedCaller};
    if result["ok"] != true || result["state"] != "queued" || !result["remote"].is_null() {
        return result;
    }
    let Ok(body) = serde_json::from_slice::<Value>(&request.body) else { return result };
    if body["tool"] != "agent_delegate" {
        return result;
    }
    let (Some(target), Some(action)) = (result["target_id"].as_str(), result["action_id"].as_str())
        else { return result };
    let generation = request.headers.get(crate::agent_bus::mcp::GENERATION_HEADER)
        .and_then(|value| value.parse().ok()).unwrap_or(0);
    let thread = request.headers.get(crate::agent_bus::mcp::THREAD_HEADER)
        .map(String::as_str).unwrap_or("");
    let Ok(caller) = VerifiedCaller::verify(invocation.clone(), generation, thread)
        else { return result };
    let enabled = body["arguments"]["startDirector"].as_bool().unwrap_or(true);
    let start = director_runtime::start_for_delegation(&caller, action, target, enabled,
        |authority| (handlers.personal_assistant_director_runtime)(state, authority));
    match start {
        Ok(Some(receipt)) => {
            result["detail"] = match receipt["status"].as_str() {
                Some("started") => serde_json::json!("Delegation recorded. The project Director is now online."),
                Some("alreadyOnline") => serde_json::json!("Delegation recorded. The project Director is online."),
                Some("skipped") => serde_json::json!("Delegation recorded. Automatic Director start was disabled."),
                _ => serde_json::json!("Delegation recorded. Director start was blocked; see directorRuntime for the reason."),
            };
            result["directorRuntime"] = receipt;
        }
        Ok(None) => {}
        Err(error) => {
            let (_, code) = crate::personal_assistants::error_status(&error);
            result["directorRuntime"] = serde_json::json!({"status":"blocked","code":code,
                "detail":crate::personal_assistants::error_message(code)});
        }
    }
    result
}

fn agent_launch_policy_refusal(
    invocation: &AgentManagementInvocation,
    request: &AgentManagementRequest,
    waiter: Option<&crate::approvals::Waiter>,
    approval_note: &mut Option<serde_json::Value>,
) -> Option<AgentManagementResponse> {
    use crate::agent_management::envelope::{
        clamp_or_refuse, requested_from_spec, PermissionEnvelope, PermissionExceedsCreator,
    };
    use crate::agent_management::AgentOperation as Operation;
    let (operation, spec) = match &request.operation {
        Operation::Create { spec, .. } => ("create", spec),
        Operation::Replace { successor, .. } => ("replace", successor),
        _ => return None,
    };
    if request.operation.bootstrap_intent().is_some() {
        return None;
    }
    let no_write = |code: &str, detail: String| {
        Some(agent_management_no_write(
            request.action_id.clone(),
            code,
            &bounded_detail(detail),
        ))
    };
    match crate::agent_management::AgentManagementProvider::open_default()
        .and_then(|provider| Ok(provider.store().snapshot()?))
    {
        Ok(snapshot) if snapshot.actions.contains_key(&request.action_id) => return None,
        Ok(_) => {}
        Err(_) => {
            return no_write(
                "persistence_unavailable",
                "Agent Management state is unavailable; nothing was created".into(),
            )
        }
    }
    let Ok(sessions) = load_cutex_session_store_shared() else {
        return no_write(
            "persistence_unavailable",
            "session state is unavailable; nothing was created".into(),
        );
    };
    let Some(caller) = sessions
        .sessions
        .get(invocation.caller_cutex_session.as_str())
    else {
        return no_write(
            "stale_runtime_identity",
            "the calling agent has no durable session".into(),
        );
    };
    let envelope = match PermissionEnvelope::from_record(caller) {
        Ok(envelope) => envelope,
        Err(detail) => return no_write("creator_permissions_unknown", detail),
    };
    if let Err(refusal) = clamp_or_refuse(&envelope, &requested_from_spec(spec)) {
        return no_write(
            PermissionExceedsCreator::CODE,
            format!(
                "{} Offending fields: {}",
                refusal.detail(),
                serde_json::to_string(&refusal.fields()).unwrap_or_default()
            ),
        );
    }
    let profile = spec.profile.as_deref().unwrap_or_default();
    let store = crate::profiles::settings_api::load_store().ok();
    // No aliases: a renamed profile's old name is unknown. Answer with the
    // current names so the caller can retry with one of them.
    if let Some(store) = &store {
        if !profile.trim().is_empty()
            && crate::profiles::settings_api::find(store, profile.trim()).is_none()
        {
            return no_write(
                "unknown_profile",
                crate::profiles::identity::unknown_account_message(
                    profile,
                    &crate::profiles::identity::available_profile_names(store),
                ),
            );
        }
    }
    let (creator_write, creator_exec) = match crate::agent_management::envelope::effective_tool_permissions(caller) {
        Ok(tools) => tools,
        Err(detail) => return no_write("creator_permissions_unknown", format!("Not created: {detail}. The owner can create this agent.")),
    };
    if !creator_write || !creator_exec {
        if profile.trim().is_empty() {
            return no_write("permission_exceeds_creator", "Not created: without an account, the child would get full tools and exceed your effective Claude tool permissions. Choose an account with the restricted tools disabled, or ask the owner to create this agent.".into());
        }
        let Some(account) = store.as_ref().and_then(|store| crate::profiles::settings_api::find(store, profile)) else {
            return no_write("creator_permissions_unknown", "Not created: the target's tool permissions could not be verified. The owner can create this agent.".into());
        };
        // Claude credentials can launch only Claude; every other currently
        // supported runtime has command and file tools. Do not trust a caller's
        // runtime_backend string to claim the target has fewer powers.
        let (child_write, child_exec) = if account.cli_kind == crate::profiles::model::CliKind::Claude {
            (account.options.claude.write(), account.options.claude.exec())
        } else { (true, true) };
        let mut fields = Vec::new();
        if child_write && !creator_write { fields.push("allow_write"); }
        if child_exec && !creator_exec { fields.push("allow_exec"); }
        if !fields.is_empty() {
            return no_write("permission_exceeds_creator", format!(
                "Not created: {} would exceed your effective Claude tool permissions. Choose an account with these tools disabled, or ask the owner to create this agent.", fields.join(", ")));
        }
    }
    let needs_approval = store
        .as_ref()
        .and_then(|store| crate::profiles::settings_api::find(store, profile).cloned())
        .is_some_and(|account| {
            crate::profiles::settings_api::agent_use_requires_approval(&account)
        });
    if !needs_approval {
        return None;
    }
    let digest = agent_profile_approval_digest(request);
    let gate = crate::approvals::ApprovalStore::open_default().and_then(|store| {
        crate::approvals::gate_with_wait(
            &store,
            agent_profile_approval_request(
                invocation.caller_cutex_session.as_str(),
                caller.formal_agent_name.clone(),
                request.project_id.as_ref().map(|id| id.as_str().to_string()),
                operation,
                spec,
                profile,
                digest,
            ),
            waiter,
            |record| crate::management::v2::approvals::publish_changed(record, "requested"),
            crate::management::v2::approvals::queue_decision_notice,
        )
    });
    match gate {
        Ok(outcome @ crate::approvals::GateOutcome::Approved(_)) => {
            *approval_note = outcome.approved_after_wait();
            None
        }
        Ok(outcome) => {
            let refusal = outcome.refusal().unwrap_or_default();
            no_write(
                refusal["code"].as_str().unwrap_or("approval_required"),
                format!(
                    "{} (approval_id {})",
                    refusal["detail"].as_str().unwrap_or_default(),
                    refusal["approval_id"].as_str().unwrap_or_default()
                ),
            )
        }
        Err(_) => no_write(
            "persistence_unavailable",
            "owner approval state is unavailable; nothing was created".into(),
        ),
    }
}

/// The hold an MCP call asked for (approval-wait: header
/// [`crate::approvals::APPROVAL_WAIT_HEADER`], sent only by façades cutex
/// opted in), bound to this connection and the caller's current runtime.
/// `None` answers `approval_required` at once, as before.
fn approval_waiter(
    request: &crate::agent_bus::agent_auth::BusRequest,
    stream: &TcpStream,
    invocation: &AgentManagementInvocation,
) -> Option<crate::approvals::Waiter> {
    use crate::agent_bus::mcp::{GENERATION_HEADER, THREAD_HEADER};
    let secs = crate::approvals::parse_wait_secs(
        request
            .headers
            .get(crate::approvals::APPROVAL_WAIT_HEADER)
            .map(String::as_str),
    )?;
    let thread = request.headers.get(THREAD_HEADER)?.clone();
    let generation: u64 = request.headers.get(GENERATION_HEADER)?.parse().ok()?;
    let turn = request
        .headers
        .get(crate::approvals::TURN_HEADER)
        .map(|turn| turn.trim().to_string())
        .filter(|turn| {
            !turn.is_empty() && turn.len() <= 200 && !turn.chars().any(char::is_control)
        });
    let peer = stream.try_clone().ok()?;
    let session = invocation.caller_cutex_session.as_str().to_string();
    let runtime = invocation.caller_runtime_agent_id.clone();
    let fence_thread = thread.clone();
    Some(crate::approvals::Waiter::new(
        secs,
        Some(thread),
        turn,
        Some(generation),
        move || connection_open(&peer),
        move || caller_still_current(&session, &runtime, generation, &fence_thread),
    ))
}

/// The client still waits for the answer: it sent its whole request and
/// reads, so a readable end of stream (or an error) means it went away.
fn connection_open(stream: &TcpStream) -> bool {
    if stream.set_nonblocking(true).is_err() {
        return true;
    }
    let mut byte = [0_u8; 1];
    let open = match stream.peek(&mut byte) {
        Ok(0) => false,
        Ok(_) => true,
        Err(error) => matches!(
            error.kind(),
            std::io::ErrorKind::WouldBlock | std::io::ErrorKind::Interrupted
        ),
    };
    let _ = stream.set_nonblocking(false);
    open
}

/// The runtime that asked is still the session's current one (same runtime
/// id, generation and thread; not retired). Checked once, before a holding
/// call uses an approval.
fn caller_still_current(session: &str, runtime: &str, generation: u64, thread: &str) -> bool {
    load_cutex_session_store_shared().is_ok_and(|store| {
        store.sessions.get(session).is_some_and(|record| {
            record.runtime_generation == generation
                && record.current_runtime_agent_id.as_deref() == Some(runtime)
                && record.app_server_thread_id() == Some(thread)
                && !crate::agent_management::agent_execution_blocked(&record)
        })
    })
}

/// Stand-in for a sparse request until it is resolved: carries its action and
/// project for early refusals. Never executed (the route resolves or refuses).
fn sparse_placeholder(
    sparse: &crate::agent_management::SparseAgentManagementRequest,
) -> AgentManagementRequest {
    AgentManagementRequest {
        schema: crate::agent_management::AgentManagementSchema::V1,
        action_id: sparse.action_id.clone(),
        project_id: sparse.project_id.clone(),
        operation: crate::agent_management::AgentOperation::QueryManaged,
    }
}

/// Additional fail-closed occurrence fence for the opt-in MCP adapter. Native
/// routes retain their existing contract; this grants no new principal/role.
/// For a per-agent credential the fenced session must also be the session the
/// credential was issued for.
pub(crate) fn validate_mcp_caller_fence(
    request: &crate::agent_bus::agent_auth::BusRequest,
    state: &Arc<Mutex<AgentBusState>>,
) -> anyhow::Result<Option<AgentManagementInvocation>> {
    validate_mcp_caller_fence_for(request, state, false).inspect_err(|error| {
        // Fixed fence diagnostics contain no request bodies or credentials.
        eprintln!("MCP current-runtime fence rejected: {error}");
    })
}

/// [`validate_mcp_caller_fence`]; `owned_sessions` also admits the current
/// runtime of an owned session (a quick chat: local-only, no Agent identity).
/// Only the browser fence passes true: a quick chat holds browser tools but
/// never the Agent Bus tools.
fn validate_mcp_caller_fence_for(
    request: &crate::agent_bus::agent_auth::BusRequest,
    state: &Arc<Mutex<AgentBusState>>,
    owned_sessions: bool,
) -> anyhow::Result<Option<AgentManagementInvocation>> {
    use crate::agent_bus::mcp::{GENERATION_HEADER, THREAD_HEADER};
    if !request.headers.contains_key(THREAD_HEADER)
        && !request.headers.contains_key(GENERATION_HEADER)
    {
        return Ok(None);
    }
    let thread = request
        .headers
        .get(THREAD_HEADER)
        .context("MCP thread missing")?;
    let generation: u64 = request
        .headers
        .get(GENERATION_HEADER)
        .context("MCP generation missing")?
        .parse()?;
    let sender = agent_management_sender(request, state)?;
    let roster = AgentBusState::roster(state, Some(sender.runtime_agent_id.as_str()))?
        .agents
        .get(sender.runtime_agent_id.as_str())
        .cloned()
        .context("MCP occurrence missing")?;
    let Some(record) = crate::session::store::unique_protocol_thread(thread)? else {
        anyhow::bail!("MCP native mapping absent or ambiguous");
    };
    let caller_cutex_session =
        crate::role_revision::CutexSessionId::new(record.cutex_session_id.clone())
            .map_err(|_| anyhow!("invalid durable identity"))?;
    if sender.roster_session_id != *thread
        || generation == 0
        || record.runtime_generation != generation
        || record.current_runtime_agent_id.as_deref() != Some(sender.runtime_agent_id.as_str())
        || crate::agent_management::agent_execution_blocked(&record)
        || (record.explicit_launch.is_some() && record.app_server_launch_claim_id.is_some())
        || !(persistent_agent_occurrence(&record, &roster)
            || (owned_sessions && owned_session_occurrence(&record, &roster)))
    {
        anyhow::bail!("MCP occurrence is not the current persistent runtime");
    }
    if let Some(principal) = request.agent() {
        if principal.cutex_session_id != record.cutex_session_id
            || principal.runtime_agent_id != sender.runtime_agent_id.as_str()
        {
            anyhow::bail!("MCP occurrence does not match the agent credential");
        }
    }
    Ok(Some(AgentManagementInvocation {
        caller_cutex_session,
        caller_runtime_agent_id: sender.runtime_agent_id.as_str().to_string(),
    }))
}

fn persistent_agent_occurrence(
    record: &crate::session::model::CutexSessionRecord,
    roster: &crate::agent_bus::model::AgentBusAgent,
) -> bool {
    use crate::agent_bus::model::AgentRegistrationClass::Persistent;
    record.agent_enabled && record.registration_class == Persistent && roster.registration_class == Persistent
}

/// An owned session (quick chat) registers local-only and stays local-only.
fn owned_session_occurrence(
    record: &crate::session::model::CutexSessionRecord,
    roster: &crate::agent_bus::model::AgentBusAgent,
) -> bool {
    record.is_owned_session()
        && roster.registration_class == crate::agent_bus::model::AgentRegistrationClass::LocalOnly
}

fn agent_management_sender(
    request: &crate::http::server::SimpleHttpRequest,
    state: &Arc<Mutex<AgentBusState>>,
) -> anyhow::Result<AgentManagementRosterSender> {
    let sender_id = request
        .headers
        .get("x-cutex-agent-id")
        .map(String::as_str)
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| anyhow!("Agent Management sender header is missing"))?;
    let runtime_agent_id = RuntimeAgentId::new(sender_id.to_string())
        .map_err(|_| anyhow!("Agent Management sender is invalid"))?;
    let roster = AgentBusState::roster(state, Some(sender_id))?
        .agents
        .get(sender_id)
        .cloned()
        .ok_or_else(|| anyhow!("Agent Management sender is not registered"))?;
    if roster.id != sender_id
        || !agent_is_local_to_bus(&roster, &current_host_name())
        || !crate::platform::process::process_is_running(roster.pid)
    {
        return Err(anyhow!("Agent Management sender is not current and local"));
    }
    let cutoff =
        now_epoch_secs().saturating_sub(crate::agent_bus::store::AGENT_BUS_STALE_HEARTBEAT_SECS);
    if roster.last_seen_epoch_secs < cutoff {
        return Err(anyhow!("Agent Management sender heartbeat is stale"));
    }
    let roster_session_id = roster
        .session_id
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| anyhow!("Agent Management sender has no durable session"))?;
    Ok(AgentManagementRosterSender {
        runtime_agent_id,
        roster_session_id,
    })
}

fn resolve_agent_management_invocation(
    sender: &AgentManagementRosterSender,
) -> Result<AgentManagementInvocation, AgentManagementInvocationError> {
    let store = crate::session::store::load_cutex_session_store_shared()
        .map_err(|_| AgentManagementInvocationError::PersistenceUnavailable)?;
    resolve_agent_management_invocation_from_store(sender, &store)
}

fn resolve_agent_management_invocation_from_store(
    sender: &AgentManagementRosterSender,
    store: &crate::session::model::CutexSessionStore,
) -> Result<AgentManagementInvocation, AgentManagementInvocationError> {
    // Bus session IDs are protocol thread IDs, not names or native Claude UUIDs.
    let mut matches = store.sessions.iter().filter(|(_, record)| {
        record.app_server_thread_id() == Some(sender.roster_session_id.as_str())
            || (record.claude_session.is_none()
                && record.cutex_session_id == sender.roster_session_id)
    });
    let (key, session) = matches
        .next()
        .ok_or(AgentManagementInvocationError::StaleRuntimeIdentity)?;
    if matches.next().is_some() || key != &session.cutex_session_id {
        return Err(AgentManagementInvocationError::StaleRuntimeIdentity);
    }
    if session.archive_state != crate::session::model::CutexSessionArchiveState::Active
        || session.current_runtime_agent_id.as_deref() != Some(sender.runtime_agent_id.as_str())
    {
        return Err(AgentManagementInvocationError::StaleRuntimeIdentity);
    }
    Ok(AgentManagementInvocation {
        caller_cutex_session: crate::role_revision::CutexSessionId::new(
            session.cutex_session_id.clone(),
        )
        .map_err(|_| AgentManagementInvocationError::StaleRuntimeIdentity)?,
        caller_runtime_agent_id: sender.runtime_agent_id.as_str().to_string(),
    })
}

/// Minimum spacing of durable-message redrives triggered by registration
/// refreshes. A new registration (unknown id, or a new process for it) always
/// redrives; each agent also refreshes every 30 s, and redriving on every
/// refresh re-read the whole durable message state and session store several
/// times a second with many agents (Linux host, 2026-10-09).
const REFRESH_REDRIVE_INTERVAL_SECS: u64 = 60;

static LAST_REFRESH_REDRIVE_EPOCH_SECS: AtomicU64 = AtomicU64::new(0);

fn registration_redrive_due(refresh: bool, now_epoch_secs: u64) -> bool {
    registration_redrive_due_at(&LAST_REFRESH_REDRIVE_EPOCH_SECS, refresh, now_epoch_secs)
}

fn registration_redrive_due_at(last: &AtomicU64, refresh: bool, now_epoch_secs: u64) -> bool {
    if !refresh {
        return true;
    }
    let previous = last.load(Ordering::Acquire);
    if now_epoch_secs >= previous && now_epoch_secs - previous < REFRESH_REDRIVE_INTERVAL_SECS {
        return false;
    }
    last.compare_exchange(
        previous,
        now_epoch_secs,
        Ordering::AcqRel,
        Ordering::Acquire,
    )
    .is_ok()
}

#[cfg(test)]
fn register_agent_with_reconciliation(
    state: &Arc<Mutex<AgentBusState>>,
    agent: AgentBusAgent,
    reconcile_registration_agent: impl FnOnce(&mut AgentBusAgent) -> anyhow::Result<()>,
    persist_registry: impl FnOnce(&AgentBusRegistry) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    register_agent_transaction(
        state,
        agent,
        |agent, commit| {
            reconcile_registration_agent(agent)?;
            commit(agent)?;
            Ok(RegistrationDisposition::Committed)
        },
        persist_registry,
    )?;
    Ok(())
}

fn register_agent_transaction(
    state: &Arc<Mutex<AgentBusState>>,
    mut agent: AgentBusAgent,
    reconcile_registration_agent: impl FnOnce(
        &mut AgentBusAgent,
        &mut RegistrationCommit<'_>,
    ) -> anyhow::Result<RegistrationDisposition>,
    persist_registry: impl FnOnce(&AgentBusRegistry) -> anyhow::Result<()>,
) -> anyhow::Result<RegistrationDisposition> {
    // Serialize registry publications and fence observers of this runtime,
    // but let unrelated heartbeats, polls and ACKs use their queues.
    #[cfg(feature = "stock-launch-test-hook")]
    crate::app_server::private_restart_phase("bus.register.lock.begin");
    let id = agent.id.clone();
    with_registry_writer(state, Some(&id), || {
        #[cfg(feature = "stock-launch-test-hook")]
        crate::app_server::private_restart_phase("bus.register.reconcile.begin");
        let mut committed = false;
        let mut persist_registry = Some(persist_registry);
        let mut commit = |candidate: &AgentBusAgent| {
            anyhow::ensure!(candidate.id == id, "registration changed runtime identity");
            let persist = persist_registry.take().context("registration roster commit called more than once")?;
            let mut snapshot = state.lock().map_err(|_| anyhow!("agent bus state lock poisoned"))?.registry_snapshot();
            snapshot.agents.insert(id.clone(), candidate.clone());
            persist(&snapshot)?;
            // Publish only this endpoint. Polling/heartbeat changes on other
            // entries since the snapshot must not get overwritten.
            state.lock().map_err(|_| anyhow!("agent bus state lock poisoned"))?
                .agents.insert(id.clone(), candidate.clone());
            committed = true;
            Ok(())
        };
        let disposition = reconcile_registration_agent(&mut agent, &mut commit)?;
        #[cfg(feature = "stock-launch-test-hook")]
        crate::app_server::private_restart_phase("bus.register.reconcile.end");
        anyhow::ensure!(
            committed == (disposition == RegistrationDisposition::Committed),
            "registration reconciliation returned an inconsistent commit disposition"
        );
        #[cfg(feature = "stock-launch-test-hook")]
        crate::app_server::private_restart_phase("bus.register.persist.end");
        Ok(disposition)
    })
}

fn unregister_agent_transaction(
    state: &Arc<Mutex<AgentBusState>>,
    id: &str,
    persist: impl FnOnce(&AgentBusRegistry) -> anyhow::Result<()>,
) -> anyhow::Result<bool> {
    with_registry_writer(state, Some(id), || {
        let snapshot = {
            let mut bus = state.lock().map_err(|_| anyhow!("agent bus state lock poisoned"))?;
            #[cfg(feature = "stock-launch-test-hook")]
            crate::app_server::private_restart_phase("bus.unregister.lock.acquired");
            if super::claude_occurrence::owned(&bus, id) { return Ok(false); }
            bus.messages.remove(id);
            if bus.agents.remove(id).is_none() { return Ok(false); }
            bus.registry_snapshot()
        };
        persist(&snapshot)?;
        Ok(true)
    })
}

fn poll_wait_duration(path: &str) -> Duration {
    query_value(path, "wait_ms")
        .or_else(|| query_value(path, "waitMs"))
        .and_then(|value| value.parse::<u64>().ok())
        .map(Duration::from_millis)
        .unwrap_or_default()
        .min(MAX_POLL_WAIT)
}

type PollResponse = (String, Vec<AgentBusMessage>, Option<crate::maintenance::DispatchPermit>);

/// Compare and (if needed) clone one queue under the same lock. The normal
/// poll path retains its long wait and destructive-poll compatibility.
fn poll_watermarked(
    state: &Arc<Mutex<AgentBusState>>, agent_id: &str, known: &str, recheck: bool,
) -> anyhow::Result<(String, AgentBusPollResponse)> {
    let (name, watermark, unchanged, polled) = {
        let mut state = AgentBusState::roster(state, Some(agent_id))?;
        let name = super::queue::touch_polling_agent(&mut state, agent_id, now_epoch_secs());
        let inbox = state.messages.get(agent_id);
        let watermark = inbox.map_or_else(|| "empty".into(), crate::agent_bus::store::AgentBusInbox::watermark);
        let unchanged = !recheck && known == watermark;
        let polled = if unchanged { Vec::new() } else { inbox.into_iter().flatten().cloned().collect() };
        (name, watermark, unchanged, polled)
    };
    let messages = claim_poll_messages(polled)?;
    Ok((name, AgentBusPollResponse { messages, watermark: Some(watermark), unchanged }))
}

pub fn start_maintenance_delivery(
    state: Arc<Mutex<AgentBusState>>,
    handlers: AgentBusRequestHandlers,
) -> anyhow::Result<()> {
    super::maintenance_delivery::start_job_worker(state, handlers.job_service_completion)
}

fn poll_agent_messages_with_wait(
    state: &Arc<Mutex<AgentBusState>>,
    agent_id: &str,
    ack_mode: bool,
    wait: Duration,
) -> anyhow::Result<PollResponse> {
    let deadline = Instant::now() + wait;
    loop {
        let signal = agent_bus_poll_signal();
        let observed_generation = *signal
            .generation
            .lock()
            .map_err(|_| anyhow!("agent bus poll signal lock poisoned"))?;
        let Some(dispatch) = crate::maintenance::reserve_background_dispatch()? else {
            // Legacy destructive polls cannot supply the canonical receipt.
            if !ack_mode {
                return Ok((agent_id.to_owned(), Vec::new(), None));
            }
            let Some(agent) = AgentBusState::roster(state, Some(agent_id))?
                .agents.get(agent_id).cloned() else {
                return Ok((agent_id.to_owned(), Vec::new(), None));
            };
            let (Some(recipient), Some(thread)) = (agent.cutex_session_id.as_deref(), agent.session_id.as_deref())
                else { return Ok((agent.name, Vec::new(), None)) };
            let (_, messages) = poll_messages(state, agent_id, true)?;
            for message in messages {
                if let Some(permit) = super::maintenance_delivery::reserve_current_message(
                    &message, recipient, agent_id, thread,
                )? {
                    return Ok((agent.name, vec![message], Some(permit)));
                }
            }
            return Ok((agent.name, Vec::new(), None));
        };
        let (name, messages) = poll_messages(state, agent_id, ack_mode)?;
        if !messages.is_empty() || wait.is_zero() || !agent_is_registered(state, agent_id)? {
            return Ok((name, messages, Some(dispatch)));
        }
        drop(dispatch);
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Ok((name, messages, None));
        }
        let generation = signal
            .generation
            .lock()
            .map_err(|_| anyhow!("agent bus poll signal lock poisoned"))?;
        if *generation != observed_generation {
            continue;
        }
        let (_generation, _wait_result) = signal
            .available
            .wait_timeout(generation, remaining)
            .map_err(|_| anyhow!("agent bus poll signal lock poisoned"))?;
    }
}

/// Peek, then (without `ack`) remove exactly the returned messages: a message
/// enqueued between the two locks stays queued for the next poll.
fn poll_messages(
    state: &Arc<Mutex<AgentBusState>>,
    agent_id: &str,
    ack_mode: bool,
) -> anyhow::Result<(String, Vec<AgentBusMessage>)> {
    let (agent_name, polled) = poll_agent_messages(state, agent_id, true, now_epoch_secs())?;
    let messages = claim_poll_messages(polled)?;
    if !ack_mode && !messages.is_empty() {
        let ids = messages
            .iter()
            .map(|message| message.id.as_str())
            .collect::<BTreeSet<_>>();
        let mut bus = state
            .lock()
            .map_err(|_| anyhow!("agent bus state lock poisoned"))?;
        if let Some(queue) = bus.messages.get_mut(agent_id) {
            queue.retain(|message| !ids.contains(message.id.as_str()));
        }
    }
    Ok((agent_name, messages))
}

fn claim_poll_messages(polled: Vec<AgentBusMessage>) -> anyhow::Result<Vec<AgentBusMessage>> {
    let mut messages = Vec::with_capacity(polled.len());
    for message in polled {
        if !crate::management::v2::incoming_review::claim_bus_poll(&message)? {
            messages.push(message);
        }
    }
    Ok(messages)
}

fn agent_is_registered(state: &Arc<Mutex<AgentBusState>>, agent_id: &str) -> anyhow::Result<bool> {
    AgentBusState::roster(state, Some(agent_id))
        .map(|state| state.agents.contains_key(agent_id))
        .map_err(|_| anyhow!("agent bus state lock poisoned"))
}

#[cfg(test)]
mod tests {
    mod director_dispatch_fixture {
        use crate as cutex;
        include!(concat!(env!("CARGO_MANIFEST_DIR"), "/src/director_address/dispatch_route_test_fixture.rs"));
    }

    #[test]
    fn pending_director_dispatches_do_not_read_display_state_for_offline_recipients() {
        use crate::director_address::management::{self as da, ExtensionStateStore};
        use crate::session::store::whole_store_copies_on_this_thread;
        use crate::store::metrics::measure;

        const TEST: &str = "agent_bus::server::tests::pending_director_dispatches_do_not_read_display_state_for_offline_recipients";
        if !director_dispatch_fixture::private_child(TEST) { return; }

        let seeded = director_dispatch_fixture::seed(512, None);
        let notices = std::sync::Arc::new(da::MemoryExtensionStore::default());
        da::set_default_store(notices.clone());
        assert!(da::pending_dispatches(|_| false).unwrap().is_empty());
        let (_, idle) = measure(|| da::pending_dispatches(|_| false).unwrap());
        let (_, render) = measure(|| crate::short_ids::display(director_dispatch_fixture::id(1).as_str()));
        assert!(render.sql_statements > 0, "the configured short ID path must hit the SQLite counter");
        notices.update(&mut |ext| { *ext = seeded.clone(); Ok(true) }).unwrap();

        let copies = whole_store_copies_on_this_thread();
        let (due, work) = measure(|| da::pending_dispatches(|_| false).unwrap());
        assert!(due.is_empty());
        assert_eq!(work.sql_statements, idle.sql_statements, "offline notices must add no display-state queries");
        assert_eq!(whole_store_copies_on_this_thread(), copies);
        assert_eq!(notices.read().unwrap(), seeded);
    }

    use super::*;
    use std::collections::{BTreeMap, BTreeSet};

    #[test]
    fn control_timing_metadata_has_only_fixed_labels() {
        assert_eq!(control_request_path(br#"{"tool":"agent_delegate","arguments":{"text":"private request"}}"#, false), ControlPath::McpAgentDelegate);
        assert_eq!(control_request_path(br#"{"operation":"create","spec":{"name":"private agent"}}"#, true), ControlPath::McpAgentCreate);
        assert_eq!(control_request_path(br#"{"operation":"restart"}"#, true), ControlPath::ControlOther);
        assert_eq!(control_request_path(br#"{"tool":"agent_list/private-id"}"#, false), ControlPath::Other);
        assert_eq!(control_request_path(b"invalid secret", false), ControlPath::ControlOther);
        assert_eq!(control_request_path(&vec![b'x'; 1024 * 1024 + 1], false), ControlPath::ControlOther);
    }

    #[test]
    fn control_timing_diagnostics_are_root_only_and_process_scoped() {
        let state = route_state();
        let agent = crate::agent_bus::agent_auth::agent_credential("route-token", "runtime-test", "cutex.test");
        for credential in [None, Some("wrong"), Some(agent.as_str()), Some("route-token")] {
            let auth = credential.map(|value| format!("Authorization: Bearer {value}\r\n")).unwrap_or_default();
            let raw = format!("GET /api/diagnostics/control HTTP/1.1\r\nHost: 127.0.0.1\r\n{auth}X-Cutex-Agent-Id: runtime-test\r\nConnection: close\r\n\r\n");
            let response = invoke_route(raw.into_bytes(), Arc::clone(&state));
            if credential == Some("route-token") {
                assert!(response.starts_with(b"HTTP/1.1 200 "));
                let body = http_json(&response);
                assert_eq!(body["scope"], "agent_bus_process");
                assert_eq!(body["asksStoreLocks"]["accounting"]["scope"], "process");
                assert_eq!(body["timing"]["scope"], "process");
            } else { assert!(!response.starts_with(b"HTTP/1.1 200 ")); }
        }
    }

    #[test]
    fn launch_results_carry_the_approved_after_wait_note_only_when_complete() {
        let note = serde_json::json!({"decision":"approved","waitedSecs":3,"approvalId":"a",
            "detail":"The owner approved this request after 3 s; it has been carried out."});
        let mut complete = serde_json::json!({"schema":"s","action_id":"x","outcome":{"status":"complete","receipt":{}}});
        attach_launch_approval_note(&mut complete, Some(note.clone()));
        assert_eq!(complete["approval"], note);
        assert_eq!(complete["detail"], note["detail"]);
        let mut refused = serde_json::json!({"schema":"s","action_id":"x","outcome":{"status":"no_write","code":"c","detail":"d"}});
        let before = refused.clone();
        attach_launch_approval_note(&mut refused, Some(note));
        assert_eq!(refused, before);
        let mut plain = before.clone();
        attach_launch_approval_note(&mut plain, None);
        assert_eq!(plain, before);
    }

    #[test]
    fn approval_hold_notices_a_caller_that_went_away() {
        use std::io::Write;
        let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let mut client = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (server, _) = listener.accept().unwrap();
        client.write_all(b"x").unwrap();
        // Unread request bytes still mean "waiting"; so does nothing to read.
        assert!(super::connection_open(&server));
        let mut byte = [0_u8; 1];
        std::io::Read::read_exact(&mut &server, &mut byte).unwrap();
        assert!(super::connection_open(&server));
        drop(client);
        let deadline = Instant::now() + Duration::from_secs(2);
        while super::connection_open(&server) {
            assert!(Instant::now() < deadline, "close never seen");
            std::thread::sleep(Duration::from_millis(10));
        }
        // The socket is blocking again for the answer.
        let mut server = server;
        assert!(server.write_all(b"").is_ok());
    }

    #[test]
    fn registration_refresh_redrive_is_rate_limited_but_new_registrations_are_not() {
        let last = AtomicU64::new(0);
        assert!(registration_redrive_due_at(&last, true, 1_000));
        assert!(!registration_redrive_due_at(&last, true, 1_001));
        assert!(!registration_redrive_due_at(&last, true, 1_059));
        // A new agent (or a new process for it) always redrives and does not
        // consume the refresh slot.
        assert!(registration_redrive_due_at(&last, false, 1_030));
        assert_eq!(last.load(Ordering::Acquire), 1_000);
        assert!(registration_redrive_due_at(&last, true, 1_060));
        assert!(!registration_redrive_due_at(&last, true, 1_100));
        // A clock step backwards does not block redrives forever.
        assert!(registration_redrive_due_at(&last, true, 500));
        assert!(!registration_redrive_due_at(&last, true, 520));
    }

    #[test]
    fn registration_io_leaves_other_queues_available_and_does_not_publish_failed_refresh() {
        let state = Arc::new(Mutex::new(AgentBusState::default()));
        for id in ["refresh", "other"] {
            state.lock().unwrap().agents.insert(id.to_owned(), test_agent(id));
        }
        let probe = || {
            let bus = state.try_lock().expect("registration held queue lock during I/O");
            assert_eq!(bus.agents["refresh"].pid, 42);
            assert!(bus.registry_busy());
            drop(bus);
            let (name, _) = poll_agent_messages(&state, "other", true, 1000).unwrap();
            assert_eq!(name, test_agent("other").name);
            assert_eq!(ack_agent_messages(&state, "other", &["unrelated".into()]).unwrap(), 0);
        };
        let mut refresh = test_agent("refresh");
        refresh.pid = 99;
        let result = register_agent_with_reconciliation(&state, refresh, |_| {
            probe();
            Ok(())
        }, |snapshot| {
            probe();
            assert_eq!(snapshot.agents["refresh"].pid, 99);
            anyhow::bail!("injected persistence failure")
        });
        assert!(result.unwrap_err().to_string().contains("injected persistence failure"));
        let bus = state.lock().unwrap();
        assert!(!bus.registry_busy());
        assert_eq!(bus.agents["refresh"].pid, 42);
        assert_eq!(bus.agents["other"].last_seen_epoch_secs, 1000);
    }

    #[test]
    fn unrelated_routes_and_prune_see_only_published_rows_during_registration() {
        use crate::agent_bus::routing::resolve_agent_target;
        use crate::agent_bus::store::prune_stale_agents_with_checker;

        let state = Arc::new(Mutex::new(AgentBusState::default()));
        let mut other = test_agent("other");
        other.last_seen_epoch_secs = 1000;
        {
            let mut bus = state.lock().unwrap();
            bus.agents.insert("refresh".into(), test_agent("refresh"));
            bus.agents.insert("other".into(), other);
        }
        let (entered, ready) = mpsc::channel();
        let (release, wait) = mpsc::channel();
        std::thread::scope(|scope| {
            let registering = state.clone();
            scope.spawn(move || {
                let pause = || {
                    entered.send(()).unwrap();
                    wait.recv_timeout(Duration::from_secs(5)).unwrap();
                };
                register_agent_with_reconciliation(&registering, test_agent("refresh"), |candidate| {
                    candidate.pid = 99;
                    candidate.name = "updated".into();
                    candidate.last_seen_epoch_secs = 1000;
                    pause();
                    Ok(())
                }, |snapshot| {
                    assert_eq!(snapshot.agents["refresh"].pid, 99);
                    pause();
                    Ok(())
                }).unwrap();
            });
            // Hold first the session reconciliation, then the registry write.
            for _ in 0..2 {
                ready.recv_timeout(Duration::from_secs(3)).unwrap();
                assert!(!prune_stale_agents_with_checker(&state, 1000, "host", |_| true).unwrap());
                assert_eq!(resolve_agent_target(&state, "other").unwrap(), "other");
                let bus = AgentBusState::roster(&state, None).unwrap();
                assert_eq!(bus.agents["refresh"].pid, 42);
                assert_eq!(bus.agents["refresh"].name, "refresh");
                drop(bus);
                release.send(()).unwrap();
            }
        });
        let bus = AgentBusState::roster(&state, None).unwrap();
        assert_eq!(bus.agents["refresh"].pid, 99);
        assert_eq!(bus.agents["refresh"].name, "updated");
    }

    #[test]
    fn registration_panic_releases_waiters_and_allows_the_next_publication() {
        let state = Arc::new(Mutex::new(AgentBusState::default()));
        let (entered, ready) = mpsc::channel();
        let (release, wait) = mpsc::channel();
        let (reading, started) = mpsc::channel();
        let (seen, observed) = mpsc::channel();
        std::thread::scope(|scope| {
            let registering = state.clone();
            let writer = scope.spawn(move || {
                register_agent_with_reconciliation(&registering, test_agent("target"), |_| {
                    entered.send(()).unwrap();
                    wait.recv_timeout(Duration::from_secs(5)).unwrap();
                    panic!("injected registration panic")
                }, |_| panic!("unreconciled registration persisted"))
            });
            ready.recv_timeout(Duration::from_secs(3)).unwrap();
            let reader = state.clone();
            scope.spawn(move || {
                reading.send(()).unwrap();
                seen.send(agent_is_registered(&reader, "target")).unwrap();
            });
            started.recv_timeout(Duration::from_secs(3)).unwrap();
            let early = observed.recv_timeout(Duration::from_millis(100));
            release.send(()).unwrap();
            assert!(matches!(early, Err(mpsc::RecvTimeoutError::Timeout)));
            assert!(writer.join().is_err());
            assert!(!observed.recv_timeout(Duration::from_secs(3)).unwrap().unwrap());
        });
        assert!(!state.lock().unwrap().registry_busy());
        register_agent_with_reconciliation(&state, test_agent("target"), |_| Ok(()), |_| Ok(())).unwrap();
        assert!(agent_is_registered(&state, "target").unwrap());
    }

    #[test]
    fn registration_fences_durable_id_and_formal_name_until_publication() {
        if crate::test_support::test_runs_in_private_home(
            "agent_bus::server::tests::registration_fences_durable_id_and_formal_name_until_publication",
        ) { return; }
        use crate::agent_bus::routing::{resolve_agent_target, resolve_agent_target_for_sender_with_sessions};

        const TARGET: &str = "cutex.018e0000-0000-7000-8000-0000a000037e";
        const OTHER: &str = "cutex.018e0000-0000-7000-8000-0000a000037f";
        const NATIVE: &str = "018e0000-0000-7000-8000-0000a000037e";
        const NAME: &str = "Juniper";
        let mut sessions = CutexSessionStore::default();
        let mut record = active_route_session(TARGET, NATIVE, "runtime-new", 1, 2);
        record.formal_agent_name = Some(NAME.into());
        record.registration_class = AgentRegistrationClass::Persistent;
        sessions.sessions.insert(TARGET.into(), record);
        sessions.sessions.insert(OTHER.into(), active_route_session(
            OTHER, "018e0000-0000-7000-8000-0000a000037f", "runtime-other", 1, 1,
        ));
        // Session reconciliation has committed. The roster still projects
        // the old endpoint, including its durable session as a native alias.
        crate::session::store::save_cutex_session_store(&sessions).unwrap();
        let state = Arc::new(Mutex::new(AgentBusState::default()));
        let mut old = active_route_roster("runtime-old", TARGET);
        old.cutex_session_id = Some(TARGET.into());
        state.lock().unwrap().agents.insert(old.id.clone(), old);
        let other = active_route_roster("runtime-other", "018e0000-0000-7000-8000-0000a000037f");
        state.lock().unwrap().agents.insert(other.id.clone(), other);
        let (entered, ready) = mpsc::channel();
        let (release, wait) = mpsc::channel();
        let (started, attempts) = mpsc::channel();
        let (done, results) = mpsc::channel();
        std::thread::scope(|scope| {
            let registering = state.clone();
            scope.spawn(move || {
                register_agent_with_reconciliation(&registering, active_route_roster("runtime-new", NATIVE),
                    |_| Ok(()), |_| {
                        entered.send(()).unwrap();
                        wait.recv_timeout(Duration::from_secs(10)).unwrap();
                        Ok(())
                    }).unwrap();
            });
            ready.recv_timeout(Duration::from_secs(3)).unwrap();
            for target in [TARGET, NAME, "supplied-record"] {
                let (reader, started, done) = (state.clone(), started.clone(), done.clone());
                let sessions = &sessions;
                scope.spawn(move || {
                    started.send(()).unwrap();
                    let result = if target == "supplied-record" {
                        resolve_agent_target_for_sender_with_sessions(&reader, TARGET, None, true, Some(sessions))
                    } else {
                        resolve_agent_target(&reader, target)
                    };
                    done.send((target, result)).unwrap();
                });
            }
            for _ in 0..3 { attempts.recv_timeout(Duration::from_secs(3)).unwrap(); }
            assert_eq!(resolve_agent_target(&state, OTHER).unwrap(), "runtime-other");
            let early = results.recv_timeout(Duration::from_millis(100));
            release.send(()).unwrap();
            assert!(matches!(early, Err(mpsc::RecvTimeoutError::Timeout)), "resolved before publication: {early:?}");
            for _ in 0..3 {
                let (target, result) = results.recv_timeout(Duration::from_secs(3)).unwrap();
                assert_eq!(result.unwrap(), "runtime-new", "wrong endpoint for {target}");
            }
        });
    }

    #[test]
    fn registration_fences_same_runtime_read_until_publication() {
        let state = Arc::new(Mutex::new(AgentBusState::default()));
        let (entered, ready) = mpsc::channel();
        let (release, wait) = mpsc::channel();
        let (attempt, started) = mpsc::channel();
        let (seen, observed) = mpsc::channel();
        std::thread::scope(|scope| {
            let registering = state.clone();
            scope.spawn(move || {
                register_agent_with_reconciliation(&registering, test_agent("target"), |_| Ok(()), |_| {
                    entered.send(()).unwrap();
                    wait.recv_timeout(Duration::from_secs(5)).unwrap();
                    Ok(())
                }).unwrap();
            });
            ready.recv_timeout(Duration::from_secs(3)).unwrap();
            let reader = state.clone();
            scope.spawn(move || {
                attempt.send(()).unwrap();
                seen.send(agent_is_registered(&reader, "target").unwrap()).unwrap();
            });
            started.recv_timeout(Duration::from_secs(3)).unwrap();
            let early = observed.recv_timeout(Duration::from_millis(100));
            release.send(()).unwrap();
            assert!(matches!(early, Err(mpsc::RecvTimeoutError::Timeout)));
            assert!(observed.recv_timeout(Duration::from_secs(3)).unwrap());
        });
    }

    #[test]
    fn registration_try_admission_defers_during_native_cycle_and_holds_until_roster_commit() {
        use crate::management::v2::session_coordination::{
            OperationLane, ReservationError,
        };

        let state = Arc::new(Mutex::new(AgentBusState::default()));
        let lane = Arc::new(OperationLane::new());
        let native_cycle = lane.reserve().expect("reserve native cycle");
        let started = Instant::now();
        let disposition = register_agent_transaction(
            &state,
            test_agent("target"),
            |_, _| match lane.try_lock() {
                Err(ReservationError::WouldBlock) => Ok(RegistrationDisposition::Deferred),
                other => panic!("busy registration must not be admitted: {other:?}"),
            },
            |_| panic!("deferred registration must not persist the roster"),
        )
        .expect("busy registration defers");
        assert_eq!(disposition, RegistrationDisposition::Deferred);
        assert!(started.elapsed() < Duration::from_millis(250));
        assert!(state.lock().expect("agent bus state").agents.is_empty());

        drop(native_cycle);
        let persist_probe = Arc::clone(&lane);
        let disposition = register_agent_transaction(
            &state,
            test_agent("target"),
            |agent, commit| {
                let _registration = lane.try_lock().expect("admit registration retry");
                commit(agent)?;
                Ok(RegistrationDisposition::Committed)
            },
            move |_| {
                assert_eq!(
                    persist_probe.try_lock().expect_err("reservation spans persistence"),
                    ReservationError::WouldBlock
                );
                Ok(())
            },
        )
        .expect("registration retry commits");
        assert_eq!(disposition, RegistrationDisposition::Committed);
        assert!(state
            .lock()
            .expect("agent bus state")
            .agents
            .contains_key("target"));
        assert!(lane.try_lock().is_ok(), "commit released the reservation");
    }

    #[test]
    fn external_grant_reply_hint_names_the_sender_and_listing_marks_grants() {
        const MEMBER: &str = "cutex.00000000-0000-0000-0000-0000000000a1";
        const EXTERNAL: &str = "cutex.00000000-0000-0000-0000-000000000005";
        let security = crate::config::agent_security::AgentSecurityConfig {
            external_agents: vec![crate::config::agent_security::ExternalAgentGrant {
                project: "alpha".into(),
                agent: EXTERNAL.into(),
            }],
            ..Default::default()
        };
        let boundary = crate::agent_bus::boundary::AgentBoundary::new(
            &security,
            [(MEMBER.to_string(), "alpha".to_string())]
                .into_iter()
                .collect(),
            Default::default(),
        );
        let mut listing = serde_json::json!({"agents": [
            {"cutex_session_id": MEMBER},
            {"cutex_session_id": EXTERNAL},
            {"cutex_session_id": null},
        ]});
        mark_external_grants(&mut listing, &boundary, MEMBER);
        assert!(listing["agents"][0].get("external_grant").is_none());
        assert_eq!(listing["agents"][1]["external_grant"], true);
        assert!(listing["agents"][2].get("external_grant").is_none());
    }

    #[test]
    fn directional_external_grants_do_not_authorize_fork_or_revert() {
        const MEMBER: &str = "cutex.00000000-0000-0000-0000-0000000000a1";
        const EXTERNAL: &str = "cutex.00000000-0000-0000-0000-000000000005";
        let security = crate::config::agent_security::AgentSecurityConfig {
            external_agents: vec![crate::config::agent_security::ExternalAgentGrant {
                project: "alpha".into(), agent: EXTERNAL.into(),
            }], ..Default::default()
        };
        let boundary = crate::agent_bus::boundary::AgentBoundary::new(&security,
            [(MEMBER.into(), "alpha".into())].into_iter().collect(), Default::default());
        for (caller, target) in [(MEMBER, EXTERNAL), (EXTERNAL, MEMBER)] {
            assert!(boundary.may_message(caller, target), "the directional grant is effective for messaging");
            let credential = crate::agent_bus::agent_auth::agent_credential("route-token", "runtime-external-grant", caller);
            for (method, params) in [("cutex/session/fork", serde_json::json!({})),
                ("cutex/session/history/revert", serde_json::json!({"beforeTurnId":"turn-1"}))] {
                let body = serde_json::json!({"requestId":"external-grant-gate","method":method,"params":params}).to_string();
                let path = format!("/v2/sessions/{target}/cutex/requests");
                let response = invoke_route(raw_route_request(&path, &credential, "runtime-external-grant", body.as_bytes()), route_state());
                assert!(response.starts_with(b"HTTP/1.1 403"), "{method}: {}", String::from_utf8_lossy(&response));
            }
        }
    }
    use std::fs;
    use std::io::{Read, Write};
    use std::net::Shutdown;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::mpsc;

    use crate::agent_bus::delivery::AgentDeliveryMode;
    use crate::agent_bus::model::AgentBusEnvelopeKind;
    use crate::agent_bus::model::AgentMessageKind;
    use crate::agent_bus::model::AgentRegistrationClass;
    use crate::session::archive::commit_retire;
    use crate::session::archive::record_has_runtime_claim;
    use crate::session::archive::validate_retire_preconditions;
    use crate::session::archive::CutexSessionArchiveError;
    use crate::session::model::CutexSessionRecord;
    use crate::session::model::CutexSessionStore;
    use crate::session::runtime_reconciliation::reconcile_cutex_session_store_for_registration;
    use crate::session::store::load_cutex_session_store_from_path;
    use crate::session::store::save_cutex_session_store_to_path;
    use crate::session::store::CutexSessionStoreRevisionConflict;

    #[test]
    fn poll_wait_duration_is_optional_and_bounded() {
        assert_eq!(
            poll_wait_duration("/api/messages/poll?agent_id=one"),
            Duration::ZERO
        );
        assert_eq!(
            poll_wait_duration("/api/messages/poll?wait_ms=2000"),
            Duration::from_secs(2)
        );
        assert_eq!(
            poll_wait_duration("/api/messages/poll?waitMs=60000"),
            MAX_POLL_WAIT
        );
    }

    #[test]
    fn target_resolution_errors_are_typed_4xx_and_internal_errors_remain_unmapped() {
        let state = Arc::new(Mutex::new(AgentBusState::default()));
        let target_error = crate::agent_bus::routing::resolve_agent_target_for_sender(
            &state,
            "cutex.018e0000-0000-7000-8000-0000a000037f",
            None,
            true,
        )
        .expect_err("unknown durable target");
        let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).expect("listener");
        let mut client =
            TcpStream::connect(listener.local_addr().expect("address")).expect("connect client");
        let (mut server, _) = listener.accept().expect("accept server");
        write_agent_target_resolution_error(&mut server, &target_error)
            .expect("target error should map")
            .expect("write target error");
        let mut response = Vec::new();
        client.read_to_end(&mut response).expect("read response");
        let response = String::from_utf8(response).expect("utf8 response");
        assert!(response.starts_with("HTTP/1.1 404 Not Found"));
        assert!(response.contains("\"code\":\"not_found\""));

        assert!(write_agent_target_resolution_error(
            &mut server,
            &anyhow::anyhow!("registry persistence unavailable"),
        )
        .is_none());
    }

    #[test]
    fn long_poll_wakes_when_a_message_is_enqueued() {
        let state = Arc::new(Mutex::new(AgentBusState::default()));
        state
            .lock()
            .expect("agent bus state")
            .agents
            .insert("target".to_string(), test_agent("target"));
        let poll_state = Arc::clone(&state);
        let started = Instant::now();
        let poller = std::thread::spawn(move || {
            poll_agent_messages_with_wait(&poll_state, "target", true, Duration::from_secs(1))
                .expect("long poll should complete")
        });

        std::thread::sleep(Duration::from_millis(25));
        state
            .lock()
            .expect("agent bus state")
            .messages
            .entry("target".to_string())
            .or_default()
            .push_back(AgentBusMessage {
                id: "message-1".to_string(),
                kind: AgentBusEnvelopeKind::Message,
                from: "sender".to_string(),
                to: "target".to_string(),
                from_cutex_session_id: None,
                to_cutex_session_id: None,
                content: "hello".to_string(),
                delivery_mode: AgentDeliveryMode::Passive,
                trigger_turn: false,
                created_at_epoch_secs: 1,
                sender_kind: AgentMessageKind::Agent,
                display_source: None,
                submit_mode: None,
                control_type: None,
                control_payload: None,
                external_action_id: None,
                external_message_id: None,
            });
        notify_agent_bus_message_available();

        let (_, messages, _) = poller.join().expect("long poll thread");
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].id, "message-1");
        assert!(started.elapsed() < Duration::from_millis(500));
    }

    #[test]
    fn long_poll_wakes_when_an_agent_is_unregistered() {
        let state = Arc::new(Mutex::new(AgentBusState::default()));
        state
            .lock()
            .expect("agent bus state")
            .agents
            .insert("target".to_string(), test_agent("target"));
        let poll_state = state.clone();
        let started = Instant::now();
        let poller = std::thread::spawn(move || {
            poll_agent_messages_with_wait(&poll_state, "target", true, Duration::from_secs(1))
                .expect("long poll should complete")
        });

        std::thread::sleep(Duration::from_millis(25));
        state
            .lock()
            .expect("agent bus state")
            .agents
            .remove("target");
        notify_agent_bus_message_available();

        let (_, messages, _) = poller.join().expect("long poll thread");
        assert!(messages.is_empty());
        assert!(started.elapsed() < Duration::from_millis(500));
    }

    #[test]
    fn retire_store_write_wins_before_new_registration_becomes_visible() {
        let (root, path) = initialized_session_store();
        let state = Arc::new(Mutex::new(AgentBusState::default()));
        let registration_state = Arc::clone(&state);
        let registration_path = path.clone();
        let (loaded_tx, loaded_rx) = mpsc::sync_channel(1);
        let (continue_tx, continue_rx) = mpsc::sync_channel(1);
        let registration = std::thread::spawn(move || {
            register_agent_with_reconciliation(
                &registration_state,
                test_agent("target"),
                move |agent| {
                    let mut store = load_cutex_session_store_from_path(&registration_path)?;
                    let reconciliation = reconcile_cutex_session_store_for_registration(
                        &mut store,
                        agent,
                        "host",
                        "2026-08-10T00:00:30Z",
                    )?;
                    assert!(reconciliation.store_fence_required);
                    assert!(reconciliation.outcome.is_some());
                    loaded_tx.send(()).expect("signal registration load");
                    continue_rx.recv().expect("continue registration save");
                    save_cutex_session_store_to_path(&registration_path, &store)
                },
                |_| Ok(()),
            )
        });

        loaded_rx.recv().expect("registration loaded old revision");
        let mut archive = load_cutex_session_store_from_path(&path).expect("load archive writer");
        let record = archive
            .sessions
            .get_mut("cutex.registration-race")
            .expect("archive record");
        commit_retire(record, 1, 0, true, "2026-08-10T00:01:00Z".to_string())
            .expect("commit retire winner");
        save_cutex_session_store_to_path(&path, &archive).expect("save retire winner");
        continue_tx.send(()).expect("release registration save");

        let error = registration
            .join()
            .expect("registration thread")
            .expect_err("stale registration reconciliation must fail");
        assert!(error
            .downcast_ref::<CutexSessionStoreRevisionConflict>()
            .is_some());
        assert!(state.lock().expect("agent bus state").agents.is_empty());
        let persisted = load_cutex_session_store_from_path(&path).expect("reload retired store");
        assert!(persisted
            .sessions
            .get("cutex.registration-race")
            .expect("persisted record")
            .is_retired());
        fs::remove_dir_all(root).expect("remove test store");
    }

    #[test]
    fn new_registration_store_write_wins_before_roster_visibility() {
        let (root, path) = initialized_session_store();
        let state = Arc::new(Mutex::new(AgentBusState::default()));
        let registration_state = Arc::clone(&state);
        let registration_path = path.clone();
        let (saved_tx, saved_rx) = mpsc::sync_channel(1);
        let (continue_tx, continue_rx) = mpsc::sync_channel(1);
        let (visible_tx, visible_rx) = mpsc::sync_channel(1);
        let registration = std::thread::spawn(move || {
            register_agent_with_reconciliation(
                &registration_state,
                test_agent("target"),
                move |agent| {
                    let mut store = load_cutex_session_store_from_path(&registration_path)?;
                    let reconciliation = reconcile_cutex_session_store_for_registration(
                        &mut store,
                        agent,
                        "host",
                        "2026-08-10T00:00:30Z",
                    )?;
                    assert!(reconciliation.store_fence_required);
                    assert!(reconciliation.outcome.is_some());
                    save_cutex_session_store_to_path(&registration_path, &store)?;
                    saved_tx.send(()).expect("signal registration save");
                    continue_rx.recv().expect("continue roster persistence");
                    Ok(())
                },
                move |_| {
                    visible_tx.send(()).expect("signal roster persistence");
                    Ok(())
                },
            )
        });

        saved_rx
            .recv()
            .expect("registration reconciliation saved first");
        assert!(matches!(
            visible_rx.try_recv(),
            Err(mpsc::TryRecvError::Empty)
        ));
        let persisted =
            load_cutex_session_store_from_path(&path).expect("load registration winner");
        let record = persisted
            .sessions
            .get("cutex.registration-race")
            .expect("registration record");
        assert_eq!(record.current_runtime_agent_id.as_deref(), Some("target"));
        assert!(matches!(
            validate_retire_preconditions(record, 1, 0),
            Err(CutexSessionArchiveError::StaleRevision {
                expected: 1,
                actual: 2
            })
        ));
        continue_tx.send(()).expect("release roster persistence");
        registration
            .join()
            .expect("registration thread")
            .expect("registration winner");
        visible_rx.recv().expect("roster persisted after release");
        assert!(state
            .lock()
            .expect("agent bus state")
            .agents
            .contains_key("target"));
        assert!(load_cutex_session_store_from_path(&path)
            .expect("reload active store")
            .sessions
            .get("cutex.registration-race")
            .expect("active record")
            .is_active());
        fs::remove_dir_all(root).expect("remove test store");
    }

    #[test]
    fn failed_refresh_reconciliation_preserves_prior_roster_entry() {
        let state = Arc::new(Mutex::new(AgentBusState::default()));
        state
            .lock()
            .expect("agent bus state")
            .agents
            .insert("target".to_string(), test_agent("target"));
        let mut refreshed = test_agent("target");
        refreshed.pid = 99;

        let error = register_agent_with_reconciliation(
            &state,
            refreshed,
            |_| anyhow::bail!("injected registration reconciliation failure"),
            |_| panic!("failed reconciliation must not persist the roster"),
        )
        .expect_err("refresh reconciliation must fail closed");

        assert!(error
            .to_string()
            .contains("registration reconciliation failure"));
        assert_eq!(
            state
                .lock()
                .expect("agent bus state")
                .agents
                .get("target")
                .expect("prior roster entry")
                .pid,
            42
        );
    }

    #[test]
    fn unregister_cannot_enter_between_registration_cas_and_roster_write() {
        let (root, path) = initialized_session_store();
        let state = Arc::new(Mutex::new(AgentBusState::default()));
        state
            .lock()
            .expect("agent bus state")
            .agents
            .insert("target".to_string(), test_agent("target"));
        let registration_state = Arc::clone(&state);
        let registration_path = path.clone();
        let (saved_tx, saved_rx) = mpsc::sync_channel(1);
        let (continue_tx, continue_rx) = mpsc::sync_channel(1);
        let (order_tx, order_rx) = mpsc::channel();
        let visible_order_tx = order_tx.clone();
        let registration = std::thread::spawn(move || {
            register_agent_with_reconciliation(
                &registration_state,
                test_agent("target"),
                move |agent| {
                    let mut store = load_cutex_session_store_from_path(&registration_path)?;
                    let reconciliation = reconcile_cutex_session_store_for_registration(
                        &mut store,
                        agent,
                        "host",
                        "2026-08-10T00:00:30Z",
                    )?;
                    assert!(reconciliation.store_fence_required);
                    assert!(reconciliation.outcome.is_some());
                    save_cutex_session_store_to_path(&registration_path, &store)?;
                    saved_tx.send(()).expect("signal refresh save");
                    continue_rx.recv().expect("continue roster write");
                    Ok(())
                },
                move |_| {
                    visible_order_tx
                        .send("visible")
                        .expect("record roster visibility");
                    Ok(())
                },
            )
        });

        saved_rx.recv().expect("refresh store CAS completed");
        let unregister_state = Arc::clone(&state);
        let (attempted_tx, attempted_rx) = mpsc::sync_channel(1);
        let unregister = std::thread::spawn(move || {
            attempted_tx.send(()).expect("signal unregister attempt");
            let removed = unregister_agent_transaction(&unregister_state, "target", |snapshot| {
                assert!(!snapshot.agents.contains_key("target"));
                Ok(())
            }).expect("unregister through the production writer fence");
            order_tx
                .send("unregistered")
                .expect("record unregister completion");
            removed
        });

        attempted_rx
            .recv()
            .expect("unregister attempted state lock");
        assert!(matches!(
            order_rx.try_recv(),
            Err(mpsc::TryRecvError::Empty)
        ));
        continue_tx.send(()).expect("release roster write");
        assert_eq!(order_rx.recv().expect("first ordered action"), "visible");
        registration
            .join()
            .expect("registration thread")
            .expect("refresh registration");
        assert_eq!(
            order_rx.recv().expect("second ordered action"),
            "unregistered"
        );
        assert!(unregister.join().expect("unregister thread"));
        assert!(state.lock().expect("agent bus state").agents.is_empty());
        assert!(load_cutex_session_store_from_path(&path)
            .expect("reload registration store")
            .sessions
            .get("cutex.registration-race")
            .expect("active record")
            .is_active());
        fs::remove_dir_all(root).expect("remove test store");
    }

    #[test]
    fn retired_session_rejects_matching_sessionless_registration() {
        let (root, path) = initialized_sessionless_store();
        let mut archive = load_cutex_session_store_from_path(&path).expect("load archive writer");
        let record = archive
            .sessions
            .get_mut("cutex.registration-race")
            .expect("archive record");
        commit_retire(record, 1, 0, true, "2026-08-10T00:01:00Z".to_string())
            .expect("commit retire winner");
        save_cutex_session_store_to_path(&path, &archive).expect("save retire winner");
        let state = Arc::new(Mutex::new(AgentBusState::default()));
        let registration_path = path.clone();
        let error = register_agent_with_reconciliation(
            &state,
            sessionless_test_agent("target"),
            move |agent| {
                let mut store = load_cutex_session_store_from_path(&registration_path)?;
                let reconciliation = reconcile_cutex_session_store_for_registration(
                    &mut store,
                    agent,
                    "host",
                    "2026-08-10T00:01:30Z",
                )?;
                if reconciliation.store_fence_required {
                    save_cutex_session_store_to_path(&registration_path, &store)?;
                }
                Ok(())
            },
            |_| panic!("retired registration must not persist roster"),
        )
        .expect_err("retired sessionless registration must fail");

        assert!(error.to_string().contains("retired cutex session"));
        assert!(state.lock().expect("agent bus state").agents.is_empty());
        assert!(load_cutex_session_store_from_path(&path)
            .expect("reload retired store")
            .sessions
            .get("cutex.registration-race")
            .expect("retired record")
            .is_retired());
        fs::remove_dir_all(root).expect("remove test store");
    }

    #[test]
    fn matching_sessionless_runtime_claim_wins_before_roster_write() {
        let (root, path) = initialized_sessionless_store();
        let mut stale_archive =
            load_cutex_session_store_from_path(&path).expect("load stale archive writer");
        let state = Arc::new(Mutex::new(AgentBusState::default()));
        let registration_state = Arc::clone(&state);
        let registration_path = path.clone();
        let (saved_tx, saved_rx) = mpsc::sync_channel(1);
        let (continue_tx, continue_rx) = mpsc::sync_channel(1);
        let (visible_tx, visible_rx) = mpsc::sync_channel(1);
        let registration = std::thread::spawn(move || {
            register_agent_with_reconciliation(
                &registration_state,
                sessionless_test_agent("target"),
                move |agent| {
                    let mut store = load_cutex_session_store_from_path(&registration_path)?;
                    let reconciliation = reconcile_cutex_session_store_for_registration(
                        &mut store,
                        agent,
                        "host",
                        "2026-08-10T00:00:30Z",
                    )?;
                    assert!(reconciliation.store_fence_required);
                    assert!(reconciliation.outcome.is_none());
                    save_cutex_session_store_to_path(&registration_path, &store)?;
                    saved_tx.send(()).expect("signal sessionless save");
                    continue_rx.recv().expect("continue roster write");
                    Ok(())
                },
                move |_| {
                    visible_tx.send(()).expect("signal roster persistence");
                    Ok(())
                },
            )
        });

        saved_rx.recv().expect("sessionless store fence saved");
        assert!(matches!(
            visible_rx.try_recv(),
            Err(mpsc::TryRecvError::Empty)
        ));
        let persisted = load_cutex_session_store_from_path(&path)
            .expect("load sessionless registration winner");
        let claimed = persisted
            .sessions
            .get("cutex.registration-race")
            .expect("claimed sessionless record");
        assert_eq!(claimed.current_runtime_agent_id.as_deref(), Some("target"));
        assert_eq!(claimed.runtime_generation, 1);
        assert!(record_has_runtime_claim(claimed));
        assert!(matches!(
            validate_retire_preconditions(claimed, 1, 0),
            Err(CutexSessionArchiveError::StaleRuntimeFence {
                expected: 0,
                actual: 1
            })
        ));
        let record = stale_archive
            .sessions
            .get_mut("cutex.registration-race")
            .expect("archive record");
        commit_retire(record, 1, 0, true, "2026-08-10T00:01:00Z".to_string())
            .expect("prepare stale retire");
        let error = save_cutex_session_store_to_path(&path, &stale_archive)
            .expect_err("registration store fence must stale retire writer");
        assert!(error
            .downcast_ref::<CutexSessionStoreRevisionConflict>()
            .is_some());
        continue_tx.send(()).expect("release roster write");
        registration
            .join()
            .expect("registration thread")
            .expect("sessionless registration winner");
        visible_rx.recv().expect("roster persisted after release");
        assert!(state
            .lock()
            .expect("agent bus state")
            .agents
            .contains_key("target"));
        assert!(load_cutex_session_store_from_path(&path)
            .expect("reload active store")
            .sessions
            .get("cutex.registration-race")
            .expect("active record")
            .is_active());
        fs::remove_dir_all(root).expect("remove test store");
    }

    fn initialized_session_store() -> (PathBuf, PathBuf) {
        let root = std::env::temp_dir().join(format!(
            "cutex-registration-retire-race-{}",
            uuid::Uuid::new_v4()
        ));
        let path = root.join("cutex-sessions.json");
        let mut store = CutexSessionStore::default();
        store.sessions.insert(
            "cutex.registration-race".to_string(),
            CutexSessionRecord::new_at(
                "cutex.registration-race".to_string(),
                Some("thread-1".to_string()),
                "host".to_string(),
                "/tmp".to_string(),
                None,
                "2026-08-10T00:00:00Z".to_string(),
            )
            .expect("session record"),
        );
        save_cutex_session_store_to_path(&path, &store).expect("save initial store");
        (root, path)
    }

    fn initialized_sessionless_store() -> (PathBuf, PathBuf) {
        let (root, path) = initialized_session_store();
        let mut store = load_cutex_session_store_from_path(&path).expect("load sessionless store");
        store
            .sessions
            .get_mut("cutex.registration-race")
            .expect("sessionless record")
            .last_runtime_agent_id = Some("target".to_string());
        save_cutex_session_store_to_path(&path, &store).expect("save sessionless runtime identity");
        (root, path)
    }

    fn active_route_session(
        cutex_session_id: &str,
        roster_session_id: &str,
        runtime_id: &str,
        revision: u64,
        generation: u64,
    ) -> CutexSessionRecord {
        let mut record = CutexSessionRecord::new_at(
            cutex_session_id.to_string(),
            Some(roster_session_id.to_string()),
            current_host_name(),
            format!("/tmp/{runtime_id}"),
            Some("orchid".to_string()),
            "2026-08-22T00:00:00Z".to_string(),
        )
        .expect("active route session");
        record.revision = revision;
        record.current_runtime_agent_id = Some(runtime_id.to_string());
        record.runtime_generation = generation;
        record.agent_enabled = true;
        record
    }

    fn active_route_roster(runtime_id: &str, roster_session_id: &str) -> AgentBusAgent {
        let mut roster = test_agent(runtime_id);
        roster.session_id = Some(roster_session_id.to_string());
        roster.host_id = Some(current_host_name());
        roster.pid = std::process::id();
        roster.last_seen_epoch_secs = now_epoch_secs();
        roster
    }

    #[test]
    fn pan_route_rejects_stale_disabled_and_nonpersistent_callers_before_service_access() {
        let _lock = crate::config::paths::test_home_env_lock();
        let previous = crate::config::instance::selected().unwrap();
        let root = std::env::temp_dir().join(format!("pan-caller-audit-{}", uuid::Uuid::new_v4()));
        crate::config::instance::set_test_selection(crate::config::instance::Selection::Custom(root.clone()));
        let runtime = "pan-audit-runtime";
        let session = "cutex.pan-audit";
        let thread = "018e0000-0000-7000-8000-0000b0009ae4";
        let state = route_state();
        let mut roster = active_route_roster(runtime, thread);
        roster.cutex_session_id = Some(session.into());
        roster.registration_class = AgentRegistrationClass::Persistent;
        state.lock().unwrap().agents.insert(runtime.into(), roster);
        let credential = crate::agent_bus::agent_auth::agent_credential("route-token", runtime, session);
        for case in ["stale", "disabled", "retired", "local-only", "thread-mismatch", "zero-generation"] {
            let mut record = active_route_session(session, thread, runtime, 1, 7);
            record.registration_class = AgentRegistrationClass::Persistent;
            match case {
                "stale" => record.current_runtime_agent_id = Some("replacement-runtime".into()),
                "disabled" => record.agent_enabled = false,
                "retired" => record.archive_state = crate::session::model::CutexSessionArchiveState::Retired,
                "local-only" => record.registration_class = AgentRegistrationClass::LocalOnly,
                "thread-mismatch" => record.codex_session_id = Some("different-thread".into()),
                "zero-generation" => record.runtime_generation = 0,
                _ => unreachable!(),
            }
            let mut sessions = crate::session::store::load_cutex_session_store().unwrap();
            sessions.sessions.insert(session.into(), record);
            crate::session::store::save_cutex_session_store(&sessions).unwrap();
            let response = invoke_route(raw_route_request(crate::pan::api::BUS_PATH,
                &credential, runtime, br#"{"operation":"status"}"#), state.clone());
            assert!(response.starts_with(b"HTTP/1.1 401 "), "{case}: {}", String::from_utf8_lossy(&response));
        }
        let mut sessions = crate::session::store::load_cutex_session_store().unwrap();
        let mut record = active_route_session(session,thread,runtime,1,7);
        record.registration_class = AgentRegistrationClass::Persistent;
        sessions.sessions.insert(session.into(),record);
        crate::session::store::save_cutex_session_store(&sessions).unwrap();
        let request = crate::agent_bus::agent_auth::BusRequest::authenticate(
            crate::http::server::SimpleHttpRequest {
                method:"POST".into(),path:crate::pan::api::BUS_PATH.into(),body:vec![],
                headers:std::collections::HashMap::from([
                    ("authorization".into(),format!("Bearer {credential}")),
                    ("x-cutex-agent-id".into(),runtime.into()),
                ]),
            }, Some("route-token")).unwrap();
        assert_eq!(authenticated_pan_caller(&request,&state),Some(crate::pan::Caller::agent(session)),
            "a current persistent agent remains admitted without MCP-only headers");
        crate::config::instance::set_test_selection(previous);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn agent_management_sender_discards_project_chat_groups() {
        let runtime_id = "runtime-director-r10";
        let roster_session_id = "018e0000-0000-7000-8000-0000b0009ae4";
        let mut roster = active_route_roster(runtime_id, roster_session_id);
        roster.groups = vec![
            "project:legacy-chat-label".to_string(),
            "project:automatic-routing-label".to_string(),
        ];
        let state = Arc::new(Mutex::new(AgentBusState::default()));
        state
            .lock()
            .unwrap()
            .agents
            .insert(runtime_id.to_string(), roster);
        let request = crate::http::server::SimpleHttpRequest {
            method: "POST".to_string(),
            path: "/api/agent-management/v1/actions".to_string(),
            headers: std::collections::HashMap::from([(
                "x-cutex-agent-id".to_string(),
                runtime_id.to_string(),
            )]),
            body: Vec::new(),
        };

        let sender = agent_management_sender(&request, &state).unwrap();
        assert_eq!(sender.runtime_agent_id.as_str(), runtime_id);
        assert_eq!(sender.roster_session_id, roster_session_id);
    }

    #[test]
    fn agent_management_caller_resolution_binds_current_runtime_to_durable_session() {
        let mut store = CutexSessionStore::default();
        let record = active_route_session(
            "cutex.director-r10",
            "018e0000-0000-7000-8000-0000b0009ae4",
            "runtime-director-r10",
            3,
            7,
        );
        store
            .sessions
            .insert(record.cutex_session_id.clone(), record);
        let sender = AgentManagementRosterSender {
            runtime_agent_id: RuntimeAgentId::new("runtime-director-r10").unwrap(),
            roster_session_id: "018e0000-0000-7000-8000-0000b0009ae4".to_string(),
        };
        let invocation = resolve_agent_management_invocation_from_store(&sender, &store).unwrap();
        assert_eq!(
            invocation.caller_cutex_session.as_str(),
            "cutex.director-r10"
        );
        assert_eq!(invocation.caller_runtime_agent_id, "runtime-director-r10");

        store
            .sessions
            .get_mut("cutex.director-r10")
            .unwrap()
            .current_runtime_agent_id = Some("superseded-runtime".to_string());
        assert_eq!(
            resolve_agent_management_invocation_from_store(&sender, &store),
            Err(AgentManagementInvocationError::StaleRuntimeIdentity)
        );
        let record = store.sessions.get_mut("cutex.director-r10").unwrap();
        record.current_runtime_agent_id = Some("runtime-director-r10".to_string());
        record.archive_state = crate::session::model::CutexSessionArchiveState::Retired;
        assert_eq!(
            resolve_agent_management_invocation_from_store(&sender, &store),
            Err(AgentManagementInvocationError::StaleRuntimeIdentity)
        );
    }

    #[test]
    fn claude_caller_uses_adapter_identity_and_rejects_ambiguous_or_old_runtime() {
        let thread = "018e0000-0000-7000-8000-0000b0009ae4";
        let mut record =
            active_route_session("cutex.claude-test", thread, "claude.connection", 1, 1);
        record.codex_session_id = None;
        record.claude_session = Some(serde_json::from_value(serde_json::json!({
            "deployment": {"python":"/fixture/python", "adapter_source":"/fixture/adapter",
                "claude_cli":"/fixture/claude", "claude_home":"/fixture/home", "tui_binary":"/fixture/tui"},
            "thread_id":thread, "state_dir":"/fixture/state", "model":"sonnet",
            "native_session_id":"different-native-uuid"
        })).unwrap());
        let mut store = CutexSessionStore::default();
        store
            .sessions
            .insert(record.cutex_session_id.clone(), record.clone());
        let mut sender = AgentManagementRosterSender {
            runtime_agent_id: RuntimeAgentId::new("claude.connection").unwrap(),
            roster_session_id: thread.into(),
        };
        assert_eq!(
            resolve_agent_management_invocation_from_store(&sender, &store)
                .unwrap()
                .caller_cutex_session
                .as_str(),
            "cutex.claude-test"
        );
        sender.roster_session_id = "different-native-uuid".into();
        assert!(resolve_agent_management_invocation_from_store(&sender, &store).is_err());
        sender.roster_session_id = thread.into();
        sender.runtime_agent_id = RuntimeAgentId::new("claude.old-connection").unwrap();
        assert!(resolve_agent_management_invocation_from_store(&sender, &store).is_err());
        sender.runtime_agent_id = RuntimeAgentId::new("claude.connection").unwrap();
        record.cutex_session_id = "cutex.duplicate".into();
        store
            .sessions
            .insert(record.cutex_session_id.clone(), record);
        assert!(resolve_agent_management_invocation_from_store(&sender, &store).is_err());
    }

    static ROUTE_MANAGEMENT_CALLS: AtomicUsize = AtomicUsize::new(0);
    static ROUTE_CHAT_CALLS: AtomicUsize = AtomicUsize::new(0);

    fn counted_noop_reconcile(_agent: &AgentBusAgent) -> anyhow::Result<()> {
        ROUTE_MANAGEMENT_CALLS.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    fn counted_unreachable_send(
        _state: &Arc<Mutex<AgentBusState>>,
        _request: AgentBusSendRequest,
    ) -> anyhow::Result<Value> {
        ROUTE_CHAT_CALLS.fetch_add(1, Ordering::SeqCst);
        anyhow::bail!("this route must not invoke chat/Management send")
    }

    fn counted_unreachable_agent_management(
        _state: &Arc<Mutex<AgentBusState>>,
        _invocation: AgentManagementInvocation,
        _request: AgentManagementRequest,
    ) -> anyhow::Result<Value> {
        anyhow::bail!("this route must not invoke Agent Management")
    }

    /// Handlers for route tests that must not reach chat send, Agent
    /// Management or the Job Service lane.
    fn route_test_handlers() -> AgentBusRequestHandlers {
        AgentBusRequestHandlers {
            personal_assistant_project_activity: |_| anyhow::bail!("unused project activity fixture"),
            pa_read_image_capability: |_,_,_| ImageCapability::RuntimeUnsupported,
            personal_assistant_runtime_status: |_| Ok(None),
            pa_management_context: || unreachable!("unused PA settings fixture"),
            personal_assistant_director_runtime: |_,_| anyhow::bail!("unused PA Director runtime fixture"),
            plan_pa_project_director: |_, _, _, _| anyhow::bail!("unused PA project Director planner"),
            personal_assistant_standalone_archive: |_, _| anyhow::bail!("unused PA standalone archive"),
            personal_assistant_project_helper: |_,_,_| anyhow::bail!("unused PA helper fixture"),
            reconcile_registration_agent: |agent, commit, _| {
                counted_noop_reconcile(agent)?;
                commit(agent)?;
                Ok(RegistrationDisposition::Committed)
            },
            reconcile_agent: counted_noop_reconcile,
            redrive_ordinary_messages: |_| Ok(0),
            send_payload_response: counted_unreachable_send,
            agent_management: counted_unreachable_agent_management,
            member_settings: |_,_| panic!("unexpected member settings"),
            automatic_managed_online: |_, _| anyhow::bail!("unexpected automatic online"),
            managed_archive: |_, _| panic!("unexpected managed archive"),
            job_service_completion: |_, _, _| anyhow::bail!("unreachable Job Service submit"),
            job_service_completion_query: |_, _| anyhow::bail!("unreachable Job Service query"),
            management_start_acked: |_, _| {},
        }
    }

    fn deferred_registration(
        _agent: &mut AgentBusAgent,
        _commit: &mut RegistrationCommit<'_>,
        ready_reconnect: Option<&super::super::ready_reconnect::ReadyReconnect>,
    ) -> anyhow::Result<RegistrationDisposition> {
        assert!(ready_reconnect.is_none());
        Ok(RegistrationDisposition::Deferred)
    }

    #[test]
    fn deferred_registration_is_retryable_conflict_with_no_roster_write() {
        let state = route_state();
        let before = route_no_write_observer(&state);
        let mut handlers = route_test_handlers();
        handlers.reconcile_registration_agent = deferred_registration;
        let mut body = serde_json::json!({
            "id": "runtime-deferred",
            "name": "runtime-deferred",
            "sessionId": "018e0000-0000-7000-8000-0000b0009ae4",
            "profile": "default",
            "cwd": "/tmp",
            "pid": 42,
            "hostId": "host",
            "groups": [],
            "registrationClass": "persistent"
        });
        for ticket in [None, Some(uuid::Uuid::new_v4())] {
            if let Some(ticket) = ticket {
                body["readyReconnectTicket"] = serde_json::json!(ticket);
            }
            let response = invoke_route_with_handlers(
                raw_route_request(
                    "/api/agents/register",
                    "route-token",
                    "runtime-deferred",
                    &serde_json::to_vec(&body).unwrap(),
                ),
                Arc::clone(&state),
                handlers,
            );
            assert!(response.starts_with(b"HTTP/1.1 409 Conflict\r\n"));
            let value = http_json(&response);
            assert_eq!(value["ok"], false);
            assert_eq!(value["error"]["code"], "registration_busy");
            assert_route_no_write_observer(&state, &before, "deferred registration");
        }
    }

    /// In-memory bus state of a route test (no Task Service or other store).
    mod archive_bus_http_tests { include!("archive_bus_http_tests.rs"); }
    mod receipt_preflight_http_tests { include!("receipt_preflight_http_tests.rs"); }
    mod native_child_http_tests { include!("native_child_http_tests.rs"); }
    #[cfg(feature = "external-subagents")]
    mod external_subagents_http_tests { include!("../external_subagents/integration/bus_tests.rs"); }
    mod personal_assistants_http_tests { include!("personal_assistants_http_tests.rs"); }

    fn route_state() -> Arc<Mutex<AgentBusState>> {
        Arc::new(Mutex::new(AgentBusState::default()))
    }

    #[test]
    fn member_settings_refuses_a_bridge_request_without_a_live_occurrence() {
        let state = route_state();
        let reply = invoke_route_with_handlers(
            raw_route_request(
                crate::management::v2::member_settings::BUS_PATH, "route-token", "runtime-director",
                br#"{"action_id":"trial","target":"cutex.worker","serviceTier":"priority"}"#,
            ), state, route_test_handlers(),
        );
        assert_eq!(http_json(&reply)["code"], "unauthorized");
    }

    #[test]
    fn automatic_managed_online_route_requires_root_and_passes_only_internal_context() {
        let body=serde_json::json!({"ask_id":"delegation-1","target":"cutex.worker",
            "controller":"cutex.director","reserved_at":"2026-11-05T00:00:00Z"}).to_string();
        let mut handlers=route_test_handlers();
        handlers.automatic_managed_online=|_,context| {
            assert_eq!(context.ask_id,"delegation-1");
            assert_eq!(context.controller,"cutex.director");
            Ok(serde_json::json!({"internal":true}))
        };
        let path="/api/internal/asks/managed-online";
        let call=|token:&str|invoke_route_with_handlers(
            raw_route_request(path,token,"runtime-director",body.as_bytes()),route_state(),handlers);
        assert!(!call("wrong").starts_with(b"HTTP/1.1 200"));
        let agent=crate::agent_bus::agent_auth::agent_credential("route-token","runtime-director","cutex.director");
        assert!(call(&agent).starts_with(b"HTTP/1.1 403"));
        assert_eq!(http_json(&call("route-token"))["internal"],true);
    }

    #[test]
    fn browser_live_fence_http_requires_current_live_local_persistent_runtime() {
        use crate::config::instance::{Selection,set_test_selection};
        let previous=crate::config::instance::selected().unwrap();let path=std::env::temp_dir().join(format!("browser-fence-http-{}",uuid::Uuid::new_v4()));set_test_selection(Selection::Custom(path.clone()));
        let session="cutex.browser-fence";let thread="018e0000-0000-7000-8000-0000b0009ae4";let runtime="browser-runtime";
        let mut record=active_route_session(session,thread,runtime,1,7);record.registration_class=AgentRegistrationClass::Persistent;
        let mut store=CutexSessionStore::default();store.sessions.insert(session.into(),record);crate::session::store::save_cutex_session_store(&store).unwrap();
        let state=route_state();let valid=active_route_roster(runtime,thread);state.lock().unwrap().agents.insert(runtime.into(),valid.clone());
        let credential=crate::agent_bus::agent_auth::agent_credential("route-token",runtime,session);
        let call=|token:&str,thread_header:&str,generation:u64,body:&str| {
            let raw=format!("POST {} HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer {token}\r\nX-Cutex-Agent-Id: {runtime}\r\nX-Cutex-Mcp-Thread-Id: {thread_header}\r\nX-Cutex-Mcp-Generation: {generation}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",crate::agent_bus::agent_auth::BROWSER_FENCE_PATH,body.len());
            invoke_route(raw.into_bytes(),Arc::clone(&state))
        };
        let response=call(&credential,thread,7,"{}");assert!(response.starts_with(b"HTTP/1.1 200 "),"fixture response: {}",String::from_utf8_lossy(&response));assert_eq!(http_json(&response)["runtimeGeneration"],7);
        // The fence is read-only: observing it must not refresh heartbeat.
        assert_eq!(state.lock().unwrap().agents[runtime].last_seen_epoch_secs,valid.last_seen_epoch_secs);
        for (token,header,generation,body) in [("route-token",thread,7,"{}"),(&credential,"old-thread",7,"{}"),(&credential,thread,6,"{}"),(&credential,thread,7,"{\"runtimeGeneration\":7}")] {assert!(call(token,header,generation,body).starts_with(b"HTTP/1.1 403 "));}
        for invalid in 0..4 {
            let mut roster=valid.clone();match invalid{0=>roster.pid=u32::MAX,1=>roster.last_seen_epoch_secs=0,2=>roster.host_id=Some("unrelated-remote-host".into()),_=>roster.registration_class=AgentRegistrationClass::Ephemeral};state.lock().unwrap().agents.insert(runtime.into(),roster);
            assert!(call(&credential,thread,7,"{}").starts_with(b"HTTP/1.1 403 "),"negative {invalid}");
        }
        state.lock().unwrap().agents.insert(runtime.into(),valid);
        let mut stored=crate::session::store::load_cutex_session_store().unwrap();stored.sessions.get_mut(session).unwrap().current_runtime_agent_id=Some("replacement".into());crate::session::store::save_cutex_session_store(&stored).unwrap();assert!(call(&credential,thread,7,"{}").starts_with(b"HTTP/1.1 403 "));
        set_test_selection(previous);let _=std::fs::remove_dir_all(path);
    }

    #[test]
    fn browser_fence_admits_a_quick_chat_runtime_but_other_mcp_routes_do_not() {
        use crate::config::instance::{Selection,set_test_selection};
        let previous=crate::config::instance::selected().unwrap();let path=std::env::temp_dir().join(format!("browser-fence-owned-{}",uuid::Uuid::new_v4()));set_test_selection(Selection::Custom(path.clone()));
        let session="cutex.quick-chat";let thread="018e0000-0000-7000-8000-0000b0009ae5";let runtime="stock.quick-chat";
        // A quick chat: owned session, local-only, no Agent identity.
        let mut record=active_route_session(session,thread,runtime,1,3);
        record.agent_enabled=false;record.registration_class=AgentRegistrationClass::LocalOnly;
        record.explicit_launch=Some(crate::agent_management::ExplicitLaunchContract{version:999,migration_action_id:None,native_id:thread.into(),native_home:"/unavailable".into(),bundle_manifest:"/unavailable/bundle".into(),bundle_sha256:crate::role_revision::Sha256::new("a".repeat(64)).unwrap()});
        assert!(record.is_owned_session());
        let mut store=CutexSessionStore::default();store.sessions.insert(session.into(),record);crate::session::store::save_cutex_session_store(&store).unwrap();
        let state=route_state();let mut roster=active_route_roster(runtime,thread);roster.registration_class=AgentRegistrationClass::LocalOnly;state.lock().unwrap().agents.insert(runtime.into(),roster.clone());
        let credential=crate::agent_bus::agent_auth::agent_credential("route-token",runtime,session);
        let call=|path:&str,body:&str| {
            let raw=format!("POST {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer {credential}\r\nX-Cutex-Agent-Id: {runtime}\r\nX-Cutex-Mcp-Thread-Id: {thread}\r\nX-Cutex-Mcp-Generation: 3\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len());
            invoke_route(raw.into_bytes(),Arc::clone(&state))
        };
        let response=call(crate::agent_bus::agent_auth::BROWSER_FENCE_PATH,"{}");
        assert!(response.starts_with(b"HTTP/1.1 200 "),"owned fence: {}",String::from_utf8_lossy(&response));
        assert_eq!(http_json(&response)["cutexSessionId"],session);
        // Delegation tools stay closed to a quick chat.
        let asks=call(crate::asks::tools::PATH,r#"{"tool":"agent_list","arguments":{}}"#);
        assert_eq!(http_json(&asks)["code"],"unauthorized","{}",String::from_utf8_lossy(&asks));
        // A local-only roster entry of an agent-enabled session is no quick chat.
        let mut stored=crate::session::store::load_cutex_session_store().unwrap();stored.sessions.get_mut(session).unwrap().agent_enabled=true;crate::session::store::save_cutex_session_store(&stored).unwrap();
        assert!(call(crate::agent_bus::agent_auth::BROWSER_FENCE_PATH,"{}").starts_with(b"HTTP/1.1 403 "));
        stored.sessions.get_mut(session).unwrap().agent_enabled=false;stored.sessions.get_mut(session).unwrap().archive_state=crate::session::model::CutexSessionArchiveState::Retired;crate::session::store::save_cutex_session_store(&stored).unwrap();
        assert!(call(crate::agent_bus::agent_auth::BROWSER_FENCE_PATH,"{}").starts_with(b"HTTP/1.1 403 "));
        set_test_selection(previous);let _=std::fs::remove_dir_all(path);
    }

    #[test]
    fn owner_queue_routes_list_and_withdraw_with_the_root_token_only() {
        let state = route_state();
        let enqueue = |target: &str, content: &str| {
            crate::agent_bus::queue::enqueue_agent_bus_message_once(
                &state,
                "sender",
                target,
                "target-name",
                content,
                AgentBusEnvelopeKind::Message,
                AgentDeliveryMode::AfterTurn,
                AgentMessageKind::Agent,
                None,
                None,
                None,
                None,
                None,
                None,
                1,
            )
            .unwrap()
            .record
            .id
        };
        let complete_text = "完整消息 🦀\n".repeat(100);
        let stuck = enqueue("runtime-withdraw-a", &complete_text);
        let kept = enqueue("runtime-withdraw-a", "kept");
        let get = |token: Option<&str>| {
            let auth = token
                .map(|token| format!("Authorization: Bearer {token}\r\n"))
                .unwrap_or_default();
            format!(
                "GET /api/messages/queued HTTP/1.1\r\nHost: 127.0.0.1\r\n{auth}Connection: close\r\n\r\n"
            )
            .into_bytes()
        };
        let unauthenticated = invoke_route(get(None), Arc::clone(&state));
        // Rejected (no root credential): never a listing.
        assert!(!unauthenticated.starts_with(b"HTTP/1.1 200"));
        let wrong = invoke_route(get(Some("nope")), Arc::clone(&state));
        assert!(!wrong.starts_with(b"HTTP/1.1 200"));
        let listed = http_json(&invoke_route(get(Some("route-token")), Arc::clone(&state)));
        let ids = listed["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|m| m["agentId"] == "runtime-withdraw-a")
            .map(|m| m["messageId"].as_str().unwrap().to_string())
            .collect::<std::collections::BTreeSet<_>>();
        // Same creation second: ordered by (random) message id.
        assert_eq!(ids, [stuck.clone(), kept.clone()].into_iter().collect());

        let content_request = |credential: Option<&str>, id: &str| {
            let auth = credential.map(|token| format!("Authorization: Bearer {token}\r\n")).unwrap_or_default();
            format!("GET /api/messages/content?messageId={id} HTTP/1.1\r\nHost: 127.0.0.1\r\n{auth}Connection: close\r\n\r\n").into_bytes()
        };
        assert!(!invoke_route(content_request(None, &stuck), Arc::clone(&state)).starts_with(b"HTTP/1.1 200"));
        assert!(!invoke_route(content_request(Some("wrong"), &stuck), Arc::clone(&state)).starts_with(b"HTTP/1.1 200"));
        let full = http_json(&invoke_route(content_request(Some("route-token"), &stuck), Arc::clone(&state)));
        assert_eq!(full["text"], complete_text);
        let absent = http_json(&invoke_route(content_request(Some("route-token"), "missing"), Arc::clone(&state)));
        assert!(absent["text"].is_null());
        assert_eq!(state.lock().unwrap().messages["runtime-withdraw-a"].len(), 2, "content reads never dequeue");

        let body =
            serde_json::json!({"messageIds": [stuck.clone()], "reason": "owner"}).to_string();
        let post = format!(
            "POST /api/messages/withdraw HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer route-token\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
        .into_bytes();
        let withdrawn = http_json(&invoke_route(post, Arc::clone(&state)));
        assert_eq!(withdrawn["ok"], true);
        assert_eq!(
            withdrawn["withdrawn"],
            serde_json::json!([{"agentId": "runtime-withdraw-a", "messageId": stuck}])
        );
        let queue = state.lock().unwrap().messages["runtime-withdraw-a"].clone();
        assert_eq!(queue.len(), 1);
        assert_eq!(queue[0].id, kept);
    }

    #[test]
    fn watermarked_ack_poll_skips_unchanged_passive_batches_and_audit() {
        if crate::test_support::test_runs_in_private_home(
            "agent_bus::server::tests::watermarked_ack_poll_skips_unchanged_passive_batches_and_audit",
        ) { return; }
        let enqueue = |state: &Arc<Mutex<AgentBusState>>, target: &str, text: &str| {
            crate::agent_bus::queue::enqueue_agent_bus_message_once(
                state, "sender", target, target, text, AgentBusEnvelopeKind::Message,
                AgentDeliveryMode::Passive, AgentMessageKind::Agent, None, None, None, None, None, None, 1,
            ).unwrap().record.id
        };
        let poll = |state: &Arc<Mutex<AgentBusState>>, known: &str, recheck: bool| {
            let raw = format!("GET /api/messages/poll?agent_id=target&ack=1&wait_ms=0&watermark={known}&recheck={recheck} HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer route-token\r\nConnection: close\r\n\r\n");
            serde_json::from_value::<AgentBusPollResponse>(http_json(&invoke_route(raw.into_bytes(), Arc::clone(state)))).unwrap()
        };
        let state = route_state();
        let first = enqueue(&state, "target", "passive");
        let initial = poll(&state, "", true);
        let known = initial.watermark.as_deref().unwrap();
        assert_eq!(initial.messages[0].id, first);
        assert_eq!(initial.messages[0].delivery_mode, AgentDeliveryMode::Passive);

        enqueue(&state, "other", "unrelated");
        for _ in 0..4 {
            let skipped = poll(&state, known, false);
            assert!(skipped.unchanged && skipped.messages.is_empty());
        }
        let recheck = poll(&state, known, true);
        assert!(!recheck.unchanged);
        assert_eq!(recheck.messages[0].id, first);
        assert_eq!(state.lock().unwrap().messages["target"].len(), 1);

        let second = enqueue(&state, "target", "new");
        let changed = poll(&state, known, false);
        assert_ne!(changed.watermark, initial.watermark);
        assert_eq!(changed.messages.iter().map(|message| message.id.as_str()).collect::<Vec<_>>(), [first.as_str(), second.as_str()]);
        let audit = std::fs::read_to_string(crate::agent_bus::audit::agent_bus_audit_log_path().unwrap()).unwrap();
        let polls = audit.lines().map(|line| serde_json::from_str::<Value>(line).unwrap())
            .filter(|line| line["event"] == "polled" && line["agent_id"] == "target").collect::<Vec<_>>();
        assert_eq!(polls.len(), 2, "{audit}");
        assert!(polls.iter().all(|line| line.get("suppressed_repeats").is_none()), "{audit}");

        assert_eq!(ack_agent_messages(&state, "target", &[first]).unwrap(), 1);
        let after_ack = poll(&state, changed.watermark.as_deref().unwrap(), false);
        assert_eq!(after_ack.messages[0].id, second);
        let restarted = route_state();
        restarted.lock().unwrap().messages.entry("target".into()).or_default()
            .push_back(after_ack.messages[0].clone());
        let recovered = poll(&restarted, after_ack.watermark.as_deref().unwrap(), false);
        assert_eq!(recovered.messages[0].id, second);
        assert_ne!(recovered.watermark, after_ack.watermark);
    }

    #[test]
    fn watermarked_poll_blocks_held_and_abandoned_incoming_messages() {
        if crate::test_support::test_runs_in_private_home(
            "agent_bus::server::tests::watermarked_poll_blocks_held_and_abandoned_incoming_messages",
        ) { return; }
        use crate::management::v2::agent_bus_state::{agent_bus_message_repository, AgentBusQueuedMessage};
        use crate::management::v2::incoming_review::{Decision, HoldRequest, ItemRequest, Mode, NoteAuthor, Sender, Store};

        let session = "cutex.watermarked-target";
        let store = Store::open_default().unwrap();
        store.set_hold(session, &HoldRequest {
            mode: Mode::Sender, expected_revision: store.hold(session).unwrap().revision,
            sender: Some(Sender {
                host_id: crate::asks::routing_policy::integration::local_host_id(),
                subject_id: "cutex.held-sender".into(),
            }), action_id: "hold-sender".into(),
        }).unwrap();
        let state = route_state();
        for (id, from) in [("to-hold", "cutex.held-sender"), ("visible", "cutex.other-sender")] {
            let message = AgentBusMessage {
                id: id.into(), kind: AgentBusEnvelopeKind::Message, from: from.into(), to: "target".into(),
                from_cutex_session_id: Some(from.into()), to_cutex_session_id: Some(session.into()),
                content: id.into(), delivery_mode: AgentDeliveryMode::Passive, trigger_turn: false,
                created_at_epoch_secs: 1, sender_kind: AgentMessageKind::Agent, display_source: None,
                submit_mode: None, control_type: None, control_payload: None, external_action_id: None,
                external_message_id: None,
            };
            agent_bus_message_repository().unwrap().record_queued(AgentBusQueuedMessage {
                owner_cutex_session_id: session.into(), message_id: id.into(),
                from_cutex_session_id: Some(from.into()), to_cutex_session_id: session.into(),
                from_runtime_agent_id: None, to_runtime_agent_id: Some("target".into()),
                delivery_mode: "passive".into(), content: id.into(), queued_at: Utc::now(),
                canonical_envelope: message.clone(), semantic_sha256: crate::role_revision::sha256_bytes(id.as_bytes()).as_str().into(),
            }).unwrap();
            state.lock().unwrap().messages.entry("target".into()).or_default().push_back(message);
        }
        let poll = |known: &str, recheck: bool| {
            let raw = format!("GET /api/messages/poll?agent_id=target&ack=1&wait_ms=0&watermark={known}&recheck={recheck} HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer route-token\r\nConnection: close\r\n\r\n");
            serde_json::from_value::<AgentBusPollResponse>(http_json(&invoke_route(raw.into_bytes(), Arc::clone(&state)))).unwrap()
        };
        let initial = poll("empty", false);
        assert_eq!(initial.messages.iter().map(|message| message.id.as_str()).collect::<Vec<_>>(), ["visible"]);
        let (items, _) = store.page(session, 0, 10).unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0]["inputId"], "to-hold");
        store.decide(session, &ItemRequest {
            input_id: "to-hold".into(), expected_revision: items[0]["revision"].as_str().unwrap().into(),
            action_id: "abandon".into(), decision: Decision::Abandon, owner_note: None,
        }, &NoteAuthor { kind: "owner".into(), display_name: "Owner".into() }).unwrap();
        let known = initial.watermark.as_deref().unwrap();
        assert!(poll(known, false).unchanged);
        let checked = poll(known, true);
        assert_eq!(checked.messages.iter().map(|message| message.id.as_str()).collect::<Vec<_>>(), ["visible"]);
    }

    #[test]
    fn non_ack_poll_removes_only_the_returned_messages() {
        let state = route_state();
        state
            .lock()
            .unwrap()
            .agents
            .insert("target".to_string(), test_agent("target"));
        let enqueue = |content: &str| {
            crate::agent_bus::queue::enqueue_agent_bus_message_once(
                &state,
                "sender",
                "target",
                "target",
                content,
                AgentBusEnvelopeKind::Message,
                AgentDeliveryMode::Passive,
                AgentMessageKind::Agent,
                None,
                None,
                None,
                None,
                None,
                None,
                1,
            )
            .unwrap()
            .record
            .id
        };
        let first = enqueue("first");
        let (_, peeked) = poll_messages(&state, "target", true).unwrap();
        assert_eq!(peeked.len(), 1);
        assert_eq!(state.lock().unwrap().messages["target"].len(), 1);
        let (_, polled) = poll_messages(&state, "target", false).unwrap();
        assert_eq!(
            polled.iter().map(|m| m.id.clone()).collect::<Vec<_>>(),
            [first]
        );
        assert!(state.lock().unwrap().messages["target"].is_empty());
        // A Task Service message an older release queued is an ordinary queue
        // entry now: no completion fence, no seat lookup.
        state
            .lock()
            .unwrap()
            .messages
            .entry("target".to_string())
            .or_default()
            .push_back(AgentBusMessage {
                id: "legacy-task-message".to_string(),
                kind: AgentBusEnvelopeKind::Message,
                from: "cutex-task-service".to_string(),
                to: "target".to_string(),
                from_cutex_session_id: None,
                to_cutex_session_id: None,
                content: "legacy completion".to_string(),
                delivery_mode: AgentDeliveryMode::AfterTurn,
                trigger_turn: true,
                created_at_epoch_secs: 1,
                sender_kind: AgentMessageKind::TaskServiceSystem,
                display_source: None,
                submit_mode: None,
                control_type: Some("cutex.task_service.completion.v1".to_string()),
                control_payload: Some(serde_json::json!({"forged": true})),
                external_action_id: None,
                external_message_id: None,
            });
        let (_, legacy) = poll_messages(&state, "target", true).unwrap();
        assert_eq!(legacy.len(), 1);
        assert_eq!(legacy[0].id, "legacy-task-message");
    }

    /// Observable effects of a route that must write nothing: the in-memory
    /// roster, queues, send dedupe state and the chat / Management handlers.
    #[derive(Debug, PartialEq, Eq)]
    struct RouteNoWriteObserver {
        state: String,
        management_calls: usize,
        chat_calls: usize,
    }

    fn route_no_write_observer(state: &Arc<Mutex<AgentBusState>>) -> RouteNoWriteObserver {
        let state = state.lock().unwrap();
        let agents = state.agents.iter().collect::<BTreeMap<_, _>>();
        let messages = state.messages.iter().collect::<BTreeMap<_, _>>();
        let recent_sends = state.recent_sends.keys().collect::<BTreeSet<_>>();
        let reservations = state.send_reservations.iter().collect::<BTreeMap<_, _>>();
        RouteNoWriteObserver {
            state: serde_json::to_string(&(agents, messages, recent_sends, reservations))
                .expect("serialize route observer"),
            management_calls: ROUTE_MANAGEMENT_CALLS.load(Ordering::SeqCst),
            chat_calls: ROUTE_CHAT_CALLS.load(Ordering::SeqCst),
        }
    }

    fn assert_route_no_write_observer(
        state: &Arc<Mutex<AgentBusState>>,
        before: &RouteNoWriteObserver,
        control: &str,
    ) {
        assert_eq!(&route_no_write_observer(state), before, "{control}");
    }

    #[test]
    fn claude_tool_limits_apply_to_agent_create_and_member_replace() {
        use serde_json::json;
        let _lock = crate::config::paths::test_home_env_lock();
        let previous = crate::config::instance::selected().unwrap();
        let root = std::env::temp_dir().join(format!("tool-envelope-audit-{}", uuid::Uuid::new_v4()));
        crate::config::instance::set_test_selection(crate::config::instance::Selection::Custom(root.clone()));
        let caller = "cutex.no-exec-director";
        let mut record = active_route_session(caller, "thread", "runtime", 1, 1);
        record.profile = None;
        record.sandbox_mode = Some("danger-full-access".into());
        record.approval_policy = Some("never".into());
        record.runtime_backend = crate::session::model::CutexSessionRuntimeBackend::ClaudeSubscription;
        record.claude_session = Some(serde_json::from_value(json!({
            "deployment":{"python":"/unused","adapter_source":"/unused","claude_cli":"/unused","claude_home":"/unused","tui_binary":"/unused"},
            "thread_id":"thread","state_dir":"/unused","model":"sonnet","instructions":"",
            "allow_write":true,"allow_exec":false,"write_explicit":true,"exec_explicit":true
        })).unwrap());
        let mut sessions = CutexSessionStore::default();
        sessions.sessions.insert(caller.into(), record.clone());
        crate::session::store::save_cutex_session_store(&sessions).unwrap();
        let mut accounts: crate::profiles::model::AccountsStore = Default::default();
        accounts.accounts.push(serde_json::from_value(json!({"id":"target","name":"Target","cli_kind":"codex"})).unwrap());
        let path = crate::config::paths::accounts_path().unwrap();
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, serde_json::to_vec(&accounts).unwrap()).unwrap();
        let invocation = AgentManagementInvocation {
            caller_cutex_session: crate::role_revision::CutexSessionId::new(caller).unwrap(),
            caller_runtime_agent_id:"runtime".into(),
        };
        let spec: crate::agent_management::ManagedAgentSpec = serde_json::from_value(json!({
            "name":"child","cwd":root,"profile":"Target","runtime_backend":"host","model":"m","reasoning":"high",
            "permissions":"danger-full-access","sandbox_mode":"danger-full-access","approval_policy":"never","groups":["g"]
        })).unwrap();
        for operation in [
            crate::agent_management::AgentOperation::Create {spec:spec.clone(),bootstrap_intent:None,start_mode:crate::agent_management::AgentStartMode::BootstrapOnly,frozen_message:None},
            crate::agent_management::AgentOperation::Replace {successor:spec.clone(),bootstrap_intent:None,predecessor_cutex_session_id:crate::role_revision::CutexSessionId::new("cutex.old").unwrap(),policy:crate::agent_management::AgentReplacePolicy::KeepOld,start_mode:crate::agent_management::AgentStartMode::BootstrapOnly,frozen_message:None},
        ] {
            let request = AgentManagementRequest {schema:AgentManagementSchema::V1,action_id:AgentActionId::new("tool-envelope-test").unwrap(),project_id:None,operation};
            let refusal = agent_launch_policy_refusal(&invocation,&request,None,&mut None).expect("no-exec creator must not launch an exec-enabled child");
            let value = serde_json::to_value(refusal).unwrap();
            assert_eq!(value["outcome"]["code"],"permission_exceeds_creator");
            assert!(value["outcome"]["detail"].as_str().unwrap().contains("allow_exec"));
            assert!(value["outcome"]["detail"].as_str().unwrap().contains("owner"));
            // Same restriction on the target's Claude profile permits it.
            accounts.accounts[0].cli_kind = crate::profiles::model::CliKind::Claude;
            accounts.accounts[0].options.claude.allow_exec = Some(false);
            std::fs::write(&path, serde_json::to_vec(&accounts).unwrap()).unwrap();
            assert!(agent_launch_policy_refusal(&invocation,&request,None,&mut None).is_none());
            accounts.accounts[0].cli_kind = crate::profiles::model::CliKind::Codex;
            std::fs::write(&path, serde_json::to_vec(&accounts).unwrap()).unwrap();
        }
        let mut implicit=spec; implicit.profile=None;
        let request=AgentManagementRequest {schema:AgentManagementSchema::V1,action_id:AgentActionId::new("tool-default-profile").unwrap(),project_id:None,
            operation:crate::agent_management::AgentOperation::Create {spec:implicit,bootstrap_intent:None,start_mode:crate::agent_management::AgentStartMode::BootstrapOnly,frozen_message:None}};
        let refusal=agent_launch_policy_refusal(&invocation,&request,None,&mut None).unwrap();
        let value=serde_json::to_value(refusal).unwrap();
        assert_eq!(value["outcome"]["code"],"permission_exceeds_creator");
        assert!(value["outcome"]["detail"].as_str().unwrap().contains("the child would get full tools"));
        crate::config::instance::set_test_selection(previous);
        std::fs::remove_dir_all(root).unwrap();
    }

    fn raw_route_request(path: &str, token: &str, sender: &str, body: &[u8]) -> Vec<u8> {
        let mut request = format!(
            "POST {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer {token}\r\nX-Cutex-Agent-Id: {sender}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        )
        .into_bytes();
        request.extend_from_slice(body);
        request
    }

    fn invoke_route(request: Vec<u8>, state: Arc<Mutex<AgentBusState>>) -> Vec<u8> {
        invoke_route_with_handlers(request, state, route_test_handlers())
    }

    fn invoke_route_with_handlers(
        request: Vec<u8>,
        state: Arc<Mutex<AgentBusState>>,
        handlers: AgentBusRequestHandlers,
    ) -> Vec<u8> {
        let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let address = listener.local_addr().unwrap();
        let mut client = TcpStream::connect(address).unwrap();
        client.write_all(&request).unwrap();
        client.shutdown(Shutdown::Write).unwrap();
        let (mut server, _) = listener.accept().unwrap();
        if let Err(error) = handle_agent_bus_request(
            &mut server,
            &state,
            Some("route-token"),
            Some("job-service-route-token"),
            handlers,
            None,
        ) {
            write_http_response(
                &mut server,
                500,
                "Internal Server Error",
                "text/plain",
                error.to_string().as_bytes(),
            )
            .unwrap();
        }
        let mut response = Vec::new();
        client.read_to_end(&mut response).unwrap();
        response
    }

    fn http_json(response: &[u8]) -> Value {
        let split = response
            .windows(4)
            .position(|window| window == b"\r\n\r\n")
            .unwrap();
        serde_json::from_slice(&response[split + 4..]).unwrap()
    }

    #[test]
    fn job_service_completion_route_rejects_the_agent_bus_credential() {
        let state = route_state();
        let before = route_no_write_observer(&state);
        let request = raw_route_request(
            "/api/job-service/v1/completions",
            "route-token",
            "runtime-worker",
            b"{}",
        );
        let response = invoke_route(request, Arc::clone(&state));
        assert!(response.starts_with(b"HTTP/1.1 401 Unauthorized"));
        assert_route_no_write_observer(&state, &before, "job service wrong credential");
    }

    #[test]
    fn job_service_completion_route_mints_principal_only_after_dedicated_auth() {
        fn accepted(
            _state: &Arc<Mutex<AgentBusState>>,
            principal: &crate::agent_bus::identity::JobServiceSystemPrincipal,
            request: crate::agent_bus::job_completion::IncomingCompletion,
        ) -> anyhow::Result<JobServiceCompletionReceipt> {
            assert!(principal.authenticate());
            let crate::agent_bus::job_completion::IncomingCompletion::V1(request) = request else {
                anyhow::bail!("expected v1 fixture")
            };
            Ok(JobServiceCompletionReceipt {
                schema: crate::agent_bus::model::JOB_SERVICE_COMPLETION_SCHEMA.to_string(),
                status: "committed".to_string(),
                event_id: request.event_id,
                message_id: Some("jsc_fixture".to_string()),
                disposition: crate::agent_bus::model::JobServiceCompletionDisposition::Pending,
                deduplicated: false,
                a4_receipt: None,
                error_code: None,
            })
        }

        let state = route_state();
        let mut handlers = route_test_handlers();
        handlers.job_service_completion = accepted;
        let body = serde_json::to_vec(&serde_json::json!({
            "schema": "cutex.job_service.completion.v1",
            "eventId": "event-1",
            "jobId": "job-1",
            "jobRevision": 1,
            "terminalStatus": "exited",
            "resultSha256": "a".repeat(64),
            "targetCutexSessionId": "cutex.11111111-1111-4111-8111-111111111111"
        }))
        .unwrap();
        let request = raw_route_request(
            "/api/job-service/v1/completions",
            "job-service-route-token",
            "ignored-model-sender",
            &body,
        );
        let response = invoke_route_with_handlers(request, Arc::clone(&state), handlers);
        assert!(response.starts_with(b"HTTP/1.1 200 OK"));
        assert_eq!(http_json(&response)["eventId"], "event-1");
    }

    /// r219: a director_rotate request from an older facade is refused with
    /// `tool_removed`; other operations go on to the normal checks.
    #[test]
    fn removed_director_rotate_operation_answers_tool_removed() {
        let spec = serde_json::json!({"name":"Next","cwd":"/w","profile":"p","runtime_backend":"host",
            "model":"m","reasoning":"low","permissions":"read-only","approval_policy":"on-request",
            "sandbox_mode":"read-only","groups":[]});
        let rotate: AgentManagementRequest = serde_json::from_value(serde_json::json!({
            "schema":"cutex/agent-management/v1","action_id":"rotate-old-facade","operation":"director_rotate",
            "expected_predecessor_cutex_session":"cutex.director","expected_authority_epoch":1,
            "mode":"retain_predecessor_bootstrap_only","successor":spec.clone()}))
        .unwrap();
        let response =
            serde_json::to_value(removed_agent_management_operation(&rotate).unwrap()).unwrap();
        assert_eq!(response["action_id"], "rotate-old-facade");
        assert_eq!(response["outcome"]["status"], "no_write");
        assert_eq!(response["outcome"]["code"], "tool_removed");
        let create: AgentManagementRequest = serde_json::from_value(serde_json::json!({
            "schema":"cutex/agent-management/v1","action_id":"create","operation":"create",
            "spec":spec,"start_mode":"bootstrap_only"}))
        .unwrap();
        assert!(removed_agent_management_operation(&create).is_none());
    }

    /// Sparse agent_create arguments resolve only for a fenced MCP caller;
    /// malformed ones and unfenced callers never reach Agent Management
    /// (`route_test_handlers` fails the test if they did).
    #[test]
    fn sparse_requests_need_the_mcp_fence_and_valid_arguments() {
        let path = "/api/agent-management/v1/actions";
        let body = serde_json::json!({"schema":crate::agent_management::SPARSE_SCHEMA,"action_id":"sparse-route",
            "operation":"create","agent":{"name":"quokka"},"task":"t"});
        let response = http_json(&invoke_route(
            raw_route_request(
                path,
                "route-token",
                "runtime-a",
                body.to_string().as_bytes(),
            ),
            route_state(),
        ));
        assert_eq!(response["action_id"], "sparse-route");
        assert_eq!(response["outcome"]["code"], "unauthorized", "{response}");
        let mut bad = body.clone();
        bad["agent"]["groups"] = serde_json::json!(["default"]);
        let response = http_json(&invoke_route(
            raw_route_request(path, "route-token", "runtime-a", bad.to_string().as_bytes()),
            route_state(),
        ));
        assert_eq!(
            response["outcome"]["code"], "invalid_arguments",
            "{response}"
        );
        assert!(
            response["outcome"]["detail"]
                .as_str()
                .unwrap()
                .contains("groups"),
            "{response}"
        );
    }

    fn unauthenticated_route_request(method: &str, path: &str, body: &[u8]) -> Vec<u8> {
        let mut request = format!(
            "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        )
        .into_bytes();
        request.extend_from_slice(body);
        request
    }

    /// Invokes `request` while the test holds the bus state lock: a route that
    /// touched the state could not answer within the bound.
    fn invoke_route_without_state_access(
        request: Vec<u8>,
        state: &Arc<Mutex<AgentBusState>>,
    ) -> Vec<u8> {
        let guard = state.lock().unwrap();
        let route_state = Arc::clone(state);
        let (sent, received) = mpsc::sync_channel(1);
        std::thread::spawn(move || {
            let _ = sent.send(invoke_route(request, route_state));
        });
        let response = received
            .recv_timeout(Duration::from_secs(10))
            .expect("a removed route answers without touching the bus state");
        drop(guard);
        response
    }

    fn assert_tool_removed(response: &[u8], expected_message: &str) {
        assert!(
            response.starts_with(b"HTTP/1.1 410 Gone\r\n"),
            "{}",
            String::from_utf8_lossy(response)
        );
        let response = http_json(response);
        assert_eq!(response["ok"], false);
        assert_eq!(response["code"], "tool_removed");
        assert_eq!(response["message"], expected_message);
        assert_eq!(response["retryable"], false);
    }

    #[test]
    fn unauthenticated_federation_routes_are_absent_without_state_access() {
        let state = route_state();
        let before = route_no_write_observer(&state);
        for (method, path, body) in [
            ("GET", "/api/federation/agents?all_groups=true", &b""[..]),
            (
                "POST",
                "/api/federation/messages/send",
                &br#"{"to":"worker","content":"must not send"}"#[..],
            ),
        ] {
            let request = unauthenticated_route_request(method, path, body);
            let response = invoke_route_without_state_access(request, &state);
            assert!(response.starts_with(b"HTTP/1.1 404 Not Found\r\n"));
        }
        assert_route_no_write_observer(&state, &before, "removed federation routes");
    }

    /// r219: Release rotation is gone. The old route answers 410
    /// `tool_removed` before authentication and before any state access.
    #[test]
    fn removed_release_rotation_route_answers_gone_without_auth() {
        let state = route_state();
        let before = route_no_write_observer(&state);
        let body =
            br#"{"schema":"cutex/release-rotation-command/v1","action_id":"rotate-release"}"#;
        for request in [
            unauthenticated_route_request("POST", "/api/rotation/v1/release", body),
            raw_route_request(
                "/api/rotation/v1/release",
                "wrong-token",
                "route-runtime",
                body,
            ),
        ] {
            let response = invoke_route_without_state_access(request, &state);
            assert_tool_removed(&response, "release rotation was removed in r219");
        }
        assert_route_no_write_observer(&state, &before, "removed release rotation route");
    }

    /// r219: every Task Service route (`/api/task/actions`, its reconcile
    /// route, `/api/task/v2/*` and anything else under `/api/task`) answers
    /// 410 `tool_removed` before authentication and before any state access,
    /// whatever the credential, and writes nothing.
    #[test]
    fn removed_task_service_routes_answer_gone_without_auth_or_writes() {
        let state = route_state();
        state
            .lock()
            .unwrap()
            .agents
            .insert("route-runtime".to_string(), test_agent("route-runtime"));
        let before = route_no_write_observer(&state);
        let body = br#"{"schema":"cutex/task-service-action/v2","action_id":"old-facade"}"#;
        for path in [
            "/api/task",
            "/api/task/actions",
            "/api/task/actions/reconcile",
            "/api/task/v2/actions",
            "/api/task/v2/worker-prepare",
            "/api/task/v2/worker-context",
            "/api/task/v2/director-action",
            "/api/task/v2/coordinator",
            "/api/task/v2/terminal-semantic",
            "/api/task/v2/terminal",
            "/api/task/v2/query",
            "/api/task/v3/unknown?agent_id=route-runtime",
        ] {
            for request in [
                unauthenticated_route_request("POST", path, body),
                unauthenticated_route_request("GET", path, b""),
                raw_route_request(path, "wrong-token", "route-runtime", body),
                raw_route_request(path, "route-token", "route-runtime", body),
            ] {
                let response = invoke_route_without_state_access(request, &state);
                assert_tool_removed(&response, TASK_SERVICE_REMOVED_MESSAGE);
            }
        }
        assert_route_no_write_observer(&state, &before, "removed Task Service routes");
        // Neighbouring paths are not caught by the prefix.
        assert_eq!(removed_route("/api/tasks"), None);
        assert_eq!(removed_route("/api/taskx/actions"), None);
        assert_eq!(removed_route("/api/messages/poll?x=/api/task/"), None);
    }

    fn test_agent(id: &str) -> AgentBusAgent {
        AgentBusAgent {
            id: id.to_string(),
            name: id.to_string(),
            base_name: Some(id.to_string()),
            thread_name: None,
            path_key: None,
            session_id: Some("thread-1".to_string()),
            cutex_session_id: None,
            profile: "profile".to_string(),
            cwd: "/tmp".to_string(),
            pid: 42,
            host_id: Some("host".to_string()),
            groups: Vec::new(),
            registration_class: AgentRegistrationClass::Persistent,
            last_seen_epoch_secs: 1,
        }
    }

    fn sessionless_test_agent(id: &str) -> AgentBusAgent {
        AgentBusAgent {
            session_id: None,
            ..test_agent(id)
        }
    }
}

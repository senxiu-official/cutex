//! cxa1-only tool transport. SQLite owns replay admission; this process owns
//! live deadlines/results. No caller can mint a device, lease, or new identity.
use super::{
    auth, files,
    commands::{Admission, AgentCommand, Authority, Plan, Receipt, Status, COMMAND_TIMEOUT},
    model::*,
    state::{self, Relay},
};
use crate::{
    http::server::SimpleHttpRequest,
    management::{
        server::ManagementRequestContext,
        v2::request_idempotency::{self, BeginRequest, RequestClaim, RequestIdempotencyRepository},
    },
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    net::TcpStream,
    sync::Arc,
    time::{Duration, Instant},
};

pub struct Reply {
    pub status: u16,
    pub value: Arc<Value>,
    pub delivered: Option<String>,
    pub retained: Option<Arc<super::retained::Body>>,
}
impl Reply {
    fn success(value: Value) -> Self {
        Self {
            status: 200,
            value: Arc::new(value),
            delivered: None,
            retained: None,
        }
    }
    fn error(error: RelayError, approval: Option<&str>) -> Self {
        Self::error_with(error, None, approval)
    }
    /// With the desktop's checked failure detail (browser-error-detail-v1).
    fn error_with(error: RelayError, detail: Option<&Value>, approval: Option<&str>) -> Self {
        let mut value = error.value();
        if let Some(detail) = detail {
            value["error"]["details"] = detail.clone();
        }
        if let Some(id) = approval {
            value["error"]["details"]["approvalId"] = json!(id);
        }
        Self {
            status: error.status,
            value: Arc::new(value),
            delivered: None,
            retained: None,
        }
    }
    fn dispatched(mut self, dispatched: bool) -> Self {
        if dispatched {
            Arc::make_mut(&mut self.value)["dispatched"] = json!(true);
        }
        self
    }
    fn failure_receipt(receipt: &Receipt, fallback: RelayError) -> Self {
        let mut reply = Self::error_with(receipt.code.unwrap_or(fallback), receipt.detail.as_ref(), None)
            .dispatched(receipt.dispatched);
        if receipt.detail.as_ref().is_some_and(|detail| detail.get("evidence").is_some()) {
            reply.delivered = Some(receipt.key.clone());
        }
        reply
    }
    /// An MCP result (`{content, isError?}`) as is.
    pub(super) fn mcp(value: Value) -> Self {
        Self::success(value)
    }
    /// One JSON text block.
    pub(super) fn text(value: Value) -> Self {
        Self::success(super::results::text_result(value))
    }
    pub(super) fn capacity(full: request_idempotency::CapacityExceeded) -> Self {
        let mut value = RelayError::new("idempotency_capacity_exceeded").value();
        value["error"]["details"] = full.details();
        Self { status: 503, value: Arc::new(value), delivered: None, retained: None }
    }
}
pub(super) fn repository() -> Result<&'static RequestIdempotencyRepository> {
    request_idempotency::request_idempotency_repository()
        .map_err(|_| RelayError::new("browser_unavailable"))
}
pub(super) fn prefix(agent: &auth::AgentContext) -> String {
    format!(
        "browser:{:x}:",
        Sha256::digest(format!("{}\0{}", agent.credential_identity, agent.session).as_bytes())
    )
}
fn key(scope: &str, id: &str) -> String {
    format!("{scope}\0{id}")
}
pub(super) fn scope(agent: &auth::AgentContext, device: &str) -> String {
    format!("{}session:{:x}:{device}", prefix(agent), Sha256::digest(agent.session.as_bytes()))
}
fn canonical(input: &AgentCommand) -> Value {
    json!({"tool":input.tool,"arguments":input.arguments})
}
fn persisted_reply(metadata: &Value, file_write: bool) -> Reply {
    // The durable row is an admission guard and a status record. It does
    // not contain the original file-selection receipt.
    if file_write {
        return Reply::error(RelayError::new("outcome_unknown"), None)
            .dispatched(metadata["dispatched"] == true);
    }
    let code = metadata
        .pointer("/error/code")
        .and_then(Value::as_str)
        .map(RelayError::provider)
        .unwrap_or(RelayError::new("request_result_not_retained"));
    Reply::error_with(code, metadata.get("details"), metadata["approvalId"].as_str())
        .dispatched(metadata["dispatched"] == true)
}
fn complete(
    repo: &RequestIdempotencyRepository,
    claim: &RequestClaim,
    status: Status,
    code: Option<RelayError>,
    receipt: Option<&Receipt>,
) -> Result<()> {
    let mut metadata = json!({"status":status});
    if let Some(code) = code {
        metadata["error"] = json!({"code":code.code});
    }
    if let Some(receipt) = receipt.filter(|receipt| receipt.dispatched) {
        metadata["dispatched"] = json!(true);
        if receipt.operation_kind == files::KIND {
            metadata["operationKind"] = json!(files::KIND);
        }
        if let Some(detail) = &receipt.detail {
            let bounded: serde_json::Map<_, _> = ["stage", "field", "rule", "reason"].into_iter()
                .filter_map(|key| detail.get(key).map(|value| (key.to_string(), value.clone()))).collect();
            if !bounded.is_empty() { metadata["details"] = Value::Object(bounded); }
        }
    }
    repo.complete(
        claim,
        if code.is_some() { 400 } else { 200 },
        "Browser relay result",
        metadata,
    )
    .map_err(|_| RelayError::new("browser_unavailable"))
}
fn immediate_error(
    repo: &RequestIdempotencyRepository,
    claim: &RequestClaim,
    error: RelayError,
    approval: Option<&str>,
) -> Result<Reply> {
    // Only before queue admission (or a direct operation's settlement failure,
    // whose once-only claim already preserves its unresolved tombstone).
    repo.release_browser_refusal(claim)
        .map_err(|_| RelayError::new("browser_unavailable"))?;
    Ok(Reply::error(error, approval))
}
fn deterministic_refusal(receipt: &Receipt) -> bool {
    match receipt.status {
        Status::Failed | Status::Cancelled if !receipt.dispatched => true,
        // Executor tab.act maps any post-input error to outcome_unknown;
        // these Failed codes therefore prove no page input. Navigation/open
        // have different side effects: never apply this list to those kinds.
        Status::Failed if receipt.code.zip(receipt.detail.as_ref()).is_some_and(|(error, details)| {
            super::click_dialog::InputRefusal::from_error(error.code, details).is_some()
        }) => false,
        Status::Failed => receipt.code.is_some_and(|e| {
            e.code == "unsupported_operation"
                || receipt.operation_kind == "tab.act" && matches!(e.code,
                    "permission_denied" | "target_hidden" | "owner_paused" | "invalid_request" | "approval_required" | "approval_denied")
                || receipt.operation_kind == files::KIND && matches!(e.code, "approval_required" | "approval_denied")
                    && receipt.detail.as_ref().is_some_and(|detail| detail["reason"] == "send_confirmation")
                // Provenance registration fails before guest navigation.
                || receipt.operation_kind == "tabs.open" && matches!(e.code,
                    "browser_identity_unavailable" | "identity_not_allowed" | "identity_unknown" | "identity_ambiguous" | "lease_limit")
                || receipt.operation_kind == "tabs.claim" && e.code == "no_matching_tab"
        }),
        _ => false,
    }
}
pub(super) fn settle_receipt(repo: &RequestIdempotencyRepository, receipt: &Receipt) -> Result<()> {
    let Some(claim) = &receipt.claim else { return Ok(()); };
    if deterministic_refusal(receipt) {
        repo.release_browser_refusal(claim)
            .map_err(|_| RelayError::new("browser_unavailable"))
    } else {
        complete(repo, claim, receipt.status, receipt.code, Some(receipt))
    }
}
fn settle_admission(repo: &RequestIdempotencyRepository, claim: &RequestClaim, mut receipt: Receipt) -> Result<()> {
    // A replay can re-admit after a refusal row was removed while the in-memory
    // ledger still retains the old terminal command. Settle this admission's
    // reservation too; the ledger must neither redispatch nor leak a new row.
    receipt.claim = Some(claim.clone());
    settle_receipt(repo, &receipt)
}
fn list_tabs(state: &state::State, session: &str) -> Vec<Value> {
    let mut leases: Vec<_> = state.leases.values()
        .filter(|lease| lease.view.cutex_session_id == session && lease.view.state == "active")
        .map(|lease| {
            let mut tab = json!({"guestId":lease.view.target.guest_id,"leaseId":lease.view.lease_id,"title":lease.view.title,"url":safe_url(&lease.view.url)});
            let device = state.devices.get(&lease.view.target.device_id)
                .filter(|device| device.generation == lease.generation && device.sender.is_some());
            if let Some(features) = device.and_then(|d| super::script_capabilities::for_tab(d, lease)) {
                tab["capabilities"] = features;
            }
            let observed = device.and_then(|device| device.tab_observations.as_ref())
                .and_then(|(time, tabs)| tabs.get(&lease.view.lease_id).map(|tab| (time, tab)));
            let observation = observed.map(|(_, tab)| tab);
            tab["committedUrl"] = json!(observation.and_then(|tab| tab.committed_url.as_ref()));
            tab["pendingUrl"] = json!(observation.and_then(|tab| tab.pending_url.as_ref()));
            tab["loading"] = json!(observation.map(|tab| tab.loading));
            tab["pageGeneration"] = json!(observation.map(|tab| tab.page_generation));
            tab["controller"] = observation.map_or(json!("unknown"), |tab| json!(tab.controller));
            tab["availability"] = observation.map_or(json!("unknown"), |tab| json!(tab.availability));
            tab["observationAgeMs"] = json!(observed.map(|(time, _)| time.elapsed().as_millis() as u64));
            if let Some(observation) = observation {
                tab["url"] = json!(observation.committed_url);
                tab["title"] = json!(observation.title);
            }
            if let Some(identity) = &lease.identity {
                tab["identity"] = json!(identity);
            }
            tab
        }).collect();
    leases.sort_by_key(|v| v["guestId"].as_str().unwrap_or_default().to_owned());
    leases
}

// Pin the exact lease before SQLite admission. A new lease on the same
// guest (even in this session) must never become the target of a late request.
struct ReleaseTarget {
    id: String,
    device: String,
    generation: String,
}
fn release_target(state: &state::State, session: &str, args: &Value) -> Result<ReleaseTarget> {
    let guest = args["guestId"].as_str().ok_or(RelayError::new("invalid_request"))?;
    let mut matches = state.leases.values().filter(|lease| {
        lease.view.cutex_session_id == session && lease.view.state == "active"
            && lease.view.target.guest_id.as_deref() == Some(guest)
            && args.get("leaseId").is_none_or(|id| id.as_str() == Some(lease.view.lease_id.as_str()))
    });
    let lease = matches.next().ok_or_else(|| state.missing_lease(session, Some(guest)))?;
    if matches.next().is_some() { return Err(RelayError::new("lease_conflict")); }
    Ok(ReleaseTarget {
        id: lease.view.lease_id.clone(),
        device: lease.view.target.device_id.clone(),
        generation: lease.generation.clone(),
    })
}
fn release_pinned(relay: &Relay, session: &str, args: &Value, pinned: &ReleaseTarget) -> Result<()> {
    relay.check_device(&pinned.device, &pinned.generation)?;
    let mut state = relay.state.lock().map_err(|_| RelayError::new("browser_unavailable"))?;
    let now = release_target(&state, session, args)?;
    if now.id != pinned.id || now.generation != pinned.generation || now.device != pinned.device {
        return Err(RelayError::new("lease_revoked"));
    }
    if !state.devices.get(&now.device).is_some_and(|d| d.generation == now.generation && d.sender.is_some()) {
        return Err(RelayError::new("stale_connection"));
    }
    state::revoke_lease(&mut state, &pinned.id, "lease_revoked");
    relay.changed.notify_all();
    Ok(())
}

pub fn submit(
    relay: &Arc<Relay>,
    request: &SimpleHttpRequest,
    context: ManagementRequestContext,
    stream: &TcpStream,
) -> Result<Reply> {
    let started = Instant::now();
    let agent = auth::agent(request, context, false)?;
    super::http::sweep_authenticated(relay);
    if !crate::agent_bus::tool_policy::browser_tools_enabled(&agent.session) {
        return Err(RelayError::new("browser_disabled"));
    }
    let input: AgentCommand = parse(&request.body)?;
    input.validate()?;
    let file_write = input.tool == files::TOOL && !read_only(&input);
    let transfer_limit = file_transfer_limit(request, &input)?;
    let canonical = canonical(&input);
    let digest = crate::management::v2::native_requests::canonical_request_sha256(&canonical)
        .map_err(|_| RelayError::new("invalid_request"))?;
    let repo = repository()?;
    let prefix = prefix(&agent);
    let old = repo
        .browser_lookup(&prefix, &input.request_id)
        .map_err(|_| RelayError::new("browser_unavailable"))?;
    if old.len() > 1 {
        return Err(RelayError::new("request_conflict"));
    }
    if let Some(old) = old.first() {
        if old.body_sha256 != digest {
            return Err(RelayError::new("request_conflict"));
        }
        let key = key(&old.scope, &input.request_id);
        if relay.receipt(&key).is_ok() {
            return wait(relay, repo, &key, stream, false, file_write);
        }
        return Ok(if let Some(metadata) = &old.metadata {
            persisted_reply(metadata, file_write)
        } else {
            Reply::error(RelayError::new("outcome_unknown"), None)
        });
    }
    if !identifier(&agent.turn) {
        return Err(RelayError::new("permission_denied"));
    }
    let plan = if matches!(
        input.tool.as_str(),
        "browser_list" | "browser_release"
    ) {
        None
    } else {
        match relay.plan(&agent, &input) {
            Err(error) if error.code == "unsupported_operation" && super::edit_actions::required(&input.arguments) => {
                let mut reply = Reply::error(error, None);
                Arc::make_mut(&mut reply.value)["error"]["message"] = json!(super::edit_actions::UNSUPPORTED_HINT);
                return Ok(reply);
            }
            plan => Some(plan?),
        }
    };
    if input.tool == files::TOOL {
        files::check_pause(&agent.session)?;
    }
    let (negotiated, command_budget) = if let Some(plan) = &plan {
        let state = relay.state.lock().map_err(|_| RelayError::new("browser_unavailable"))?;
        let device = state.devices.get(&plan.target.device_id)
            .filter(|device| device.generation == plan.generation && device.sender.is_some())
            .ok_or(RelayError::new("stale_connection"))?;
        let command_budget = if files::transfer_deadline(&device.registration, &plan.operation) {
            files::TRANSFER_TIMEOUT
        } else {
            COMMAND_TIMEOUT
        };
        (device.registration.identities_v1(), command_budget)
    } else {
        (false, COMMAND_TIMEOUT)
    };
    let deadline = started + transfer_limit.map_or(command_budget, |limit| command_budget.min(limit));
    let release = if input.tool == "browser_release" {
        let state = relay.state.lock().map_err(|_| RelayError::new("browser_unavailable"))?;
        Some(release_target(&state, &agent.session, &input.arguments)?)
    } else { None };
    let device = if input.tool == "browser_list" {
        "none".into()
    } else if let Some(target) = &release {
        target.device.clone()
    } else {
        plan.as_ref().ok_or(RelayError::new("invalid_request"))?.target.device_id.clone()
    };
    let scope = scope(&agent, &device);
    // Desktop's bounded ledger deduplicates by wire requestId. Fresh reads
    // therefore need distinct internal IDs as well as distinct waiter keys.
    // These IDs are not persisted or accepted as caller status authority.
    let wire_id = wire_request_id(&input);
    let key = key(&scope, &wire_id);
    let claim = match begin_command(repo, &scope, &input, negotiated, &canonical)
        .map_err(|_| RelayError::new("browser_unavailable"))?
    {
        BeginRequest::Forward(claim) => claim,
        BeginRequest::InProgress => return wait(relay, repo, &key, stream, false, file_write),
        BeginRequest::Completed(response) => return Ok(persisted_reply(&response.body, file_write)),
        BeginRequest::Conflict => return Err(RelayError::new("request_conflict")),
        BeginRequest::OutcomeUnknown => return Err(RelayError::new("outcome_unknown")),
        BeginRequest::CapacityExceeded(full) => {
            return Ok(Reply::capacity(full))
        }
    };
    // Every path settles the claim; only a proven refusal can release it.
    let outcome = (|| -> Result<Reply> {
        if input.tool == "browser_list" {
            let state = relay
                .state
                .lock()
                .map_err(|_| RelayError::new("browser_unavailable"))?;
            let leases = list_tabs(&state, &agent.session);
            drop(state);
            let result = super::results::text_result(json!(leases));
            if serde_json::to_vec(&result).map_or(true, |v| v.len() > 64 * 1024) {
                return Err(RelayError::new("message_too_large"));
            }
            complete(repo, &claim, Status::Succeeded, None, None)?;
            return Ok(Reply::success(result));
        }
        if let Some(pinned) = &release {
            let current = auth::agent(request, context, true)?;
            if current.session != agent.session || current.runtime != agent.runtime || current.thread != agent.thread
                || current.generation != agent.generation || current.turn != agent.turn
                || current.credential_identity != agent.credential_identity
                || !crate::agent_bus::tool_policy::browser_tools_enabled(&agent.session)
            {
                return Err(RelayError::new("permission_denied"));
            }
            release_pinned(relay, &agent.session, &input.arguments, pinned)?;
            complete(repo, &claim, Status::Succeeded, None, None)?;
            return Ok(Reply::success(super::results::text_result(
                json!({"released":true}),
            )));
        }
        let mut plan = plan.ok_or(RelayError::new("unsupported_operation"))?;
        relay.check_device(&device, &plan.generation)?;
        let owner_agent = super::owner::agent(context, &agent.session)?;
        let store = if !negotiated && matches!(input.tool.as_str(), "browser_open" | "browser_claim") {
            Some(crate::approvals::ApprovalStore::open_default()
                .map_err(|_| RelayError::new("browser_unavailable"))?)
        } else {
            None
        };
        let approval = if let Some(store) = &store {
            super::approval::gate(store, &super::approval::Context {
                agent: &agent,
                agent_name: &owner_agent.name,
                host: &plan.target.host_id,
                device: &plan.target.device_id,
                generation: &plan.generation,
                full_access: owner_agent.full_access,
            }, &input, crate::config::browser::current().agent_open_approval)?
        } else {
            super::approval::Decision::Proceed
        };
        if let super::approval::Decision::Refused { code, approval_id } = approval {
            // The desktop grants local pages by itself within about a second:
            // answer with that lease instead of a round trip through the owner.
            if code == "approval_required" && input.tool == "browser_claim" {
                if let Some(lease) = relay.await_claim(&agent.session, &approval_id, CLAIM_GRANT_WAIT) {
                    complete(repo, &claim, Status::Succeeded, None, None)?;
                    return Ok(Reply::success(claimed_result(&lease, &approval_id)));
                }
            }
            return immediate_error(repo, &claim, RelayError::new(code), Some(&approval_id));
        }
        normalize_operation(&mut plan)?;
        if plan.operation["kind"] == files::KIND && plan.operation["mode"] == "set" {
            files::resolve(&mut plan.operation, |reference| {
                crate::management::v2::file_data::resolve_browser_file(&agent, reference)
            })?;
        }
        let popup_opener = if input.tool == "browser_act" { plan.lease_id.clone() } else { None };
        let admitted_at = Instant::now();
        let actor = negotiated.then(|| auth::actor(&agent.session));
        let identity_actor = actor.clone();
        let expected_identity = agent.clone();
        let identity_request = SimpleHttpRequest {
            method: "POST".into(),
            path: "/v2/browser/commands".into(),
            headers: request.headers.clone(),
            body: Vec::new(),
        };
        let identity_current = Arc::new(move || {
            auth::agent(&identity_request, context, false).is_ok_and(|now| {
                now.session == expected_identity.session
                    && now.credential_identity == expected_identity.credential_identity
                    && now.runtime == expected_identity.runtime
                    && now.thread == expected_identity.thread
                    && now.generation == expected_identity.generation
            }) && crate::agent_bus::tool_policy::browser_tools_enabled(&expected_identity.session)
                && identity_actor.as_ref().is_none_or(|actor| auth::actor(&expected_identity.session) == *actor)
        });
        let expected = agent.clone();
        let original = SimpleHttpRequest {
            method: "POST".into(),
            path: "/v2/browser/commands".into(),
            headers: request.headers.clone(),
            body: Vec::new(),
        };
        let expected_actor = actor.clone();
        let current = Arc::new(move || {
            auth::agent(&original, context, false).is_ok_and(|now| {
                now.session == expected.session
                    && now.runtime == expected.runtime
                    && now.thread == expected.thread
                    && now.generation == expected.generation
                    && now.turn == expected.turn
            }) && crate::agent_bus::tool_policy::browser_tools_enabled(&expected.session)
                && expected_actor.as_ref().is_none_or(|actor| auth::actor(&expected.session) == *actor)
        });
        let session = agent.session.clone();
        let admission = Admission {
            key: key.clone(),
            request_id: wire_id,
            digest,
            authority: Authority {
                agent,
                actor,
                current,
                identity_current,
            },
            plan,
            title: input.arguments["title"].as_str().unwrap_or("List browser identities").into(),
            deadline,
            purpose: "agent",
            claim: Some(claim.clone()),
        };
        if let super::approval::Decision::Approved { approval_id } = approval {
            let store = store.as_ref().ok_or(RelayError::new("browser_unavailable"))?;
            store
                .try_consume_browser_open(&approval_id, &session, chrono::Utc::now(), || {
                    relay.enqueue(admission)
                })
                .map_err(|_| RelayError::new("browser_unavailable"))?
                .ok_or(RelayError::new("approval_denied"))??;
            if let Ok(Some(record)) = store.get(&approval_id, chrono::Utc::now()) {
                crate::management::v2::approvals::publish_changed(&record, "consumed");
            }
        } else {
            relay.enqueue(admission)?;
        }
        let reply = wait(relay, repo, &key, stream, true, file_write);
        let reply = match (reply, popup_opener) {
            (Ok(reply), Some(opener)) => Ok(with_new_tab(relay, reply, &opener, admitted_at)),
            (reply, _) => reply,
        };
        if let Ok(receipt) = relay.receipt(&key) {
            let _ = settle_admission(repo, &claim, receipt);
        }
        reply
    })();
    match outcome {
        Ok(reply) => Ok(reply),
        Err(error) => {
            if relay.receipt(&key).is_ok() {
                relay.cancel(&key, error.code)?;
                let receipt = relay.receipt(&key)?;
                let _ = settle_admission(repo, &claim, receipt.clone());
                Ok(Reply::failure_receipt(&receipt, error))
            } else {
                immediate_error(repo, &claim, error, None)
            }
        }
    }
}

// A script broker can shorten a file step to its remaining transport budget.
// The authenticated header never raises the current device's deadline.
fn file_transfer_limit(request: &SimpleHttpRequest, input: &AgentCommand) -> Result<Option<Duration>> {
    let Some(value) = request.headers.get(files::TRANSFER_BUDGET_HEADER) else {
        return Ok(None);
    };
    if input.tool != files::TOOL || !files::transfers_files(&input.arguments) {
        return Err(RelayError::new("invalid_request"));
    }
    value.parse::<u64>().ok()
        .filter(|ms| (1..=files::TRANSFER_TIMEOUT.as_millis() as u64).contains(ms))
        .map(Duration::from_millis).map(Some).ok_or(RelayError::new("invalid_request"))
}
/// How long a click that opened a tab waits for that tab's lease (the desktop
/// grants it once the tab's first navigation commits or fails).
pub const POPUP_GRANT_WAIT: Duration = Duration::from_secs(5);
/// A click result saying `newTab: true` names the tab it opened, now under
/// this agent's control, or says it is still on its way.
fn with_new_tab(relay: &Relay, reply: Reply, opener: &str, since: Instant) -> Reply {
    if reply.status != 200 {
        return reply;
    }
    let Some(mut body) = reply.value.pointer("/content/0/text").and_then(Value::as_str).and_then(|t| serde_json::from_str::<Value>(t).ok()) else { return reply; };
    if body["newTab"] != true {
        return reply;
    }
    body["newTab"] = match relay.await_popup(opener, since, POPUP_GRANT_WAIT) {
        Some(lease) => json!({"guestId": lease.target.guest_id, "title": lease.title, "url": safe_url(&lease.url),
            "note": "This click opened a new tab, now under your control; read it by this guestId."}),
        None => json!({"pending": true, "note": "This click opened a new tab that is not under your control yet; check browser_list shortly."}),
    };
    Reply { value: Arc::new(super::results::text_result(body)), ..reply }
}
/// How long browser_claim waits for the desktop's own grant of the pending
/// approval before answering approval_required.
pub const CLAIM_GRANT_WAIT: Duration = Duration::from_secs(3);
fn claimed_result(lease: &LeaseView, approval_id: &str) -> Value {
    super::results::text_result(json!({
        "claimed": true,
        "guestId": lease.target.guest_id,
        "title": lease.title,
        "url": safe_url(&lease.url),
        "approvalId": approval_id,
        "sharesOwnerLogin": true,
    }))
}
fn normalize_operation(plan: &mut Plan) -> Result<()> {
    let operation = &plan.operation;
    let single = ["/url", "/urlHint", "/action/condition/url"]
        .into_iter().filter_map(|path| operation.pointer(path));
    let batch = operation["actions"].as_array().into_iter().flatten()
        .filter_map(|action| action.pointer("/condition/url"));
    for url in single.chain(batch).filter_map(Value::as_str) {
        let Some(rest) = url.strip_prefix("cutex:service/") else {
            continue;
        };
        let (slug, path_part) = rest.split_once('/').unwrap_or((rest, ""));
        crate::services::store::validate_slug(slug)
            .map_err(|_| RelayError::new("invalid_request"))?;
        let mapped = format!("http://{slug}.svc.localhost/{path_part}");
        let parsed = url::Url::parse(&mapped).map_err(|_| RelayError::new("invalid_request"))?;
        if parsed.host_str() != Some(format!("{slug}.svc.localhost").as_str())
            || !parsed.username().is_empty()
            || parsed.password().is_some()
        {
            return Err(RelayError::new("invalid_request"));
        }
        // Only desktop main knows the live local/SSH/dev-direct connection
        // port. Validate the reference, but preserve it byte-for-byte.
    }
    Ok(())
}
pub(super) fn begin_command(
    repo: &RequestIdempotencyRepository,
    scope: &str,
    input: &AgentCommand,
    negotiated: bool,
    canonical: &Value,
) -> anyhow::Result<BeginRequest> {
    let method = if non_persistent(input, negotiated) {
        "thread/read"
    } else if input.tool == "browser_release" {
        "browser/release"
    } else {
        "browser/write"
    };
    repo.begin_for_method(method, scope, &input.request_id, canonical)
}
fn read_only(input: &AgentCommand) -> bool {
    read_only_wire(&input.tool, &input.arguments)
}
pub(super) fn read_only_wire(tool: &str, arguments: &Value) -> bool {
    matches!(
        tool,
        "browser_list" | "browser_read" | "browser_find" | "browser_screenshot" | "browser_identities"
    ) || tool == files::TOOL && arguments["mode"] == "downloads"
      || tool == "browser_act"
        && match (arguments.get("action"), arguments.get("actions")) {
            (Some(action), None) => action["kind"] == "wait",
            (None, Some(actions)) => super::commands::only_waits(actions),
            _ => false,
        }
}
fn non_persistent(input: &AgentCommand, negotiated: bool) -> bool {
    read_only(input) || input.tool == "browser_claim" && !negotiated
}
fn wire_request_id(input: &AgentCommand) -> String {
    if read_only(input) {
        format!("browser-read-{}", uuid::Uuid::new_v4().simple())
    } else {
        input.request_id.clone()
    }
}
#[cfg(test)]
pub(super) fn duplicate_wait_for_test(
    relay: &Arc<Relay>,
    repo: &RequestIdempotencyRepository,
    key: &str,
) -> Result<Reply> {
    let listener = std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).unwrap();
    let _caller = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (stream, _) = listener.accept().unwrap();
    wait(relay, repo, key, &stream, false, false)
}

fn wait(
    relay: &Arc<Relay>,
    repo: &RequestIdempotencyRepository,
    key: &str,
    stream: &TcpStream,
    owns_admission: bool,
    file_write: bool,
) -> Result<Reply> {
    let admission_wait = Instant::now() + Duration::from_secs(30);
    loop {
        let receipt = match relay.receipt(key) {
            Ok(receipt) => receipt,
            Err(_) => {
                let (scope, id) = key
                    .split_once('\0')
                    .ok_or(RelayError::new("stale_request"))?;
                let prefix = scope.get(..73).ok_or(RelayError::new("stale_request"))?;
                let records = repo
                    .browser_lookup(prefix, id)
                    .map_err(|_| RelayError::new("browser_unavailable"))?;
                if let Some(metadata) = records.first().and_then(|r| r.metadata.as_ref()) {
                    return Ok(persisted_reply(metadata, file_write));
                }
                if records.first().is_none_or(|r| r.state != "forwarded")
                    || Instant::now() >= admission_wait
                {
                    return Err(RelayError::new("outcome_unknown"));
                }
                let state = relay
                    .state
                    .lock()
                    .map_err(|_| RelayError::new("browser_unavailable"))?;
                let _ = relay
                    .changed
                    .wait_timeout(state, Duration::from_millis(100))
                    .map_err(|_| RelayError::new("browser_unavailable"))?;
                continue;
            }
        };
        if receipt.status.terminal() {
            // Claim clones settle once, so a late duplicate cannot modify a
            // replacement reservation after a deterministic refusal.
            let _ = settle_receipt(repo, &receipt);
            if !owns_admission && receipt.dispatched
                && matches!(receipt.operation_kind.as_str(), "tab.act" | "tab.actBatch")
            {
                // A duplicate may race delivery of the first response. Losing
                // observation rights leaves the status available, never the body.
                if !relay.can_redeliver_action(&receipt) {
                    let error = receipt.code.unwrap_or(RelayError::new("request_result_not_retained"));
                    let refusal = receipt.detail.as_ref()
                        .and_then(|detail| super::click_dialog::input_refusal_details(error.code, detail));
                    return Ok(Reply::error_with(error, refusal.as_ref(), None)
                        .dispatched(true));
                }
            }
            if let Some(content) = receipt.content {
                let mut value = Arc::clone(&content.value);
                if receipt.operation_kind == files::KIND {
                    if let Err(error) = relay.check_file_delivery(key, Some(Arc::make_mut(&mut value))) {
                        let error = if receipt.dispatched && receipt.mutating {
                            RelayError::new("outcome_unknown")
                        } else {
                            error
                        };
                        return Ok(Reply::error(error, None).dispatched(receipt.dispatched));
                    }
                }
                return Ok(Reply {
                    status: 200,
                    value,
                    delivered: Some(key.into()),
                    retained: Some(content),
                });
            }
            if file_write && receipt.dispatched && (!owns_admission || receipt.status == Status::Succeeded) {
                return Ok(Reply::error(RelayError::new("outcome_unknown"), None).dispatched(true));
            }
            return Ok(Reply::failure_receipt(&receipt, RelayError::new("request_result_not_retained")));
        }
        // MCP uses one request/connection. A closed caller cancels only this
        // request; it never revokes the owner's underlying grant.
        stream
            .set_nonblocking(true)
            .map_err(|_| RelayError::new("browser_unavailable"))?;
        let mut byte = [0];
        let peek = stream.peek(&mut byte);
        let _ = stream.set_nonblocking(false);
        if matches!(peek, Ok(0)) || peek.is_err_and(|e| e.kind() != std::io::ErrorKind::WouldBlock)
        {
            if !owns_admission {
                return Err(RelayError::new("cancelled"));
            }
            relay.cancel(key, "cancelled")?;
            continue;
        }
        let state = relay
            .state
            .lock()
            .map_err(|_| RelayError::new("browser_unavailable"))?;
        let _ = relay
            .changed
            .wait_timeout(state, Duration::from_millis(100))
            .map_err(|_| RelayError::new("browser_unavailable"))?;
    }
}
pub fn status(
    relay: &Arc<Relay>,
    request: &SimpleHttpRequest,
    context: ManagementRequestContext,
    id: &str,
    cancel: bool,
) -> Result<Reply> {
    let agent = auth::agent(request, context, false)?;
    owned_status(relay, repository()?, &agent, id, cancel)
}

pub(super) fn owned_status(
    relay: &Relay,
    repo: &RequestIdempotencyRepository,
    agent: &auth::AgentContext,
    id: &str,
    cancel: bool,
) -> Result<Reply> {
    let old = repo
        .browser_lookup(&prefix(agent), id)
        .map_err(|_| RelayError::new("browser_unavailable"))?;
    // A definite refusal releases its row so the caller can resend; another
    // agent's rows are not visible under this prefix. Either way nothing is kept.
    if old.is_empty() {
        return Err(RelayError::new("request_result_not_retained"));
    }
    if old.len() != 1 {
        return Err(RelayError::new("permission_denied"));
    }
    let old = &old[0];
    let key = key(&old.scope, id);
    if cancel {
        let cancelled = match relay.cancel(&key, "cancelled") {
            Ok(cancelled) => cancelled,
            Err(error) if error.code == "stale_request" => false,
            Err(error) => return Err(error),
        };
        if let Ok(receipt) = relay.receipt(&key) {
            if receipt.status.terminal() {
                settle_receipt(repo, &receipt)?;
            }
        }
        return Ok(Reply::success(json!({"cancelled":cancelled})));
    }
    if !crate::agent_bus::tool_policy::browser_tools_enabled(&agent.session) {
        return Err(RelayError::new("browser_disabled"));
    }
    match relay.metadata(&key) {
        Ok(value) => return Ok(Reply::success(value)),
        Err(error) if error.code == "request_result_not_retained" => {}
        Err(error) => return Err(error),
    }
    Ok(Reply::success(old.metadata.clone().unwrap_or_else(
        || json!({"requestId":id,"status":"outcome_unknown","resultRetained":false}),
    )))
}

#[cfg(test)]
pub(super) fn provision_status_test_profile(session: &str, root: &std::path::Path) -> impl Drop {
    use crate::{
        config::instance::{scoped_test_selection, Selection},
        profiles::model::AccountsStore,
        session::model::{CutexSessionRecord, CutexSessionStore},
    };
    let selection = scoped_test_selection(Selection::Custom(root.join("instance")));
    let mut record = CutexSessionRecord::new(
        session.into(), None, crate::platform::host::current_host_name(),
        root.to_string_lossy().into_owned(), Some("Browser test".into()),
    ).unwrap();
    record.agent_enabled = true;
    record.registration_class = crate::agent_bus::model::AgentRegistrationClass::Persistent;
    let mut sessions = CutexSessionStore::default();
    sessions.sessions.insert(session.into(), record);
    crate::session::store::save_cutex_session_store(&sessions).unwrap();
    let mut profiles = AccountsStore::default();
    profiles.accounts.push(serde_json::from_value(json!({
        "id":"browser-test","name":"Browser test","browser_tools":true
    })).unwrap());
    crate::profiles::store::save_store(&profiles).unwrap();
    assert!(crate::agent_bus::tool_policy::browser_tools_enabled(session));
    selection
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn browser_files_transfer_budget_header_can_only_shorten_actual_selection() {
        let input = |tool: &str, arguments: Value| AgentCommand {
            request_id: "test".into(), tool: tool.into(), arguments,
        };
        let mut req = SimpleHttpRequest { method: "POST".into(), path: "/v2/browser/commands".into(),
            headers: Default::default(), body: vec![] };
        let selection = input(files::TOOL, json!({"mode":"set"}));
        assert_eq!(file_transfer_limit(&req, &selection).unwrap(), None);
        req.headers.insert(files::TRANSFER_BUDGET_HEADER.into(), "42000".into());
        assert_eq!(file_transfer_limit(&req, &selection).unwrap(), Some(Duration::from_secs(42)));
        for bad in [input(files::TOOL, json!({"mode":"set","checkOnly":true})),
            input(files::TOOL, json!({"mode":"downloads"})), input("browser_act", json!({}))] {
            assert_eq!(file_transfer_limit(&req, &bad).unwrap_err().code, "invalid_request");
        }
        for invalid in ["0", "225001", "NaN"] {
            req.headers.insert(files::TRANSFER_BUDGET_HEADER.into(), invalid.into());
            assert_eq!(file_transfer_limit(&req, &selection).unwrap_err().code, "invalid_request");
        }
    }

    #[test]
    fn browser_files_durable_status_keeps_the_outcome_and_duplicate_keeps_its_guard() {
        let _home = crate::config::paths::test_home_env_lock();
        let root = std::env::temp_dir().join(format!("browser-files-status-{}", uuid::Uuid::new_v4()));
        let repo = RequestIdempotencyRepository::open(&root, "fixture".into()).unwrap();
        let relay = Relay::new();
        let agent = auth::AgentContext { session: "cutex.files".into(), runtime: "stock.a".into(),
            thread: "t".into(), generation: 1, turn: "next-turn".into(), credential_identity: "fixture".into() };
        let profile = provision_status_test_profile(&agent.session, &root);
        let scope = scope(&agent, "d");
        let upload = json!({"tool":files::TOOL,"arguments":{"mode":"set","guestId":"g","fileRefs":["cutex:file/f"]}});
        for (id, status) in [("completed", Status::Succeeded), ("unknown", Status::OutcomeUnknown)] {
            let BeginRequest::Forward(claim) = repo.begin(&scope, id, &upload).unwrap() else { panic!() };
            complete(&repo, &claim, status, None, None).unwrap();
            let view = owned_status(&relay, &repo, &agent, id, false).unwrap();
            assert_eq!(view.value["status"], json!(status));
            assert_eq!(view.value["resultRetained"], false);
            assert_eq!(owned_status(&relay, &repo, &agent, id, true).unwrap().value["cancelled"], false);
            match repo.begin(&scope, id, &upload).unwrap() {
                BeginRequest::Completed(record) if status == Status::Succeeded => {
                    assert_eq!(persisted_reply(&record.body, true).value["error"]["code"], "outcome_unknown");
                }
                BeginRequest::OutcomeUnknown if status == Status::OutcomeUnknown => {}
                replay => panic!("file write could be re-admitted: {replay:?}"),
            }
        }
        let mut other = agent.clone();
        other.credential_identity = "different-agent".into();
        assert_eq!(owned_status(&relay, &repo, &other, "completed", false).err().unwrap().code, "request_result_not_retained");
        assert_eq!(owned_status(&relay, &repo, &other, "unknown", true).err().unwrap().code, "request_result_not_retained");
        crate::profiles::store::save_store(&crate::profiles::model::AccountsStore::default()).unwrap();
        assert_eq!(owned_status(&relay, &repo, &agent, "completed", false).err().unwrap().code, "browser_disabled");
        assert_eq!(owned_status(&relay, &repo, &agent, "unknown", true).unwrap().value["cancelled"], false);
        drop(profile);
        drop(repo);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn release_survives_write_and_script_pressure_without_following_a_reused_guest() {
        use crate::browser_relay::state::{Binding, DesktopIdentity};
        let root = std::env::temp_dir().join(format!("browser-release-{}", uuid::Uuid::new_v4()));
        let repo = RequestIdempotencyRepository::open(&root, "fixture".into()).unwrap();
        let agent = auth::AgentContext { session: "cutex.s".into(), runtime: "stock.a".into(),
            thread: "t".into(), generation: 1, turn: "turn".into(), credential_identity: "fixture".into() };
        let scope = scope(&agent, "d");
        for i in 0..256 {
            let id = format!("old-{i}");
            let BeginRequest::Forward(claim) = repo.begin(&scope, &id, &json!({})).unwrap() else { panic!() };
            if i < 240 {
                complete(&repo, &claim, Status::Succeeded, None, None).unwrap();
            } else {
                repo.mark_outcome_unknown(&claim).unwrap();
            }
        }
        for i in 240..256 {
            assert!(matches!(repo.begin(&scope, &format!("old-{i}"), &json!({})).unwrap(), BeginRequest::OutcomeUnknown));
        }
        for i in 0..16 {
            assert!(matches!(repo.begin(&scope, &format!("live-{i}"), &json!({})).unwrap(), BeginRequest::Forward(_)));
        }
        let BeginRequest::CapacityExceeded(full) = repo.begin(&scope, "full", &json!({})).unwrap() else { panic!() };
        assert_eq!(full.quota_scope, "browser_session_in_flight");
        let script_scope = format!("{}script", prefix(&agent));
        for i in 0..4 {
            assert!(matches!(repo.begin_browser_script(&script_scope, &format!("js-{i}"), &json!({}), &agent.session).unwrap(), BeginRequest::Forward(_)));
        }
        assert!(matches!(repo.begin_browser_script(&script_scope, "js-full", &json!({}), &agent.session).unwrap(), BeginRequest::CapacityExceeded(_)));
        // Legacy scopes still occupy global browser slots without a session group.
        let other = format!("{}legacy", prefix(&agent));
        for i in 16..2000 {
            assert!(matches!(repo.begin(&other, &format!("global-{i}"), &json!({})).unwrap(), BeginRequest::Forward(_)));
        }
        let BeginRequest::CapacityExceeded(full) = repo.begin(&other, "extra", &json!({})).unwrap() else { panic!() };
        assert_eq!((full.quota_scope, full.in_flight_records), ("browser_global", 2000));
        assert!(full.details().get("retryAfterMs").is_none());

        let relay = Arc::new(Relay::new());
        let identity = DesktopIdentity { id: "root:test".into(), valid: Arc::new(|| Ok(true)) };
        let registration = relay.register(identity.clone(), Registration {
            device_id: "d".into(), host_id: "local".into(), provider_id: "browser".into(),
            executor: "inApp".into(), capabilities: vec![],
        }, 10_000, 30_000).unwrap();
        let binding = Binding { identity: &identity, device_id: "d",
            generation: registration["connectionGeneration"].as_str().unwrap(),
            key: registration["connectionKey"].as_str().unwrap() };
        let _stream = relay.attach(&binding, None).unwrap();
        let grant = || {
            let lease = relay.grant_checked(&binding, GrantRequest {
                device_id: "d".into(), guest_id: "g".into(), cutex_session_id: agent.session.clone(),
                title: "Page".into(), url: "about:blank".into(), source: GrantSource::Owner {},
            }, "Agent".into()).unwrap();
            relay.activate(&binding, &lease.lease_id).unwrap();
            lease.lease_id
        };
        let first = grant();
        let mut input = AgentCommand { request_id: "release".into(), tool: "browser_release".into(),
            arguments: json!({"title":"Release","guestId":"g","leaseId":first}) };
        input.validate().unwrap();
        let select = |session: &str, args: &Value| release_target(&relay.state.lock().unwrap(), session, args);
        assert!(select("cutex.other", &input.arguments).is_err());
        assert_eq!(list_tabs(&relay.state.lock().unwrap(), &agent.session)[0]["leaseId"], first);
        let target = select(&agent.session, &input.arguments).unwrap();
        let legacy = json!({"title":"Release","guestId":"g"});
        let pinned = select(&agent.session, &legacy).unwrap();
        let begin = |cmd: &AgentCommand| begin_command(&repo, &scope, cmd, false, &canonical(cmd)).unwrap();
        let BeginRequest::Forward(claim) = begin(&input) else { panic!() };
        release_pinned(&relay, &agent.session, &input.arguments, &target).unwrap();
        complete(&repo, &claim, Status::Succeeded, None, None).unwrap();
        let replacement = grant();
        assert_ne!(replacement, first);
        assert!(matches!(begin(&input), BeginRequest::Completed(_)));
        assert!(select(&agent.session, &input.arguments).is_err());
        assert!(release_pinned(&relay, &agent.session, &legacy, &pinned).is_err());
        input.arguments["leaseId"] = json!(replacement);
        assert!(matches!(begin(&input), BeginRequest::Conflict));
        let mut stale = select(&agent.session, &input.arguments).unwrap();
        stale.generation.push('x');
        assert!(release_pinned(&relay, &agent.session, &input.arguments, &stale).is_err());
        assert_eq!(select(&agent.session, &input.arguments).unwrap().id, replacement);
        drop(repo);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn browser_heartbeat_projects_only_live_session_observations() {
        use crate::browser_relay::state::{Binding, DesktopIdentity};
        let relay = Arc::new(Relay::new());
        let identity = DesktopIdentity { id: "root:test".into(), valid: Arc::new(|| Ok(true)) };
        let register = || relay.register(identity.clone(), Registration {
            device_id: "d".into(), host_id: "local".into(), provider_id: "browser".into(),
            executor: "inApp".into(), capabilities: vec![TAB_OBSERVATION_V1.into()],
        }, 10_000, 30_000).unwrap();
        let binding = |registration: &Value| {
            (registration["connectionGeneration"].as_str().unwrap().to_string(),
                registration["connectionKey"].as_str().unwrap().to_string())
        };
        let (generation, key) = binding(&register());
        let first = Binding { identity: &identity, device_id: "d", generation: &generation, key: &key };
        let first_stream = relay.attach(&first, None).unwrap();
        let grant = |connection: &Binding<'_>, session: &str, guest: &str| {
            let lease = relay.grant_checked(connection, GrantRequest {
                device_id: "d".into(), guest_id: guest.into(), cutex_session_id: session.into(),
                title: "Previous title".into(), url: "about:blank".into(), source: GrantSource::Owner {},
            }, "Agent".into()).unwrap();
            relay.activate(connection, &lease.lease_id).unwrap();
            lease.lease_id
        };
        let first_id = grant(&first, "cutex.one", "a");
        let second_id = grant(&first, "cutex.two", "b");
        let sample = |id: &str| json!({"leaseId":id,"committedUrl":"https://user:secret@example.test/committed?secret=value",
            "pendingUrl":format!("https://example.test/{}", "x".repeat(4096)), "title":"Current title","pageGeneration":2,
            "loading":true,"controller":"agent","availability":"background"});
        let publish = |connection: &Binding<'_>, bytes: &[u8]| {
            let heartbeat: Heartbeat = parse(bytes).unwrap();
            relay.heartbeat_observation(connection, Duration::from_secs(30), heartbeat.owner_activity, heartbeat.observations()).unwrap();
        };
        let list = |session| list_tabs(&relay.state.lock().unwrap(), session);
        let mut invalid_generation = sample(&second_id);
        invalid_generation["pageGeneration"] = json!(0);
        let invalid_unicode = sample(&second_id).to_string().replace("Current title", r"\ud83d");
        publish(&first, format!(r#"{{"ownerActivity":true,"tabs":[{},{invalid_generation},{invalid_unicode}]}}"#, sample(&first_id)).as_bytes());
        let current = list("cutex.one");
        assert_eq!(current.len(), 1);
        assert_eq!(current[0]["guestId"], "a");
        assert_eq!(current[0]["url"], "https://example.test/committed");
        assert_eq!(current[0]["committedUrl"], current[0]["url"]);
        assert_eq!(current[0]["pendingUrl"], Value::Null);
        assert_eq!(current[0]["pageGeneration"], 2);
        assert_eq!(list("cutex.two")[0]["observationAgeMs"], Value::Null);
        assert!(relay.state.lock().unwrap().devices["d"].owner_activity.is_some());

        let paused = json!({"leaseId":first_id,"committedUrl":null,"pendingUrl":null,"title":"","pageGeneration":2,
            "loading":false,"controller":"owner","availability":"paused"});
        publish(&first, json!({"tabs":[paused]}).to_string().as_bytes());
        let current = list("cutex.one");
        assert_eq!(current[0]["url"], Value::Null);
        assert_eq!(current[0]["title"], "");
        assert_eq!(current[0]["availability"], "paused");
        relay.owner_revoke(&first, &first_id).unwrap();
        assert!(list("cutex.one").is_empty());
        assert!(relay.state.lock().unwrap().devices["d"].tab_observations.as_ref().unwrap().1.is_empty());

        publish(&first, json!({"tabs":[sample(&second_id)]}).to_string().as_bytes());
        assert_eq!(list("cutex.two")[0]["title"], "Current title");
        drop(first_stream);
        let (generation, key) = binding(&register());
        let replacement = Binding { identity: &identity, device_id: "d", generation: &generation, key: &key };
        let _replacement_stream = relay.attach(&replacement, None).unwrap();
        grant(&replacement, "cutex.two", "b");
        publish(&replacement, json!({"tabs":[sample(&second_id)]}).to_string().as_bytes());
        let current = list("cutex.two");
        assert_eq!(current[0]["title"], "Previous title");
        assert_eq!(current[0]["observationAgeMs"], Value::Null);
    }

    #[test]
    fn browser_duplicate_waiter_disconnect_does_not_cancel_original_dispatched_write() {
        use super::super::state::{Binding, DesktopIdentity};
        let relay = Arc::new(Relay::new());
        let identity = DesktopIdentity {
            id: "root:test".into(),
            valid: Arc::new(|| Ok(true)),
        };
        let registration = relay
            .register(
                identity.clone(),
                Registration {
                    device_id: "d".into(),
                    host_id: "local".into(),
                    provider_id: "browser".into(),
                    executor: "inApp".into(),
                    capabilities: Vec::new(),
                },
                10000,
                30000,
            )
            .unwrap();
        let binding = Binding {
            identity: &identity,
            device_id: "d",
            generation: registration["connectionGeneration"].as_str().unwrap(),
            key: registration["connectionKey"].as_str().unwrap(),
        };
        let device = relay.attach(&binding, None).unwrap();
        device.receiver.recv().unwrap();
        let lease = relay
            .grant_checked(
                &binding,
                GrantRequest {
                    device_id: "d".into(),
                    guest_id: "g".into(),
                    cutex_session_id: "cutex.s".into(),
                    title: "Page".into(),
                    url: "about:blank".into(),
                    source: GrantSource::Owner {},
                },
                "Agent".into(),
            )
            .unwrap();
        relay.activate(&binding, &lease.lease_id).unwrap();
        let agent = auth::AgentContext {
            session: "cutex.s".into(),
            runtime: "runtime".into(),
            thread: "thread".into(),
            generation: 1,
            turn: "turn".into(),
            credential_identity: "fixture".into(),
        };
        let root = std::env::temp_dir().join(format!("browser-waiter-{}", uuid::Uuid::new_v4()));
        let repo = RequestIdempotencyRepository::open(&root, "fixture".into()).unwrap();
        let scope = format!("{}d", prefix(&agent));
        let request_key = key(&scope, "request");
        let operation = json!({"kind":"tab.navigate","url":"http://localhost/"});
        let BeginRequest::Forward(claim) = repo.begin(&scope, "request", &operation).unwrap()
        else {
            panic!()
        };
        relay
            .enqueue(Admission {
                key: request_key.clone(),
                request_id: "request".into(),
                digest: "digest".into(),
                authority: Authority {
                    agent,
                    actor: None,
                    current: Arc::new(|| true),
                    identity_current: Arc::new(|| true),
                },
                plan: Plan {
                    target: lease.target,
                    generation: binding.generation.into(),
                    lease_id: Some(lease.lease_id),
                    operation,
                    open_visibility_ignored: false,
                    dialog_page: None,
                    file_fence: None,
                },
                title: "Navigate".into(),
                deadline: Instant::now() + COMMAND_TIMEOUT,
                purpose: "agent",
                claim: Some(claim),
            })
            .unwrap();
        assert!(!relay.receipt(&request_key).unwrap().dispatched);
        let marker = device.receiver.recv().unwrap();
        relay.prepare_frame(&binding, &marker).unwrap().unwrap();
        assert!(relay.receipt(&request_key).unwrap().dispatched);
        let listener = std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).unwrap();
        let caller = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (server, _) = listener.accept().unwrap();
        drop(caller);
        assert_eq!(
            wait(&relay, &repo, &request_key, &server, false, false)
                .err()
                .unwrap()
                .code,
            "cancelled"
        );
        assert_eq!(
            relay.receipt(&request_key).unwrap().status,
            Status::Dispatched
        );
        assert_eq!(
            wait(&relay, &repo, &request_key, &server, true, false)
                .unwrap()
                .value["error"]["code"],
            "outcome_unknown"
        );
        assert_eq!(
            relay.receipt(&request_key).unwrap().status,
            Status::OutcomeUnknown
        );
        drop(repo);
        let _ = std::fs::remove_dir_all(root);
    }
    #[test]
    fn browser_read_operations_do_not_reserve_durable_rows() {
        for tool in [
            "browser_list",
            "browser_read",
            "browser_find",
            "browser_screenshot",
        ] {
            assert!(read_only(&AgentCommand {
                request_id: "r".into(),
                tool: tool.into(),
                arguments: json!({})
            }));
        }
        assert!(read_only(&AgentCommand {
            request_id: "r".into(),
            tool: "browser_act".into(),
            arguments: json!({"action":{"kind":"wait"}})
        }));
        for tool in [
            "browser_open",
            "browser_navigate",
            "browser_release",
            "browser_claim",
            "browser_act",
        ] {
            assert!(!read_only(&AgentCommand {
                request_id: "r".into(),
                tool: tool.into(),
                arguments: json!({"action":{"kind":"click"}})
            }));
        }
    }
    #[test]
    fn browser_claim_polling_and_pre_admission_refusals_do_not_consume_write_quota() {
        let dir = std::env::temp_dir().join(format!("browser-refusal-{}", uuid::Uuid::new_v4()));
        let repo = RequestIdempotencyRepository::open_with_policy(&dir, "fixture".into(), request_idempotency::RetentionPolicy { max_records: 1, ..Default::default() }).unwrap();
        let prefix = format!("browser:{}:", "a".repeat(64));
        let scope = format!("{prefix}device");
        let claim = AgentCommand { request_id: "claim".into(), tool: "browser_claim".into(), arguments: json!({}) };
        assert!(non_persistent(&claim, false));
        assert!(!read_only(&claim));
        // Reads and approval intentions bypass even an already-full quota.
        let BeginRequest::Forward(protected) = repo.begin(&scope, "protected", &json!({})).unwrap() else { panic!(); };
        repo.mark_outcome_unknown(&protected).unwrap();
        for n in 0..100 {
            let id = format!("claim-{n}");
            let BeginRequest::Forward(ephemeral) = repo.begin_for_method(if non_persistent(&claim, false) { "thread/read" } else { "browser/write" }, &scope, &id, &json!({})).unwrap() else { panic!(); };
            assert_eq!(immediate_error(&repo, &ephemeral, RelayError::new("approval_required"), Some("apr-fixture")).unwrap().value["error"]["details"]["approvalId"], "apr-fixture");
            assert!(repo.browser_lookup(&prefix, &id).unwrap().is_empty());
        }
        assert_eq!(repo.browser_lookup(&prefix, "protected").unwrap()[0].state, "outcome_unknown");
        drop(repo);
        let _ = std::fs::remove_dir_all(dir);

        let dir = std::env::temp_dir().join(format!("browser-refusal-{}", uuid::Uuid::new_v4()));
        let repo = RequestIdempotencyRepository::open_with_policy(&dir, "fixture".into(), request_idempotency::RetentionPolicy { max_records: 1, ..Default::default() }).unwrap();
        for code in ["approval_required", "approval_denied", "permission_denied", "busy"] {
            let BeginRequest::Forward(claim) = repo.begin(&scope, code, &json!({})).unwrap() else { panic!(); };
            immediate_error(&repo, &claim, RelayError::new(code), None).unwrap();
            assert!(repo.browser_lookup(&prefix, code).unwrap().is_empty());
        }
        drop(repo);
        let _ = std::fs::remove_dir_all(dir);
    }
    #[test]
    fn browser_deterministic_refusal_classification_is_operation_and_dispatch_specific() {
        let mut receipt = Receipt { key: "k".into(), status: Status::Failed, dispatched: true, mutating: true,
            operation_kind: "tab.act".into(), code: None, detail: None, content: None, claim: None };
        for kind in ["tab.act", "tab.navigate", "tabs.open"] {
            receipt.operation_kind = kind.into();
            for code in ["permission_denied", "target_hidden", "owner_paused", "invalid_request", "browser_identity_unavailable", "unsupported_operation", "scope_invalid", "scope_unsupported", "navigation_failed", "service_auth_failed", "service_unavailable", "deadline_exceeded", "cancelled", "outcome_unknown"] {
                receipt.code = Some(RelayError::new(code));
                assert_eq!(deterministic_refusal(&receipt),
                    code == "unsupported_operation" || kind == "tab.act" && matches!(code, "permission_denied" | "target_hidden" | "owner_paused" | "invalid_request")
                    || kind == "tabs.open" && code == "browser_identity_unavailable", "{kind}:{code}");
                receipt.status = Status::OutcomeUnknown;
                assert!(!deterministic_refusal(&receipt), "unknown {kind}:{code}");
                receipt.status = Status::Failed;
            }
        }
        receipt.dispatched = false;
        receipt.code = Some(RelayError::new("deadline_exceeded"));
        assert!(deterministic_refusal(&receipt));
        receipt.status = Status::Cancelled;
        assert!(deterministic_refusal(&receipt));
        receipt.status = Status::Succeeded;
        assert!(!deterministic_refusal(&receipt));
    }
    #[test]
    fn browser_dialog_input_refusals_keep_a_durable_no_replay_guard() {
        let dir = std::env::temp_dir().join(format!("browser-dialog-refusal-{}", uuid::Uuid::new_v4()));
        let repo = RequestIdempotencyRepository::open_with_policy(
            &dir, "fixture".into(), Default::default(),
        ).unwrap();
        let scope = "browser:dialog-fixture:device";
        for kind in ["tab.act", "tab.actBatch"] {
            for (code, reason, rule, expected) in [
                ("approval_required", DIALOG_ACCEPT_NEEDS_BOUND_CLICK, "untrusted",
                    json!({"reason":DIALOG_ACCEPT_NEEDS_BOUND_CLICK})),
                ("permission_denied", DIALOG_ACCEPT_NEEDS_BOUND_CLICK, CLICK_WITH_DIALOG_RULE,
                    json!({"reason":DIALOG_ACCEPT_NEEDS_BOUND_CLICK,"rule":CLICK_WITH_DIALOG_RULE})),
                ("permission_denied", DIALOG_PROMPT_NEEDS_EXPLICIT_TEXT, CLICK_WITH_DIALOG_RULE,
                    json!({"reason":DIALOG_PROMPT_NEEDS_EXPLICIT_TEXT})),
            ] {
                let id = format!("{kind}-{code}-{reason}");
                let body = json!({"kind":kind});
                let BeginRequest::Forward(claim) = repo.begin(scope, &id, &body).unwrap() else { panic!(); };
                let receipt = Receipt {
                    key: id.clone(), status: Status::Failed, dispatched: true, mutating: true,
                    operation_kind: kind.into(), code: Some(RelayError::new(code)),
                    detail: Some(json!({"reason":reason,"rule":rule,"stage":"private_stage","text":"private"})),
                    content: None, claim: Some(claim),
                };
                assert!(!deterministic_refusal(&receipt));
                settle_receipt(&repo, &receipt).unwrap();
                let BeginRequest::Completed(saved) = repo.begin(scope, &id, &body).unwrap() else { panic!(); };
                let reply = persisted_reply(&saved.body, false);
                assert_eq!(reply.value["error"]["code"], code);
                assert_eq!(reply.value["error"]["details"], expected);
                assert_eq!(reply.value["error"]["retryable"], false);
            }
        }
        drop(repo);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn browser_capacity_reply_preserves_actual_retry_and_counts() {
        let reply = Reply::capacity(request_idempotency::CapacityExceeded {
            quota_scope: "browser_history", recovery: "wait_for_expiry",
            max_records: 256, unresolved_records: 240, in_flight_records: 8, retry_after_ms: 600_000,
        });
        assert_eq!(reply.status, 503);
        assert_eq!(reply.value["error"]["details"]["retryAfterMs"], 600_000);
        assert_eq!(reply.value["error"]["details"]["maxRecords"], 256);
        assert_eq!(reply.value["error"]["retryable"], true);
    }
    #[test]
    fn browser_duplicate_terminal_refusal_settles_the_new_reservation_without_redispatch() {
        let dir = std::env::temp_dir().join(format!("browser-replay-refusal-{}", uuid::Uuid::new_v4()));
        let repo = RequestIdempotencyRepository::open(&dir, "fixture".into()).unwrap();
        let prefix = format!("browser:{}:", "a".repeat(64));
        let scope = format!("{prefix}device");
        let BeginRequest::Forward(old) = repo.begin(&scope, "r", &json!({})).unwrap() else { panic!(); };
        let old_receipt = Receipt { key: "k".into(), status: Status::Failed, dispatched: true, mutating: true,
            operation_kind: "tab.act".into(), code: Some(RelayError::new("target_hidden")), detail: None, content: None, claim: Some(old) };
        settle_receipt(&repo, &old_receipt).unwrap();
        let BeginRequest::Forward(new) = repo.begin(&scope, "r", &json!({})).unwrap() else { panic!(); };
        settle_admission(&repo, &new, old_receipt).unwrap();
        assert!(repo.browser_lookup(&prefix, "r").unwrap().is_empty());
        drop(repo);
        let _ = std::fs::remove_dir_all(dir);
    }
    #[test]
    fn browser_same_id_reads_have_distinct_desktop_ledger_ids_but_writes_keep_replay_id() {
        let mut input = AgentCommand {
            request_id: "caller-id".into(),
            tool: "browser_read".into(),
            arguments: json!({}),
        };
        let first = wire_request_id(&input);
        let second = wire_request_id(&input);
        assert_ne!(first, second);
        assert_ne!(first, input.request_id);
        assert!(identifier(&first) && identifier(&second));
        input.tool = "browser_act".into();
        input.arguments = json!({"action":{"kind":"click"}});
        assert_eq!(wire_request_id(&input), input.request_id);
        assert_eq!(wire_request_id(&input), wire_request_id(&input));
    }
    #[test]
    fn browser_scope_is_credential_session_bound_and_lookup_prefix_safe() {
        let a = auth::AgentContext {
            session: "cutex.a".into(),
            runtime: "r".into(),
            thread: "t".into(),
            generation: 1,
            turn: "turn".into(),
            credential_identity: "agent:cred".into(),
        };
        let mut b = a.clone();
        b.session = "cutex.b".into();
        assert_ne!(prefix(&a), prefix(&b));
        assert_eq!(prefix(&a).len(), 73);
        b = a.clone();
        b.credential_identity = "replacement".into();
        assert_ne!(prefix(&a), prefix(&b));
        assert_eq!(&scope(&a, "a")[73..146], &scope(&b, "b")[73..146]);
        assert_ne!(key("a:b", "c"), key("a", "b:c"));
    }
    #[test]
    fn browser_service_mapping_cannot_change_authority() {
        let mut plan = Plan {
            target: Target {
                host_id: "local".into(),
                device_id: "d".into(),
                guest_id: None,
            },
            generation: "g".into(),
            lease_id: None,
            operation: json!({"kind":"tabs.open","url":"cutex:service/web/path?q=1"}),
            open_visibility_ignored: false,
            dialog_page: None,
            file_fence: None,
        };
        normalize_operation(&mut plan).unwrap();
        assert_eq!(plan.operation["url"], "cutex:service/web/path?q=1");
        for host in ["local", "ssh-test", "dev-browser-i2"] {
            plan.target.host_id = host.into();
            normalize_operation(&mut plan).unwrap();
            assert_eq!(plan.operation["url"], "cutex:service/web/path?q=1");
        }
        for url in [
            "cutex:service/evil@host/path",
            "cutex:service/web:80/path",
            "cutex:service/../secret",
        ] {
            plan.operation["url"] = json!(url);
            assert!(normalize_operation(&mut plan).is_err());
        }
    }
    #[test]
    fn browser_wait_accepts_and_preserves_service_reference_through_admission_validation() {
        let input = AgentCommand { request_id: "wait".into(), tool: "browser_act".into(), arguments: json!({
            "title":"Wait for service", "guestId":"g", "action":{"kind":"wait","condition":{"kind":"url","url":"cutex:service/web/path?q=1"}}
        }) };
        input.validate().unwrap();
        let mut plan = Plan { target: Target { host_id: "ssh-alias".into(), device_id: "d".into(), guest_id: Some("g".into()) }, generation: "generation".into(), lease_id: Some("lease".into()), operation: json!({"kind":"tab.act","action":input.arguments["action"]}), open_visibility_ignored: false, dialog_page: None, file_fence: None };
        normalize_operation(&mut plan).unwrap();
        assert_eq!(plan.operation["action"]["condition"]["url"], "cutex:service/web/path?q=1");
        plan.operation["action"]["condition"]["url"] = json!("cutex:service/evil@host/path");
        assert!(normalize_operation(&mut plan).is_err());
    }
}

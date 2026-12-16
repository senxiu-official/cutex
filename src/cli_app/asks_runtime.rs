//! The management process side of asks (委托): the runtime adapter the ask
//! scheduler uses, and the driver thread (asks design §5.3).
//!
//! Native hooks (cute-codex `feat/ask-hooks`, design §12.2) are detected per
//! runtime connection from the `initialize` response:
//! - N1 `externalInputAdmissions: ["exclusiveTurn"]`: without it asks are
//!   held `runtimeUnsupported` (never submitted through the merging path);
//! - N2 `externalInputGateControl: ["resume", "interruptKeepGate"]`: without
//!   it a requester stop of a running ask is refused (`n2_unavailable`) and
//!   owner resume only reopens the cutex admission.

use cutex::platform::lock_accounting::checked_operation;
use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;

use chrono::Utc;
use serde_json::json;

use cutex::app_server::external_input::{
    Delivery, Envelope, ExclusiveSubmit, ExternalInputClient, HoldReason, ImageCapability, MessageKey, ProcessingState,
};
use cutex::asks::scheduler::{AskRuntime, NativeMessageStatus, ReconciliationTurn, RespondOutcome, Submission, SubmitOutcome, TargetStatus};
use cutex::app_server::external_input::size::ReceiverLimit;
use cutex::asks::store::AskStore;

mod client_cache;
mod resume_gate;

#[cfg(test)]
mod pause_tests;

#[cfg(test)]
#[path = "disposal_dispatch_tests.rs"]
pub(crate) mod disposal_dispatch_tests;

use super::app_server_runtime;
use super::app_server_user_input;

/// Scheduler period.
const TICK: Duration = Duration::from_millis(1000);
/// A reconnect to the same session is not retried sooner.
const RECONNECT_RETRY: Duration = Duration::from_secs(30);

// The runtime persisted the gate and its specific explanation before returning
// this refusal. Classify only this response, with no store read or stale state.
fn schema_start_refusal_outcome(outcome: &serde_json::Value) -> bool {
    let code = cutex::runtime::claude::SCHEMA_START_REFUSAL_CODE;
    if !matches!(outcome["status"].as_str(), Some("no_write" | "owner_action_required")) {
        return false;
    }
    if outcome["code"].as_str() == Some(code) { return true; }
    if outcome["status"] != "owner_action_required" { return false; }
    let failure = &outcome["failure"];
    if failure["code"].as_str() == Some(code) { return true; }
    // The current provider serializes LifecycleFailure as a generic failure
    // event, preserving its original code at the start of detail. Accept that
    // exact legacy code boundary, never an arbitrary diagnostic substring.
    failure["code"] == "owner_action_required" && failure["detail"].as_str().is_some_and(|detail| {
        detail.strip_prefix("owner_action_required: ").unwrap_or(detail)
            .strip_prefix(code).is_some_and(|rest| rest.starts_with(": "))
    })
}

/// Reconnect (never launch) to the live runtime of `session`; returns its
/// runtime generation.
fn reconnect_live_runtime(session: &str) -> anyhow::Result<u64> {
    let record = record(session).ok_or_else(|| anyhow::anyhow!("no such session"))?;
    anyhow::ensure!(cutex::asks::wake::runtime_binding_live(&record), "no live runtime binding");
    if record.explicit_launch.is_some() {
        super::management_context::online_management_v2_session(None, session, json!({}))
            .map_err(|error| anyhow::anyhow!("{} ({})", error.message, error.code))?;
    } else {
        let config = cutex::config::store::load_codez_config();
        super::app_server_runtime::recover_persisted_runtime_for_lifecycle(&config, &record)?;
    }
    Ok(record.runtime_generation)
}

/// r274 decision 2 (input ledger switch on): a queued owner message for a
/// Codex agent whose live runtime this process lost (a disconnect) leads to
/// a reconnect, as a pending ask or result does: `reconnect` is background,
/// at most one per session every [`RECONNECT_RETRY`], and never launches.
/// Connecting flushes the queue. Claude and DSH reconnect on their own.
fn reconnect_for_owner_queue(runtime: &ManagementAskRuntime) {
    if !cutex::management::v2::input_ledger::enabled() {
        return;
    }
    let sessions = match cutex::management::v2::user_input::user_input_repository()
        .and_then(|queue| queue.sessions_with_queued_items())
    {
        Ok(sessions) => sessions,
        Err(error) => return eprintln!("delegation: owner queue reconnect check: {error:#}"),
    };
    for session in owner_queue_reconnects(sessions, |session| {
        let Some(record) = record(session) else { return false };
        if record.claude_session.is_some() || record.dsh_session.is_some() {
            return false;
        }
        let connected = app_server_runtime::runtime_manager().status(session).ok().flatten()
            .is_some_and(|status| status.connected && status.runtime_generation == record.runtime_generation);
        !connected && cutex::asks::wake::runtime_binding_live(&record)
    }) {
        if let Err(error) = runtime.reconnect(&session) {
            eprintln!("delegation: reconnect of {session} for queued owner input failed: {error:#}");
        }
    }
}

/// The sessions with queued owner input whose live Codex runtime is not
/// connected here (pure).
fn owner_queue_reconnects(sessions: Vec<String>, disconnected_live: impl Fn(&str) -> bool) -> Vec<String> {
    sessions.into_iter().filter(|session| disconnected_live(session)).collect()
}

#[derive(Default)]
pub(crate) struct ManagementAskRuntime {
    /// One ExternalInput connection per session and runtime generation.
    clients: client_cache::ClientCache<ExternalInputClient>,
    /// Last reconnect attempt per session (rate limit; one at a time).
    reconnects: std::sync::Arc<Mutex<HashMap<String, std::time::Instant>>>,
    resume_retries: Mutex<HashMap<String, resume_gate::Retry>>,
}

/// RPC-only passive ingress keeps the stock bundle/occurrence custody fences
/// on both sides of IO, just like ordinary Native Bus delivery.
pub(crate) fn synchronize_native_notes(session: &str, generation: u64, budget: cutex::app_server::pre_turn_notes::Budget) -> anyhow::Result<cutex::app_server::pre_turn_notes::Report> {
    static CLIENTS: std::sync::OnceLock<ManagementAskRuntime> = std::sync::OnceLock::new();
    CLIENTS.get_or_init(Default::default).with_client_policy(session, generation,
        |client| cutex::app_server::pre_turn_notes::with_client_budget(client,budget), discard_note_report)
}

fn discard_note_report(report:&cutex::app_server::pre_turn_notes::Report) -> bool {
    // A soft diagnostic must still retire a failed connection. The frozen
    // identity is reconciled separately; reconnecting is never a replay here.
    report.skipped.iter().any(|note|note.waiting_for=="nativeReconciliation" && note.error.is_some())
}

pub(super) fn record(session: &str) -> Option<cutex::session::model::CutexSessionRecord> {
    cutex::session::store::with_cutex_session_store(|store| store.sessions.get(session).cloned())
        .ok()
        .flatten()
}

/// Raw/internal interruptions do not grant or inherit the owner's narrow Stop
/// exception. A Side child has no result receiver; leave its parent's proof alone.
pub(super) fn revoke_internal_interrupt(session:&str,thread:&str)->anyhow::Result<()> {
    let bound=cutex::session::store::shared_session_row(session)?
        .and_then(|record|record.app_server_thread_id().map(str::to_owned));
    if bound.as_deref()!=Some(thread){return Ok(());}
    let store=AskStore::open_default()?;
    if store.peek()?.is_some(){store.revoke_stop_answer(session)?;}
    Ok(())
}

fn finish_wake_attempt(session: &str, reserved_at: Option<&str>) {
    let Some(reserved_at) = reserved_at else { return };
    let live = record(session).filter(cutex::asks::wake::runtime_binding_live);
    if let Some(record) = &live { refresh_session_presence(session, Some(record.runtime_generation)); }
    if let Ok(store) = AskStore::open_default() {
        let _ = store.with_state(|state| {
            if live.is_none() || state.presence.get(session).is_some_and(|p| p.online) {
                cutex::asks::wake::finish_wake(state, session, reserved_at);
            }
        });
    }
}

pub(crate) fn image_model_for_occurrence(owner: &str, thread: &str, generation: u64) -> Option<String> {
    let live = super::management_context::load_app_server_runtime_status(owner).ok()??;
    live.image_model_for_occurrence(thread, generation).map(str::to_owned)
}

fn envelope(client: &ExternalInputClient, submission: &Submission) -> anyhow::Result<Envelope> {
    let b=client.binding();
    let capability = if submission.view.as_ref().and_then(|v| v.pointer("/data/ownerImageRefs")).is_some() {
        client.image_capability(image_model_for_occurrence(&b.owner_id, &b.thread_id, b.runtime_generation).as_deref())
    } else {
        ImageCapability::Unknown
    };
    submission.envelope_for_runtime(b, client.supports_structured_view(), capability)
}

pub(super) fn supports_delegation_source(session: &str, generation: u64) -> bool {
    static RUNTIME: std::sync::OnceLock<ManagementAskRuntime> = std::sync::OnceLock::new();
    RUNTIME.get_or_init(Default::default).supports_delegation_source(session, generation)
}

pub(super) fn pa_read_image_capability(session: &str, thread: &str, generation: u64) -> ImageCapability {
    let Some(row) = record(session).filter(|r| r.runtime_generation == generation && r.app_server_thread_id() == Some(thread)) else {
        return ImageCapability::Unknown;
    };
    if row.claude_session.is_some() {
        return ImageCapability::from_adapter_initialize(super::asks_claude::adapter_capabilities(session, generation).as_ref());
    }
    if row.dsh_session.is_some() { return ImageCapability::RuntimeUnsupported; }
    let model = image_model_for_occurrence(session, thread, generation);
    static CLIENTS: std::sync::OnceLock<ManagementAskRuntime>=std::sync::OnceLock::new();
    CLIENTS.get_or_init(Default::default).with_client(session,generation,|client|
        client.image_capability(model.as_deref())).unwrap_or(ImageCapability::Unknown)
}

/// Same inputs give the same envelope (message_status rebuilds its key).
fn build_envelope(
    binding: &cutex::launch::stock::ExternalInputBinding,
    structured_view: bool,
    submission: &Submission,
) -> anyhow::Result<Envelope> {
    submission.envelope(binding, structured_view)
}

/// The native rejection of a message over the receiver's canonical byte
/// policy (cute-codex `ExternalInputContext::new`, checked before anything
/// is recorded): the same message is never accepted, so it is final. Not
/// the runtime-wide "policy blocks restored history" error.
fn rejected_by_size_policy(message: &str) -> bool {
    cutex::app_server::external_input::size::is_size_rejection(message)
}

/// A submit RPC error: final for a size-policy rejection (the connection is
/// fine), otherwise an unknown outcome (the connection is dropped).
fn submit_error_outcome(message: &str, size: (Option<u64>, Option<u64>)) -> SubmitOutcome {
    if rejected_by_size_policy(message) {
        return SubmitOutcome::TooLarge { item_bytes: size.0, limit: size.1 };
    }
    SubmitOutcome::Uncertain(message.to_string())
}

// Decide retirement while the session slot is still locked. Outcome mapping
// happens afterwards and must never remove a client by session name alone.
fn discard_submit_result<T>(result: &anyhow::Result<T>) -> bool {
    result.as_ref().err().is_some_and(|error| !rejected_by_size_policy(&format!("{error:#}")))
}

fn discard_soon_result<T>(result: &anyhow::Result<T>) -> bool {
    discard_submit_result(result) && result.as_ref().err()
        .is_some_and(|error| !format!("{error:#}").contains("does not support soon"))
}

/// What the receiver policy measures (exact serialization).
fn model_item_bytes(envelope: &Envelope) -> u64 {
    cutex::app_server::external_input::size::envelope_item_bytes(envelope) as u64
}

/// The receiver's item limit from the runtime binding (`None`: off).
fn canonical_limit(client: &ExternalInputClient) -> Option<u64> {
    ReceiverLimit::from_policy(&client.binding().canonical_byte_limit).item_limit()
}

fn hold_name(reason: &HoldReason) -> String {
    serde_json::to_value(reason)
        .ok()
        .and_then(|value| value.as_str().map(str::to_string))
        .unwrap_or_else(|| "unknown".into())
}

impl ManagementAskRuntime {
    fn with_client<T>(
        &self,
        session: &str,
        generation: u64,
        use_client: impl FnOnce(&ExternalInputClient) -> T,
    ) -> anyhow::Result<T> {
        self.with_client_policy(session, generation, use_client, |_| false)
    }

    fn with_client_policy<T>(
        &self,
        session: &str,
        generation: u64,
        use_client: impl FnOnce(&ExternalInputClient) -> T,
        discard: impl FnOnce(&T) -> bool,
    ) -> anyhow::Result<T> {
        self.clients.with_client(session, generation, || {
            let path = cutex::session::store::cutex_sessions_path()?;
            ExternalInputClient::connect_rpc_only(&path, session, generation)
        }, use_client, discard)
    }
}

impl ManagementAskRuntime {
    /// r276 agent pause on cute-codex: the bound `thread/toolGate/set`.
    pub(crate) fn set_native_tool_gate(&self, session: &str, held: bool) -> anyhow::Result<super::tool_gate::Push> {
        let record = record(session).ok_or_else(|| anyhow::anyhow!("no such session"))?;
        self.with_client(session, record.runtime_generation, |client| {
            if !client.supports_tool_gate() {
                return Ok(super::tool_gate::Push::Unsupported);
            }
            client.set_tool_gate(held).map(|_| super::tool_gate::Push::Set)
        })?
    }
}

/// Which transport carries an exact (generation + turn fenced) interrupt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ExactInterruptRoute {
    /// Claude adapter: bound `thread/externalInput/interrupt`.
    Claude,
    /// DSH and Kimi (`dsh_session`, ACP adapters): generation-bound
    /// `turn/interrupt` (ACP cancel). They have no ExternalInput ingress.
    Acp,
    /// cute-codex: N2 `interruptKeepGate` over ExternalInput.
    Native,
}

#[cfg(test)]
pub(crate) fn exact_interrupt_route_for_tests(record: &cutex::session::model::CutexSessionRecord) -> ExactInterruptRoute {
    exact_interrupt_route(record)
}

fn exact_interrupt_route(record: &cutex::session::model::CutexSessionRecord) -> ExactInterruptRoute {
    if record.claude_session.is_some() {
        ExactInterruptRoute::Claude
    } else if record.dsh_session.is_some() {
        ExactInterruptRoute::Acp
    } else {
        ExactInterruptRoute::Native
    }
}

fn gate_outcome(gate:anyhow::Result<cutex::asks::pause_admission::Gate>)->Option<SubmitOutcome> {
    use cutex::asks::pause_admission::Gate;
    match gate {
        Ok(Gate::Open)=>None,
        Ok(Gate::Paused)=>Some(SubmitOutcome::Busy{reason:"agent_paused".into()}),
        Ok(Gate::Deferred)=>Some(SubmitOutcome::Busy{reason:"authority_busy".into()}),
        Err(error)=>Some(SubmitOutcome::Busy{reason:format!("pause_admission_unavailable: {error:#}")}),
    }
}

/// The pause gate for a submit/steer path (usually holding the session
/// lane) right after the scheduler's lease write. That write wakes the
/// admission thread, whose short fence holds (`list_admission`) then collide
/// with this one-shot try-lock on every retry: the ask is refused
/// `authority_busy`, requeued, leased again, and starves (seen on DSH in the
/// private-daemon E2E). Retry the non-blocking gate for a bounded time
/// (never blocks on the fence, so a lifecycle action holding it still
/// defers this admission); a pause or any error is final at once.
pub(crate) fn pause_admission_outcome_in_lane(session:&str)->Option<SubmitOutcome> {
    gate_outcome(AskStore::open_default().and_then(|store|cutex::asks::pause_admission::gate_bounded(&store,session)))
}

/// `thread/read includeTurns:true` (the whole native history) and the turn
/// in it: r273.1's read, and the fallback of the single-turn read.
fn full_history_turn(handle: cutex::app_server::client::AppServerHandle, thread_id: String, turn_id: &str) -> Option<serde_json::Value> {
    let thread = cutex::app_server::commands::AppServerCommands::new(handle)
        .thread_read(&cutex::app_server::commands::ThreadReadParams { thread_id, include_turns: true })
        .ok()?;
    thread
        .pointer("/thread/turns")?
        .as_array()?
        .iter()
        .find(|turn| turn.get("id").and_then(serde_json::Value::as_str) == Some(turn_id))
        .cloned()
}

impl AskRuntime for ManagementAskRuntime {
    fn supports_delegation_source(&self, session: &str, generation: u64) -> bool {
        let Some(record) = record(session).filter(|record| record.runtime_generation == generation) else {
            return false;
        };
        if record.claude_session.is_some() {
            return super::asks_claude::supports_delegation_source(session, generation);
        }
        if record.dsh_session.is_some() {
            return super::asks_dsh::supports_delegation_source(session, generation);
        }
        self.with_client(session, generation, |client| client.supports_delegation_source()).unwrap_or(false)
    }
    // r290 P7: only the original, settled process binding can prove a crash.
    fn runtime_exited(&self, session: &str, generation: u64) -> bool {
        let Some(record) = record(session) else { return false; };
        if record.runtime_generation != generation || record.app_server_launch_claim_id.is_some()
            || record.current_runtime_agent_id.is_none() || cutex::agent_management::agent_execution_blocked(&record) { return false; }
        record.app_server_runtime.as_ref().is_some_and(|binding| binding.pid > 0
            && cutex::asks::parse_time(&binding.started_at).is_some()
            && !cutex::platform::process::process_is_running(binding.pid))
    }
    fn result_admission_lane(&self, session: &str) -> anyhow::Result<Option<std::sync::Arc<cutex::management::v2::session_coordination::OperationLane>>> {
        cutex::management::v2::session_coordination::session_lane(session).map(Some)
    }
    fn result_window_context(&self, session: &str) -> Option<cutex::asks::result_coalescing::Context> {
        cutex::asks::result_coalescing::context_for_session(session)
    }
    fn target_status(&self, session: &str) -> TargetStatus {
        let Some(record) = record(session) else {
            return TargetStatus::default();
        };
        if record.claude_session.is_some() {
            return super::asks_claude::target_status(session, &record);
        }
        if record.dsh_session.is_some() {
            return super::asks_dsh::target_status(session, &record);
        }
        let status = app_server_runtime::runtime_manager().status(session).ok().flatten();
        let online = status
            .as_ref()
            .is_some_and(|status| status.connected && status.runtime_generation == record.runtime_generation);
        if !online {
            // No connection here, but maybe a live runtime another cutex
            // process (the Agent Bus: agent_create, member_runtime) started.
            return TargetStatus {
                runtime_generation: record.runtime_generation,
                reconnectable: cutex::asks::wake::runtime_binding_live(&record),
                ..TargetStatus::default()
            };
        }
        let status = status.expect("online");
        let exclusive_admission = online
            && self
                .with_client(session, record.runtime_generation, ExternalInputClient::supports_exclusive_turn)
                .unwrap_or(false);
        #[cfg(debug_assertions)]
        let exclusive_admission = exclusive_admission
            || (online && cutex::asks::test_fake_ingress::supports_exclusive_turn(session, record.runtime_generation).unwrap_or(false));
        TargetStatus {
            online,
            runtime_generation: record.runtime_generation,
            active_turn_id: status.active_turn_id,
            admission: None,
            plan_mode: false,
            profile_switch_pending: cutex::management::v2::profile_switch::pending_switch(session).is_some(),
            exclusive_admission,
            blocked: None,
            reconnectable: false,
            receiver_limit: self
                .with_client(session, record.runtime_generation, |client| {
                    ReceiverLimit::from_policy(&client.binding().canonical_byte_limit)
                })
                .unwrap_or_default(),
        }
    }

    fn submit_exclusive(&self, session: &str, generation: u64, submission: &Submission) -> SubmitOutcome {
        if record(session).is_some_and(|record| record.claude_session.is_some()) {
            return super::asks_claude::submit(session, generation, submission);
        }
        if record(session).is_some_and(|record| record.dsh_session.is_some()) {
            return super::asks_dsh::submit(session, generation, submission);
        }
        // Serialize with owner submit / flush / stop / revert.
        let lock = match app_server_user_input::session_input_lock(session) {
            Ok(lock) => lock,
            Err(error) => return SubmitOutcome::Unsupported(format!("{error:#}")),
        };
        let Ok(_guard) = lock.lock() else {
            return SubmitOutcome::Unsupported("session input lock poisoned".into());
        };
        if let Err(error)=cutex::management::v2::input_disposal::check_submission(session,submission) {
            return SubmitOutcome::Unsupported(format!("{error:#}"));
        }
        if let Some(outcome)=pause_admission_outcome_in_lane(session){return outcome;}
        if let Ok(Some(status)) = app_server_runtime::runtime_manager().status(session) {
            if status.active_turn_id.is_some() {
                return SubmitOutcome::Busy { reason: "active_turn".into() };
            }
        }
        if let Some(record) = record(session) {
            if let Some(thread) = record.app_server_thread_id() {
                super::turn_notes::synchronize_in_lane(session, thread, Some(generation)).attach_to_input(session,&submission.message_id);
            }
        }
        #[cfg(debug_assertions)]
        if let Some(outcome) = cutex::asks::test_fake_ingress::submit_exclusive(session, generation, submission) {
            return outcome;
        }
        let mut size = (None, None);
        let result = self.with_client_policy(session, generation, |client| {
            if !client.supports_exclusive_turn() {
                return Ok(None);
            }
            cutex::management::v2::input_disposal::check_submission(session,submission)?;
            let envelope = envelope(client, submission)?;
            size = (Some(model_item_bytes(&envelope)), canonical_limit(client));
            let store = AskStore::open_default()?;
            let scoped = store.inspect(|state| cutex::asks::returns::stop_answer_submission(state,session,generation,submission))??;
            let outcome = if scoped { client.submit_stop_answer(&envelope)? } else { client.submit_exclusive(&envelope)? };
            if envelope.version == 3 {
                if let ExclusiveSubmit::Started { status, .. } | ExclusiveSubmit::Replayed(status) = &outcome {
                    cutex::management::v2::owner_images::observe_image_status(status)?;
                }
            }
            Ok(Some(outcome))
        }, discard_submit_result);
        match result {
            // Connecting failed: nothing was sent.
            Err(error) => SubmitOutcome::Unsupported(format!("runtime unavailable: {error:#}")),
            Ok(Ok(None)) => SubmitOutcome::Unsupported(cutex::asks::scheduler::EXCLUSIVE_TURN.into()),
            Ok(Ok(Some(ExclusiveSubmit::Started { turn_id, .. }))) => SubmitOutcome::Started { turn_id },
            Ok(Ok(Some(ExclusiveSubmit::Busy { reason }))) => SubmitOutcome::Busy { reason },
            Ok(Ok(Some(ExclusiveSubmit::Replayed(status)))) if status.processing.state==ProcessingState::Held
                && submission.view.as_ref().is_some_and(|v|v["data"]["stopAnswerSince"].is_string()) => {
                SubmitOutcome::Held{reason:status.processing.reason.as_ref().map(hold_name).unwrap_or_else(||"held".into())}
            },
            Ok(Ok(Some(ExclusiveSubmit::Replayed(status)))) => match status.processing.reason {
                Some(HoldReason::CanonicalSizePolicy) => SubmitOutcome::TooLarge { item_bytes: size.0, limit: size.1 },
                _ => SubmitOutcome::Uncertain("accepted without receipt; reconciling".into()),
            },
            Ok(Err(error)) => submit_error_outcome(&format!("{error:#}"), size),
        }
    }

    fn supports_stop_answer(&self, session: &str, generation: u64) -> bool {
        let Some(record) = record(session) else { return false; };
        if record.claude_session.is_some() {
            return super::asks_claude::adapter_capabilities(session,generation)
                .is_some_and(|caps| super::asks_claude::offers_stop_answer(&caps));
        }
        if record.dsh_session.is_some() { return false; }
        self.with_client(session,generation,ExternalInputClient::supports_stop_answer).unwrap_or(false)
    }

    fn query_awaited_job(&self, session: &str, job_id: &str) -> anyhow::Result<serde_json::Value> {
        cutex::management::v2::query_job_for_await(session,job_id)
    }

    fn return_owner_carry(&self, session: &str, generation: u64, submission: &Submission) -> bool {
        record(session).is_some_and(|record| record.claude_session.is_some())
            && super::asks_claude::return_owner_note(session, generation, submission)
    }

    fn message_status(&self, session: &str, generation: u64, submission: &Submission) -> NativeMessageStatus {
        if record(session).is_some_and(|record| record.claude_session.is_some()) {
            return super::asks_claude::message_status(session, generation, submission);
        }
        if record(session).is_some_and(|record| record.dsh_session.is_some()) {
            return super::asks_dsh::message_status(session, generation, submission);
        }
        #[cfg(debug_assertions)]
        if let Some(status) = cutex::asks::test_fake_ingress::message_status(session, generation, submission) {
            return status;
        }
        let result = self.with_client_policy(session, generation, |client| {
            let key=match cutex::management::v2::owner_images::ask_key(session,submission)?{
                Some((_,key))=>key,None=>envelope(client,submission)?.key(),
            };
            client.status(&[key])
        }, Result::is_err);
        let status = match result {
            Ok(Ok(response)) => match response.statuses.into_iter().next() {
                Some(status) => status,
                None => return NativeMessageStatus::Unavailable("empty status".into()),
            },
            Ok(Err(error)) | Err(error) => {
                return NativeMessageStatus::Unavailable(format!("{error:#}"));
            }
        };
        if submission.view.as_ref().and_then(|v|v.pointer("/data/ownerImageRefs")).is_some() {
            if let Err(error) = cutex::management::v2::owner_images::observe_image_status(&status) {
                return NativeMessageStatus::Unavailable(error.to_string());
            }
        }
        let turn_id = status.receipt.as_ref().map(|receipt| receipt.turn_id.clone());
        if status.processing.state == ProcessingState::Held {
            return NativeMessageStatus::Held {
                reason: status.processing.reason.as_ref().map(hold_name).unwrap_or_default(),
                turn_id,
            };
        }
        match (status.delivery_state, turn_id) {
            (_, Some(turn_id)) => NativeMessageStatus::Persisted { turn_id },
            (cutex::app_server::external_input::DeliveryState::Unknown, None) => NativeMessageStatus::Absent,
            (cutex::app_server::external_input::DeliveryState::Pending, None) => NativeMessageStatus::Pending,
            (other, None) => NativeMessageStatus::Unavailable(format!("{other:?}")),
        }
    }

    fn interrupt_keep_gate(&self, session: &str, turn_id: &str) -> anyhow::Result<()> {
        let record = record(session).ok_or_else(|| anyhow::anyhow!("no such session"))?;
        if record.claude_session.is_some() {
            return super::asks_claude::interrupt(session, turn_id);
        }
        if record.dsh_session.is_some() {
            return super::asks_dsh::interrupt(session, turn_id);
        }
        let supported = self.with_client(session, record.runtime_generation, ExternalInputClient::supports_gate_control)?;
        anyhow::ensure!(supported, "n2_unavailable: the runtime cannot interrupt without closing its external-input gate");
        self.with_client(session, record.runtime_generation, |client| client.interrupt_keep_gate(turn_id).map(|_| ()))?
    }

    fn interrupt_exact(&self, session: &str, generation: u64, turn_id: &str) -> anyhow::Result<()> {
        // Serialize with restart/owner stop. Never reconnect to a replacement
        // occurrence between the generation check and the exact native RPC.
        let lane = app_server_user_input::session_input_lock(session)?;
        let _operation = lane.lock().map_err(|_| anyhow::anyhow!("session input lock poisoned"))?;
        let current = record(session).ok_or_else(|| anyhow::anyhow!("no such session"))?;
        anyhow::ensure!(current.runtime_generation == generation, "runtime_generation_changed");
        match exact_interrupt_route(&current) {
            ExactInterruptRoute::Claude => return super::asks_claude::interrupt_exact(session, generation, turn_id),
            ExactInterruptRoute::Acp => return super::asks_dsh::interrupt_exact(session, generation, turn_id),
            ExactInterruptRoute::Native => {}
        }
        let status = app_server_runtime::runtime_manager().status(session)?
            .ok_or_else(|| anyhow::anyhow!("runtime_occurrence_changed"))?;
        anyhow::ensure!(status.connected && status.runtime_generation == generation
            && status.active_turn_id.as_deref() == Some(turn_id), "runtime_occurrence_changed");
        let supported = self.with_client(session, generation, ExternalInputClient::supports_gate_control)?;
        anyhow::ensure!(supported, "exact_interrupt_unsupported");
        self.with_client(session, generation, |client| client.interrupt_keep_gate(turn_id).map(|_| ()))?
    }

    fn project_pause_notice(&self, session: &str, generation: u64, turn: &str, pause: &str, text: &str) -> anyhow::Result<bool> {
        let Some(record) = record(session).filter(|record| record.runtime_generation == generation) else {
            return Ok(false);
        };
        if record.claude_session.is_some() {
            return super::asks_claude::project_pause_notice(session, generation, turn, pause, text);
        }
        if record.dsh_session.is_some() || record.app_server_runtime.is_none() {
            return Ok(false);
        }
        self.with_client(session, generation, |client| client.turn_notice(turn, pause, text))?
    }

    fn call_mcp_tool(&self, session: &str, server: &str, tool: &str, arguments: &serde_json::Value) -> anyhow::Result<serde_json::Value> {
        let record = record(session).ok_or_else(|| anyhow::anyhow!("no such session"))?;
        if record.claude_session.is_some() {
            // Claude runtimes have no cutex_job server (delegation await §8).
            anyhow::bail!("the handler's Claude runtime has no {server} MCP server");
        }
        if record.dsh_session.is_some() {
            anyhow::bail!("the handler's DSH runtime has no {server} MCP server");
        }
        let thread_id = record
            .app_server_thread_id()
            .ok_or_else(|| anyhow::anyhow!("the handler has no native thread"))?
            .to_string();
        app_server_user_input::session_manager(session)
            .commands(session)
            .map_err(|error| anyhow::anyhow!("{error}"))?
            .mcp_server_tool_call(&serde_json::json!({
                "threadId": thread_id,
                "server": server,
                "tool": tool,
                "arguments": arguments,
            }))
            .map_err(|error| anyhow::anyhow!("mcpServer/tool/call: {error}"))
    }

    /// One turn, not the whole history (054 §2.12 b): the cached turn index
    /// (`thread/turns/list`, tail only once built) and that turn's items
    /// (`thread/items/list`). Runtimes without the paged methods, and a turn
    /// too large to read whole, fall back to the full `thread/read`.
    fn read_turn(&self, session: &str, turn_id: &str) -> Option<serde_json::Value> {
        self.read_turn_for_reconciliation(session, turn_id).map(|read| read.turn)
    }

    fn read_turn_for_reconciliation(&self, session: &str, turn_id: &str) -> Option<ReconciliationTurn> {
        use cutex::session::model::CutexSessionRuntimeBackend::{ClaudeSubscription, Host, HostForeground};
        let record = record(session)?;
        let thread_id = record.app_server_thread_id()?.to_string();
        let handle = app_server_user_input::session_manager(session)
            .handle_for_generation(session, record.runtime_generation).ok()?;
        // Bind the classification to the handle used by both history routes.
        let backend = match record.runtime_backend {
            Host | HostForeground if record.claude_session.is_some() || record.dsh_session.is_some() => None,
            ClaudeSubscription if record.claude_session.is_none() || record.dsh_session.is_some() => None,
            kind => Some(kind),
        };
        let classify = |turn| ReconciliationTurn { turn, backend };
        // Behind the input ledger switch like every 054 change; off: the
        // r273.1 full read below.
        if !cutex::management::v2::input_ledger::enabled() {
            return full_history_turn(handle, thread_id, turn_id).map(classify);
        }
        let key = cutex::management::v2::turn_index::Key::new(session, &thread_id, "live", record.runtime_generation);
        let mut call = |method: &str, params: serde_json::Value| {
            handle.request(method, params).map_err(|error| match error {
                cutex::app_server::client::AppServerClientError::Rpc(error) => {
                    cutex::management::v2::history::HistoryCallError::Rpc(json!({"code": error.code, "message": error.message, "data": error.data}))
                }
                other => cutex::management::v2::history::HistoryCallError::Unavailable(other.to_string()),
            })
        };
        match cutex::management::v2::history::read_complete_turn(&key, &thread_id, turn_id, &mut call) {
            Ok(turn) => return turn.map(|turn| classify(turn.turn().clone())),
            // Not complete within the reader's budget: the old full read.
            Err(cutex::management::v2::history::HistoryCallError::Rpc(error))
                if error.pointer("/data/code").and_then(serde_json::Value::as_str) == Some("history_turn_incomplete") => {}
            Err(_) => return None,
        }
        full_history_turn(handle, thread_id, turn_id).map(classify)
    }

    fn respond_question(
        &self,
        session: &str,
        generation: u64,
        response_id: &str,
        request_id: &serde_json::Value,
        response: cutex::asks::scheduler::QuestionResponse<'_>,
    ) -> RespondOutcome {
        use cutex::management::v2::server_requests::{self, ServerResponseClaimDecision};
        // Serialize forwarding and history writes with session deletion.
        let lane = match app_server_user_input::session_input_lock(session) {
            Ok(lane) => lane,
            Err(error) => return RespondOutcome::NotSent(format!("{error:#}")),
        };
        let Ok(_operation) = lane.lock() else {
            return RespondOutcome::NotSent("session input lock poisoned".into());
        };
        let message = json!({"id": request_id, "result": {"answers": response.answers}});
        let claim = json!({"expectedRuntimeGeneration": generation, "body": {"responseId": response_id, "native": {"message": message}}});
        let native_request = match server_requests::claim_response(session, generation, response_id, &claim, &message) {
            Ok(ServerResponseClaimDecision::Submit(native)) => native,
            Ok(ServerResponseClaimDecision::Deduplicated) => return RespondOutcome::Submitted,
            Ok(ServerResponseClaimDecision::InProgress) => return RespondOutcome::NotSent("in progress".into()),
            Ok(ServerResponseClaimDecision::InvalidAnswer(message)) => {
                return RespondOutcome::NotSent(message)
            }
            Ok(_) => return RespondOutcome::AlreadyResolved,
            Err(error) => return RespondOutcome::NotSent(format!("{error:#}")),
        };
        let handle = match app_server_user_input::session_manager(session).handle_for_generation(session, generation) {
            Ok(handle) => handle,
            Err(error) => {
                let _ = server_requests::release_definitely_failed_response(session, generation, response_id);
                return RespondOutcome::NotSent(format!("{error:?}"));
            }
        };
        use cutex::app_server::client::AppServerClientError as E;
        match handle.respond_raw(message.clone()) {
            Ok(()) => {
                let _ = server_requests::mark_response_submitted(
                    session, generation, response_id, native_request, &message, response.actor, response.answered_at,
                );
                RespondOutcome::Submitted
            }
            Err(E::Transport(error)) | Err(E::Disconnected(error)) => {
                let _ = server_requests::mark_response_indeterminate(session, generation, response_id);
                RespondOutcome::Unknown(error)
            }
            Err(E::Timeout { method }) => {
                let _ = server_requests::mark_response_indeterminate(session, generation, response_id);
                RespondOutcome::Unknown(format!("timeout {method}"))
            }
            Err(error) => {
                let _ = server_requests::release_definitely_failed_response(session, generation, response_id);
                RespondOutcome::NotSent(error.to_string())
            }
        }
    }

    /// Auto-wake (§8.4, owner-configured policy): the same online path the
    /// owner's `cutex/runtime/online` uses, in the background (a launch can
    /// take seconds). The ask stays `blocked(runtimeDown)` until online.
    fn wake(&self, session: &str) -> anyhow::Result<()> {
        let session = session.to_string();
        let reservation = cutex::asks::wake::pending_wake(&AskStore::open_default()?.snapshot()?,&session).map(str::to_string);
        std::thread::Builder::new()
            .name("delegation-wake".into())
            .spawn(move || {
                let admitted = (|| -> anyhow::Result<bool> {
                    super::management_context::runtime_pa_preflight(&session)
                        .map_err(|error| anyhow::anyhow!("{} ({})", error.message, error.code))?;
                    let lane = app_server_user_input::session_input_lock(&session)?;
                    let _operation = lane.lock().map_err(|_| anyhow::anyhow!("session input lock poisoned"))?;
                    if cutex::asks::pause_admission::is_held(&AskStore::open_default()?, &session)? { return Ok(false); }
                // No owner principal: an agent launched from an explicit stock
                // runtime review needs the owner to bring it online (refused).
                if let Err(error) = super::management_context::automatic_online_management_v2_session(&session) {
                    eprintln!("delegation: auto-wake of {session} failed: {} ({})", error.message, error.code);
                    if !error.retryable {
                        // Only the owner can help (r208): tell the requesters
                        // and the owner instead of waiting silently.
                        cutex::asks::wake::record_owner_action_default(&session, &error.code, &error.message);
                    }
                }
                    Ok(true)
                })();
                if let Err(error) = admitted { eprintln!("delegation: auto-wake admission for {session} unavailable: {error:#}"); }
                finish_wake_attempt(&session, reservation.as_deref());
            })?;
        Ok(())
    }

    /// Reviewed relaunch (owner approval 2026-10-14): the owner's start of an
    /// explicit-launch agent on the owner's latest reviewed launch, for
    /// `requester`'s delegation, in the background. The provider rechecks
    /// the review under its locks; a refusal is reported like a failed wake.
    fn relaunch_reviewed(&self, session: &str, requester: &str, ask_id: &str) -> anyhow::Result<()> {
        let session = session.to_string();
        let reservation = cutex::asks::wake::pending_wake(&AskStore::open_default()?.snapshot()?,&session).map(str::to_string);
        let requester = requester.to_string();
        let ask_id = ask_id.to_string();
        std::thread::Builder::new()
            .name("deleg-relaunch".into())
            .spawn(move || {
                let admitted = (|| -> anyhow::Result<()> {
                    super::management_context::runtime_pa_preflight(&session)
                        .map_err(|error| anyhow::anyhow!("{} ({})", error.message, error.code))?;
                    let lane = app_server_user_input::session_input_lock(&session)?;
                    let _operation = lane.lock().map_err(|_| anyhow::anyhow!("session input lock poisoned"))?;
                    if cutex::asks::pause_admission::is_held(&AskStore::open_default()?, &session)? { return Ok(()); }
                match super::management_context::relaunch_reviewed_management_v2_session(&session, &requester) {
                    Ok(result) => match cutex::asks::wake::relaunch_reviewed_action(&result) {
                        Some(reviewed) => {
                            eprintln!(
                                "asks: reviewed relaunch of {session} for {requester}: online (action {}, owner review {reviewed})",
                                result["actionId"]
                            );
                            cutex::asks::wake::record_reviewed_relaunch_default(&session, &requester, &ask_id, reviewed);
                        }
                        // The owner's own start was first: no relaunch ran,
                        // so no relaunch notice.
                        None => eprintln!(
                            "asks: reviewed relaunch of {session} for {requester} not needed: already online (action {})",
                            result["actionId"]
                        ),
                    },
                    Err(error) => {
                        eprintln!("delegation: reviewed relaunch of {session} for {requester} failed: {} ({})", error.message, error.code);
                        if !error.retryable {
                            cutex::asks::wake::record_owner_action_default(&session, &error.code, &error.message);
                        }
                    }
                }
                    Ok(())
                })();
                if let Err(error) = admitted { eprintln!("delegation: reviewed relaunch admission for {session} unavailable: {error:#}"); }
                finish_wake_attempt(&session, reservation.as_deref());
            })?;
        Ok(())
    }

    fn managed_online(&self, context: cutex::agent_management::AutomaticManagedOnline) -> anyhow::Result<()> {
        std::thread::Builder::new().name("deleg-online".into()).spawn(move || {
            let config = cutex::config::store::load_codez_config();
            match cutex::agent_bus::client::agent_bus_automatic_managed_online(&config, &context) {
                Ok(response) if response["outcome"]["status"] == "complete" => {
                    eprintln!("delegation: automatic managed online of {} completed", context.target);
                }
                Ok(response) => {
                    let outcome=&response["outcome"];
                    let detail=outcome["detail"].as_str().or_else(||outcome["failure"]["detail"].as_str()).unwrap_or("");
                    eprintln!("delegation: automatic managed online of {} refused ({})", context.target, outcome["status"]);
                    // A pause/stop/controller change racing with dispatch is
                    // an ordinary automatic admission refusal, never a new
                    // owner-action question. Other real launch refusals keep
                    // their actionable, truthful explicit-start guidance.
                    if !schema_start_refusal_outcome(outcome)
                        && !cutex::agent_management::AutomaticManagedOnline::admission_hold(detail)
                        && !matches!(outcome["code"].as_str(),Some("automatic_wake_stale" | "host_busy")) {
                        cutex::asks::wake::record_owner_action_default(&context.target,
                            "ownerStartRequired", &format!("{detail}; {}",cutex::asks::wake::never_detail("ownerStartRequired")));
                    }
                }
                // Outcome uncertain: keep the durable budget reservation.
                // Provider completion releases it; a later tick may retry it.
                Err(error) => eprintln!("delegation: automatic managed online transport for {}: {error:#}", context.target),
            }
        })?;
        Ok(())
    }

    /// Reconnect to a live runtime this process has no connection to (r208):
    /// in the background, at most one per session every
    /// [`RECONNECT_RETRY`]; never launches.
    fn reconnect(&self, session: &str) -> anyhow::Result<()> {
        {
            let mut last = self.reconnects.lock().map_err(|_| anyhow::anyhow!("reconnect lock poisoned"))?;
            if last.get(session).is_some_and(|at| at.elapsed() < RECONNECT_RETRY) {
                return Ok(());
            }
            last.insert(session.to_string(), std::time::Instant::now());
        }
        let session = session.to_string();
        std::thread::Builder::new()
            .name("deleg-reconnect".into())
            .spawn(move || match reconnect_live_runtime(&session) {
                Ok(generation) => super::asks_runtime::refresh_session_presence(&session, Some(generation)),
                Err(error) => eprintln!("delegation: reconnect of {session} failed: {error:#}"),
            })?;
        Ok(())
    }

    fn steer_note(&self, session: &str, generation: u64, submission: &Submission) -> SubmitOutcome {
        if let Err(error)=cutex::management::v2::input_disposal::check_submission(session,submission) {
            return SubmitOutcome::Unsupported(format!("{error:#}"));
        }

        // Bounded retry like the ACP/native/Claude exclusive paths: a brief
        // fence hold must not refuse (and requeue) the note `authority_busy`.
        if let Some(outcome)=pause_admission_outcome_in_lane(session){return outcome;}
        if record(session).is_some_and(|record| record.claude_session.is_some()) {
            if cutex::asks::returns::is_next_step_event(&submission.message_id) {
                return super::asks_claude::submit(session, generation, submission);
            }
            return SubmitOutcome::Unsupported("Claude next-step admission requires a delegation result".into());
        }
        if record(session).is_some_and(|record| record.dsh_session.is_some()) {
            return SubmitOutcome::Unsupported("DSH has no next-step admission".into());
        }
        #[cfg(debug_assertions)]
        if let Some(outcome) = cutex::asks::test_fake_ingress::steer_note(session, generation, submission) {
            return outcome;
        }
        let mut size = (None, None);
        let result = self.with_client_policy(session, generation, |client| {
            cutex::management::v2::input_disposal::check_submission(session,submission)?;
            let mut envelope = envelope(client, submission)?;
            envelope.message.delivery = Delivery::Soon;
            envelope.semantic_sha256 = envelope.digest();
            size = (Some(model_item_bytes(&envelope)), canonical_limit(client));
            client.submit(&envelope)
        }, discard_soon_result);
        match result {
            Err(error) => SubmitOutcome::Unsupported(format!("runtime unavailable: {error:#}")),
            Ok(Ok(_)) => SubmitOutcome::Started { turn_id: String::new() },
            Ok(Err(error)) => {
                let message = format!("{error:#}");
                if message.contains("does not support soon") {
                    SubmitOutcome::Unsupported(message)
                } else {
                    submit_error_outcome(&message, size)
                }
            }
        }
    }

    fn takes_next_step(&self, session: &str, generation: u64) -> bool {
        let Some(record) = record(session) else {
            return false;
        };
        if record.claude_session.is_some() {
            return super::asks_claude::adapter_capabilities(session, generation)
                .is_some_and(|caps| super::asks_claude::offers_next_step(&caps));
        }
        if record.dsh_session.is_some() {
            return false;
        }
        #[cfg(debug_assertions)]
        if let Some(soon) = cutex::asks::test_fake_ingress::supports_soon(session, generation) {
            return soon;
        }
        self.with_client(session, generation, ExternalInputClient::supports_soon)
            .unwrap_or(false)
    }

    fn durable_next_step(&self, session: &str) -> bool {
        record(session).is_some_and(|record| record.claude_session.is_some())
    }

    fn ordered_automatic_inputs(&self, session: &str, generation: u64) -> bool {
        record(session).is_some_and(|record| record.claude_session.is_some() && record.runtime_generation == generation)
            && super::asks_claude::adapter_capabilities(session, generation)
                .is_some_and(|caps| super::claude_runtime::supports_ordered_input(&caps))
    }

    fn resume_gate(&self, session: &str, command_id: &str) -> bool {
        self.dispatch_gate_resume(session, command_id)
    }
}

/// r273 rolling archive settings: `CUTEX_ASKS_ROLLING_ARCHIVE_HOURS` (age of
/// a closed delegation before it moves to cold storage; default 48, `0`
/// disables), `CUTEX_ASKS_ROLLING_ARCHIVE_BATCH` (delegations per pass,
/// default 200) and `CUTEX_ASKS_ROLLING_ARCHIVE_INTERVAL_SECS` (default 900).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct RollingArchiveSettings {
    pub max_age: chrono::Duration,
    pub batch: usize,
    pub interval: Duration,
}

pub(crate) fn rolling_archive_settings(var: impl Fn(&str) -> Option<String>) -> anyhow::Result<Option<RollingArchiveSettings>> {
    use anyhow::Context as _;
    let number = |name: &str, default: u64| -> anyhow::Result<u64> {
        var(name).map(|value| value.trim().parse::<u64>().with_context(|| format!("{name} must be a whole number")))
            .transpose().map(|value| value.unwrap_or(default))
    };
    let hours = number("CUTEX_ASKS_ROLLING_ARCHIVE_HOURS", 48)?;
    if hours == 0 { return Ok(None); }
    Ok(Some(RollingArchiveSettings {
        max_age: chrono::Duration::hours(i64::try_from(hours.min(24 * 365 * 10))?),
        batch: usize::try_from(number("CUTEX_ASKS_ROLLING_ARCHIVE_BATCH", 200)?.clamp(1, 10_000))?,
        interval: Duration::from_secs(number("CUTEX_ASKS_ROLLING_ARCHIVE_INTERVAL_SECS", 900)?.clamp(30, 86_400)),
    }))
}

/// Background rolling archive (r273): the startup split uses a fixed cutoff,
/// so without this the hot set grows forever. One bounded pass per interval
/// (sooner while a backlog remains), first one 2 min after start; never on
/// a request or admission path.
fn spawn_rolling_archive() -> anyhow::Result<()> {
    let Some(settings) = rolling_archive_settings(|name| std::env::var(name).ok())? else {
        eprintln!("delegation: rolling archive disabled (CUTEX_ASKS_ROLLING_ARCHIVE_HOURS=0)");
        return Ok(());
    };
    std::thread::Builder::new().name("deleg-archive".into()).spawn(move || {
        checked_operation!(RetrySleep, std::thread::sleep(Duration::from_secs(120)));
        let mut last_defer = std::collections::BTreeMap::<String, std::time::Instant>::new();
        loop {
            let started = std::time::Instant::now();
            let next = match AskStore::open_default().and_then(|store| store.rolling_archive_pass(settings.max_age, settings.batch, Utc::now())) {
                Ok(report) => {
                    if let Some(reason) = report.defer_reason.as_deref() {
                        if last_defer.get(reason).is_none_or(|last| last.elapsed() >= Duration::from_secs(300)) {
                            eprintln!("delegation: rolling archive deferred: {reason}");
                            last_defer.insert(reason.to_owned(), std::time::Instant::now());
                        }
                    }
                    if report.moved.rows != 0 {
                        eprintln!("delegation: rolling archive moved {} records / {} bytes ({} delegations) in {} ms; {} deferred, {} replans, {} fence-busy",
                            report.moved.rows, report.moved.bytes, report.moved.asks, started.elapsed().as_millis(),
                            report.deferred_asks, report.replans, report.fence_busy);
                    }
                    if report.deferred_asks != 0 || (report.moved.rows == 0 && report.fence_busy + report.replans != 0) {
                        Duration::from_secs(60)
                    } else { settings.interval }
                }
                Err(error) => { eprintln!("delegation: rolling archive pass failed: {error:#}"); settings.interval }
            };
            checked_operation!(RetrySleep, std::thread::sleep(next));
        }
    })?;
    Ok(())
}

/// Install additive SQLite indexes in the background. Readers keep the
/// unindexed history path until SQLite commits both applicable indexes.
fn spawn_project_history_backfill() -> anyhow::Result<()> {
    std::thread::Builder::new().name("delegation-project-index".into()).spawn(|| {
        loop {
            match AskStore::open_default().and_then(|store| store.prepare_project_history_indexes()) {
                Ok(true) => break,
                Ok(false) => {}
                Err(error) => eprintln!("delegation: project history index backfill deferred: {error:#}"),
            }
            checked_operation!(RetrySleep, std::thread::sleep(Duration::from_secs(30)));
        }
    })?;
    Ok(())
}

/// The driver: scheduler ticks, Management v2 notices, owner-queue flushes
/// the scheduler unblocked, and periodic pruning.
pub(crate) fn spawn_scheduler() -> anyhow::Result<()> {
    use cutex::asks::scheduler_health::SCHEDULER;
    // Advance each startup step only after success. Retrying a full sequence
    // after a storage or thread error would duplicate already-started workers.
    let steps: &[fn() -> anyhow::Result<()>] = &[
        prepare_ask_archive,
        spawn_project_history_backfill,
        spawn_rolling_archive,
        cutex::peers::worker::spawn,
        super::model_overload_retry::spawn_worker,
        super::claude_quota_continue::spawn_worker,
        cutex::runtime::kimi::account_tokens::spawn_keeper,
        spawn_admission,
    ];
    let mut next = 0;
    SCHEDULER.spawn(move || {
        while let Some(step) = steps.get(next) {
            SCHEDULER.housekeeping(*step)?;
            next += 1;
        }
        run_scheduler();
        Ok::<(), anyhow::Error>(())
    })?;
    Ok(())
}

pub(crate) fn warm_short_id_indexes() {
    if let Err(error) = AskStore::open_default().and_then(|store| warm_short_id_indexes_at(&store)) {
        eprintln!("delegation: short-ID index preparation warning: {error:#}");
    }
}

fn warm_short_id_indexes_at(store: &AskStore) -> anyhow::Result<()> {
    store.try_prepare_short_id_indexes()
}

fn prepare_ask_archive() -> anyhow::Result<()> {
    prepare_ask_archive_with(|| {
        let now = Utc::now();
        let requested = std::env::var("CUTEX_ASKS_ARCHIVE_BEFORE").ok()
            .map(|value| cutex::asks::archive::activation_cutoff(now, Some(&value))).transpose()?;
        AskStore::open_default()?.archive_before_batch(requested, now)
    }, warm_short_id_indexes)
}

fn prepare_ask_archive_with(
    archive: impl FnOnce() -> anyhow::Result<cutex::asks::archive::MoveReport>,
    warm_indexes: impl FnOnce(),
) -> anyhow::Result<()> {
    match archive() {
        Ok(moved) if moved.rows != 0 => {
            eprintln!("delegation: archived {} records / {} bytes ({} delegations)", moved.rows, moved.bytes, moved.asks);
        }
        Ok(_) => {}
        Err(error) if error.is::<cutex::asks::archive::FixedCutoffMismatch>() => {
            eprintln!("delegation: ARCHIVE CUTOFF MISMATCH (CUTEX_ASKS_ARCHIVE_BEFORE); continuing scheduler startup with the saved cutoff: {error:#}");
        }
        Err(error) => eprintln!("delegation: startup archive warning; continuing scheduler startup: {error:#}"),
    }
    // This pass also covers stores first verified during legacy migration.
    warm_indexes();
    Ok(())
}

#[derive(Default)]
struct AdmissionWork {
    published: std::collections::HashMap<String, u64>,
    ridealongs: std::collections::BTreeSet<String>,
    deadlines: std::collections::HashMap<String, chrono::DateTime<Utc>>,
    pending: Vec<String>,
    busy_wait: Option<Duration>,
}

fn spawn_admission() -> anyhow::Result<()> {
    use cutex::asks::scheduler_health::ADMISSION;
    let mut work = AdmissionWork::default();
    ADMISSION.spawn(move || {
        match cutex::management::v2::user_input::user_input_repository().and_then(|queue| queue.sessions_with_queued_items()) {
            Ok(sessions) => for session in sessions { cutex::management::v2::admission::changed(&session); },
            Err(error) => eprintln!("admission: could not restore queued input wakeups: {error:#}"),
        }
        if let Err(error) = cutex::management::v2::user_input::user_input_repository().and_then(|queue| queue.prune_unbound_image_inputs()) {
            eprintln!("admission: could not prune stale owner image bindings: {error:#}");
        }
        run_admission(&mut work);
        Ok::<(), anyhow::Error>(())
    })?;
    Ok(())
}

fn run_admission(work: &mut AdmissionWork) {
    use cutex::asks::scheduler_health::ADMISSION;
    let AdmissionWork { published, ridealongs, deadlines, pending, busy_wait } = work;
    loop {
        let mut ok = true;
        cutex::management::v2::admission::wait_for_changes(TICK);
        cutex::management::v2::admission_wait::wake_expired();
        // Poll only while somebody observes admission or runtime work needs it.
        // Direct list/bootstrap and source changes always read fresh state.
        let observed = cutex::management::v2::repository::management_v2_repository()
            .map(|events| events.has_live_subscribers()).unwrap_or(true);
        let runtime_work = || cutex::management::v2::user_input::user_input_repository()
            .and_then(|queue| queue.needs_admission_poll()).unwrap_or(true);
        if observed || runtime_work() {
            ok = cutex::management::v2::agent_bus_state::agent_bus_message_repository()
                .and_then(|bus| bus.refresh_admission_if_changed()).is_ok();
        }
        let configured_wait = cutex::agent_bus::delivery::wake_busy_wait();
        if configured_wait != *busy_wait {
            for session in ridealongs.iter() { cutex::management::v2::admission::changed(session); }
            *busy_wait = configured_wait;
        }
        let now = Utc::now();
        for (session, _) in deadlines.iter().filter(|(_, at)| **at <= now) {
            cutex::management::v2::admission::changed(session);
        }
        deadlines.retain(|_, at| *at > now);
        if pending.is_empty() {
            pending.extend(cutex::management::v2::admission::take_changes().into_iter().rev());
        }
        // A session panic requeues just that session and leaves the batch running.
        while let Some(session) = pending.last().cloned() {
            ADMISSION.run_admission_session(&session, || {
                let result = (|| -> anyhow::Result<()> {
                    let queue = cutex::management::v2::user_input::user_input_repository()?;
                    // Capture the deadline before projecting held/waiting. If
                    // it expires during the projection this pass still keeps
                    // the wake that publishes the new admission revision.
                    let queue_deadline = queue.next_queue_retry(&session)?;
                    let (_, _, _, admission) = queue.list_admission(&session)?;
                    if !admission.items.iter().any(|item| item.kind == "owner" && item.state == "waiting") {
                        cutex::management::v2::admission_wait::clear(&session);
                    }
                    if admission.next_step.is_empty() { ridealongs.remove(&session); }
                    else { ridealongs.insert(session.clone()); }
                    if let Some(deadline) = admission.next_step.iter().filter_map(|item| item.next_step_at.as_deref())
                        .filter_map(cutex::asks::parse_time).filter(|at| *at > Utc::now())
                        .chain(queue_deadline).min() {
                        deadlines.insert(session.clone(), deadline);
                    } else { deadlines.remove(&session); }
                    if published.get(&session) != Some(&admission.revision) {
                        cutex::management::v2::repository::management_v2_repository()?.append(cutex::management::v2::model::PendingEvent {
                            cutex_session_id: session.clone(), host_id: cutex::platform::host::current_host_name(),
                            source: cutex::management::v2::model::EventSource::Cutex, schema: None,
                            correlation: Default::default(), native: None,
                            cutex: Some(cutex::management::v2::model::CutexMessage {
                                method: "cutex/userInput/queueReordered".into(),
                                params: serde_json::json!({ "admission": { "revision": admission.revision } }),
                            }),
                        })?;
                        published.insert(session.clone(), admission.revision);
                    }
                    app_server_user_input::flush_queued_if_idle(&session)?;
                    Ok(())
                })();
                match result {
                    Ok(()) => cutex::management::v2::admission::admission_settled(&session),
                    Err(error) => match cutex::management::v2::admission::retry_deferred(&session, &error) {
                        // A deferral is retried with backoff; log the start of a
                        // streak and then sparsely, not every retry (host-a
                        // 2026-11-01: 322 identical lines in 11 minutes).
                        Some(streak) => if streak.is_power_of_two() {
                            eprintln!("admission: {session}: {error:#} (deferral #{streak}; retrying with backoff)");
                        },
                        None => {
                            ok = false;
                            eprintln!("admission: {session}: {error:#}");
                        }
                    },
                }
            }, |session| {
                cutex::management::v2::admission::retry_later(session);
            });
            pending.pop();
        }
        ADMISSION.tick_finished(ok);
    }
}

fn fixed_archive_interval(archived_asks: usize) -> Duration {
    if archived_asks >= cutex::asks::archive::FIXED_BATCH_ASKS {
        Duration::from_secs(30)
    } else {
        Duration::from_secs(300)
    }
}

fn run_scheduler() {
    use cutex::asks::scheduler_health::SCHEDULER;
    let runtime = ManagementAskRuntime::default();
    let mut maintenance_cursor = 0;
    let mut last_prune = std::time::Instant::now();
    let mut last_sweep: Option<std::time::Instant> = None;
    let mut last_receipt_prune: Option<std::time::Instant> = None;
    let mut last_archive = std::time::Instant::now();
    // Check for any backlog left by the startup batch before settling to
    // the steady interval.
    let mut archive_interval = fixed_archive_interval(cutex::asks::archive::FIXED_BATCH_ASKS);
    let mut ticks: u64 = 0;
    let mut sqlite_busy_streak: Option<(std::time::Instant, u32)> = None;
    // 054 decision 9: delegations that ended `outcomeUnknown` before
    // the input ledger existed get their `uncertain` record once, so
    // the owner can dismiss them (no-op with the switch off).
    if let Err(error) = SCHEDULER.housekeeping(|| {
        AskStore::open_default().and_then(|store| cutex::asks::ledger::backfill_outcome_unknown(&store))
    }) {
        eprintln!("delegation: input ledger backfill warning: {error:#}");
    }
    loop {
        // Agent → owner messages made in the Agent Bus process.
        cutex::management::v2::owner_notify::publish_default();
        let tick = drive_once(&runtime, &mut maintenance_cursor);
        SCHEDULER.tick_finished(tick.is_ok());
        match tick {
            Err(error) => {
                if let Some(details) = cutex::store::sqlite_contention::describe(&error) {
                    let (_, count) = sqlite_busy_streak.get_or_insert_with(|| (std::time::Instant::now(), 0));
                    *count = count.saturating_add(1);
                    if *count == 1 || count.is_power_of_two() {
                        eprintln!("delegation: scheduler busy at={} consecutive={count} {details}", Utc::now().to_rfc3339());
                    }
                } else {
                    sqlite_busy_streak = None;
                    eprintln!("delegation: scheduler warning: {error:#}");
                }
            }
            Ok(()) => {
                if let Some((started, count)) = sqlite_busy_streak.take() {
                    eprintln!("delegation: scheduler recovered at={} consecutive={count} elapsed_ms={}",
                        Utc::now().to_rfc3339(), started.elapsed().as_millis());
                }
            }
        }
        if ticks % 5 == 0 {
            let refresh = AskStore::open_default().and_then(|store| refresh_presence(&store));
            SCHEDULER.presence_finished(refresh.is_ok());
            if let Err(error) = refresh {
                eprintln!("delegation: presence warning: {error:#}");
            }
            reconnect_for_owner_queue(&runtime);
        }
        // r276: tell live runtimes about agent pauses (tool gate).
        if let Err(error) = AskStore::open_default().and_then(|store| super::tool_gate::reconcile(&store, &runtime)) {
            eprintln!("agent pause: tool gate warning: {error:#}");
        }
        ticks += 1;
        if last_archive.elapsed() >= archive_interval {
            match SCHEDULER.housekeeping(|| AskStore::open_default().and_then(|store| store.archive_before_batch(None, Utc::now()))) {
                Ok(report) => archive_interval = fixed_archive_interval(report.asks),
                // Contention tells us nothing about the remaining backlog.
                Err(error) if error.is::<cutex::asks::store::ArchiveBatchContended>() => {}
                Err(error) => {
                    eprintln!("delegation: incremental permanent archive warning: {error:#}");
                    archive_interval = fixed_archive_interval(0);
                }
            }
            last_archive = std::time::Instant::now();
        }
        if last_prune.elapsed() > Duration::from_secs(3600) {
            // Housekeeping only: closed asks leave through the
            // retention sweep, which archives them first.
            SCHEDULER.housekeeping(|| {
                if let Ok(store) = AskStore::open_default() {
                    let _ = store.prune_with(None, Utc::now());
                }
            });
            last_prune = std::time::Instant::now();
        }
        let settings = cutex::config::documents::current();
        let interval = Duration::from_secs(u64::from(settings.sweep_interval_hours) * 3600);
        let due = last_sweep.is_none_or(|at: std::time::Instant| at.elapsed() >= interval)
            || (ticks % 600 == 0
                && cutex::documents::DocumentStore::open_default()
                    .is_ok_and(|store| cutex::documents::sweep::nearly_full(&store, &settings))
                && last_sweep.is_some_and(|at| at.elapsed() >= Duration::from_secs(600)));
        if due {
            match SCHEDULER.housekeeping(|| cutex::documents::sweep::run_default(&settings)) {
                Ok(report) if !report.errors.is_empty() => {
                    eprintln!("documents: sweep warnings: {:?}", report.errors);
                }
                Ok(_) => {}
                Err(error) => {
                    eprintln!("documents: sweep failed: {error:#}");
                }
            }
            last_sweep = Some(std::time::Instant::now());
        }
        // Session store: prune explicit-launch receipts nothing
        // needs (once at start, then every 6 h; idempotent).
        if last_receipt_prune.is_none_or(|at: std::time::Instant| {
            at.elapsed() >= cutex::session::receipt_retention::PRUNE_INTERVAL
        }) {
            match SCHEDULER.housekeeping(cutex::session::receipt_retention::prune_default_store) {
                Ok(report) if report.changed() => {
                    eprintln!(
                        "session store: pruned {} explicit-launch receipts ({} of removed agents), {} kept; tombstones +{} -{}",
                        report.pruned,
                        report.pruned_orphaned,
                        report.kept,
                        report.tombstones_added,
                        report.tombstones_expired + report.tombstones_superseded,
                    );
                }
                Ok(_) => {}
                Err(error) => {
                    eprintln!("session store: receipt pruning failed: {error:#}");
                }
            }
            last_receipt_prune = Some(std::time::Instant::now());
        }
        checked_operation!(RetrySleep, std::thread::sleep(TICK));
    }
}

fn drive_once(runtime: &ManagementAskRuntime, maintenance_cursor: &mut i64) -> anyhow::Result<()> {
    let store = AskStore::open_default()?;
    let world = cutex::asks::scheduler::HostWorld::load();
    let Some(_dispatch) = cutex::maintenance::reserve_background_dispatch()? else {
        return cutex::asks::maintenance::tick(&world, runtime, &store, Utc::now(), maintenance_cursor);
    };
    let started = std::time::Instant::now();
    let report = cutex::store::sqlite_contention::runtime_phase(
        cutex::asks::scheduler::tick(&world, runtime, &store, Utc::now()), "scheduler_tick", started,
    )?;
    cutex::management::v2::asks::publish_pending_notices(&store);
    for session in report.released { cutex::management::v2::admission::changed(&session); }
    Ok(())
}

/// Runtime events of a bound thread (management process): attempt
/// activity and answers, questions raised in an ask's turn, and native
/// resolution of those questions. Errors are logged, never fatal.
pub(crate) fn on_runtime_event(cutex_session_id: &str, runtime_generation: u64, event: &cutex::app_server::client::AppServerEvent) {
    use cutex::app_server::client::AppServerEvent;
    let Ok(store) = AskStore::open_default() else {
        return;
    };
    let now = Utc::now();
    let result = match event {
        AppServerEvent::Notification(notification) if notification.method == "serverRequest/resolved" => {
            let request_id = notification
                .params
                .as_ref()
                .and_then(|params| params.get("requestId"))
                .cloned()
                .unwrap_or_default();
            match store.peek() {
                Ok(Some(state)) if state.questions.values().any(|q| q.native.request_id == request_id) => store
                    .with_state(|state| cutex::asks::questions::native_resolved(state, cutex_session_id, &request_id, now)),
                _ => Ok(()),
            }
        }
        AppServerEvent::Notification(notification) => match &notification.params {
            Some(params) =>  {
                if notification.method == "turn/started" {
                    note_turn_started(&store, cutex_session_id, params);
                }
                // approval-wait: a tool call holding for the owner in this
                // turn stops holding (Codex never cancels it on interrupt).
                if notification.method == "turn/completed" {
                    cutex::management::v2::approvals::on_turn_completed(cutex_session_id, params);
                    note_turn_completed(&store, cutex_session_id, now);
                }
                cutex::agent_bus::wake_log::observe(cutex_session_id, &notification.method, params);
                // A Claude delegation that failed on its exhausted usage limit
                // goes back to the queue (held until the reset) when the
                // agent's quota auto-continue is on.
                let requeue_on_quota = || {
                    record(cutex_session_id).is_some_and(|record| record.claude_session.is_some())
                        && cutex::management::v2::quota_continue::enabled_default(cutex_session_id)
                };
                cutex::asks::observe::observe_with(&store, cutex_session_id, &notification.method, params, now, &requeue_on_quota)
            }
            None => Ok(()),
        },
        AppServerEvent::ServerRequest(request)
            if cutex::asks::questions::QUESTION_METHODS.contains(&request.method.as_str()) =>
        {
            let params = request.params.clone().unwrap_or_default();
            match store.peek() {
                Ok(Some(state)) if state.leases.contains_key(cutex_session_id) => store
                    .with_state(|state| {
                        cutex::asks::questions::record_question(state, cutex_session_id, runtime_generation, &request.id, &params, now)
                    })
                    .map(|_| ()),
                _ => Ok(()),
            }
        }
        _ => Ok(()),
    };
    if let Err(error) = result {
        eprintln!("delegation: runtime event for {cutex_session_id}: {error:#}");
    }
}

/// One session's presence inputs observed outside the ask-store lock.
#[derive(Clone)]
struct ObservedPresence {
    entry: cutex::asks::store::Presence,
    runtime_generation: u64,
    /// The durable record still holds a settled runtime binding whose process
    /// is alive (no launch claim). Presence evidence only, never authority.
    binding_live: bool,
}

fn observe_presence(
    record: &cutex::session::model::CutexSessionRecord,
    users: Option<&cutex::management::v2::user_input::UserInputRepository>,
) -> ObservedPresence {
    let session = &record.cutex_session_id;
    // The record at hand decides the manager: `session_manager` would reload
    // the whole session store once per agent (195 agents × 27 MB per refresh
    // on the Linux host, 2026-10-09).
    let manager = if record.claude_session.is_some() {
        super::claude_runtime::manager()
    } else {
        app_server_runtime::runtime_manager()
    };
    let status = manager.status(session).ok().flatten();
    let online = status
        .as_ref()
        .is_some_and(|status| status.connected && status.runtime_generation == record.runtime_generation);
    let owner_queue = users
        .and_then(|repository| repository.list(session).ok())
        .map(|(_, items)| items.len())
        .unwrap_or(0);
    ObservedPresence {
        entry: cutex::asks::store::Presence {
            stop_answer_generation: None,
            online,
            busy: status.as_ref().is_some_and(|status| status.active_turn_id.is_some()),
            paused: false,
            owner_queue,
            asks_unsupported: false,
            lifecycle_generation: None,
            runtime_generation: Some(record.runtime_generation),
            turn_id: status.as_ref().and_then(|status| status.active_turn_id.clone()),
            agent_pause: None,
            wake_pending: None,
            last_owner_activity_at: None,
        },
        runtime_generation: record.runtime_generation,
        binding_live: runtime_binding_live(record),
    }
}

/// A settled durable runtime binding whose process exists and did not start
/// after the binding (PID reuse). Cheap: one `/proc` (or OS) lookup.
fn runtime_binding_live(record: &cutex::session::model::CutexSessionRecord) -> bool {
    cutex::asks::wake::runtime_binding_live(record)
}

/// Merge one observation with the stored entry: keep a lifecycle-proven
/// generation online while this process has no connection of its own and
/// the durable binding of that generation stays live.
fn merge_presence(
    observed: ObservedPresence,
    previous: Option<&cutex::asks::store::Presence>,
    proven_generation: Option<u64>,
    paused: bool,
) -> cutex::asks::store::Presence {
    let mut entry = observed.entry;
    entry.runtime_generation = Some(observed.runtime_generation);
    entry.paused = paused;
    entry.agent_pause = previous.and_then(|previous| previous.agent_pause.clone());
    entry.last_owner_activity_at = previous.and_then(|previous| previous.last_owner_activity_at);
    let proven = proven_generation
        .or_else(|| previous.and_then(|previous| previous.lifecycle_generation))
        .filter(|generation| *generation == observed.runtime_generation && observed.binding_live);
    if let Some(generation) = proven {
        entry.lifecycle_generation = Some(generation);
        entry.online = true;
    }
    entry.stop_answer_generation = previous.and_then(|p|p.stop_answer_generation)
        .filter(|generation| entry.online && *generation==observed.runtime_generation);
    entry.wake_pending = if entry.online { None }
        else { previous.and_then(|previous| previous.wake_pending.clone()) };
    entry
}

/// Refresh `agent_list` presence for every agent-enabled session.
fn refresh_presence(store: &AskStore) -> anyhow::Result<()> {
    let users = cutex::management::v2::user_input::user_input_repository().ok();
    // Copy only the records it needs out of the cached store (not the whole
    // store), and ask the runtime managers after the cache lock is released.
    let records: Vec<cutex::session::model::CutexSessionRecord> =
        cutex::session::store::with_cutex_session_store(|sessions| {
            sessions
                .sessions
                .values()
                .filter(|record| record.agent_enabled && !cutex::agent_management::agent_execution_blocked(&record))
                .cloned()
                .collect()
        })?;
    let observed: Vec<(String, ObservedPresence)> = records
        .iter()
        .map(|record| (record.cutex_session_id.clone(), observe_presence(record, users)))
        .collect();
    refresh_observed_presence(store, &observed)
}

/// Reclaim a lost dispatch only when no delegation still needs it and a fresh
/// session read under the launch fence proves no runtime/claim owns the slot.
fn reconcile_abandoned_wakes(
    state: &cutex::asks::store::AskState,
    presence: &mut std::collections::BTreeMap<String, cutex::asks::store::Presence>,
    absent: &std::collections::BTreeSet<String>,
) {
    if absent.is_empty() { return; }
    let waiting: std::collections::BTreeSet<_> = state.asks.values()
        .filter(|ask|ask.execution==cutex::asks::model::ExecutionState::Queued || ask.resume_pending())
        .map(|ask|ask.target_cutex_session_id.as_str()).collect();
    for session in absent {
        if !waiting.contains(session.as_str()) {
            if let Some(entry)=presence.get_mut(session) { entry.wake_pending=None; }
        }
    }
}

fn refresh_observed_presence(store: &AskStore, observed: &[(String, ObservedPresence)]) -> anyhow::Result<()> {
    use cutex::asks::{pause_admission, project_control};
    let merged = |state: &cutex::asks::store::AskState, projects: &project_control::ProjectControlState,
                  absent: &std::collections::BTreeSet<String>| {
        let mut presence = std::collections::BTreeMap::new();
        for (session, observed) in observed {
            let paused = state.pauses.contains_key(session)
                || state.presence.get(session).is_some_and(|p| p.agent_pause.is_some())
                || project_control::is_paused_in(projects, session);
            let entry = merge_presence(observed.clone(), state.presence.get(session), None, paused);
            presence.insert(session.clone(), entry);
        }
        // Reconciliation retains sticky reasons even when no runtime record is
        // currently observed. Include those entries in the comparison as well.
        for control in projects.projects.values().filter(|p| p.pause_id.is_some()) {
            for session in &control.members {
                let paused = state.pauses.contains_key(session)
                    || project_control::is_paused_in(projects, session)
                    || presence.get(session).is_some_and(|p| p.agent_pause.is_some());
                let entry = presence.entry(session.clone()).or_insert_with(|| cutex::asks::store::Presence {
                    last_owner_activity_at: state.presence.get(session).and_then(|p| p.last_owner_activity_at),
                    ..Default::default()
                });
                entry.paused = paused;
            }
        }
        reconcile_abandoned_wakes(state,&mut presence,absent);
        presence
    };
    let _ = pause_admission::try_with_authority(|snapshot| {
        let pending=store.inspect(|state|state.presence.iter()
            .filter(|(_,p)|p.wake_pending.is_some()).map(|(id,_)|id.clone()).collect::<Vec<_>>())?;
        let absent = if pending.is_empty() {std::collections::BTreeSet::new()} else {
            cutex::session::store::with_cutex_session_store(|sessions|pending.into_iter().filter(|id|
                sessions.sessions.get(id).is_some_and(|record|record.explicit_launch.is_some()
                    && record.app_server_runtime.is_none() && record.app_server_launch_claim_id.is_none()
                    && record.current_runtime_agent_id.is_none() && record.runtime_pid.is_none()))
                .collect::<std::collections::BTreeSet<_>>())?
        };
        let changed = store.inspect(|state| {
            let projects = project_control::project_snapshot(state, snapshot);
            let presence = merged(state, &projects, &absent);
            projects != state.project_control || presence != *state.presence
                || presence.values().any(|p| !p.busy && p.agent_pause.as_ref().is_some_and(|pause|
                    pause.phase == cutex::asks::store::AgentPausePhase::Pausing))
        })?;
        if !changed { return Ok(()); }
        // Keep the same authority guard; re-read inside the final transaction
        // because presence observers may have changed AskState in the meantime.
        pause_admission::with_state_in(store, snapshot, |state, _| {
        state.presence = merged(state, &state.project_control, &absent).into();
        pause_admission::reconcile_in(state, snapshot);
        let sessions: Vec<_> = state.presence.iter()
            .filter(|(_, presence)| presence.agent_pause.is_some())
            .map(|(session, _)| session.clone()).collect();
        for session in sessions {
            let busy = state.presence.get(&session).is_some_and(|presence| presence.busy);
            cutex::asks::agent_pause::settle(state, &session, busy, Utc::now());
        }
        })
    })?;
    Ok(())
}

/// Presence learns a new turn at once (not at the next refresh): agent_tell
/// reads the caller's turn for the wake loop guard and `senderTurnId`.
fn note_turn_started(store: &AskStore, session: &str, params: &serde_json::Value) {
    let Some(turn) = params.pointer("/turn/id").or_else(|| params.get("turnId")).and_then(serde_json::Value::as_str) else {
        return;
    };
    let result = store.with_state(|state| {
        let presence = state.presence.entry(session.to_string()).or_default();
        presence.busy = true;
        presence.turn_id = Some(turn.to_string());
    });
    if let Err(error) = result {
        eprintln!("delegation: presence of {session} not updated: {error:#}");
    }
}

fn note_turn_completed(store: &AskStore, session: &str, now: chrono::DateTime<Utc>) {
    let result = store.with_state(|state| {
        if let Some(presence) = state.presence.get_mut(session) {
            presence.busy = false;
            presence.turn_id = None;
        }
        cutex::asks::agent_pause::settle(state, session, false, now);
    });
    if let Err(error) = result {
        eprintln!("agent pause: terminal turn of {session} not settled: {error:#}");
    }
}

/// Refresh one session's presence right after a lifecycle action brought it
/// online (`member_runtime` online/restart, `agent_create`, replace, rotate),
/// instead of waiting for the next periodic refresh. `proven_generation` is
/// the generation the action validated as ready.
pub(crate) fn refresh_session_presence(session: &str, proven_generation: Option<u64>) {
    let result = (|| -> anyhow::Result<()> {
        let store = AskStore::open_default()?;
        let Some(record) = cutex::session::store::with_cutex_session_store(|sessions| sessions.sessions.get(session).cloned())? else {
            return Ok(());
        };
        let record = &record;
        if !record.agent_enabled || cutex::agent_management::agent_execution_blocked(&record) {
            return Ok(());
        }
        let users = cutex::management::v2::user_input::user_input_repository().ok();
        let observed = observe_presence(record, users);
        refresh_observed_session_presence(&store, session, observed, proven_generation)
    })();
    if let Err(error) = result {
        eprintln!("delegation: presence refresh for {session} failed: {error:#}");
    }
}

fn refresh_observed_session_presence(store: &AskStore, session: &str, observed: ObservedPresence, proven_generation: Option<u64>) -> anyhow::Result<()> {
    use cutex::asks::{pause_admission, project_control};
    let merged = |state: &cutex::asks::store::AskState, projects: &project_control::ProjectControlState| {
        let paused = state.pauses.contains_key(session)
            || state.presence.get(session).is_some_and(|p|p.agent_pause.is_some())
            || project_control::is_paused_in(projects, session);
        merge_presence(observed.clone(), state.presence.get(session), proven_generation, paused)
    };
    let _ = pause_admission::try_with_authority(|snapshot| {
        let changed = store.inspect(|state| {
            let projects = project_control::project_snapshot(state, snapshot);
            projects != state.project_control || state.presence.get(session) != Some(&merged(state, &projects))
        })?;
        if !changed { return Ok(()); }
        pause_admission::with_state_in(store, snapshot, |state, _| {
            let entry = merged(state, &state.project_control);
            state.presence.insert(session.to_string(), entry);
            pause_admission::reconcile_in(state, snapshot);
        })
    })?;
    Ok(())
}

#[cfg(test)]
mod presence_tests {
    use super::*;
    use cutex::asks::store::Presence;

    #[test]
    fn managed_start_refusal_does_not_emit_a_second_generic_question() {
        use cutex::agent_management::{AgentManagementError, AgentManagementOutcome};
        let code = cutex::runtime::claude::SCHEMA_START_REFUSAL_CODE;
        let detail = AgentManagementError::OwnerActionRequired(format!("{code}: fixed safe explanation")).to_string();
        let typed: AgentManagementOutcome = serde_json::from_value(json!({
            "status":"owner_action_required", "failure":{
                "schema":"cutex/agent-management-failure/v1", "event_id":"schema-fixture",
                "action_id":"schema-fixture", "project_id":"alpha", "operation":"online",
                "code":"owner_action_required", "detail":detail,
                "routing_status":"unrouted", "route_to_director_session":null,
                "created_at":"2026-11-15T00:00:00Z"
            }
        })).unwrap();
        let outcome = serde_json::to_value(typed).unwrap();
        assert!(outcome["code"].is_null(), "provider's code is nested");
        assert_eq!(outcome["failure"]["code"], "owner_action_required");
        assert!(schema_start_refusal_outcome(&outcome));
        assert!(schema_start_refusal_outcome(&json!({"status":"no_write", "code":code})));
        assert!(schema_start_refusal_outcome(&json!({"status":"owner_action_required", "failure":{"code":code}})));
        for negative in [
            json!({"status":"no_write", "code":"host_busy"}),
            json!({"status":"no_write", "code":"automatic_wake_stale"}),
            json!({"status":"complete", "code":code}),
            json!({"status":"owner_action_required", "failure":{"code":"owner_action_required", "detail":"session_online_failed: connection refused"}}),
            json!({"status":"owner_action_required", "failure":{"code":"owner_action_required", "detail":format!("quoted: {code}: explanation")}}),
            json!({"status":"owner_action_required", "failure":{"code":"owner_action_required", "detail":format!("owner_action_required: {code}_other: explanation")}}),
            json!({"status":"owner_action_required", "failure":{"code":"unrelated", "detail":detail}}),
            json!({"status":"no_write", "code":"host_busy", "detail":detail}),
        ] {
            assert!(!schema_start_refusal_outcome(&negative), "{negative}");
        }
    }

    #[test]
    fn owner_activity_survives_runtime_presence_refresh() {
        let activity = Utc::now();
        let previous = Presence { last_owner_activity_at: Some(activity), ..Default::default() };
        for observed in [observed(true, 1, true), observed(false, 2, false)] {
            let refreshed = merge_presence(observed, Some(&previous), None, false);
            assert_eq!(refreshed.last_owner_activity_at, Some(activity));
        }
    }

    #[test]
    fn automatic_managed_presence_keeps_pending_slot_until_online_is_proven() {
        let pending=Presence {wake_pending:Some("reservation-1".into()),..Default::default()};
        let offline=merge_presence(observed(false,2,false),Some(&pending),None,false);
        assert_eq!(offline.wake_pending.as_deref(),Some("reservation-1"));
        let online=merge_presence(observed(false,3,true),Some(&pending),Some(3),false);
        assert!(online.online);
        assert!(online.wake_pending.is_none());
    }

    #[test]
    fn automatic_managed_cancelled_lost_dispatch_releases_only_provably_unowned_slot() {
        use cutex::asks::{store::{AskState,NewAsk},model::{AskBody,AskOptions,Requester}};
        const TARGET:&str="cutex.lost-dispatch";
        let mut state=AskState::default();
        state.create_ask(NewAsk {
            owner_project: None,
            ask_id:None,action_id:"lost-dispatch".into(),
            requester:Requester::Agent {cutex_session_id:"cutex.director".into(),name:None},
            target_cutex_session_id:TARGET.into(),target_name:None,project_id:None,
            body:AskBody {text:"work".into(),text_artifact:None,text_bytes:4,
                text_sha256:cutex::asks::sha256_hex(b"work"),attachments:Vec::new()},
            title:None,options:AskOptions::default(),follow_up_of:None,parent_ask:None,gate:None,
        },Utc::now()).unwrap();
        let mut presence=std::collections::BTreeMap::from([(TARGET.into(),Presence {
            wake_pending:Some("reservation-1".into()),..Default::default()
        })]);
        let absent=std::collections::BTreeSet::from([TARGET.into()]);
        reconcile_abandoned_wakes(&state,&mut presence,&absent);
        assert!(presence[TARGET].wake_pending.is_some(),"queued work retains its reservation");
        state.asks.clear();
        reconcile_abandoned_wakes(&state,&mut presence,&Default::default());
        assert!(presence[TARGET].wake_pending.is_some(),"without absence proof keep the slot");
        reconcile_abandoned_wakes(&state,&mut presence,&absent);
        assert!(presence[TARGET].wake_pending.is_none());
    }

    #[test]
    fn asks_internal_interrupt_revokes_only_the_bound_receivers_owner_stop_proof() {
        let _home=crate::cli_app::test_home::IsolatedTestHome::new_private("asks-interrupt-provenance").unwrap();
        let session=format!("cutex.{}",uuid::Uuid::new_v4());let thread=uuid::Uuid::new_v4().to_string();
        let record=cutex::session::model::CutexSessionRecord::new(session.clone(),Some(thread.clone()),
            cutex::platform::host::current_host_name(),std::env::current_dir().unwrap().display().to_string(),None).unwrap();
        let path=cutex::session::store::cutex_sessions_path().unwrap();
        cutex::session::store::with_locked_session_rows(&path,|rows|{
            rows.insert_session(&session,record);rows.commit()?;Ok(())
        }).unwrap();
        let store=AskStore::open_default().unwrap();
        store.with_state(|s|cutex::asks::control::owner_stop(s,&session,Utc::now())).unwrap();
        revoke_internal_interrupt(&session,"side-child-thread").unwrap();
        assert!(store.snapshot().unwrap().pauses[&session].stop_answer_authorized);
        revoke_internal_interrupt(&session,&thread).unwrap();
        let state=store.snapshot().unwrap();assert!(!state.pauses[&session].stop_answer_authorized);
        assert!(state.pauses[&session].stop_hold,"revocation keeps the stopped queue held");
        // Model interleaved route preflights: the callback's authenticated
        // provenance wins inside the actual interrupt lane, even if querying
        // this deliberately offline runtime subsequently fails.
        cutex::asks::control::owner_stop_default(&session,true).unwrap();
        let _=super::super::app_server_user_input::interrupt_active_turn_v2(&session,&thread,false);
        assert!(!store.snapshot().unwrap().pauses[&session].stop_answer_authorized);
        let _=super::super::app_server_user_input::interrupt_active_turn_v2(&session,&thread,true);
        assert!(store.snapshot().unwrap().pauses[&session].stop_answer_authorized);
    }

    #[test]
    fn exact_interrupt_reenters_existing_session_lane_before_binding_check() {
        let _home=crate::cli_app::test_home::IsolatedTestHome::new_private("exact-stop-lane").unwrap();
        let session="cutex.exact-stop-missing-original";
        let lane=app_server_user_input::session_input_lock(session).unwrap();
        let held=lane.lock().unwrap();
        let before=lane.snapshot().unwrap();
        // The production adapter must reenter this same capability, then fail
        // before any transport lookup/effect when the original binding is gone.
        let error=ManagementAskRuntime::default().interrupt_exact(session,7,"old-turn").unwrap_err();
        assert!(error.to_string().contains("no such session"));
        assert_eq!(lane.snapshot().unwrap(),before);
        drop(held);
        assert!(lane.snapshot().unwrap().active.is_none());
    }

    fn observed(online: bool, generation: u64, binding_live: bool) -> ObservedPresence {
        ObservedPresence {
            entry: Presence { online, ..Presence::default() },
            runtime_generation: generation,
            binding_live,
        }
    }

    #[test]
    fn asks_stop_answer_capability_survives_noop_presence_but_not_restart_or_offline() {
        let before=Presence{online:true,runtime_generation:Some(3),stop_answer_generation:Some(3),..Default::default()};
        let kept=merge_presence(observed(true,3,true),Some(&before),None,false);
        assert_eq!(kept.stop_answer_generation,Some(3));
        assert_eq!(merge_presence(observed(true,4,true),Some(&kept),None,false).stop_answer_generation,None);
        assert_eq!(merge_presence(observed(false,3,false),Some(&kept),None,false).stop_answer_generation,None);
    }

    #[test]
    fn lifecycle_proven_generation_is_online_immediately_and_survives_periodic_refresh() {
        // Agent Bus process: action validated generation 3 ready, its own
        // manager may or may not hold the connection.
        let marked = merge_presence(observed(false, 3, true), None, Some(3), false);
        assert!(marked.online);
        assert_eq!(marked.lifecycle_generation, Some(3));
        assert_eq!(marked.status(), "idle");
        // Management process periodic refresh without its own connection.
        let kept = merge_presence(observed(false, 3, true), Some(&marked), None, false);
        assert!(kept.online);
        assert_eq!(kept.lifecycle_generation, Some(3));
        // Binding gone (stopped) or a new generation: no stale online claim.
        assert!(!merge_presence(observed(false, 3, false), Some(&marked), None, false).online);
        let next = merge_presence(observed(false, 4, true), Some(&marked), None, false);
        assert!(!next.online);
        assert_eq!(next.lifecycle_generation, None);
        // Paused flag comes from the store.
        assert_eq!(merge_presence(observed(true, 4, true), None, None, true).status(), "paused");
    }

    #[test]
    fn unproven_offline_session_stays_offline() {
        let entry = merge_presence(observed(false, 1, true), None, None, false);
        assert!(!entry.online);
        assert_eq!(entry.lifecycle_generation, None);
        let connected = merge_presence(observed(true, 1, false), None, None, false);
        assert!(connected.online);
    }

    #[test]
    fn unchanged_presence_refresh_leaves_revision_and_pause_commands_unchanged() {
        let root=std::env::temp_dir().join(format!("cutex-presence-noop-{}",uuid::Uuid::new_v4()));
        let store=AskStore::at(&root);
        let observations=vec![("cutex.noop".into(),observed(true,3,true))];
        refresh_observed_presence(&store,&observations).unwrap();
        let before=store.inspect(|s|(s.revision,s.presence.clone(),s.project_control.clone(),s.commands.clone())).unwrap();
        for _ in 0..4 {
            refresh_observed_presence(&store,&observations).unwrap();
            refresh_observed_session_presence(&store,"cutex.noop",observations[0].1.clone(),None).unwrap();
        }
        assert_eq!(store.inspect(|s|(s.revision,s.presence.clone(),s.project_control.clone(),s.commands.clone())).unwrap(),before);
        let _=std::fs::remove_dir_all(root);
    }

    #[test]
    #[ignore="isolated synthetic copy-count/timing probe: run this filter alone with --test-threads=1 --nocapture"]
    fn measure_unchanged_presence_refresh_whole_state_copies() {
        let root=std::env::temp_dir().join(format!("cutex-presence-copies-{}",uuid::Uuid::new_v4()));
        let store=AskStore::at(&root);
        let observations=vec![("cutex.noop".into(),observed(true,3,true))];
        refresh_observed_presence(&store,&observations).unwrap();
        let copies=cutex::asks::store::whole_state_copy_count();
        let start=std::time::Instant::now();
        for _ in 0..32 {
            refresh_observed_presence(&store,&observations).unwrap();
            refresh_observed_session_presence(&store,"cutex.noop",observations[0].1.clone(),None).unwrap();
        }
        let elapsed=start.elapsed();
        let copied=cutex::asks::store::whole_state_copy_count()-copies;
        eprintln!("presence_noop refreshes=64 whole_state_copies={copied} elapsed_us={}",elapsed.as_micros());
        assert_eq!(copied,0);
        let _=std::fs::remove_dir_all(root);
    }

    #[test]
    fn unchanged_observation_still_settles_an_idle_individual_pause() {
        let root=std::env::temp_dir().join(format!("cutex-presence-settle-{}",uuid::Uuid::new_v4()));
        let store=AskStore::at(&root);
        let observations=vec![("cutex.noop".into(),observed(true,3,true))];
        refresh_observed_presence(&store,&observations).unwrap();
        store.with_state(|s| {
            s.presence.get_mut("cutex.noop").unwrap().busy=true;
            cutex::asks::agent_pause::pause(s,"cutex.noop","owner",None,Utc::now());
            s.presence.get_mut("cutex.noop").unwrap().busy=false;
        }).unwrap();
        refresh_observed_presence(&store,&observations).unwrap();
        assert_eq!(store.inspect(|s|s.presence["cutex.noop"].agent_pause.as_ref().unwrap().phase.clone()).unwrap(),cutex::asks::store::AgentPausePhase::Paused);
        let _=std::fs::remove_dir_all(root);
    }
}

#[cfg(test)]
mod envelope_tests {
    use super::*;
    use cutex::app_server::external_input::exclusive_envelope_allowed;

    fn binding() -> cutex::launch::stock::ExternalInputBinding {
        serde_json::from_value(json!({
            "version": 1, "ownerId": "owner", "threadId": "thread", "runtimeGeneration": 3
        }))
        .unwrap()
    }

    fn ask(view: bool) -> Submission {
        Submission {
            delegation_source_v1: false, message_id: "ask-1.1".into(),
            source_agent: Some("cutex.lead".into()),
            event_type: "ASK",
            text: "sum 1..10".into(),
            asks: vec!["ask-1".into()],
            attempt: Some(1),
            view: view.then(|| {
                json!({
                    "schema": "cutex.delegation-ask.v1",
                    "data": {"askId": "ask-1", "attempt": 1, "gated": false, "title": "sum",
                             "requester": {"kind": "agent", "cutexSessionId": "cutex.lead", "name": "Lead"}},
                })
            }),
        }
    }

    #[test]
    fn delegation_ask_envelope_is_v2_with_view_and_exclusive_admissible() {
        let envelope = build_envelope(&binding(), true, &ask(true)).unwrap();
        assert_eq!(envelope.version, 2);
        assert!(envelope.view.is_some());
        assert_eq!(envelope.message.delivery, Delivery::AfterTurn);
        exclusive_envelope_allowed(&envelope, true).unwrap();
        // message_status rebuilds the same key.
        let again = build_envelope(&binding(), true, &ask(true)).unwrap();
        assert_eq!(again.semantic_sha256, envelope.semantic_sha256);
    }

    /// r217h2: a results event for a busy requester is `soon`; message_status
    /// rebuilds the same key from its id, and steer_note's re-digest of it is
    /// the same key (no double admission under two keys).
    #[test]
    fn next_step_results_event_is_soon_with_one_key() {
        let mut event = ask(true);
        event.message_id = cutex::asks::new_id(cutex::asks::returns::NEXT_STEP_EVENT_PREFIX);
        event.event_type = "ANSWER";
        let soon = build_envelope(&binding(), true, &event).unwrap();
        assert_eq!(soon.message.delivery, Delivery::Soon);
        assert_eq!(soon.digest(), soon.semantic_sha256);
        assert_eq!(build_envelope(&binding(), true, &event).unwrap().semantic_sha256, soon.semantic_sha256);
        event.message_id = cutex::asks::new_id("cutex-ask-event");
        assert_eq!(build_envelope(&binding(), true, &event).unwrap().message.delivery, Delivery::AfterTurn);
        assert!(!cutex::asks::returns::is_next_step_event("cutex-ask-soonish-x"));
        assert!(!cutex::asks::returns::is_next_step_event("cutex-ask-reminder-x"));
    }

    /// The receiver's size-policy rejection (JSON-RPC -32603, nothing
    /// recorded) is final and keeps the connection; any other submit error
    /// stays an unknown outcome (reconcile, connection dropped by the cache policy). The
    /// runtime-wide "blocks restored history" error is not a size verdict on
    /// this message.
    #[test]
    fn size_policy_rejection_is_final_other_submit_errors_are_uncertain() {
        let live = "native ingress RPC outcome: reconcile the same key; never infer absence from a transport error: app-server request failed with -32603: invalid external input: receiver canonical byte policy exceeded";
        let outcome = submit_error_outcome(live, (Some(11_501), Some(10_000)));
        assert!(!discard_submit_result::<()>(&Err(anyhow::anyhow!(live))));
        assert!(!discard_soon_result::<()>(&Err(anyhow::anyhow!(live))));
        assert_eq!(outcome, SubmitOutcome::TooLarge { item_bytes: Some(11_501), limit: Some(10_000) });
        let blocked = "app-server request failed with -32603: receiver canonical byte policy blocks restored history; adjust trusted launch policy and restart";
        assert!(discard_submit_result::<()>(&Err(anyhow::anyhow!(blocked))));
        assert!(discard_soon_result::<()>(&Err(anyhow::anyhow!("broken pipe"))));
        assert!(!discard_soon_result::<()>(&Err(anyhow::anyhow!("does not support soon"))));
        assert!(matches!(submit_error_outcome(blocked, (None, None)), SubmitOutcome::Uncertain(_)));
        assert!(matches!(submit_error_outcome("broken pipe", (None, None)), SubmitOutcome::Uncertain(_)));
    }

    /// The size estimate follows what the receiver measures: the text is
    /// JSON-escaped twice (a newline costs 3 bytes), CJK is not escaped, and
    /// the wrapper adds a few hundred bytes. A text under 10,000 bytes can
    /// still exceed the default 10,000-byte policy.
    #[test]
    fn model_item_size_counts_double_escaping() {
        assert_eq!(
            binding().canonical_byte_limit,
            cutex::launch::stock::CanonicalBytePolicy::default(),
            "no canonicalByteLimit in the binding means the 10,000-byte default"
        );
        let mut submission = ask(false);
        submission.text = "line\n".repeat(1_900);
        assert_eq!(submission.text.len(), 9_500);
        let envelope = build_envelope(&binding(), false, &submission).unwrap();
        let bytes = model_item_bytes(&envelope);
        assert!(bytes >= 9_500 + 1_900 * 2, "{bytes}");
        assert!(bytes > 10_000);
        submission.text = "中".repeat(3_000);
        let envelope = build_envelope(&binding(), false, &submission).unwrap();
        let bytes = model_item_bytes(&envelope);
        assert!((9_000..9_500).contains(&bytes), "{bytes}");
    }

    #[test]
    fn runtime_without_v2_gets_the_ask_as_v1_without_view() {
        let envelope = build_envelope(&binding(), false, &ask(true)).unwrap();
        assert_eq!(envelope.version, 1);
        assert!(envelope.view.is_none());
        exclusive_envelope_allowed(&envelope, false).unwrap();
        let plain = build_envelope(&binding(), false, &ask(false)).unwrap();
        assert_eq!(plain.semantic_sha256, envelope.semantic_sha256);
        assert_eq!(build_envelope(&binding(), true, &ask(false)).unwrap().version, 1);
    }
}

#[cfg(test)]
mod rolling_archive_settings_tests {
    use super::*;

    #[test]
    fn startup_continues_past_archive_contention() {
        use cutex::asks::model::{AskBody, Requester};
        use cutex::asks::store::{ArchiveBatchContended, NewAsk};

        let dir = std::env::temp_dir().join(format!("cutex-ask-startup-{}", uuid::Uuid::new_v4()));
        let store = AskStore::at(&dir);
        let now = Utc::now();
        store.with_state(|state| {
            state.create_ask(NewAsk {
                owner_project: None,
                ask_id: None,
                action_id: "startup-contention".into(),
                requester: Requester::Agent { cutex_session_id: "cutex.requester".into(), name: None },
                target_cutex_session_id: "cutex.target".into(),
                target_name: None,
                project_id: None,
                body: AskBody {
                    text: "test".into(),
                    text_artifact: None,
                    text_bytes: 4,
                    text_sha256: cutex::asks::sha256_hex(b"test"),
                    attachments: vec![],
                },
                title: None,
                options: Default::default(),
                follow_up_of: None,
                parent_ask: None,
                gate: None,
            }, now).unwrap();
        }).unwrap();
        let reader = std::fs::OpenOptions::new()
            .read(true).write(true).open(dir.join("asks-v1.lock")).unwrap();
        fs2::FileExt::lock_shared(&reader).unwrap();
        let (archive_tx, archive_rx) = std::sync::mpsc::channel();
        let (admission_tx, admission_rx) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            prepare_ask_archive_with(
                || {
                    let result = store.archive_before_batch(None, now);
                    archive_tx.send(result.as_ref().is_err_and(|e| e.is::<ArchiveBatchContended>())).unwrap();
                    result
                },
                || warm_short_id_indexes_at(&store).unwrap(),
            ).unwrap();
            admission_tx.send(()).unwrap();
        });
        let contended = archive_rx.recv_timeout(Duration::from_secs(5));
        let continued = admission_rx.recv_timeout(Duration::from_secs(1));
        drop(reader);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
        assert!(contended.unwrap());
        continued.expect("index preparation delayed admission while the shared Ask lock was held");
    }

    #[test]
    fn fixed_archive_retries_full_batches_sooner() {
        let target = cutex::asks::archive::FIXED_BATCH_ASKS;
        assert_eq!(fixed_archive_interval(target), Duration::from_secs(30));
        assert_eq!(fixed_archive_interval(target + 1), Duration::from_secs(30));
        assert_eq!(fixed_archive_interval(target - 1), Duration::from_secs(300));
        assert_eq!(fixed_archive_interval(0), Duration::from_secs(300));
    }

    #[test]
    fn rolling_archive_defaults_disable_and_validation() {
        let none = |_: &str| None;
        let defaults = rolling_archive_settings(none).unwrap().unwrap();
        assert_eq!(defaults.max_age, chrono::Duration::hours(48));
        assert_eq!(defaults.batch, 200);
        assert_eq!(defaults.interval, Duration::from_secs(900));
        assert_eq!(rolling_archive_settings(|name: &str| (name == "CUTEX_ASKS_ROLLING_ARCHIVE_HOURS").then(|| "0".to_string())).unwrap(), None);
        let custom = rolling_archive_settings(|name: &str| match name {
            "CUTEX_ASKS_ROLLING_ARCHIVE_HOURS" => Some("72".into()),
            "CUTEX_ASKS_ROLLING_ARCHIVE_BATCH" => Some("0".into()),
            "CUTEX_ASKS_ROLLING_ARCHIVE_INTERVAL_SECS" => Some("5".into()),
            _ => None,
        }).unwrap().unwrap();
        assert_eq!((custom.max_age, custom.batch, custom.interval), (chrono::Duration::hours(72), 1, Duration::from_secs(30)));
        assert!(rolling_archive_settings(|_: &str| Some("two days".into())).is_err());
    }

    #[test]
    fn queued_owner_input_reconnects_only_disconnected_live_codex_runtimes() {
        let sessions = vec!["connected".to_string(), "lost".to_string(), "stopped".to_string()];
        let picked = owner_queue_reconnects(sessions, |session| session == "lost");
        assert_eq!(picked, ["lost"]);
        assert!(owner_queue_reconnects(Vec::new(), |_| true).is_empty());
    }
}

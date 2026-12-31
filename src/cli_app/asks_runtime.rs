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
mod reconnect_gate;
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
#[cfg(test)]
pub(super) const TEST_SCHEDULER_TICK: Duration = TICK;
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
    for session in sessions {
        let attempt = match owner_queue_candidate(&session) {
            Ok(Some(attempt)) => attempt,
            Ok(None) => continue,
            Err(error) => {
                eprintln!("delegation: owner queue observation of {session} failed: {error:#}");
                continue;
            }
        };
        let record = attempt.record.clone();
        if let Err(error) = runtime.schedule_reconnect(&session, Some(attempt)) {
            owner_queue_error(&record, Some(OwnerQueueError::Reconnect));
            eprintln!("delegation: reconnect of {session} for queued owner input failed: {error:#}");
        }
    }
}

use cutex::management::v2::input_ledger_wake::{owner_queue_disconnected, owner_queue_error, OwnerQueueError};
use cutex::management::v2::user_input::InputDelivery;
use cutex::session::model::CutexSessionRecord;

#[derive(Clone)]
struct OwnerQueueAttempt {
    record: std::sync::Arc<CutexSessionRecord>,
    queue_id: String,
    client_id: String,
}

impl OwnerQueueAttempt {
    fn same_target(&self, current: &Self) -> bool {
        let (a, b) = (&self.record, &current.record);
        a.cutex_session_id == b.cutex_session_id && a.runtime_generation == b.runtime_generation
            && a.current_runtime_agent_id == b.current_runtime_agent_id
            && a.app_server_thread_id() == b.app_server_thread_id()
            && a.app_server_runtime == b.app_server_runtime && a.explicit_launch == b.explicit_launch
            && a.runtime_backend == b.runtime_backend
            && self.queue_id == current.queue_id && self.client_id == current.client_id
    }
}

fn owner_queue_sendable(record: &CutexSessionRecord, thread: &str, delivery: Option<InputDelivery>) -> bool {
    record.app_server_thread_id() == Some(thread) && delivery.is_none()
}

fn owner_queue_candidate(session: &str) -> anyhow::Result<Option<OwnerQueueAttempt>> {
    use cutex::asks::pause_admission::{owner_gate, Gate};
    let Some(record) = cutex::session::store::session_row_by_key(session)? else { return Ok(None) };
    if record.cutex_session_id != session || record.claude_session.is_some() || record.dsh_session.is_some() {
        return Ok(None);
    }
    let check = || -> anyhow::Result<Option<OwnerQueueAttempt>> {
        if !owner_queue_disconnected(&record, app_server_runtime::runtime_manager().status(session))?
            || !cutex::asks::wake::runtime_binding_live(&record)
            || cutex::agent_management::agent_execution_blocked(&record)
        {
            return Ok(None);
        }
        let queue = cutex::management::v2::user_input::user_input_repository()?;
        let Some((_, thread, item)) = queue.next_flushable(session, false)? else { return Ok(None) };
        if !owner_queue_sendable(&record, &thread, queue.delivery(session, &item.client_user_message_id)?) {
            return Ok(None);
        }
        let asks = queue.ask_store();
        if asks.owner_requested_offline(session)? || owner_gate(&asks, session)? != Gate::Open {
            return Ok(None);
        }
        Ok(Some(OwnerQueueAttempt {
            record: record.clone(), queue_id: item.queue_id, client_id: item.client_user_message_id,
        }))
    };
    check().inspect_err(|_| owner_queue_error(&record, Some(OwnerQueueError::Observation)))
}

// Never convert an uncertain send into a new submission here. Only the
// normal connection event can flush, through its own delivery CAS.
fn reconnect_queued(
    expected: &OwnerQueueAttempt,
    observe: impl FnOnce(&str) -> anyhow::Result<Option<OwnerQueueAttempt>>,
    connect: impl FnOnce(&CutexSessionRecord) -> anyhow::Result<()>,
    connected: impl FnOnce(&CutexSessionRecord) -> anyhow::Result<bool>,
) -> anyhow::Result<Option<u64>> {
    let record = &expected.record;
    let observation_error = |_: &anyhow::Error| owner_queue_error(record, Some(OwnerQueueError::Observation));
    let current = observe(&record.cutex_session_id).inspect_err(observation_error)?;
    let Some(current) = current.filter(|item| expected.same_target(item)) else { return Ok(None) };
    let fail = || owner_queue_error(record, Some(OwnerQueueError::Reconnect));
    connect(&current.record).inspect_err(|_| fail())?;
    if !connected(record).inspect_err(observation_error)? {
        fail();
        anyhow::bail!("owner queue reconnect has no matching live observer");
    }
    owner_queue_error(record, None);
    Ok(Some(record.runtime_generation))
}

fn reconnect_owner_queue(attempt: &OwnerQueueAttempt) -> anyhow::Result<Option<u64>> {
    reconnect_queued(attempt, owner_queue_candidate, |record| {
        if record.explicit_launch.is_some() {
            // Re-read the expected revision inside the existing session lane.
            super::management_context::online_management_v2_session(None, &record.cutex_session_id,
                json!({"expectedRuntimeUpdatedAt":record.updated_at}))
                .map_err(|e| anyhow::anyhow!("{} ({})", e.message, e.code))?;
        } else {
            let config = cutex::config::store::load_codez_config();
            super::app_server_runtime::recover_persisted_runtime_for_lifecycle(&config, record)?;
        }
        Ok(())
    }, |record| {
        let status = app_server_runtime::runtime_manager().status(&record.cutex_session_id)?;
        Ok(status.is_some_and(|s| s.connected && s.cutex_session_id == record.cutex_session_id
            && s.runtime_generation == record.runtime_generation
            && Some(s.thread_id.as_str()) == record.app_server_thread_id()))
    })
}

#[derive(Default)]
pub(crate) struct ManagementAskRuntime {
    /// One ExternalInput connection per session and runtime generation.
    clients: client_cache::ClientCache<ExternalInputClient>,
    /// Shared by pending asks and queued owner inputs.
    reconnects: Mutex<reconnect_gate::Attempts>,
    resume_retries: Mutex<HashMap<String, resume_gate::Retry>>,
}

impl ManagementAskRuntime {
    fn schedule_reconnect(&self, session: &str, attempt: Option<OwnerQueueAttempt>) -> anyhow::Result<()> {
        let worker = self.reconnects.lock()
            .map_err(|_| anyhow::anyhow!("reconnect lock poisoned"))?
            .claim(session, std::time::Instant::now());
        let Some(worker) = worker else { return Ok(()) };
        let session = session.to_string();
        std::thread::Builder::new()
            .name("deleg-reconnect".into())
            .spawn(move || {
                let _in_flight = worker;
                let result = match attempt {
                    Some(item) => reconnect_owner_queue(&item),
                    None => reconnect_live_runtime(&session).map(Some),
                };
                match result {
                Ok(Some(generation)) => refresh_session_presence(&session, Some(generation)),
                    Ok(None) => {},
                    Err(error) => eprintln!("delegation: reconnect of {session} failed: {error:#}"),
                }
            })?;
        Ok(())
    }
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
    cutex::session::store::session_row_by_key(session).ok().flatten().map(|record| (*record).clone())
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
    pub(crate) fn set_native_tool_gate(&self, session: &str, held: bool, automatic: bool, generation: u64,
        open_stamp: Option<uuid::Uuid>, signal: Option<&cutex::asks::automatic_gate::resume::Reopen>,
    ) -> anyhow::Result<super::tool_gate::Push> {
        let set = |client: &ExternalInputClient| -> anyhow::Result<super::tool_gate::Push> {
            if signal.is_some_and(|hint| hint.expired() || !client.supports_automatic_turn_gate()) {
                return Ok(super::tool_gate::Push::Unsupported);
            }
            if !client.supports_tool_gate() {
                return Ok(super::tool_gate::Push::Unsupported);
            }
            if !client.supports_automatic_turn_gate() {
                return client.set_tool_gate(held).map(|_| super::tool_gate::Push::Legacy);
            }
            let (revision, _) = client.inspect_bound_gates()?;
            let _permit = (!automatic).then(||cutex::maintenance::reserve_recipient_dispatch(session)).transpose()?;
            let store = AskStore::open_default()?;
            if let Some(stamp) = open_stamp {
                anyhow::ensure!(!held && !automatic, "invalid stamped open");
                cutex::asks::automatic_gate::validate_stamped_open(&store,session,generation,stamp,signal)?;
            } else {
                cutex::asks::automatic_gate::validate_update(&store,session,generation,held,automatic)?;
            }
            client.set_bound_gates(held, automatic, &revision).map(|_| super::tool_gate::Push::Set)
        };
        if signal.is_some() {
            // The worker owns a short-lived RPC-only connection. It must
            // never queue behind the scheduler's per-session client lock.
            let path = cutex::session::store::cutex_sessions_path()?;
            return set(&ExternalInputClient::connect_rpc_only(&path, session, generation)?);
        }
        self.with_client_policy(session, generation, set, |result| {
            // The read-only inspect succeeded. A local admission conflict
            // neither sent a set nor invalidated this generation's connection.
            result.as_ref().is_err_and(|e| !cutex::asks::pause_admission::is_deferred(e))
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

#[test]
fn exclusive_lane_refuses_before_submit_and_preserves_nested_settlement() {
    use cutex::management::v2::session_coordination::OperationLane;
    let lane = OperationLane::new();
    let other = OperationLane::new();
    let owner = lane.lock().unwrap();
    let (sent, received) = std::sync::mpsc::channel();
    let completed = std::thread::scope(|scope| {
        scope.spawn(|| {
            let refusal = exclusive_lane(&lane).err();
            let next = exclusive_lane(&other).is_ok();
            sent.send((refusal, next)).unwrap();
        });
        let result = received.recv_timeout(Duration::from_secs(3));
        drop(owner);
        result
    });
    assert_eq!(completed.unwrap(), (Some(SubmitOutcome::Busy { reason: "session_lane_busy".into() }), true));
    let _retry = lane.try_lock().expect("timed-out waiter left no ticket");
    let _nested = exclusive_lane(&lane).expect("same-thread result admission");
}

// A durable submitting attempt already exists here. Only contention *before*
// native I/O is a definite refusal. The scheduler can then release its lease
// and move to the next target. Keep FIFO order and same-thread reentrancy.
fn exclusive_lane(
    lane: &cutex::management::v2::session_coordination::OperationLane,
) -> Result<cutex::management::v2::session_coordination::OperationReservation<'_>, SubmitOutcome> {
    use cutex::management::v2::session_coordination::ReservationError;
    // Match the owner lane budget so a brief concurrent pause can settle
    // and be reported by the in-lane pause check.
    lane.lock_with_timeout(Duration::from_millis(150)).map_err(|error| match error {
        ReservationError::WouldBlock => SubmitOutcome::Busy { reason: "session_lane_busy".into() },
        _ => SubmitOutcome::Unsupported(error.to_string()),
    })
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

fn submit_native_after_preparation<T, R>(
    session: &str,
    prepare: impl FnOnce() -> anyhow::Result<T>,
    send: impl FnOnce(T) -> anyhow::Result<R>,
) -> anyhow::Result<Result<R, SubmitOutcome>> {
    let prepared = prepare()?;
    if let Some(outcome) = pause_admission_outcome_in_lane(session) {
        return Ok(Err(outcome));
    }
    send(prepared).map(Ok)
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
    fn native_turn_active(&self, session: &str, generation: u64, turn: &str) -> bool {
        app_server_runtime::runtime_manager().status(session).ok().flatten().is_some_and(|status| {
            status.connected && status.runtime_generation == generation
                && status.active_turn_id.as_deref() == Some(turn)
        })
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
        let _account_admission = match cutex::profiles::cleanup_admission::admit_session(session) {
            Ok(admission) => admission,
            Err(error) if error.is::<cutex::profiles::cleanup_admission::Busy>() => {
                return SubmitOutcome::Busy { reason: "profile_cleanup_in_progress".into() };
            }
            Err(error) => return SubmitOutcome::Unsupported(error.to_string()),
        };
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
        let _guard = match exclusive_lane(&lock) {
            Ok(guard) => guard,
            Err(outcome) => return outcome,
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
                // Native submission ids name attempts or coalesced events.
                // Keep note diagnostics on their sources, as for Claude and DSH.
                super::turn_notes::synchronize_in_lane(session, thread, Some(generation));
            }
        }
        #[cfg(debug_assertions)]
        if let Some(outcome) = cutex::asks::test_fake_ingress::submit_exclusive(session, generation, submission) {
            return outcome;
        }
        let mut size = (None, None);
        let mut pause = None;
        let result = self.with_client_policy(session, generation, |client| {
            if !client.supports_exclusive_turn() {
                return Ok(None);
            }
            match submit_native_after_preparation(session, || {
                cutex::management::v2::input_disposal::check_submission(session,submission)?;
                let envelope = envelope(client, submission)?;
                size = (Some(model_item_bytes(&envelope)), canonical_limit(client));
                let store = AskStore::open_default()?;
                let scoped = store.inspect(|state| cutex::asks::returns::stop_answer_submission(state,session,generation,submission))??;
                Ok((envelope, scoped))
            }, |(envelope, scoped)| {
                let outcome = if scoped { client.submit_stop_answer(&envelope)? } else { client.submit_exclusive(&envelope)? };
                if envelope.version == 3 {
                    if let ExclusiveSubmit::Started { status, .. } | ExclusiveSubmit::Replayed(status) = &outcome {
                        cutex::management::v2::owner_images::observe_image_status(status)?;
                    }
                }
                Ok(outcome)
            })? {
                Ok(outcome) => Ok(Some(outcome)),
                Err(outcome) => {
                    pause = Some(outcome);
                    Ok(None)
                }
            }
        }, discard_submit_result);
        if let Some(outcome) = pause {
            return outcome;
        }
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
        // Both runtimes use the submitting thread's authenticated Job MCP.
        // Older Claude adapters do not implement this method. Never fall
        // back to a human credential or allow submissions over this channel.
        if record.claude_session.is_some() {
            anyhow::ensure!(server == cutex::asks::awaits::JOB_SERVER && matches!(tool, "query" | "cancel"),
                "unsupported Claude delegation job operation");
        }
        if record.dsh_session.is_some() {
            anyhow::bail!("the handler's DSH runtime has no {server} MCP server");
        }
        let thread_id = record
            .app_server_thread_id()
            .ok_or_else(|| anyhow::anyhow!("the handler has no native thread"))?
            .to_string();
        let manager = app_server_user_input::session_manager(session);
        let commands = if record.claude_session.is_some() {
            let handle = manager.handle_for_generation(session, record.runtime_generation)
                .map_err(|error| anyhow::anyhow!("{error:?}"))?;
            cutex::app_server::commands::AppServerCommands::new(handle)
        } else {
            manager.commands(session)?
        };
        commands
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
        self.schedule_reconnect(session, None)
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
    let Some(settings) = rolling_archive_settings(|name| cutex::config::env::var(name).ok())? else {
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

/// An empty host or busy database may stay unready indefinitely. A persistent
/// installation error gets a bounded budget, even with intervening contention.
fn run_project_history_backfill(
    mut prepare: impl FnMut() -> anyhow::Result<bool>,
    mut wait: impl FnMut(Duration),
) -> anyhow::Result<()> {
    const MAX_FAILURES: u32 = 5;
    let mut failures = 0;
    loop {
        let seconds = match prepare() {
            Ok(true) => return Ok(()),
            Ok(false) => 30,
            Err(error) if cutex::store::sqlite_contention::describe(&error).is_some() => 30,
            Err(error) => {
                failures += 1;
                if failures == MAX_FAILURES {
                    return Err(error.context(format!("project history backfill stopped after {failures} failures")));
                }
                30 << (failures - 1)
            }
        };
        wait(Duration::from_secs(seconds));
    }
}

/// Readers continue using source rows until the corresponding summary is complete.
fn spawn_project_history_backfill() -> anyhow::Result<()> {
    std::thread::Builder::new().name("delegation-project-index".into()).spawn(|| {
        if let Err(error) = run_project_history_backfill(
            || AskStore::open_default()?.prepare_project_history_indexes(),
            |delay| checked_operation!(RetrySleep, std::thread::sleep(delay)),
        ) {
            cutex::management::v2::health::report_delegation_backfill_stopped(&error);
            eprintln!("delegation: ERROR: {error:#}. Incomplete summaries will be bypassed. Restart the daemon after correcting the storage error to retry.");
        }
    })?;
    Ok(())
}

/// The driver: scheduler ticks, Management v2 notices, owner-queue flushes
/// the scheduler unblocked, and periodic pruning.
pub(crate) fn spawn_scheduler() -> anyhow::Result<()> {
    super::tool_gate::start_resume_workers();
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
        super::quota_guard::spawn_worker,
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
        let requested = cutex::config::env::var("CUTEX_ASKS_ARCHIVE_BEFORE").ok()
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
    /// Last published (admission revision, idle delivery stall stamp).
    published: std::collections::HashMap<String, (u64, u64)>,
    ridealongs: std::collections::BTreeSet<String>,
    deadlines: std::collections::HashMap<String, chrono::DateTime<Utc>>,
    pending: Vec<String>,
    busy_wait: Option<Duration>,
}

impl AdmissionWork {
    fn collect_ready(
        &mut self,
        read_wait: impl FnOnce() -> Option<Duration>,
        mut changed: impl FnMut(&str),
        take_changes: impl FnOnce() -> Vec<String>,
    ) {
        // A setting change affects only sessions with next-step deliveries.
        // Read before taking changes so existing sessions wake in this pass.
        let configured = std::cell::LazyCell::new(read_wait);
        if !self.ridealongs.is_empty() && *configured != self.busy_wait {
            for session in &self.ridealongs { changed(session); }
            self.busy_wait = *configured;
        }
        let now = Utc::now();
        for (session, _) in self.deadlines.iter().filter(|(_, at)| **at <= now) {
            changed(session);
        }
        self.deadlines.retain(|_, at| *at > now);
        if self.pending.is_empty() {
            self.pending.extend(take_changes().into_iter().rev());
        }
        // The first projection after idle may introduce a next-step delivery.
        // Sample before that projection so a concurrent change is not lost.
        if self.ridealongs.is_empty() && !self.pending.is_empty() {
            self.busy_wait = *configured;
        }
    }
}

#[test]
fn idle_admission_defers_settings_until_work_and_rechecks_active_ridealongs() {
    let mut work = AdmissionWork::default();
    let unexpected = |_: &str| panic!("unexpected admission wake");
    work.collect_ready(|| panic!("idle settings read"), unexpected, Vec::new);
    let wait = Some(Duration::from_secs(30));
    work.collect_ready(|| wait, unexpected, || vec!["a".into(), "b".into()]);
    assert_eq!(work.busy_wait, wait);
    assert_eq!(work.pending.pop().as_deref(), Some("a"));
    work.ridealongs.insert("a".into());
    work.collect_ready(|| wait, unexpected, || panic!("pending work must stay first"));
    assert_eq!(work.pending.pop().as_deref(), Some("b"));
    let changed = std::cell::RefCell::new(Vec::new());
    work.collect_ready(|| None, |id| changed.borrow_mut().push(id.to_owned()), || changed.take());
    assert_eq!(work.pending.pop().as_deref(), Some("a"));
    assert_eq!(work.busy_wait, None);
    work.ridealongs.clear();
    work.deadlines.insert("due".into(), Utc::now());
    work.collect_ready(|| wait, |id| changed.borrow_mut().push(id.to_owned()), || changed.take());
    assert_eq!(work.pending.pop().as_deref(), Some("due"));
    assert!(work.deadlines.is_empty());
    assert_eq!(work.busy_wait, wait);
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
        work.collect_ready(
            cutex::agent_bus::delivery::wake_busy_wait,
            cutex::management::v2::admission::changed,
            cutex::management::v2::admission::take_changes,
        );
        let AdmissionWork { published, ridealongs, deadlines, pending, .. } = work;
        // A session panic requeues just that session and leaves the batch running.
        while let Some(session) = pending.last().cloned() {
            ADMISSION.run_admission_session(&session, || {
                let result = (|| -> anyhow::Result<bool> {
                    let queue = cutex::management::v2::user_input::user_input_repository()?;
                    // Capture the deadline before projecting held/waiting. If
                    // it expires during the projection this pass still keeps
                    // the wake that publishes the new admission revision.
                    let queue_deadline = queue.next_queue_retry(&session)?;
                    let (_, queued, _, admission) = queue.list_admission(&session)?;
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
                    // A stall view change (`delivery_stall::stamp`) does not move the revision,
                    // so queueReordered may repeat a revision: only nextStep[].deliveryStall changed.
                    let published_key = (admission.revision, cutex::management::v2::delivery_stall::stamp(&session));
                    if published.get(&session) != Some(&published_key) {
                        cutex::management::v2::repository::management_v2_repository()?.append(cutex::management::v2::model::PendingEvent {
                            cutex_session_id: session.clone(), host_id: cutex::platform::host::current_host_name(),
                            source: cutex::management::v2::model::EventSource::Cutex, schema: None,
                            correlation: Default::default(), native: None,
                            cutex: Some(cutex::management::v2::model::CutexMessage {
                                method: "cutex/userInput/queueReordered".into(),
                                params: serde_json::json!({ "admission": { "revision": admission.revision } }),
                            }),
                        })?;
                        published.insert(session.clone(), published_key);
                    }
                    if queued.is_empty() { return Ok(false); }
                    app_server_user_input::automatic_flush::defer_admission(&session)
                })();
                match result {
                    Ok(true) => {} // The coalesced worker owns completion and retries.
                    Ok(false) => cutex::management::v2::admission::admission_settled(&session),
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
    let mut idle_watch = idle_watch::Watch::default();
    let mut wake_retry = cutex::asks::scheduler::WakeRetry::default();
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
        // Keep at most two idle readers until this pass finishes. Each read
        // uses a new WAL view. No authority or transaction spans a dispatch.
        let readers = cutex::store::observer::begin();
        let mut opened = None;
        let mut store_for_pass = || -> anyhow::Result<AskStore> {
            if opened.is_none() {
                opened = Some(AskStore::open_default()?);
            }
            Ok(opened.as_ref().unwrap().clone())
        };
        let tick = store_for_pass().and_then(|store|
            drive_once(store, &runtime, &mut maintenance_cursor, &mut idle_watch, &mut wake_retry));
        if tick.is_err() {
            idle_watch.clear();
            wake_retry = cutex::asks::scheduler::WakeRetry::default();
        }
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
        let retry_presence = presence_refresh::retry_due();
        if ticks % 5 == 0 || retry_presence {
            let refresh = store_for_pass().and_then(|store| refresh_presence(&store));
            match refresh {
                Ok(true) => SCHEDULER.presence_finished(true),
                Ok(false) => SCHEDULER.presence_deferred(),
                Err(error) => {
                    SCHEDULER.presence_finished(false);
                    eprintln!("delegation: presence warning: {error:#}");
                }
            }
            if ticks % 5 == 0 { reconnect_for_owner_queue(&runtime); }
        }
        // r276: tell live runtimes about agent pauses (tool gate).
        use super::tool_gate::{self, Pass};
        let deferred = store_for_pass().and_then(|store| tool_gate::reconcile(&store, &runtime, Pass::Regular))
            .unwrap_or_else(|error| {
                eprintln!("agent pause: tool gate warning: {error:#}");
                None
            });
        drop(readers);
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
        tool_gate::finish_tick(TICK, deferred, |store| {
            if let Err(error) = tool_gate::reconcile(store, &runtime, Pass::Recovery) {
                eprintln!("agent pause: tool gate recovery warning: {error:#}");
            }
        });
    }
}

#[path = "claude_idle_watch.rs"]
mod idle_watch;

fn drive_once(
    store: AskStore,
    runtime: &ManagementAskRuntime,
    maintenance_cursor: &mut i64,
    idle_watch: &mut idle_watch::Watch,
    wake_retry: &mut cutex::asks::scheduler::WakeRetry,
) -> anyhow::Result<()> {
    let world = cutex::asks::scheduler::HostWorld::load();
    let Some(_dispatch) = cutex::maintenance::reserve_background_dispatch()? else {
        idle_watch.clear();
        *wake_retry = cutex::asks::scheduler::WakeRetry::default();
        return cutex::asks::maintenance::tick(&world, runtime, &store, Utc::now(), maintenance_cursor);
    };
    let started = std::time::Instant::now();
    let report = cutex::store::sqlite_contention::runtime_phase(
        cutex::asks::scheduler::tick_with_wake_retry(&world, runtime, &store, wake_retry, Utc::now()), "scheduler_tick", started,
    )?;
    idle_watch.after_tick(&store, &report);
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
            delivery_backoff: if online && record.claude_session.is_some() {
                cutex::management::v2::claude_observer::with_state(|s|
                    s.delivery_backoff(session, record.runtime_generation))
            } else { None },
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
            maintenance_pause: None,
            maintenance_evidence: None,
            review_pause_id: None,
            automatic_gate: None,
            disconnected_gate_generation: None,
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
    entry.maintenance_evidence = previous.and_then(|p| p.maintenance_evidence.clone());
    entry.maintenance_pause = previous.and_then(|p| p.maintenance_pause.clone());
    entry.review_pause_id = previous.and_then(|p| p.review_pause_id.clone());
    entry.automatic_gate = previous.and_then(|p| p.automatic_gate.clone())
        .filter(|receipt| receipt.intent.generation == observed.runtime_generation);
    if previous.is_some_and(|p| p.runtime_generation != entry.runtime_generation) {
        if let Some(pause)=entry.agent_pause.as_mut() {
            pause.held.clear();
            pause.at=None;
            pause.tool_gate=None;
        }
    }
    entry.last_owner_activity_at = previous.and_then(|previous| previous.last_owner_activity_at);
    let proven = proven_generation
        .filter(|generation| *generation == observed.runtime_generation)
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
    entry.disconnected_gate_generation=(!entry.online && observed.binding_live).then_some(observed.runtime_generation);
    cutex::asks::automatic_gate::refresh(&mut entry);
    entry
}

mod presence_refresh;
use presence_refresh::refresh_presence;
pub(crate) use presence_refresh::refresh_session_presence;
#[cfg(test)]
use presence_refresh::{refresh_observed_presence, refresh_observed_session_presence};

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
        if crate::cli_app::test_home::runs_in_private_process(
            "cli_app::asks_runtime::presence_tests::asks_internal_interrupt_revokes_only_the_bound_receivers_owner_stop_proof",
        ) {
            return;
        }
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
        if crate::cli_app::test_home::runs_in_private_process(
            "cli_app::asks_runtime::presence_tests::exact_interrupt_reenters_existing_session_lane_before_binding_check",
        ) {
            return;
        }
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
        assert_eq!(merge_presence(observed(false, 3, true), Some(&kept), Some(2), false)
            .lifecycle_generation, Some(3));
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
        if crate::cli_app::test_home::runs_in_private_process("cli_app::asks_runtime::presence_tests::unchanged_presence_refresh_leaves_revision_and_pause_commands_unchanged") { return; }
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
    fn gate_disconnect_is_not_a_confirmed_pause_or_a_dead_runtime() {
        let mut state=cutex::asks::store::AskState::default();
        state.presence.insert("cutex.x".into(),merge_presence(observed(true,7,true),None,None,false));
        cutex::asks::agent_pause::pause(&mut state,"cutex.x","owner",None,Utc::now());
        let disconnected=merge_presence(observed(false,7,true),state.presence.get("cutex.x"),None,true);
        assert!(!disconnected.online);
        assert_eq!(disconnected.agent_pause.as_ref().unwrap().automatic_turn_gate,
            Some(cutex::asks::automatic_gate::Status::Pending));
        let offline=merge_presence(observed(false,7,false),Some(&disconnected),None,true);
        assert_eq!(offline.agent_pause.as_ref().unwrap().automatic_turn_gate,None);
        let restarted=merge_presence(observed(true,8,true),Some(&offline),None,true);
        assert_eq!(restarted.agent_pause.as_ref().unwrap().phase,cutex::asks::store::AgentPausePhase::Pausing);
    }

    #[test]
    fn layered_maintenance_identity_survives_disconnect_and_replacement() {
        let mut state = cutex::asks::store::AskState::default();
        let id = "cutex.layered";
        state.presence.insert(id.into(), merge_presence(observed(true,7,true),None,None,false));
        cutex::asks::agent_pause::pause(&mut state,id,"owner",None,Utc::now());
        let mut current = state.presence.remove(id).unwrap();
        current.maintenance_pause = Some(serde_json::from_value(serde_json::json!({
            "pause_id":"maintenance:existing","requested_at":"2026-12-27T00:00:00.000Z"
        })).unwrap());
        current.maintenance_evidence = Some(serde_json::from_value(serde_json::json!({
            "pause_id":"maintenance:existing", "requested_at":"2026-12-27T00:00:00.000Z", "status":"Closed"
        })).unwrap());
        current.review_pause_id = Some("review-id".into());
        let offline = merge_presence(observed(false,7,false),Some(&current),None,true);
        let restarted = merge_presence(observed(true,8,true),Some(&offline),None,true);
        assert_eq!(restarted.maintenance_pause,current.maintenance_pause);
        assert_eq!(restarted.maintenance_evidence,current.maintenance_evidence);
        assert_eq!(restarted.review_pause_id,current.review_pause_id);
        assert_eq!(restarted.agent_pause.unwrap().phase,cutex::asks::store::AgentPausePhase::Pausing);
    }

    #[test]
    fn unchanged_observation_still_settles_an_idle_individual_pause() {
        if crate::cli_app::test_home::runs_in_private_process("cli_app::asks_runtime::presence_tests::unchanged_observation_still_settles_an_idle_individual_pause") { return; }
        let root=std::env::temp_dir().join(format!("cutex-presence-settle-{}",uuid::Uuid::new_v4()));
        let store=AskStore::at(&root);
        let observations=vec![("cutex.noop".into(),observed(true,3,true))];
        refresh_observed_presence(&store,&observations).unwrap();
        let roster=cutex::agent_management::AgentManagementStore::open_default().unwrap().directory_snapshot_shared().unwrap();
        store.with_state(|s| {
            s.presence.get_mut("cutex.noop").unwrap().busy=true;
            cutex::asks::agent_pause::pause(s,"cutex.noop","owner",None,Utc::now());
            let intent=cutex::asks::automatic_gate::pending(s,"cutex.noop",&roster).unwrap();
            cutex::asks::automatic_gate::acknowledge(s,"cutex.noop",&intent,cutex::asks::automatic_gate::Status::Confirmed);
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
    fn summary_backfill_stops_after_bounded_errors_and_preserves_busy_retries() {
        let mut calls = 0;
        let mut sleeps = Vec::new();
        let error = run_project_history_backfill(
            || {
                calls += 1;
                assert!(calls <= 7, "unbounded retry");
                if calls == 2 || calls == 6 { Ok(false) }
                else { anyhow::bail!("permanent fixture error") }
            },
            |d| sleeps.push(d.as_secs()),
        ).unwrap_err();
        assert_eq!(calls, 7);
        assert_eq!(sleeps, [30, 30, 60, 120, 240, 30]);
        assert!(format!("{error:#}").contains("stopped after 5 failures: permanent fixture error"));
        let mut busy = 0;
        run_project_history_backfill(
            || { busy += 1; Ok(busy > 8) },
            |d| assert_eq!(d, Duration::from_secs(30)),
        ).unwrap();
        assert_eq!(busy, 9);
    }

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
        let mut record = CutexSessionRecord::from_codex_session_id("queue-thread").unwrap();
        record.runtime_generation = 7;
        let attempt = OwnerQueueAttempt {
            record: std::sync::Arc::new(record), client_id: "owner".into(), queue_id: "item".into(),
        };
        let mut replaced = attempt.clone();
        std::sync::Arc::make_mut(&mut replaced.record).runtime_generation += 1;
        let mut changed = attempt.clone();
        changed.client_id.push('x');
        for candidate in [None, Some(replaced), Some(changed)] {
            assert_eq!(reconnect_queued(&attempt, |_| Ok(candidate), |_| panic!("unexpected reconnect"),
                |_| panic!("unexpected verification")).unwrap(), None);
        }
        assert!(reconnect_queued(&attempt, |_| anyhow::bail!("observer unavailable"),
            |_| panic!("unexpected reconnect"), |_| panic!("unexpected verification")).is_err());
        let selected = |_: &str| Ok(Some(attempt.clone()));
        assert!(reconnect_queued(&attempt, selected, |_| anyhow::bail!("reconnect failed"),
            |_| panic!("unexpected verification")).is_err());
        assert!(reconnect_queued(&attempt, selected, |_| Ok(()), |_| Ok(false)).is_err());
        assert!(reconnect_queued(&attempt, selected, |_| Ok(()), |_| anyhow::bail!("read failed")).is_err());
        let calls = std::cell::Cell::new(0);
        let ok = reconnect_queued(&attempt, selected, |r| {
            assert_eq!(r.runtime_generation, 7);
            calls.set(calls.get() + 1);
            Ok(())
        }, |_| Ok(true)).unwrap();
        assert_eq!(ok, Some(7));
        assert_eq!(calls.get(), 1);
    }

    #[test]
    fn owner_queue_reconnect_does_not_replay_unknown_sending_or_accepted() {
        let record = CutexSessionRecord::from_codex_session_id("queue-thread").unwrap();
        let thread = record.app_server_thread_id().unwrap();
        assert!(owner_queue_sendable(&record, thread, None));
        assert!(!owner_queue_sendable(&record, "stale", None));
        for delivery in [
            InputDelivery::Unknown {thread_id: thread.into(), since: "now".into()},
            InputDelivery::Sending {thread_id: thread.into(), since: "now".into()},
            InputDelivery::Accepted {thread_id: thread.into(), turn_id: None, accepted_at: "now".into()},
        ] {
            assert!(!owner_queue_sendable(&record, thread, Some(delivery)));
        }
    }
}

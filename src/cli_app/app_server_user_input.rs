use cutex::management::v2::control_timing::http::input::Step as InputStep;
use cutex::platform::lock_accounting::checked_operation;
#[cfg(test)]
use std::sync::Mutex;
use std::time::Duration;
use std::time::Instant;

use anyhow::Context;
use chrono::Utc;
use serde_json::json;
use serde_json::Value;
use uuid::Uuid;

use cutex::app_server::client::AppServerEvent;
use cutex::app_server::commands::ThreadReadParams;
use cutex::app_server::commands::TurnInterruptParams;
use cutex::management::v2::model::CutexMessage;
use cutex::management::v2::model::EventCorrelation;
use cutex::management::v2::model::EventSource;
use cutex::management::v2::model::PendingEvent;
use cutex::management::v2::repository::management_v2_repository;
use cutex::management::v2::control_timing::{admission::IngressDecision, http::ingress_decision};
use cutex::management::v2::control_timing::{Path as TimingPath, Stage as TimingStage, Trace as ControlTrace};
use cutex::management::v2::user_input::user_input_repository;
use cutex::management::v2::user_input::image_steering::{self, ImageInputSettings, ImageBusyBehavior};
use cutex::management::v2::user_input::ledger;
use cutex::management::v2::user_input::ClientIdentityDecision;
use cutex::management::v2::user_input::InputDelivery;
use cutex::management::v2::user_input::QueueEnqueueDecision;
use cutex::management::v2::user_input::UserInputDisposition;
use cutex::management::v2::user_input::UserInputExecutionError;
use cutex::management::v2::user_input::UserInputStrategy;
use cutex::management::v2::user_input::UserInputSubmitCommand;
use cutex::management::v2::user_input::UserInputSubmitExecution;
use cutex::platform::host::current_host_name;

use super::app_server_runtime;

#[path = "app_server_interrupt_send.rs"]
mod interrupt_send;
pub(crate) use interrupt_send::interrupt_send_v2;
pub(crate) use interrupt_send::interrupt_send_many_v2;

const INTERRUPT_WAIT_TIMEOUT: Duration = Duration::from_secs(10);
const INTERRUPT_POLL_INTERVAL: Duration = Duration::from_millis(50);
const OWNER_LANE_WAIT: Duration = Duration::from_millis(150);
/// How long a `sending` / `unknown` delivery holds back a resend while the
/// native thread is idle and does not show the input (C-010): a native
/// request that timed out may still be processed shortly after. Past this,
/// an idle thread without the input proves it never landed.
const UNRESOLVED_DELIVERY_GRACE: Duration = Duration::from_secs(30);
/// `retryAfterMs` of `user_input_in_progress`.
const DELIVERY_RETRY_AFTER_MS: u64 = 2_000;

// Fixed operation labels only: never attach an input, identity, native response or error.
fn timed_input<T, E>(path: TimingPath, stage: TimingStage, operation: impl FnOnce() -> Result<T, E>) -> Result<T, E> {
    let _detail = match (path, stage) {
        (TimingPath::InputNative, _) => InputStep::NativeRpc,
        (TimingPath::InputHistory, _) => InputStep::History,
        (TimingPath::InputQueue, TimingStage::StoreWrite) => InputStep::QueueWrite,
        _ => InputStep::QueueRead,
    }.enter();
    let mut trace = ControlTrace::new(path);
    trace.stage(stage);
    let result = operation();
    trace.status(if result.is_ok() { 200 } else { 500 });
    result
}

pub(crate) fn submit_v2(
    command: UserInputSubmitCommand,
) -> Result<UserInputSubmitExecution, UserInputExecutionError> {
    let settings = cutex::config::store::load_codez_config().image_input;
    submit_v2_with_image_settings(command, settings)
}

/// The public submit entry passes the persisted host policy here. Explicit queue
/// insert / owner join remain explicit steering intents independent of this default.
pub(crate) fn submit_v2_with_image_settings(
    command: UserInputSubmitCommand,
    image_settings: ImageInputSettings,
) -> Result<UserInputSubmitExecution, UserInputExecutionError> {
    use cutex::management::v2::session_coordination::ReservationError;
    cutex::management::v2::input_disposal::check(&command.cutex_session_id,[command.params.client_user_message_id.as_str()])
        .map_err(|error|execution_error("route","input_disposed",error,false,false))?;
    let mut detail = InputStep::SessionLane.enter();
    let mut trace = ControlTrace::new(TimingPath::InputSubmit);
    trace.stage(TimingStage::LockWait);
    let session_lock = session_input_lock(&command.cutex_session_id)
        .map_err(|error| execution_error("route", "internal_error", error, true, false))?;
    // The held worker owns the exact lane across this call and catches a
    // panic before releasing it. A nested guard would poison the same lane
    // while unwinding back to the worker's recovery boundary.
    let _session_guard = if super::owner_admission::on_worker_thread() && session_lock.held_by_current_thread() {
        None
    } else {
        let _pending = cutex::management::v2::owner_held::pending_admission(&command.cutex_session_id);
        match session_lock.lock_with_timeout(OWNER_LANE_WAIT) {
            Ok(guard) => Some(guard),
            Err(ReservationError::WouldBlock) => {
                super::management_archive::api::ensure_input_allowed(&command.cutex_session_id)
                    .map_err(|error| execution_error("route", "archive_blocks_input", error, false, false))?;
                ingress_decision(IngressDecision::SessionLane);
                trace.stage(TimingStage::StoreWrite);
                let result = if cutex::management::v2::owner_held::allow_held() || command.params.interrupt_send.is_some() {
                    super::owner_admission::hold(&command)
                } else {
                    user_input_repository()
                        .map_err(queue_persistence_error)
                        .and_then(|repository| host_busy(repository, &command, None, false))
                };
                trace.status(if result.is_ok() { 200 } else { 500 });
                return result;
            }
            Err(error) => return Err(execution_error("route", "internal_error", error, true, false)),
        }
    };
    detail.next(InputStep::SessionGate);
    if let Some(refusal) = super::management_context::same_service_gate(&command.cutex_session_id)
        .map_err(queue_persistence_error)?
    {
        return Err(execution_error("route", refusal.code, anyhow::anyhow!(refusal.message), true, false));
    }
    super::management_archive::api::ensure_input_allowed(&command.cutex_session_id)
        .map_err(|error| execution_error("route", "archive_blocks_input", error, false, false))?;
    detail.next(InputStep::RepositoryOpen);
    trace.stage(TimingStage::StoreRead);
    let repository = user_input_repository().map_err(|error| {
        execution_error("route", "event_persistence_unavailable", error, true, false)
    })?;
    if cutex::asks::pause_admission::owner_migration_blocked(&command.cutex_session_id)
        .map_err(queue_persistence_error)?
    {
        ingress_decision(IngressDecision::MigrationCheck);
        if cutex::management::v2::owner_held::allow_held() || command.params.interrupt_send.is_some() {
            return super::owner_admission::hold(&command);
        }
        return host_busy(repository, &command, None, false);
    }
    detail.next(InputStep::HeldCheck);
    trace.stage(TimingStage::Dispatch);
    if command.params.interrupt_send.is_some() {
        return interrupt_send::submit_many_v2(&command, repository);
    }
    if let Some(resumed)=interrupt_send::resume_held_v2(&command,repository) {
        return resumed;
    }
    if let Some(held) = held_entry(&command) {
        return held;
    }
    let held_command = command.clone();
    let retry_message = command.params.client_user_message_id.clone();
    detail.next(InputStep::SubmitHandler);
    let result = submit_v2_with_repository_and_image_settings(
        command,
        repository,
        image_settings,
        runtime_active_turn,
        |session, thread| timed_input(TimingPath::InputHistory, TimingStage::ContextRead,
            || super::active_turn::active_turn_id(session, thread)),
        |session, thread| read_retry_thread(repository, session, thread, &retry_message),
        send_user_input_native_request,
        |cutex_session_id: &str, stop_before: Option<&str>| {
            // The session input lock is already held (see above).
            let _detail = InputStep::QueueFlush.enter();
            flush_queued_locked_with(
                cutex_session_id,
                false,
                repository,
                stop_before,
                |session, thread, message| read_retry_thread(repository, session, thread, message),
                read_active_turn_bounded,
                send_user_input_native_request,
                append_input_event,
            )
        },
    );
    let result = match result {
        Err(error) if error.code == HELD_SIGNAL => super::owner_admission::hold(&held_command),
        result => result,
    };
    trace.status(if result.is_ok() { 200 } else { 500 });
    result
}

/// The bound thread's active turn as tracked by the connected runtime
/// (`turn/started` / `turn/completed` / status events): `None` when the runtime
/// is not connected to this thread, `Some(None)` when it is idle.
fn runtime_active_turn(cutex_session_id: &str, thread_id: &str) -> Option<Option<String>> {
    let status = session_manager(cutex_session_id)
        .status(cutex_session_id)
        .ok()
        .flatten()?;
    (status.connected && status.thread_id == thread_id).then_some(status.active_turn_id)
}

/// queue_order holds the shared input lock throughout this call and the
/// subsequent queue removal/events. This path deliberately has no enqueue fallback.
pub(crate) fn steer_queued_v2(
    command: &UserInputSubmitCommand,
    start_if_idle: bool,
    _session: &Value,
) -> Result<UserInputSubmitExecution, UserInputExecutionError> {
    let mut detail = InputStep::SessionGate.enter();
    super::management_archive::api::ensure_input_allowed(&command.cutex_session_id)
        .map_err(|error| execution_error("route", "archive_blocks_input", error, false, false))?;
    let repository = user_input_repository().map_err(queue_persistence_error)?;
    detail.next(InputStep::RuntimeStatus);
    let observed = session_manager(&command.cutex_session_id)
        .status(&command.cutex_session_id)
        .map_err(|error| execution_error("queue", "internal_error", error, true, false))?;
    let status = match observed {
        Some(status) => status,
        None => {
            let claimed = cutex::session::store::with_cutex_session_store(|store| {
                store.sessions.get(&command.cutex_session_id).is_some_and(|r| r.runtime_pid.is_some())
            }).map_err(|error| execution_error("queue", "internal_error", error, true, false))?;
            return Err(if claimed {
                execution_error_message("queue", "app_server_unavailable",
                    "runtime control connection has not been established; the queued input was kept", true, false)
            } else {
                cutex::management::v2::queue_order::session_offline()
            });
        }
    };
    if !status.connected {
        return Err(execution_error_message(
            "queue", "app_server_unavailable",
            status.last_error.as_deref().unwrap_or("runtime control connection is unavailable"),
            true, false,
        ));
    }
    if status.thread_id != command.thread_id {
        return Err(execution_error_message(
            "queue", "turn_conflict", "the bound thread changed; the queued input was kept",
            true, false,
        ));
    }
    detail.next(InputStep::OwnerGateContext);
    let lease_blocks_input = admission_lease_blocks_owner_input(
        &command.cutex_session_id,
        status.active_turn_id.as_deref(),
    );
    let execution = steer_queued_at_generation(
        status.runtime_generation,
        command,
        start_if_idle,
        repository,
        status.active_turn_id,
        lease_blocks_input,
        || supports_owner_steer_for_input(&command.cutex_session_id, status.runtime_generation, &command.params.input),
        send_user_input_native_request,
    )?;
    // Owner input ends the agent's `agent_wait` at once (asks §5.8), as for
    // a submit: a steered input is read by the running turn, which may be
    // waiting.
    cutex::asks::waits::cancel_waits_default(&command.cutex_session_id);
    Ok(execution)
}

#[cfg(test)]
fn steer_queued_with_repository(
    command: &UserInputSubmitCommand,
    start_if_idle: bool,
    repository: &cutex::management::v2::user_input::UserInputRepository,
    active_turn_id: Option<String>,
    lease_blocks_input: bool,
    supports_steer: impl FnOnce() -> bool,
    send_native: impl Fn(&UserInputSubmitCommand, &str, Value, UserInputDisposition)
        -> Result<UserInputSubmitExecution, UserInputExecutionError>,
) -> Result<UserInputSubmitExecution, UserInputExecutionError> {
    steer_queued_at_generation(1, command, start_if_idle, repository, active_turn_id,
        lease_blocks_input, supports_steer, send_native)
}

fn steer_queued_at_generation(
    runtime_generation: u64,
    command: &UserInputSubmitCommand,
    start_if_idle: bool,
    repository: &cutex::management::v2::user_input::UserInputRepository,
    active_turn_id: Option<String>,
    lease_blocks_input: bool,
    supports_steer: impl FnOnce() -> bool,
    send_native: impl Fn(
        &UserInputSubmitCommand,
        &str,
        Value,
        UserInputDisposition,
    ) -> Result<UserInputSubmitExecution, UserInputExecutionError>,
) -> Result<UserInputSubmitExecution, UserInputExecutionError> {
    steer_owner_input(runtime_generation, command, start_if_idle, repository, active_turn_id,
        lease_blocks_input, supports_steer, |cmd, method, params, disposition|
            send_recorded(repository, &send_native, cmd, method, params, disposition))
}

fn steer_owner_input(
    runtime_generation: u64,
    command: &UserInputSubmitCommand,
    start_if_idle: bool,
    repository: &cutex::management::v2::user_input::UserInputRepository,
    active_turn_id: Option<String>,
    lease_blocks_input: bool,
    supports_steer: impl FnOnce() -> bool,
    send_native: impl Fn(
        &UserInputSubmitCommand,
        &str,
        Value,
        UserInputDisposition,
    ) -> Result<UserInputSubmitExecution, UserInputExecutionError>,
) -> Result<UserInputSubmitExecution, UserInputExecutionError> {
    let mut detail = InputStep::OwnerGateContext.enter();
    let gate = cutex::asks::pause_admission::owner_gate(&repository.ask_store(), &command.cutex_session_id)
        .map_err(queue_persistence_error)?;
    if gate != cutex::asks::pause_admission::Gate::Open {
        return Err(cutex::management::v2::queue_order::steer_unavailable(
            if gate==cutex::asks::pause_admission::Gate::Paused {"agentPaused"}else{"admissionBusy"},
        ));
    }
    detail.next(InputStep::Route);
    if let Some(expected) = &command.params.expected_turn_id {
        if active_turn_id.as_ref() != Some(expected) {
            return Err(UserInputExecutionError {
                stage: "queue".into(),
                code: "turn_conflict".into(),
                message: "the active turn changed; the queued input was kept".into(),
                retryable: true,
                outcome_unknown: false,
                details: json!({"expectedTurnId": expected, "activeTurnId": active_turn_id}),
            });
        }
    }
    if let Some(join) = &command.params.join_delegation {
        let valid = repository.ask_store().inspect_owner_controls(&command.cutex_session_id, Some(&join.ask_id), |state| {
            use cutex::asks::model::{LeaseHolder, AttemptState, ExecutionState};
            let Some(lease) = state.leases.get(&command.cutex_session_id) else { return false };
            let Some(ask) = state.asks.get(&join.ask_id) else { return false };
            let Some(attempt) = ask.attempts.last() else { return false };
            active_turn_id.as_deref() == Some(join.expected_turn_id.as_str())
                && runtime_generation == join.runtime_generation
                && lease.runtime_generation == join.runtime_generation
                && lease.turn_id.as_deref() == Some(join.expected_turn_id.as_str())
                && matches!(&lease.holder, LeaseHolder::Ask { ask_id, attempt }
                    if ask_id == &join.ask_id && *attempt == join.attempt)
                && ask.target_cutex_session_id == command.cutex_session_id
                && ask.closed.is_none() && ask.execution == ExecutionState::Running
                && attempt.n == join.attempt && attempt.state == AttemptState::Running
                && attempt.runtime_generation == join.runtime_generation
                && attempt.turn_id.as_deref() == Some(join.expected_turn_id.as_str())
        }).map_err(queue_persistence_error)?;
        if !valid { return Err(cutex::management::v2::queue_order::steer_unavailable("joinChanged")); }
    } else if lease_blocks_input {
        return Err(cutex::management::v2::queue_order::steer_unavailable(
            "delegationTurn",
        ));
    }
    let (method, disposition) = match active_turn_id.as_ref() {
        Some(_) if !supports_steer() => {
            return Err(cutex::management::v2::queue_order::steer_unavailable(
                "runtimeNoSteer",
            ))
        }
        Some(_) => ("turn/steer", UserInputDisposition::Steered),
        None if !start_if_idle => {
            return Err(cutex::management::v2::queue_order::steer_unavailable(
                "noActiveTurn",
            ))
        }
        None => ("turn/start", UserInputDisposition::Started),
    };
    let mut params = json!({
        "threadId": command.thread_id,
        "input": command.params.input,
        "clientUserMessageId": command.params.client_user_message_id,
    });
    if let Some(turn_id) = active_turn_id {
        params["expectedTurnId"] = json!(turn_id);
    }
    send_native(command, method, params, disposition)
    .map_err(|error| steer_failure(method, error))
}

/// The intent is checked only for this send. A definite refusal queues the text as an
/// ordinary owner turn; it must never auto-join a later attempt after a restart.
fn route_owner_join(
    command: &UserInputSubmitCommand,
    repository: &cutex::management::v2::user_input::UserInputRepository,
    active_turn_id: Option<String>,
    runtime_generation: u64,
    supports_steer: impl FnOnce() -> bool,
    send_native: &impl Fn(&UserInputSubmitCommand, &str, Value, UserInputDisposition)
        -> Result<UserInputSubmitExecution, UserInputExecutionError>,
) -> Result<UserInputSubmitExecution, UserInputExecutionError> {
    match steer_owner_input(runtime_generation, command, false, repository,
        active_turn_id.clone(), true, supports_steer, send_native) {
        Ok(result) => Ok(result),
        Err(error) if error.outcome_unknown => Err(error),
        Err(error) if matches!(error.code.as_str(), "steer_unavailable" | "turn_conflict" | "session_offline") => {
            let reason = error.details.get("reason").and_then(Value::as_str)
                .unwrap_or(if error.code == "turn_conflict" { "turnConflict" } else { "sessionOffline" });
            let mut result = queued_because(enqueue_submit(repository, command, active_turn_id)?,
                if reason == "admissionBusy" { "hostBusy" } else { "joinRefused" });
            result.join_refusal = Some(reason.into());
            Ok(result)
        }
        Err(error) => Err(error),
    }
}

#[derive(Clone, Copy)]
enum OwnerSteerRuntime { Native, Claude, Unsupported }

fn supports_owner_steer_for(runtime: OwnerSteerRuntime, generation: u64, live: impl FnOnce(u64) -> Option<Value>) -> bool {
    match runtime {
        OwnerSteerRuntime::Native => true,
        OwnerSteerRuntime::Unsupported => false,
        OwnerSteerRuntime::Claude => live(generation)
            // This is an explicit owner steer. A failed lookup (or an older
            // response without the flag) is unknown, not an unsupported
            // runtime. Try turn/steer once and let its authoritative refusal
            // pass through steer_failure; never retry an uncertain send.
            .is_none_or(|caps| caps.pointer("/input/sameTurnSteering").and_then(Value::as_bool) != Some(false)),
    }
}

fn supports_owner_steer_for_input(session: &str, generation: u64, _input: &[Value]) -> bool {
    // Payload errors are reported by prepare_native_input, not disguised as a
    // runtime lacking text steer. That refusal leaves the original queue intact.
    supports_owner_steer(session, generation)
}

fn supports_owner_steer(session: &str, generation: u64) -> bool {
    supports_owner_steer_for(owner_steer_runtime(session), generation, |generation|
        super::asks_claude::adapter_capabilities(session, generation))
}

fn owner_steer_runtime(session: &str) -> OwnerSteerRuntime {
    match cutex::session::store::shared_session_row(session).ok().flatten() {
        Some(record) if record.claude_session.is_some() => OwnerSteerRuntime::Claude,
        Some(record) if record.dsh_session.is_some() => OwnerSteerRuntime::Unsupported,
        _ => OwnerSteerRuntime::Native,
    }
}

/// Map a failed `turn/steer` / idle `turn/start` to the queue contract (the
/// queued input is kept in every case but `outcome_unknown`):
/// - outcome unknown → `outcome_unknown` (never auto-resent);
/// - control connection unavailable → original transport error;
/// - Codex "no active turn" / expected-turn mismatch, and a refused idle
///   busy `turn/start` → `turn_conflict` (retry);
/// - a runtime without steer (-32601 / `data.unsupported`) →
///   `steer_unavailable{runtimeNoSteer}`;
/// - any other refusal (review / compact turn, draining server, guarded
///   adapter phase, ...) → `steer_unavailable{runtimeRefused}` with the
///   native error.
fn steer_failure(method: &str, mut error: UserInputExecutionError) -> UserInputExecutionError {
    if error.outcome_unknown {
        error.code = "outcome_unknown".into();
        error.retryable = false;
        return error;
    }
    match error.code.as_str() {
        "native_request_failed" => {
            let native = error.details.get("nativeError").cloned().unwrap_or(Value::Null);
            let message = native.get("message").and_then(Value::as_str).unwrap_or(&error.message);
            let unsupported = native.get("code").and_then(Value::as_i64) == Some(-32601)
                || native.pointer("/data/unsupported").and_then(Value::as_bool) == Some(true);
            let turn_changed = message.starts_with("no active turn to steer")
                || message.starts_with("expected active turn id");
            // claude-r34: `turn/steer` while the turn finishes is refused
            // before enqueue (-32009, data.reason turnFinishing).
            if native.pointer("/data/reason").and_then(Value::as_str) == Some("turnFinishing") {
                let mut refused = cutex::management::v2::queue_order::steer_unavailable("turnFinishing");
                refused.message = message.to_owned();
                refused.details["nativeError"] = native;
                return refused;
            }
            if unsupported {
                let mut refused = cutex::management::v2::queue_order::steer_unavailable("runtimeNoSteer");
                refused.message = message.to_owned();
                refused.details["nativeError"] = native;
                refused
            } else if turn_changed || (method == "turn/start" &&
                (is_native_thread_busy(&error) || message == "turn already active")) {
                error.code = "turn_conflict".into();
                error.retryable = true;
                error
            } else {
                let mut refused = cutex::management::v2::queue_order::steer_unavailable("runtimeRefused");
                refused.message = message.to_owned();
                refused.details["nativeError"] = native;
                refused
            }
        }
        _ => error,
    }
}

/// New identities need only an active-turn lookup, including when runtime
/// tracking is missing or a native refusal proves the tracked state stale.
/// Full history is reserved for repeated identities: C-010 must still detect
/// late acceptance, unresolved sends, and turns removed by a revert.
#[cfg(test)]
fn submit_v2_with_repository(
    command: UserInputSubmitCommand,
    repository: &cutex::management::v2::user_input::UserInputRepository,
    tracked_active_turn: impl Fn(&str, &str) -> Option<Option<String>>,
    read_active_turn: impl Fn(&str, &str) -> anyhow::Result<Option<String>>,
    read_native_thread: impl Fn(&str, &str) -> anyhow::Result<Value>,
    send_native_raw: impl Fn(
        &UserInputSubmitCommand,
        &str,
        Value,
        UserInputDisposition,
    ) -> Result<UserInputSubmitExecution, UserInputExecutionError>,
    flush_ahead: impl Fn(&str, Option<&str>) -> anyhow::Result<bool>,
) -> Result<UserInputSubmitExecution, UserInputExecutionError> {
    submit_v2_with_repository_and_image_settings(command, repository, ImageInputSettings::default(),
        tracked_active_turn, read_active_turn, read_native_thread, send_native_raw, flush_ahead)
}

fn submit_v2_with_repository_and_image_settings(
    command: UserInputSubmitCommand,
    repository: &cutex::management::v2::user_input::UserInputRepository,
    image_settings: ImageInputSettings,
    tracked_active_turn: impl Fn(&str, &str) -> Option<Option<String>>,
    read_active_turn: impl Fn(&str, &str) -> anyhow::Result<Option<String>>,
    read_native_thread: impl Fn(&str, &str) -> anyhow::Result<Value>,
    send_native_raw: impl Fn(
        &UserInputSubmitCommand,
        &str,
        Value,
        UserInputDisposition,
    ) -> Result<UserInputSubmitExecution, UserInputExecutionError>,
    flush_ahead: impl Fn(&str, Option<&str>) -> anyhow::Result<bool>,
) -> Result<UserInputSubmitExecution, UserInputExecutionError> {
    let send_native = |command: &UserInputSubmitCommand,
                       method: &str,
                       params: Value,
                       disposition: UserInputDisposition| {
        send_recorded(repository, &send_native_raw, command, method, params, disposition)
    };
    // Owner input ends the agent's `agent_wait` at once (asks §5.8).
    let mut detail = InputStep::CancelWaits.enter();
    cutex::asks::waits::cancel_waits_default(&command.cutex_session_id);
    detail.next(InputStep::IdentityCheck);
    let registered = timed_input(TimingPath::InputQueue, TimingStage::StoreWrite, || repository
        .register_identity(&command.cutex_session_id, &command.params));
    // review-6 B3: the held worker keeps its input when the identity record
    // cannot be read (an earlier attempt may have reached native).
    if registered.is_err() && super::owner_admission::on_worker_thread() {
        cutex::management::v2::owner_held::note_unreadable(&command.cutex_session_id, "held identity");
        return Ok(super::owner_admission::held_execution());
    }
    let new_identity = match registered
        .map_err(|error| {
            execution_error("route", "event_persistence_unavailable", error, true, false)
        })? {
        ClientIdentityDecision::Conflict => {
            return Err(execution_error_message(
                "route",
                "idempotency_conflict",
                "clientUserMessageId was already used with different input or origin",
                false,
                false,
            ));
        }
        ClientIdentityDecision::New => true,
        ClientIdentityDecision::Existing => {
            // HTTP registered the identity with its provenance at ingress.
            // Another submit, or an earlier held attempt, may have queued
            // or sent it before this call acquired the session lane.
            let still_unsent = || -> anyhow::Result<bool> {
                let session = &command.cutex_session_id;
                let message = &command.params.client_user_message_id;
                let (queued, delivery) = repository.ingress_evidence(session, message)?;
                Ok(!queued && delivery.is_none()
                    && !super::owner_carries::OwnerCarries::has_reservation(session, message)?)
            };
            // Staging an image registers its identity before this call, just
            // like text. Only an exact first-registration proof and an empty
            // delivery snapshot can bypass history. Ambiguous image sends
            // still reach retains_unresolved below.
            command.has_fresh_registration_proof()
                && command.params.join_delegation.is_none()
                && still_unsent().unwrap_or(false)
        }
    };

    detail.next(InputStep::ActiveTurn);
    if new_identity {
        if let Some(active_turn_id) =
            tracked_active_turn(&command.cutex_session_id, &command.thread_id)
        {
            let expected_matches = command
                .params
                .expected_turn_id
                .as_deref()
                .is_none_or(|expected| active_turn_id.as_deref() == Some(expected));
            if expected_matches {
                match route_submit_with_image_settings(
                    &command,
                    repository,
                    image_settings,
                    active_turn_id,
                    true,
                    &send_native,
                    &flush_ahead,
                ) {
                    Err(error)
                        if error.code == "native_request_failed" && !error.outcome_unknown => {}
                    result => return result,
                }
            }
        }
        // The identity was just created, and any request above was definitely
        // refused. There is no earlier input to find in history. A fresh,
        // bounded turn summary is sufficient to route this input safely.
        let (active_turn_id, turn_state_known) =
            match read_active_turn(&command.cutex_session_id, &command.thread_id) {
                Ok(active_turn_id) => (active_turn_id, true),
                Err(_)
                    if command.params.strategy == UserInputStrategy::Queue
                        && command.params.expected_turn_id.is_none() => (None, false),
                Err(error) => {
                    return Err(execution_error(
                        "native_request", "app_server_unavailable", error, true, false,
                    ));
                }
            };
        return route_submit_with_image_settings(
            &command, repository, image_settings, active_turn_id, turn_state_known, &send_native, &flush_ahead,
        );
    }

    // review-6 B3: a held worker re-run consults C-010 before it depends on
    // the runtime: its earlier attempt may have reached native. An
    // unreadable record keeps the held input (retried later; never "not
    // sent").
    detail.next(InputStep::HeldCheck);
    let held_prior = if super::owner_admission::on_worker_thread() {
        match repository.delivery(&command.cutex_session_id, &command.params.client_user_message_id) {
            Ok(delivery) => delivery,
            Err(_) => {
                cutex::management::v2::owner_held::note_unreadable(&command.cutex_session_id, "held delivery");
                return Ok(super::owner_admission::held_execution());
            }
        }
    } else {
        None
    };
    // An automatic re-run never sends what native already accepted: no
    // history absence (empty history, revert, rebinding) clears that here;
    // only the owner's own resend may.
    if let Some(InputDelivery::Accepted { turn_id, .. }) = &held_prior {
        return Ok(deduplicated_execution(turn_id.clone()));
    }
    detail.next(InputStep::History);
    let thread = match read_native_thread(&command.cutex_session_id, &command.thread_id) {
        Ok(thread) => Some(thread),
        // The runtime is not back yet: what C-010 recorded decides.
        Err(_) if held_prior.is_some() => match held_prior.as_ref().expect("checked") {
            InputDelivery::Accepted { turn_id, .. } => return Ok(deduplicated_execution(turn_id.clone())),
            unresolved => return Err(held_rerun_outcome_unknown(&command.params.client_user_message_id, unresolved)),
        },
        Err(_)
            if command.params.strategy == UserInputStrategy::Queue
                && command.params.expected_turn_id.is_none() =>
        {
            None
        }
        Err(error) => {
            return Err(execution_error(
                "native_request",
                "app_server_unavailable",
                error,
                true,
                false,
            ))
        }
    };
    let visible_turn_id = thread
        .as_ref()
        .and_then(|thread| client_message_turn_id(thread, &command.params.client_user_message_id));
    let deduplicated_turn = match visible_turn_id {
        Some(turn_id) => Some(Some(turn_id)),
        // Not (yet) in the history: what cutex recorded about an earlier
        // send of this clientUserMessageId decides (C-010).
        None => match resolve_prior_delivery(
            repository,
            &command.cutex_session_id,
            &command.params.client_user_message_id,
            &command.thread_id,
            thread.as_ref().filter(|thread| thread["cutexBoundedRetryEvidence"] != true),
            Utc::now(),
            UNRESOLVED_DELIVERY_GRACE,
            retains_unresolved(image_steering::contains_images(&command.params.input),
                super::owner_admission::on_worker_thread()),
        )
        .map_err(|error| {
            execution_error("route", "event_persistence_unavailable", error, true, false)
        })? {
            PriorDelivery::None => None,
            PriorDelivery::Deduplicated(turn_id) => Some(turn_id),
            PriorDelivery::InProgress(delivery)
                if super::owner_admission::on_worker_thread()
                    && matches!(delivery, InputDelivery::Sending { .. } | InputDelivery::Unknown { .. }) =>
            {
                return Err(held_rerun_outcome_unknown(&command.params.client_user_message_id, &delivery));
            }
            PriorDelivery::InProgress(delivery) => {
                let mut error = delivery_in_progress_error(
                    &command.params.client_user_message_id,
                    Some(&delivery),
                );
                // Nothing a later resend finds can prove these absent: an
                // image input, or a send to a thread that is not read here.
                if image_steering::contains_images(&command.params.input) || delivery.thread_id() != command.thread_id {
                    error.details["retryCannotHelp"] = json!(true);
                }
                return Err(error);
            }
        },
    };
    if let Some(turn_id) = deduplicated_turn {
        return Ok(deduplicated_execution(turn_id));
    }
    let active_turn_id = thread.as_ref().and_then(active_turn_id_from_thread);
    detail.next(InputStep::Route);
    route_submit_with_image_settings(
        &command,
        repository,
        image_settings,
        active_turn_id,
        thread.is_some(),
        &send_native,
        &flush_ahead,
    )
}

/// Routes a submit given the native thread's active turn: queue, steer,
/// interrupt + start, or start. `turn_state_known`: `active_turn_id` comes
/// from the connected runtime or a fresh thread read (not an offline guess),
/// so `None` really means idle.
#[cfg(test)]
fn route_submit(
    command: &UserInputSubmitCommand,
    repository: &cutex::management::v2::user_input::UserInputRepository,
    active_turn_id: Option<String>,
    turn_state_known: bool,
    send_native: &impl Fn(
        &UserInputSubmitCommand,
        &str,
        Value,
        UserInputDisposition,
    ) -> Result<UserInputSubmitExecution, UserInputExecutionError>,
    flush_ahead: &impl Fn(&str, Option<&str>) -> anyhow::Result<bool>,
) -> Result<UserInputSubmitExecution, UserInputExecutionError> {
    route_submit_with_image_settings(command, repository, ImageInputSettings::default(),
        active_turn_id, turn_state_known, send_native, flush_ahead)
}

fn route_submit_with_image_settings(
    command: &UserInputSubmitCommand,
    repository: &cutex::management::v2::user_input::UserInputRepository,
    image_settings: ImageInputSettings,
    active_turn_id: Option<String>,
    turn_state_known: bool,
    send_native: &impl Fn(
        &UserInputSubmitCommand,
        &str,
        Value,
        UserInputDisposition,
    ) -> Result<UserInputSubmitExecution, UserInputExecutionError>,
    flush_ahead: &impl Fn(&str, Option<&str>) -> anyhow::Result<bool>,
) -> Result<UserInputSubmitExecution, UserInputExecutionError> {
    let mut detail = InputStep::Route.enter();
    if command.params.join_delegation.is_some() {
        let status = session_manager(&command.cutex_session_id).status(&command.cutex_session_id)
            .map_err(|_| cutex::management::v2::queue_order::session_offline())?
            .filter(|status| status.connected && status.thread_id == command.thread_id);
        let generation = status.as_ref().map_or(0, |status| status.runtime_generation);
        let connected_turn = status.and_then(|status| status.active_turn_id);
        return route_owner_join(command, repository, connected_turn, generation,
            || supports_owner_steer_for_input(&command.cutex_session_id, generation, &command.params.input), send_native);
    }
    if let Some(expected_turn_id) = command.params.expected_turn_id.as_deref() {
        if active_turn_id.as_deref() != Some(expected_turn_id) {
            return Err(UserInputExecutionError {
                stage: "route".to_string(),
                code: "turn_conflict".to_string(),
                message: "expectedTurnId does not match the active native turn".to_string(),
                retryable: true,
                details: json!({
                    "expectedTurnId": expected_turn_id,
                    "activeTurnId": active_turn_id,
                }),
                outcome_unknown: false,
            });
        }
    }

    // A whole-agent pause never steers or interrupts the current turn.
    // An unavailable snapshot is retryable and must not imply a pause.
    detail.next(InputStep::OwnerGateContext);
    match cutex::asks::pause_admission::owner_gate(&repository.ask_store(), &command.cutex_session_id)
        .map_err(queue_persistence_error)?
    {
        cutex::asks::pause_admission::Gate::Open => {}
        cutex::asks::pause_admission::Gate::Paused =>
            return Ok(queued_because(enqueue_submit(repository, command, active_turn_id)?, "paused")),
        cutex::asks::pause_admission::Gate::Deferred => {
            ingress_decision(IngressDecision::OwnerGate);
            return host_busy(repository, command, active_turn_id, turn_state_known);
        }
    }

    // An `auto` submit while a turn runs queues for runtimes without
    // same-turn steering. Claude also checks the input type and live capability.
    detail.next(InputStep::Route);
    let image_queue = command.params.strategy == UserInputStrategy::Auto
        && active_turn_id.is_some()
        && image_steering::contains_images(&command.params.input)
        && image_settings.busy_behavior == ImageBusyBehavior::Queue;
    let runtime_queue = command.params.strategy == UserInputStrategy::Auto
        && active_turn_id.is_some()
        && match owner_steer_runtime(&command.cutex_session_id) {
            OwnerSteerRuntime::Unsupported => true,
            OwnerSteerRuntime::Claude => !claude_steering_accepts(&command.params.input)
                || !claude_live_steers(&command.cutex_session_id),
            OwnerSteerRuntime::Native => false,
        };
    // Ask leases keep owner input separate (asks §5.3). Event/Owner leases
    // only block starts; they allow steering into an already running turn.
    let ask_queue = command.params.strategy == UserInputStrategy::Auto
        && admission_lease_blocks_owner_input(
            &command.cutex_session_id,
            active_turn_id.as_deref(),
        );
    if matches!(command.params.strategy, UserInputStrategy::Queue | UserInputStrategy::Auto)
        && turn_state_known
        && active_turn_id.is_none()
    {
        if let Some(execution) = queue_on_idle(command, repository, flush_ahead)? {
            return Ok(execution);
        }
        // Nothing queued, nothing held: start it below like `auto`.
    } else if command.params.strategy == UserInputStrategy::Queue || image_queue || runtime_queue || ask_queue {
        let reason = if command.params.strategy == UserInputStrategy::Queue { "explicitQueue" }
            else if ask_queue { "delegationLease" }
            else if image_queue { "imageBusy" }
            else { "turnRunning" };
        // 054 §2.4 / §2.6: an Ask lease whose turn runs is a running turn for
        // the owner (`delegationLease` is a lease without a turn, S14). The
        // wire keeps `queuedReason: delegationLease`; ledger only.
        if reason == "delegationLease" && active_turn_id.is_some() {
            ledger::note_wait_reason(&command.cutex_session_id, &command.params.client_user_message_id, "turnRunning");
        }
        return Ok(queued_because(enqueue_submit(repository, command, active_turn_id)?, reason));
    }

    if let Some(active_turn_id) = active_turn_id {
        match command.params.strategy {
            UserInputStrategy::Auto => {
                let result = send_native(
                    command,
                    "turn/steer",
                    json!({
                        "threadId": command.thread_id,
                        "input": command.params.input,
                        "clientUserMessageId": command.params.client_user_message_id,
                        "expectedTurnId": active_turn_id,
                    }),
                    UserInputDisposition::Steered,
                );
                return match result {
                    Err(error) if error.details["reason"].as_str() == Some("admissionBusy") => {
                        ingress_decision(IngressDecision::SteerDeferred);
                        host_busy(repository, command, Some(active_turn_id), true)
                    }
                    Err(error) if error.details["reason"].as_str() == Some("agentPaused") =>
                        Ok(queued_because(enqueue_submit(repository, command, Some(active_turn_id))?, "paused")),
                    // claude-r34: the turn is finishing; the input becomes the
                    // next turn (never reported as steered). With the input
                    // ledger on, also the adapter's raw refusal (-32009,
                    // data.reason turnFinishing; 054 S5).
                    Err(error) if error.details["reason"].as_str() == Some("turnFinishing")
                        || (cutex::management::v2::input_ledger::enabled()
                            && error.details.pointer("/nativeError/data/reason").and_then(Value::as_str) == Some("turnFinishing")) =>
                        Ok(queued_because(enqueue_submit(repository, command, None)?, "turnFinishing")),
                    result => result,
                };
            }
            UserInputStrategy::Interrupt => {
                super::asks_runtime::revoke_internal_interrupt(&command.cutex_session_id,&command.thread_id)
                    .map_err(|error|execution_error("interrupt","persistence_unavailable",error,true,false))?;
                // The record exists while the route waits for the interrupt.
                ledger::materialize(&command.cutex_session_id, &command.params.client_user_message_id);
                timed_input(TimingPath::InputNative, TimingStage::Dispatch, || session_manager(&command.cutex_session_id)
                    .commands(&command.cutex_session_id)
                    .and_then(|commands| {
                        commands
                            .turn_interrupt(&TurnInterruptParams {
                                thread_id: command.thread_id.clone(),
                                turn_id: active_turn_id.clone(),
                            })
                            .map(|_| ())
                            .map_err(Into::into)
                    }))
                    .map_err(|error| {
                        execution_error("interrupt", "app_server_unavailable", error, true, true)
                    })?;
                timed_input(TimingPath::InputNative, TimingStage::Dispatch,
                    || wait_for_turn_to_stop(&command.cutex_session_id, &active_turn_id)).map_err(
                    |error| execution_error("interrupt", "interrupt_timeout", error, true, true),
                )?;
            }
            UserInputStrategy::Queue => unreachable!("explicit queue returned above"),
        }
    }

    match send_native(
        command,
        "turn/start",
        json!({
            "threadId": command.thread_id,
            "input": command.params.input,
            "clientUserMessageId": command.params.client_user_message_id,
        }),
        UserInputDisposition::Started,
    ) {
        // The Claude adapter is about to run input it queued itself (an Agent
        // Bus message): keep this one in the Management queue instead of
        // failing it; it is flushed when that turn completes.
        Err(error) if error.details["reason"].as_str() == Some("admissionBusy") => {
            ingress_decision(IngressDecision::StartDeferred);
            host_busy(repository, command, None, turn_state_known)
        }
        Err(error) if is_native_thread_busy(&error) || error.details["reason"].as_str() == Some("agentPaused") => {
            let reason = if is_native_thread_busy(&error) { "adapterQueued" } else { "paused" };
            Ok(queued_because(enqueue_submit(repository, command, None)?, reason))
        }
        result => result,
    }
}

/// r271 owner admission (design 050 §5), under the session lane: a held
/// identity answers held again; once a session holds owner input, every later
/// owner input of it waits behind (FIFO) instead of taking the fast path.
fn held_entry(command: &UserInputSubmitCommand) -> Option<Result<UserInputSubmitExecution, UserInputExecutionError>> {
    if super::owner_admission::on_worker_thread() {
        return None;
    }
    let session = &command.cutex_session_id;
    match cutex::management::v2::owner_held::find(session, &command.params.client_user_message_id) {
        Ok(Some(_)) => {
            ingress_decision(IngressDecision::ExistingHold);
            ledger::note_host_busy(session, &command.params.client_user_message_id,
                runtime_active_turn(session, &command.thread_id) == Some(None));
            return Some(Ok(super::owner_admission::held_execution()));
        },
        Ok(None) => {}
        Err(error) => return Some(Err(queue_persistence_error(error))),
    }
    if !cutex::management::v2::owner_held::allow_held() {
        return None;
    }
    match cutex::management::v2::owner_held::has_session(session) {
        Ok(true) => {
            ingress_decision(IngressDecision::BehindHold);
            ledger::note_host_busy(session, &command.params.client_user_message_id,
                runtime_active_turn(session, &command.thread_id) == Some(None));
            Some(super::owner_admission::hold(command))
        },
        Ok(false) => None,
        Err(error) => Some(Err(queue_persistence_error(error))),
    }
}

/// Internal marker: the route met a busy host authority fence for a client
/// that accepts held input. `submit_v2_with_image_settings` turns it into a
/// durable held record; it never reaches a client.
const HELD_SIGNAL: &str = "owner_input_held";

/// A busy host authority fence decided nothing. A client that opted in
/// (`allowHeld`) gets the input held for the owner admission worker; any
/// other keeps today's queue item, with `queuedReason: hostBusy`.
fn host_busy(
    repository: &cutex::management::v2::user_input::UserInputRepository,
    command: &UserInputSubmitCommand,
    active_turn_id: Option<String>,
    turn_state_known: bool,
) -> Result<UserInputSubmitExecution, UserInputExecutionError> {
    ledger::note_host_busy(&command.cutex_session_id, &command.params.client_user_message_id, turn_state_known && active_turn_id.is_none());
    if cutex::management::v2::owner_held::allow_held() {
        return Err(execution_error_message("route", HELD_SIGNAL, "held for the owner admission worker", true, false));
    }
    Ok(queued_because(enqueue_submit(repository, command, active_turn_id)?, "hostBusy"))
}

/// Record why a `queued` disposition waits. A paused queue always wins (the
/// item leaves only after resume or an explicit flush); other dispositions
/// (a repeated identity already sent) carry no reason.
fn queued_because(mut execution: UserInputSubmitExecution, reason: &'static str) -> UserInputSubmitExecution {
    debug_assert!(cutex::management::v2::queue_order::QUEUED_REASONS.contains(&reason));
    if execution.disposition == UserInputDisposition::Queued {
        let paused = execution.queue_paused && !execution.queue.as_ref().is_some_and(|item| item.bypass_pause);
        execution.queued_reason = Some(if paused { "paused" } else { reason });
    }
    execution
}

/// `queue` while the agent is idle. A queued follow-up waits for the running
/// turn, but with no turn running nothing would ever flush it: the idle
/// flush (turn/completed, thread idle) may already have run on an empty
/// queue just before this submit (the client still saw the turn running).
/// Runs under the session input lock, like every flush, so no flush can
/// interleave:
/// - explicit queue paused (`cutex/turn/stop`) or an ask (委托) goes first: queued and
///   held (`queue_paused` tells the client when it is the pause);
/// - nothing eligible queued (including paused owners for `auto`): `None`, start now;
/// - older items waiting (an earlier flush failed, or the runtime just
///   connected): queued behind them, and the front item goes out now, as a
///   turn end would send it.
fn queue_on_idle(
    command: &UserInputSubmitCommand,
    repository: &cutex::management::v2::user_input::UserInputRepository,
    flush_ahead: &impl Fn(&str, Option<&str>) -> anyhow::Result<bool>,
) -> Result<Option<UserInputSubmitExecution>, UserInputExecutionError> {
    let session = &command.cutex_session_id;
    let paused = repository
        .pause_state(session)
        .map_err(queue_persistence_error)?
        .is_some();
    let _detail = InputStep::QueueHead.enter();
    let waiting = timed_input(TimingPath::InputQueue, TimingStage::StoreRead,
        || repository.next_flushable(session, false)).map_err(queue_persistence_error)?;
    // A fresh owner instruction and already arrived results belong to the same
    // turn. Preserve paused/numbered FIFO work; only unnumbered results ride
    // along as authenticated native context instead of starting their own turn.
    if !paused && waiting.is_none() && is_claude_session(session)
        && repository.owner_numbered_admission(session).map_err(queue_persistence_error)?.items.iter()
            .all(|item| item.kind == "owner" && item.state == "held")
        && !session_manager(session).status(session).ok().flatten()
            .is_some_and(|status| super::owner_carries::OwnerCarries::supported(session, status.runtime_generation))
    {
        if let Err(error) = super::asks_claude::stage_owner_results_locked(session, &repository.ask_store()) {
            // An indeterminate passive acceptance keeps its frozen identity;
            // it must not take the owner's instruction hostage or be replayed.
            eprintln!("owner result staging for {session}: {error:#}");
        }
    }
    let owner_head = waiting.as_ref().filter(|_| !paused).map(|(_, _, item)| item.queue_id.as_str());
    use cutex::management::v2::user_input::OwnerStart;
    // The wire says `delegationLease` for every "a delegation goes first";
    // the input ledger tells a lease, an Event lease and a ride-along apart.
    let (asks_first, ledger_reason) = if ask_lease_held(session) {
        (Some("delegationLease"), ledger::lease_reason(session))
    } else {
        match repository.owner_send_start_with_reason(session, owner_head, command.params.strategy == UserInputStrategy::Auto).map_err(queue_persistence_error)? {
            (OwnerStart::Ready, _) => (None, None),
            (OwnerStart::Blocked, reason) => (Some("delegationLease"), Some(reason)),
            (OwnerStart::Deferred, _) => {
                ingress_decision(IngressDecision::StartView);
                return host_busy(repository, command, None, true).map(Some);
            }
        }
    };
    if paused && command.params.strategy == UserInputStrategy::Queue {
        return Ok(Some(queued_because(enqueue_submit(repository, command, None)?, "paused")));
    }
    if let Some(reason) = asks_first {
        if let Some(ledger_reason) = ledger_reason {
            ledger::note_wait_reason(session, &command.params.client_user_message_id, ledger_reason);
        }
        return Ok(Some(queued_because(enqueue_submit(repository, command, None)?, reason)));
    }
    if paused || waiting.is_none() {
        return Ok(None);
    }
    let execution = queued_because(enqueue_submit(repository, command, None)?, "ownerQueueAhead");
    // A newly queued item is announced (`cutex/userInput/queued`) only after
    // this returns, so the flush stops before it; a repeated submit of an
    // item already waiting may go out now.
    let stop_before = (execution.disposition == UserInputDisposition::Queued)
        .then_some(command.params.client_user_message_id.as_str());
    if let Err(error) = flush_ahead(session, stop_before) {
        eprintln!(
            "\x1b[33mwarning:\x1b[0m idle queue flush for {session} failed: {error:#}"
        );
    }
    Ok(Some(execution))
}

fn queue_persistence_error(error: anyhow::Error) -> UserInputExecutionError {
    if let Some(conflict) = cutex::management::v2::owner_images::input_error("queue", &error) {
        return conflict;
    }
    if cutex::asks::pause_admission::is_deferred(&error) {
        return cutex::management::v2::server::admission_busy_user_input_error("queue", error);
    }
    execution_error("queue", "event_persistence_unavailable", error, true, false)
}

fn enqueue_submit(
    repository: &cutex::management::v2::user_input::UserInputRepository,
    command: &UserInputSubmitCommand,
    active_turn_id: Option<String>,
) -> Result<UserInputSubmitExecution, UserInputExecutionError> {
    let decision = timed_input(TimingPath::InputQueue, TimingStage::StoreWrite, || repository
        .enqueue_from_submit(
            &command.cutex_session_id,
            &command.thread_id,
            &command.management_request_id,
            &command.params,
        ))
        .map_err(queue_persistence_error)?;
    // The pause outlives the enqueue (a paused queue is never empty).
    let queue_paused = || {
        repository
            .pause_state(&command.cutex_session_id)
            .map(|pause| pause.is_some())
            .map_err(queue_persistence_error)
    };
    match decision {
        QueueEnqueueDecision::Queued(queue) => Ok(UserInputSubmitExecution {
            join_refusal: None, queued_reason: None,
            disposition: UserInputDisposition::Queued,
            app_server_accepted: false,
            native_request_id: None,
            native_method: None,
            turn_id: active_turn_id,
            queue: Some(queue),
            queue_paused: queue_paused()?, passive_notes: None,
        }),
        QueueEnqueueDecision::Deduplicated(queue) => Ok(UserInputSubmitExecution {
            join_refusal: None, queued_reason: None,
            disposition: UserInputDisposition::Deduplicated,
            app_server_accepted: false,
            native_request_id: None,
            native_method: None,
            turn_id: active_turn_id,
            queue: Some(queue),
            queue_paused: queue_paused()?, passive_notes: None,
        }),
        QueueEnqueueDecision::ClientMessageConflict => Err(execution_error_message(
            "queue",
            "idempotency_conflict",
            "clientUserMessageId was already used with different input or origin",
            false,
            false,
        )),
    }
}

/// The Claude adapter refuses `turn/start` while input it queued itself is
/// pending (`data.reason: "threadBusy"`); that is "not idle yet", not a failure.
fn is_native_thread_busy(error: &UserInputExecutionError) -> bool {
    error.code == "native_request_failed"
        && error
            .details
            .pointer("/nativeError/data/reason")
            .and_then(Value::as_str)
            == Some("threadBusy")
}

/// What an earlier send of a clientUserMessageId means for this one, when the
/// native history does not (yet) show the input.
#[derive(Debug, PartialEq)]
enum PriorDelivery {
    /// Never sent, refused, or provably not in the thread any more: send.
    None,
    /// Native accepted it (into this turn, when known): do not send again.
    Deduplicated(Option<String>),
    /// A send is unresolved (in flight, or its outcome is unknown) and may
    /// still land: neither send nor claim success; retry later.
    InProgress(InputDelivery),
}

/// Resolves the recorded delivery of `client_user_message_id` against the
/// native thread just read (`thread`: `None` when it could not be read).
/// Clears a delivery that provably did not end up in this thread, so the
/// caller may send again:
/// - `accepted` into a turn the thread no longer lists (history revert);
/// - recorded for another native thread;
/// - `sending` / `unknown` older than `grace` while the thread is idle and
///   does not show the input (an accepted input is in an idle thread's
///   history).
/// Queued inputs and image inputs never use these absence heuristics to
/// release an unresolved reservation. The registered identity binds the
/// original image input, independently of the current busyBehavior setting.
/// A send that carried notes (a source reservation) needs the same proof
/// about its own thread, and only the owner's resend acts on it: it goes
/// alone, its notes stay reserved (057 section 6).
fn resolve_prior_delivery(
    repository: &cutex::management::v2::user_input::UserInputRepository,
    cutex_session_id: &str,
    client_user_message_id: &str,
    thread_id: &str,
    thread: Option<&Value>,
    now: chrono::DateTime<Utc>,
    grace: Duration,
    retain_unresolved: bool,
) -> anyhow::Result<PriorDelivery> {
    let Some(delivery) = repository.delivery(cutex_session_id, client_user_message_id)? else {
        return Ok(PriorDelivery::None);
    };
    // Queued and direct image inputs retain unresolved reservations across timeouts and
    // binding changes. Neither an idle snapshot nor a new thread proves
    // that the earlier native request will never execute.
    let unresolved = matches!(delivery, InputDelivery::Sending { .. } | InputDelivery::Unknown { .. });
    if unresolved
        && (retain_unresolved || repository.list(cutex_session_id)?.1.iter()
            .any(|item| item.client_user_message_id == client_user_message_id))
    {
        return Ok(PriorDelivery::InProgress(delivery));
    }
    let carried = unresolved && super::owner_carries::OwnerCarries::has_reservation(cutex_session_id, client_user_message_id)?;
    // Only the history of the thread it went to can prove a carrier absent.
    if carried && delivery.thread_id() != thread_id {
        return Ok(PriorDelivery::InProgress(delivery));
    }
    let clear = |delivery: &InputDelivery| -> anyhow::Result<PriorDelivery> {
        if repository.set_delivery(cutex_session_id, client_user_message_id, Some(delivery), None)? {
            Ok(PriorDelivery::None)
        } else {
            // Changed underneath (another process): do not guess.
            Ok(PriorDelivery::InProgress(delivery.clone()))
        }
    };
    if delivery.thread_id() != thread_id {
        return clear(&delivery);
    }
    match &delivery {
        InputDelivery::Accepted { turn_id, .. } => {
            let still_listed = match (thread, turn_id) {
                (Some(thread), Some(turn_id)) => thread_lists_turn(thread, turn_id),
                // Unverifiable (no thread read / no turn id): trust the receipt.
                _ => true,
            };
            if still_listed {
                Ok(PriorDelivery::Deduplicated(turn_id.clone()))
            } else {
                clear(&delivery)
            }
        }
        InputDelivery::Sending { since, .. } | InputDelivery::Unknown { since, .. } => {
            let Some(thread) = thread else {
                return Ok(PriorDelivery::InProgress(delivery.clone()));
            };
            let settled = chrono::DateTime::parse_from_rfc3339(since)
                .map(|since| {
                    now.signed_duration_since(since)
                        .to_std()
                        .is_ok_and(|age| age >= grace)
                })
                .unwrap_or(true);
            if active_turn_id_from_thread(thread).is_none() && settled {
                if carried && !super::owner_carries::OwnerCarries::resend_goes_alone(cutex_session_id, client_user_message_id)? {
                    return Ok(PriorDelivery::InProgress(delivery.clone()));
                }
                eprintln!(
                    "\x1b[33mwarning:\x1b[0m {cutex_session_id}: an earlier send of clientUserMessageId {client_user_message_id} is not in the idle native thread; sending it again"
                );
                clear(&delivery)
            } else {
                Ok(PriorDelivery::InProgress(delivery.clone()))
            }
        }
    }
}

/// The held worker's queue and C-010 decision before any route check
/// (archive, same-service gate, migration) could report a definite failure
/// for a send that may have reached native (review-7 B5).
pub(crate) enum HeldPrior {
    /// A committed queue handoff supersedes the leftover held source.
    Queued,
    /// No earlier send: the ordinary route runs.
    Route,
    /// Settled without the route: deduplicated, or an unknown outcome.
    Settled(Result<UserInputSubmitExecution, UserInputExecutionError>),
    /// The record cannot be read.
    Unreadable,
}

pub(crate) fn held_prior_outcome(session: &str, client_user_message_id: &str) -> HeldPrior {
    let delivery = match user_input_repository().and_then(|repository| repository.ingress_evidence(session, client_user_message_id)) {
        Ok((true, _)) => return HeldPrior::Queued,
        Ok((false, delivery)) => delivery,
        Err(_) => return HeldPrior::Unreadable,
    };
    match delivery {
        None => HeldPrior::Route,
        // Accepted: never sent again by the worker, whatever the history
        // shows now (empty, reverted, another binding).
        Some(InputDelivery::Accepted { turn_id, .. }) => HeldPrior::Settled(Ok(deduplicated_execution(turn_id))),
        // Unresolved: only the thread it went to can prove delivery; any
        // doubt is an unknown outcome. Nothing is cleared here.
        Some(unresolved) => {
            let seen = read_thread(session, unresolved.thread_id()).ok()
                .and_then(|thread| client_message_turn_id(&thread, client_user_message_id));
            HeldPrior::Settled(match seen {
                Some(turn_id) => Ok(deduplicated_execution(Some(turn_id))),
                None => Err(held_rerun_outcome_unknown(client_user_message_id, &unresolved)),
            })
        }
    }
}

/// A held input whose C-010 record stayed unreadable past the grace: an
/// unknown outcome (the record is kept; nothing resends it automatically).
pub(crate) fn held_unreadable_outcome_unknown(client_user_message_id: &str) -> UserInputExecutionError {
    UserInputExecutionError {
        stage: "native_request".to_string(),
        code: "user_input_outcome_unknown".to_string(),
        message: "the delivery record of this held message cannot be read; whether it reached the agent is unknown and it is not resent automatically".to_string(),
        retryable: false,
        details: json!({ "clientUserMessageId": client_user_message_id, "reason": "deliveryRecordUnreadable" }),
        outcome_unknown: true,
    }
}

/// Native already took this clientUserMessageId (C-010 / history): nothing is sent.
pub(crate) fn deduplicated_execution(turn_id: Option<String>) -> UserInputSubmitExecution {
    UserInputSubmitExecution {
        join_refusal: None, queued_reason: None,
        disposition: UserInputDisposition::Deduplicated,
        app_server_accepted: true,
        native_request_id: None,
        native_method: None,
        turn_id,
        queue: None,
        queue_paused: false, passive_notes: None,
    }
}

/// Whether an unresolved earlier send (`sending` / `unknown`) is kept as is
/// instead of being cleared by the idle-history absence heuristic. Image
/// inputs, and every automatic re-run by the owner admission (held) worker:
/// after a restart its last attempt may have reached native while the
/// history does not show it yet, and an unknown outcome is never resent
/// automatically. Only the owner's own resend may clear it.
fn retains_unresolved(images: bool, held_worker: bool) -> bool {
    images || held_worker
}

/// A held input's automatic re-run found its earlier native send
/// unresolved: settle it as an unknown outcome (ledger `uncertain`, a
/// `cutex/userInput/failed` event with `outcomeUnknown`), not a resend and
/// not a retryable "in progress" that the worker would drop.
fn held_rerun_outcome_unknown(client_user_message_id: &str, delivery: &InputDelivery) -> UserInputExecutionError {
    let state = match delivery {
        InputDelivery::Sending { .. } => "sending",
        InputDelivery::Unknown { .. } => "unknown",
        InputDelivery::Accepted { .. } => "accepted",
    };
    UserInputExecutionError {
        stage: "native_request".to_string(),
        code: "user_input_outcome_unknown".to_string(),
        message: "an earlier automatic send of this held message may have reached the agent; it is not resent automatically, the owner may resend it".to_string(),
        retryable: false,
        details: json!({
            "clientUserMessageId": client_user_message_id,
            "delivery": state,
            "reason": "heldRerunUnresolved",
        }),
        outcome_unknown: true,
    }
}

/// `user_input_in_progress` (HTTP 202, retryable, not recorded for requestId
/// replay): an earlier send of this clientUserMessageId is unresolved.
fn delivery_in_progress_error(
    client_user_message_id: &str,
    delivery: Option<&InputDelivery>,
) -> UserInputExecutionError {
    let state = match delivery {
        Some(InputDelivery::Sending { .. }) => "sending",
        Some(InputDelivery::Unknown { .. }) => "unknown",
        Some(InputDelivery::Accepted { .. }) => "accepted",
        None => "unresolved",
    };
    UserInputExecutionError {
        stage: "route".to_string(),
        code: "user_input_in_progress".to_string(),
        message: "an earlier submit of this clientUserMessageId has not resolved yet; nothing was sent, retry later".to_string(),
        retryable: true,
        details: json!({
            "clientUserMessageId": client_user_message_id,
            "delivery": state,
            "retryAfterMs": DELIVERY_RETRY_AFTER_MS,
        }),
        outcome_unknown: false,
    }
}

/// Convert only the outgoing payload. Never rewrite the queue or its identity hash.
fn prepare_native_input(claude: bool, method: &str, mut params: Value)
    -> Result<Value, UserInputExecutionError>
{
    if claude && method == "turn/steer" {
        let input = params.get("input").and_then(Value::as_array).ok_or_else(||
            execution_error_message("route", "invalid_input", "missing input array", false, false))?;
        let converted = image_steering::claude_path_text(input).map_err(|reason| {
            let mut error = cutex::management::v2::queue_order::steer_unavailable(reason);
            error.message = if reason == "imagePathRequired" {
                "Claude image insertion requires an uploaded absolute path on the target host; the original input was kept"
            } else {
                "an image on the target host is unavailable; the original input was kept"
            }.into();
            error
        })?;
        params["input"] = json!(converted);
    }
    Ok(params)
}

// A durable dispatch may have waited behind another session's write.
// Never hand it off to a tokenless hold after its device lost permission.
fn check_dispatch_device(command: &UserInputSubmitCommand) -> Result<(), UserInputExecutionError> {
    cutex::management::v2::owner_interrupt_ingress::check_sender(&command.cutex_session_id)?;
    if cutex::management::v2::owner_ingress::check_dispatch_authorized(command)? {
        Ok(())
    } else {
        Err(execution_error_message("route", "owner_authorization_revoked",
            "the device that sent this message no longer acts as the owner", false, false))
    }
}

/// Every native user-input request goes through here (C-010): the delivery
/// is reserved (`sending`) before the request leaves, so no second request
/// for the same clientUserMessageId can start while it is unresolved, and
/// recorded as `accepted` (with the turn) / `unknown` afterwards; a definite
/// refusal clears it.
fn send_recorded(
    repository: &cutex::management::v2::user_input::UserInputRepository,
    send_native: &impl Fn(
        &UserInputSubmitCommand,
        &str,
        Value,
        UserInputDisposition,
    ) -> Result<UserInputSubmitExecution, UserInputExecutionError>,
    command: &UserInputSubmitCommand,
    method: &str,
    params: Value,
    disposition: UserInputDisposition,
) -> Result<UserInputSubmitExecution, UserInputExecutionError> {
    let mut detail = InputStep::Reserve.enter();
    let session = &command.cutex_session_id;
    let client_id = &command.params.client_user_message_id;
    let sending = InputDelivery::Sending {
        thread_id: command.thread_id.clone(),
        since: Utc::now().to_rfc3339(),
    };
    let reserved = timed_input(TimingPath::InputQueue, TimingStage::StoreWrite, || {
        cutex::asks::pause_admission::reserve_owner(&repository.ask_store(), session, || {
            repository.reserve_submit(command, sending.clone())
        })
    })
        .map_err(|error| {
            execution_error("route", "event_persistence_unavailable", error, true, false)
        })?;
    let reserved=match reserved {
        cutex::asks::pause_admission::Admission::Deferred=>return Err(cutex::management::v2::queue_order::steer_unavailable("admissionBusy")),
        cutex::asks::pause_admission::Admission::Ready(None)=>return Err(cutex::management::v2::queue_order::steer_unavailable("agentPaused")),
        cutex::asks::pause_admission::Admission::Ready(Some(result))=>match result.map_err(queue_persistence_error)? {
            Some(reserved) => reserved,
            None => {
                check_dispatch_device(command)?;
                return Err(cutex::management::v2::queue_order::steer_unavailable("admissionBusy"));
            }
        },
    };
    if !reserved {
        let current = repository.delivery(session, client_id).ok().flatten();
        return Err(delivery_in_progress_error(client_id, current.as_ref()));
    }
    // 054 §2.9 / r274 decision 3: `sending` before the request leaves (own
    // store first: the C-010 reservation above). Never under a worker fence.
    if cutex::management::v2::input_ledger::enabled() {
        cutex::asks::pause_admission::release_worker_fence();
    }
    detail.next(InputStep::NativeSending);
    ledger::native_sending(session, &command.params, method == "turn/steer");
    detail.next(InputStep::PrepareNative);
    match remember_native_owner_input(command)
        .and_then(|()|cutex::management::v2::owner_images::project_owner_input(command,params).map_err(queue_persistence_error))
        .and_then(|params| prepare_native_input(method == "turn/steer"
            && image_steering::contains_images(&command.params.input) && is_claude_session(session), method, params))
        .and_then(|params| {
            // Recheck after the independent C-010 commit. On invalidation
            // the definite-unsent branch below releases this exact claim.
            check_dispatch_device(command)?;
            ensure_native_input_open(repository, session)?;
            send_native(command, method, params, disposition)
        }) {
        Ok(execution) => {
            // 054 §2.9: sending → inContext{turnStartInput} / accepted{turnId}.
            detail.next(InputStep::NativeAccepted);
            ledger::native_accepted(session, &command.params, execution.disposition, execution.turn_id.as_deref(),
                execution.disposition == UserInputDisposition::Steered
                    && cutex::management::v2::input_ledger::enabled() && is_claude_session(session));
            detail.next(InputStep::SettleDelivery);
            let accepted = InputDelivery::Accepted {
                thread_id: command.thread_id.clone(),
                turn_id: execution.turn_id.clone(),
                accepted_at: Utc::now().to_rfc3339(),
            };
            match timed_input(TimingPath::InputQueue, TimingStage::StoreWrite, || {
                if method == "turn/steer" && execution.disposition == UserInputDisposition::Steered {
                    repository.accept_steer(session, &command.params, &sending, accepted)
                } else {
                    repository.set_delivery(session, client_id, Some(&sending), Some(accepted))
                }
            }) {
                Ok(true) => Ok(execution),
                // Native accepted it, but a retry could not tell: report the
                // outcome as unknown (the `sending` record keeps blocking a
                // resend until the history shows the input or proves it absent).
                Ok(false) => Err(execution_error_message(
                    "post_submit",
                    "event_persistence_unavailable",
                    "native accepted the input but its delivery record changed underneath",
                    false,
                    true,
                )),
                Err(error) => Err(execution_error(
                    "post_submit",
                    "event_persistence_unavailable",
                    error,
                    false,
                    true,
                )),
            }
        }
        Err(error) => {
            if error.outcome_unknown {
                // Native IO ran, its outcome is unknown: sending → uncertain.
                detail.next(InputStep::NativeUnknown);
                ledger::native_unknown(session, &command.params);
            }
            detail.next(InputStep::SettleDelivery);
            let next = error.outcome_unknown.then(|| InputDelivery::Unknown {
                thread_id: command.thread_id.clone(),
                since: Utc::now().to_rfc3339(),
            });
            // Best effort: if this write fails, `sending` stays and is
            // resolved like `unknown`.
            if let Err(record_error) =
                timed_input(TimingPath::InputQueue, TimingStage::StoreWrite, || {
                    if method == "turn/start" && bounded_queue_failure(&error) {
                        repository.fail_queued_delivery(session, client_id, &sending, deterministic_queue_failure(&error))
                    } else {
                        repository.set_delivery(session, client_id, Some(&sending), next)
                    }
                })
            {
                eprintln!(
                    "\x1b[33mwarning:\x1b[0m {session}: could not record the delivery of {client_id}: {record_error:#}"
                );
            }
            Err(error)
        }
    }
}

/// Persist the complete logical input before native IO. In particular a
/// merged queued item must replace the original survivor's resend copy.
fn remember_native_owner_input(command: &UserInputSubmitCommand) -> Result<(), UserInputExecutionError> {
    let _detail = InputStep::Payload.enter();
    if cutex::management::v2::input_ledger::enabled() {
        let ledger = cutex::management::v2::input_ledger::default_ledger()
            .map_err(|error| execution_error("route", "event_persistence_unavailable", error, true, false))?;
        let mut payload = cutex::management::v2::input_ledger_settle::owner_submit_payload(&command.params);
        if let Some(original) = ledger.payload(&command.cutex_session_id, &command.params.client_user_message_id)
            .map_err(|error| execution_error("route", "event_persistence_unavailable", error, true, false))? {
            for key in ["allowHeld", "startIfOffline", cutex::management::v2::agent_bus_wake::READ_NOTES_FIELD] {
                if let Some(value) = original.get(key) { payload[key] = value.clone(); }
            }
        }
        ledger.put_payload(&command.cutex_session_id, &command.params.client_user_message_id, &payload)
            .map_err(|error| execution_error("route", "event_persistence_unavailable", error, true, false))?;
    }
    Ok(())
}

fn send_user_input_native_request(
    command: &UserInputSubmitCommand,
    method: &str,
    params: Value,
    disposition: UserInputDisposition,
) -> Result<UserInputSubmitExecution, UserInputExecutionError> {
    send_user_input_native_request_bound(command,method,params,disposition,None,None)
}

fn send_user_input_native_request_bound(
    command:&UserInputSubmitCommand, method:&str, mut params:Value,
    disposition:UserInputDisposition, required_generation:Option<u64>,
    interrupt: Option<&interrupt_send::BriefAdmission>,
) -> Result<UserInputSubmitExecution,UserInputExecutionError> {
    let mut detail = InputStep::RuntimeStatus.enter();
    let session = &command.cutex_session_id;
    let _account_admission = cutex::profiles::cleanup_admission::admit_session(session)
        .map_err(cutex::profiles::cleanup_admission::admission_error)?;
    let status = session_manager(session).status(session)
        .map_err(|error| execution_error("native_request", "app_server_unavailable", error, true, false))?;
    let generation = status.as_ref().filter(|status| status.connected && status.thread_id == command.thread_id)
        .map(|status| status.runtime_generation);
    if required_generation.is_some() && required_generation!=generation {
        return Err(execution_error_message("native_request","revision_conflict",
            "owner input runtime generation changed; nothing sent to the replacement",false,false));
    }
    detail.next(InputStep::ReadNotes);
    let selected_notes = if cutex::management::v2::input_ledger::enabled() {
        cutex::management::v2::agent_bus_wake::selected_note_ids(
            cutex::management::v2::input_ledger::default_ledger()
                .map_err(|error| execution_error("native_request", "event_persistence_unavailable", error, true, false))?,
            session, &command.params.client_user_message_id)
            .map_err(|error| execution_error("native_request", "read_notes_unavailable", error, false, false))?
    } else { None };
    if selected_notes.as_ref().is_some_and(|ids| !ids.is_empty())
        && (!owner_reopens_gate(command) || !generation.is_some_and(|generation|
            super::owner_carries::OwnerCarries::supported(session, generation))) {
        return Err(execution_error_message("native_request", "read_notes_unsupported",
            "this runtime cannot atomically read the selected notes with the owner's input; nothing sent", false, false));
    }
    detail.next(InputStep::ReadLedger);
    let owner_batch = params.get("ownerInputs").is_some();
    if !owner_batch && cutex::management::v2::input_ledger::enabled() {
        let ledger=cutex::management::v2::input_ledger::default_ledger()
            .map_err(|e|execution_error("native_request","event_persistence_unavailable",e,true,false))?;
        let records=ledger.get(session,&[command.params.client_user_message_id.clone()])
            .map_err(|e|execution_error("native_request","event_persistence_unavailable",e,true,false))?;
        if records.records.iter().any(|r|r.details["interruptBatch"]["attempt"].as_u64()==Some(r.attempt)
            && !matches!(r.state,cutex::management::v2::input_ledger::InputState::InContext)) {
            let unsent=records.records.iter().any(|r|matches!(r.state,
                cutex::management::v2::input_ledger::InputState::Held|cutex::management::v2::input_ledger::InputState::Waiting)
                && r.details["interruptBatch"].get("deferredIds").is_some());
            if unsent {
                return Err(execution_error_message("native_request","owner_batch_not_submitted",
                    "the original input is retained by its unsent owner batch; no singleton replay",false,false));
            }
            return Err(execution_error_message("native_request","request_outcome_unknown",
                "the original input belongs to an interrupted owner batch; no automatic single-input replay",false,true));
        }
    }
    if owner_batch && !generation.is_some_and(|generation|session_manager(session).owner_input_batch_supported(session,generation)) {
        return Err(execution_error_message("native_request","interrupt_send_many_unsupported","runtime lacks ownerInputBatch:1; nothing sent",false,false));
    }
    detail.next(InputStep::OwnerCarries);
    let mut carries = if !owner_batch && matches!(method, "turn/start" | "turn/steer") && owner_reopens_gate(command)
        && generation.is_some_and(|generation| super::owner_carries::OwnerCarries::supported(session, generation))
        && !super::owner_carries::OwnerCarries::goes_alone(session, &command.params.client_user_message_id)
            .map_err(|error| execution_error("native_request", "owner_carry_reservation_failed", error, true, false))? {
        let generation = generation.expect("checked above");
        let ordered_start = method == "turn/start" && super::asks_claude::adapter_capabilities(session, generation)
            .is_some_and(|caps| super::claude_runtime::supports_ordered_input(&caps))
            && !cutex::asks::store::AskStore::open_default()
                .and_then(|store| store.inspect_owner_controls(session, None, |state| state.pauses.contains_key(session)))
                .unwrap_or(true);
        let owner_id = &command.params.client_user_message_id;
        let carry = if ordered_start {
            super::owner_carries::OwnerCarries::prepare_for_boundary(session, owner_id, &command.thread_id, generation, true)
        } else {
            super::owner_carries::OwnerCarries::prepare(session, owner_id, &command.thread_id, generation)
        };
        Some(carry
            .map_err(|error| {
                let unknown = error.is::<super::owner_carries::ExistingReservation>();
                execution_error("native_request", if unknown { "request_outcome_unknown" } else { "owner_carry_reservation_failed" }, error, !unknown, unknown)
            })?)
    } else { None };
    if let Some(bundle) = &carries {
        match bundle.review_holds_unsent() {
            Ok(true) => {
                bundle.release_unsent();
                // The owner's input did not belong to the retired carrier.
                // All its other sources can enter again under a fresh batch.
                carries = None;
            }
            Ok(false) => {}
            Err(error) => {
                bundle.release_unsent();
                return Err(execution_error("native_request", "incoming_review_unavailable", error, true, false));
            }
        }
    }
    if let Some(carries) = &carries { carries.attach(&mut params); }
    if let Some(carries)=&carries {carries.check_dispositions()
        .map_err(|error|execution_error("native_request","input_disposed",error,false,false))?;}
    let budget=if let Some(prefix)=params.get("ownerInputs").and_then(Value::as_array) {
        let bytes=prefix.iter().map(|input|serde_json::to_vec(input).map(|v|v.len()).unwrap_or(usize::MAX))
            .fold(0usize,usize::saturating_add);
        cutex::app_server::pre_turn_notes::Budget::after_carried(prefix.len(),bytes)
    } else {carries.as_ref().map(|c|c.passive_budget()).unwrap_or_default()};
    detail.next(InputStep::PrepareNative);
    let result = send_user_input_native_request_inner(command, method, params, disposition, generation, budget, interrupt);
    detail.next(InputStep::SettleCarries);
    if let Some(carries) = &carries {
        match &result {
            Ok(execution) => carries.accepted(execution.turn_id.as_deref(), execution.disposition == UserInputDisposition::Started),
            Err(error) if error.outcome_unknown => carries.unknown(),
            Err(_) => carries.release_unsent(),
        }
    }
    result
}

fn send_user_input_native_request_inner(
    command: &UserInputSubmitCommand,
    method: &str,
    params: Value,
    disposition: UserInputDisposition,
    expected_generation: Option<u64>,
    note_budget: cutex::app_server::pre_turn_notes::Budget,
    interrupt: Option<&interrupt_send::BriefAdmission>,
) -> Result<UserInputSubmitExecution, UserInputExecutionError> {
    use cutex::app_server::client::AppServerClientError;

    let mut detail = InputStep::NativeHandle.enter();
    let native_request_id = format!("cutex-user-input-{}", Uuid::new_v4());
    // Pin the handle too: a runtime may restart after the admission snapshot.
    // An old consent must never be forwarded to its replacement, even on the same thread.
    let manager = session_manager(&command.cutex_session_id);
    let handle = if let Some(join) = &command.params.join_delegation {
        manager.handle_for_generation(&command.cutex_session_id, join.runtime_generation)
            .map_err(|_| cutex::management::v2::queue_order::steer_unavailable("joinChanged"))?
    } else if let Some(generation) = expected_generation {
        manager.handle_for_generation(&command.cutex_session_id, generation)
            .map_err(|error| execution_error("native_request", "app_server_unavailable", error, true, false))?
    } else {
        manager.handle(&command.cutex_session_id).map_err(|error|
            execution_error("native_request", "app_server_unavailable", error, true, false))?
    };
    if method == "turn/start" {
        if let Some(generation) = expected_generation {
            let _detail = InputStep::BindGeneration.enter();
            ledger::bind_sending_generation(&command.cutex_session_id, &command.params.client_user_message_id, generation);
        }
    }
    let turn_fence = manager.turn_reply_fence(&command.cutex_session_id, &command.thread_id, &handle);
    let passive_notes=std::cell::RefCell::new(cutex::app_server::pre_turn_notes::Report::default());
    let remaining_note_budget=std::cell::Cell::new(note_budget);
    // Only re-read admission before dispatch. Never repeat note preparation
    // or a native request to recover from contention.
    let check_open = || {
        let check = || ensure_native_input_open(repository_for_retry()?, &command.cutex_session_id);
        match interrupt {
            Some(admission) => admission.check_open(check),
            None => check(),
        }
    };
    let send = |native_request_id: &str| {
        let _detail = InputStep::FinalChecks.enter();
        cutex::management::v2::input_disposal::check(&command.cutex_session_id,[command.params.client_user_message_id.as_str()])
            .map_err(|error|execution_error("native_request","input_disposed",error,false,false))?;
        if let Some(carries)=params.get("ownerCarries").and_then(Value::as_array) {
            for envelope in carries {
                if let Some(id)=envelope.pointer("/message/id").and_then(Value::as_str) {
                    cutex::management::v2::input_disposal::check(&command.cutex_session_id,[id])
                        .map_err(|error|execution_error("native_request","input_disposed",error,false,false))?;
                }
            }
        }
        if let Some(prefix)=params.get("ownerInputs").and_then(Value::as_array) {
            cutex::management::v2::input_disposal::check(&command.cutex_session_id,
                prefix.iter().filter_map(|v|v["clientUserMessageId"].as_str()))
                .map_err(|e|execution_error("native_request","input_disposed",e,false,false))?;
        }
        check_open()?;
        // A caller's worker fence must never cross native IO.
        cutex::asks::pause_admission::release_worker_fence();
        if method == "turn/start" {
            let _detail = InputStep::SyncNotes.enter();
            let remaining=remaining_note_budget.get();
            let report=super::turn_notes::synchronize_with_budget(&command.cutex_session_id, &command.thread_id, expected_generation,remaining);
            remaining_note_budget.set(cutex::app_server::pre_turn_notes::Budget {
                notes:remaining.notes.saturating_sub(report.budget_notes),bytes:remaining.bytes.saturating_sub(report.budget_bytes),
            });
            passive_notes.borrow_mut().merge(report);
            passive_notes.borrow().attach_to_input(&command.cutex_session_id,&command.params.client_user_message_id);
        }
        // Reopening the Claude gate can invoke this closure again. Verify
        // the device on every attempt, after any slow note synchronization.
        check_dispatch_device(command)?;
        if method == "turn/start" {
            check_open()?;
        }
        if interrupt.is_some() {
            let current = manager.status(&command.cutex_session_id)
                .map_err(|error| execution_error("native_request", "app_server_unavailable", error, true, false))?;
            if !current.is_some_and(|status| status.connected && status.thread_id == command.thread_id
                && Some(status.runtime_generation) == expected_generation && status.active_turn_id.is_none()) {
                return Err(execution_error_message("native_request", "revision_conflict",
                    "interrupted runtime is no longer idle or changed before dispatch", false, false));
            }
            check_dispatch_device(command)?;
        }
        timed_input(TimingPath::InputNative, TimingStage::Dispatch, || handle
        .request_raw_message(json!({
            "id": native_request_id,
            "method": method,
            "params": params,
        })))
        .map_err(|error| {
            let outcome_unknown = matches!(
                error,
                AppServerClientError::Transport(_)
                    | AppServerClientError::Disconnected(_)
                    | AppServerClientError::Timeout { .. }
            );
            execution_error_message(
                "native_request",
                if outcome_unknown {
                    "request_outcome_unknown"
                } else {
                    "app_server_unavailable"
                },
                &error.to_string(),
                !outcome_unknown,
                outcome_unknown,
            )
        })
    };
    let mut native_request_id = native_request_id;
    let mut response = send(&native_request_id)?;
    detail.next(InputStep::NativeResult);
    // The owner's own message to a Claude agent whose adapter closed its
    // input gate (the last turn was interrupted or failed, tool effects may
    // be uncertain) is the owner's acknowledgement: reopen the gate, as
    // `cutex/asks/resume` does, and send it once more. Never for agent
    // deliveries.
    if reopens_claude_gate(command, method, &response, is_claude_session) {
        ensure_native_input_open(repository_for_retry()?, &command.cutex_session_id)?;
        match super::asks_claude::resume(&command.cutex_session_id, expected_generation) {
            Ok(()) => {
                eprintln!(
                    "user input: reopened the Claude input gate of {} for the owner's message",
                    command.cutex_session_id
                );
                native_request_id = format!("cutex-user-input-{}", Uuid::new_v4());
                response = send(&native_request_id)?;
            }
            Err(error) => eprintln!(
                "user input: could not reopen the Claude input gate of {}: {error:#}",
                command.cutex_session_id
            ),
        }
    }
    if let Some(error) = response.get("error") {
        let mut failure = native_user_input_failure(error);
        if let Some(message) =
            cutex::session::fork::rejection_message(&command.cutex_session_id, &failure.message)
        {
            failure.code = "fork_history_signature_rejected".into();
            failure.message = message;
            failure.details["historyPreserved"] = json!(true);
        }
        return Err(failure);
    }
    if method == "turn/start" {
        cutex::management::v2::admission::owner_started(&command.cutex_session_id);
    }
    let turn_id = response
        .pointer("/result/turn/id")
        .or_else(|| response.pointer("/result/turnId"))
        .and_then(Value::as_str)
        .map(str::to_string);
    if let (Some(fence), Some(turn)) = (turn_fence, turn_id.as_deref()) {
        fence.note(turn);
    }
    let passive_notes=passive_notes.into_inner();
    Ok(UserInputSubmitExecution {
        join_refusal: None, queued_reason: None,
        disposition,
        app_server_accepted: true,
        native_request_id: Some(Value::String(native_request_id)),
        native_method: Some(method.to_string()),
        turn_id,
        queue: None,
        queue_paused: false, passive_notes: (!passive_notes.is_empty()).then_some(passive_notes),
    })
}

fn repository_for_retry()->Result<&'static cutex::management::v2::user_input::UserInputRepository,UserInputExecutionError> {
    // Repository construction resolves the same existing host-wide identity
    // store; it does not create an alternate retry queue.
    cutex::management::v2::user_input::user_input_repository()
        .map_err(queue_persistence_error)
}

/// A reservation does not grant permission to send on a stale view.
/// Apply the same check to the first send, reopen and retry.
fn ensure_native_input_open(repository:&cutex::management::v2::user_input::UserInputRepository,session:&str)->Result<(),UserInputExecutionError> {
    match cutex::asks::pause_admission::owner_gate(&repository.ask_store(),session).map_err(queue_persistence_error)? {
        cutex::asks::pause_admission::Gate::Open=>Ok(()),
        cutex::asks::pause_admission::Gate::Paused=>Err(cutex::management::v2::queue_order::steer_unavailable("agentPaused")),
        cutex::asks::pause_admission::Gate::Deferred=>Err(cutex::management::v2::queue_order::steer_unavailable("admissionBusy")),
    }
}

/// The Claude adapter refused `turn/start` because its input queue is
/// halted ("queue paused without a terminal failed/interrupted turn") or its
/// interruption gate is closed.
fn is_claude_gate_refusal(error: &Value) -> bool {
    error.get("code").and_then(Value::as_i64) == Some(-32009)
        && error.get("message").and_then(Value::as_str).is_some_and(|message| {
            message.contains("queue paused") || message.contains("interruption gate is closed")
        })
}

/// Owner input (desktop, TUI, CLI, Cutex automation the owner enabled), not
/// an Agent Bus delivery. r290 P1: and sent by the owner (or root), never a
/// shared-access user, whatever origin its client reports: only the owner
/// reopens a closed Claude input gate or releases the owner's carries.
fn owner_reopens_gate(command: &UserInputSubmitCommand) -> bool {
    !matches!(
        command.params.origin.kind,
        cutex::management::v2::user_input::UserInputOriginKind::AgentBus
    ) && cutex::management::users::caller_is_owner()
}

/// The Claude resume path of a refused `turn/start`: only the owner's own
/// message to a Claude agent whose input gate is closed reopens it
/// (`asks_claude::resume`) and sends again; a shared-access user's or an
/// Agent Bus delivery's refusal stands (r290 P1).
fn reopens_claude_gate(
    command: &UserInputSubmitCommand,
    method: &str,
    response: &Value,
    is_claude: impl Fn(&str) -> bool,
) -> bool {
    method == "turn/start"
        && response.get("error").is_some_and(is_claude_gate_refusal)
        && owner_reopens_gate(command)
        && is_claude(&command.cutex_session_id)
}

fn native_user_input_failure(error: &Value) -> UserInputExecutionError {
    // A JSON-RPC response can also report an uncertain native write. Keep
    // its reservation, just as for a timeout or broken transport.
    let outcome_unknown = error
        .pointer("/data/outcomeUnknown")
        .and_then(Value::as_bool)
        == Some(true);
    UserInputExecutionError {
        stage: "native_request".into(),
        code: if outcome_unknown {
            "request_outcome_unknown"
        } else {
            "native_request_failed"
        }
        .into(),
        message: error
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("native user-input request failed")
            .into(),
        retryable: false,
        details: json!({"nativeError": error}),
        outcome_unknown,
    }
}

fn execution_error(
    stage: &str,
    code: &str,
    error: impl std::fmt::Display,
    retryable: bool,
    outcome_unknown: bool,
) -> UserInputExecutionError {
    execution_error_message(stage, code, &error.to_string(), retryable, outcome_unknown)
}

fn execution_error_message(
    stage: &str,
    code: &str,
    message: &str,
    retryable: bool,
    outcome_unknown: bool,
) -> UserInputExecutionError {
    UserInputExecutionError {
        stage: stage.to_string(),
        code: code.to_string(),
        message: message.to_string(),
        retryable,
        details: json!({}),
        outcome_unknown,
    }
}

pub(crate) fn handle_runtime_event(
    cutex_session_id: &str,
    event: &AppServerEvent,
) -> anyhow::Result<()> {
    handle_runtime_event_inner(cutex_session_id, None, event, Instant::now())
}

pub(crate) fn handle_runtime_event_for_generation(
    cutex_session_id: &str,
    generation: u64,
    event: &AppServerEvent,
) -> anyhow::Result<()> {
    handle_runtime_event_at(cutex_session_id, generation, event, Instant::now())
}

pub(crate) fn handle_runtime_event_at(
    cutex_session_id: &str,
    generation: u64,
    event: &AppServerEvent,
    received_at: Instant,
) -> anyhow::Result<()> {
    handle_runtime_event_inner(cutex_session_id, Some(generation), event, received_at)
}

fn antigravity_verification_pending(session: &str) -> bool {
    cutex::runtime::antigravity::cached_status()["status"] == "verificationRequired"
        && cutex::session::store::shared_session_row(session).ok().flatten().is_some_and(|row|
            row.runtime_backend == cutex::session::model::CutexSessionRuntimeBackend::Antigravity)
}

fn handle_runtime_event_inner(
    cutex_session_id: &str,
    expected_generation: Option<u64>,
    event: &AppServerEvent,
    received_at: Instant,
) -> anyhow::Result<()> {
    let AppServerEvent::Notification(notification) = event else {
        return Ok(());
    };
    let should_flush = notification.method == "turn/completed"
        || (notification.method == "thread/status/changed"
            && notification
                .params
                .as_ref()
                .and_then(|params| params.pointer("/status/type"))
                .and_then(Value::as_str)
                == Some("idle"));
    if should_flush {
        let Some(status) = session_manager(cutex_session_id).status(cutex_session_id)? else { return Ok(()); };
        if expected_generation.is_some_and(|expected| expected != status.runtime_generation) {
            return Ok(());
        }
        if antigravity_verification_pending(cutex_session_id) { return Ok(()); }
        let thread_id = notification.params.as_ref().and_then(|params| params.get("threadId")).and_then(Value::as_str);
        if thread_id.is_some_and(|thread| thread != status.thread_id) || status.active_turn_id.is_some() {
            return Ok(());
        }
        // The manager already applied the matching thread/turn event and
        // cleared admission state before observers run.
        // Even an immediately available input reservation must not make the
        // event receiver wait for native history/submit RPCs. The same socket
        // actor may be waiting for this worker to drain its bounded events.
        // Reuse the single coalesced, generation-fenced continuation; queued
        // input remains durable and manual flush keeps its synchronous result.
        let turn_ended = (notification.method == "turn/completed").then_some(received_at);
        automatic_flush::defer(cutex_session_id, status.runtime_generation, status.thread_id, turn_ended)?;
    }
    Ok(())
}

/// Automatic flush (turn completed, thread idle, runtime connected): sends
/// the next queued item when the native thread is idle, unless the queue is
/// paused (`cutex/turn/stop`); then only `bypassPause` items go.
pub(crate) fn flush_queued_if_idle(cutex_session_id: &str) -> anyhow::Result<bool> {
    let Some(status) = session_manager(cutex_session_id).status(cutex_session_id)? else { return Ok(false); };
    flush_queued_if_idle_for_occurrence(cutex_session_id, status.runtime_generation, &status.thread_id)
}

pub(crate) fn flush_queued_if_idle_for_occurrence(cutex_session_id: &str, generation: u64, thread: &str) -> anyhow::Result<bool> {
    if antigravity_verification_pending(cutex_session_id) { return Ok(false); }
    let lane = session_input_lock(cutex_session_id)?;
    let result = match lane.try_lock() {
        Ok(_reservation) => {
            // Match the source occurrence again after admission, retaining the
            // capability through native/store settlement. A late old event may
            // not adopt the generation that happens to be current now.
            let matching = session_manager(cutex_session_id).status(cutex_session_id)?
                .is_some_and(|status| status.connected && status.runtime_generation == generation && status.thread_id == thread);
            if matching { flush_automatic_in_reservation(cutex_session_id) } else { Ok(false) }
        }
        Err(cutex::management::v2::session_coordination::ReservationError::WouldBlock) => {
            // Native event/bridge workers are joined by disconnect. They may
            // never synchronously wait for the lifecycle operation's token.
            // Coalesce one continuation per session; queue data stays durable.
            automatic_flush::defer(cutex_session_id, generation, thread.to_string(), None)?;
            Ok(false)
        }
        Err(error) => Err(error.into()),
    };
    result
}

/// `ignore_pause`: an explicit `cutex/userInput/queue/flush` sends the front
/// item even while the queue is paused (the pause itself stays).
pub(crate) fn flush_queued(cutex_session_id: &str, ignore_pause: bool) -> anyhow::Result<bool> {
    let session_lock = session_input_lock(cutex_session_id)?;
    let _session_guard = session_lock
        .lock()
        .map_err(|_| anyhow::anyhow!("app-server session input lock was poisoned"))?;
    if !migration_allows_queue_flush(cutex_session_id)? {
        return Ok(false);
    }
    flush_queued_in_reservation(cutex_session_id, ignore_pause)
}

fn flush_queued_in_reservation(cutex_session_id: &str, ignore_pause: bool) -> anyhow::Result<bool> {
    if cutex::session::same_service_switch_blocks_mutation(cutex_session_id)? {
        return Ok(false);
    }
    let Some(_dispatch) = cutex::maintenance::reserve_background_for_recipient(cutex_session_id)? else {
        return Ok(false);
    };
    super::management_archive::api::ensure_input_allowed(cutex_session_id)?;
    let repository = user_input_repository()?;
    flush_queued_locked_with(
        cutex_session_id,
        ignore_pause,
        repository,
        None,
        |session, thread, message| read_retry_thread(repository, session, thread, message),
        read_active_turn_bounded,
        send_user_input_native_request,
        append_input_event,
    )
}

fn flush_automatic_in_reservation(cutex_session_id: &str) -> anyhow::Result<bool> {
    if !migration_allows_queue_flush(cutex_session_id)?
        || cutex::management::v2::workspace_migrations::defers_automatic_queue(cutex_session_id)?
    {
        return Ok(false);
    }
    flush_queued_in_reservation(cutex_session_id, false)
}

fn migration_allows_queue_flush(cutex_session_id: &str) -> anyhow::Result<bool> {
    use cutex::asks::pause_admission::{OwnerMigration, owner_migration};
    Ok(match owner_migration(cutex_session_id)? {
        OwnerMigration::Clear => true,
        OwnerMigration::Migrating => false,
        OwnerMigration::Unverified => {
            // A consumed idle wake must survive a temporary probe failure.
            cutex::management::v2::admission::retry_later(cutex_session_id);
            false
        }
    })
}

/// `flush_queued` with the session input lock already held. `stop_before`:
/// a clientUserMessageId this flush must not send (a submit that just
/// queued it and has not announced it yet). The active turn comes from the
/// thread read (tests); production uses [`flush_queued_locked_with`].
#[cfg(test)]
fn flush_queued_locked(
    cutex_session_id: &str,
    ignore_pause: bool,
    repository: &cutex::management::v2::user_input::UserInputRepository,
    stop_before: Option<&str>,
    read_native_thread: impl Fn(&str, &str) -> anyhow::Result<Value>,
    send_native: impl Fn(
        &UserInputSubmitCommand,
        &str,
        Value,
        UserInputDisposition,
    ) -> Result<UserInputSubmitExecution, UserInputExecutionError>,
    append_event: impl Fn(&str, EventCorrelation, &str, Value) -> anyhow::Result<()>,
) -> anyhow::Result<bool> {
    flush_queued_locked_with(cutex_session_id, ignore_pause, repository, stop_before,
        |session, thread, _| read_native_thread(session, thread),
        |session, thread| Ok(active_turn_id_from_thread(&read_native_thread(session, thread)?)),
        send_native, append_event)
}

/// Newest turn only (`thread/turns/list`, summary items), not the history.
fn read_active_turn_bounded(cutex_session_id: &str, thread_id: &str) -> anyhow::Result<Option<String>> {
    timed_input(TimingPath::InputHistory, TimingStage::ContextRead,
        || super::active_turn::active_turn_id(cutex_session_id, thread_id))
}

/// 051 / S17: the whole history (`read_native_thread`, `thread/read
/// includeTurns:true`) is read only for an item with a recorded delivery
/// (C-010: native can hold an input only after its `sending` reservation),
/// and at most once per pass; a never-sent item needs only the active turn
/// (`read_active_turn`, the newest turn).
fn flush_queued_locked_with(
    cutex_session_id: &str,
    ignore_pause: bool,
    repository: &cutex::management::v2::user_input::UserInputRepository,
    stop_before: Option<&str>,
    read_native_thread: impl Fn(&str, &str, &str) -> anyhow::Result<Value>,
    read_active_turn: impl Fn(&str, &str) -> anyhow::Result<Option<String>>,
    send_native: impl Fn(
        &UserInputSubmitCommand,
        &str,
        Value,
        UserInputDisposition,
    ) -> Result<UserInputSubmitExecution, UserInputExecutionError>,
    append_event: impl Fn(&str, EventCorrelation, &str, Value) -> anyhow::Result<()>,
) -> anyhow::Result<bool> {
    let mut changed = false;
    // (thread id, `thread/read`): one whole-history read per pass at most.
    let mut history: Option<(String, Value)> = None;
    loop {
        let Some((management_request_id, thread_id, queue_item)) =
            repository.next_flushable(cutex_session_id, ignore_pause)?
        else {
            return Ok(changed);
        };
        if stop_before == Some(queue_item.client_user_message_id.as_str()) {
            return Ok(changed);
        }
        automatic_flush::observe_head(&queue_item.client_user_message_id);
        // Skip expensive native history reads when admission cannot yet
        // verify a snapshot. Leave the existing delayed retry in place.
        if cutex::asks::pause_admission::owner_gate(&repository.ask_store(), cutex_session_id)?
            == cutex::asks::pause_admission::Gate::Deferred
        {
            cutex::management::v2::admission::retry_later(cutex_session_id);
            automatic_flush::observe_outcome("hostBusy");
            return Ok(changed);
        }
        let delivery = repository.delivery(cutex_session_id, &queue_item.client_user_message_id)?;
        let mut bounded = None;
        if delivery.is_some() && history.as_ref().is_none_or(|(read, _)| *read != thread_id) {
            let observed = read_native_thread(cutex_session_id, &thread_id, &queue_item.client_user_message_id)?;
            if observed["cutexBoundedRetryEvidence"] == true {
                bounded = Some(observed);
            } else {
                history = Some((thread_id.clone(), observed));
            }
        }
        let complete = delivery.as_ref().and(history.as_ref())
            .filter(|(read, _)| *read == thread_id).map(|(_, thread)| thread);
        let thread = bounded.as_ref().or(complete);
        // Visible in native history: native took it (a flush or steer whose
        // response was lost, or a crash after the native write): only the
        // queue item is left to remove, as before 02. No adapter in this
        // release projects an input before its write (Claude has no
        // same-turn steering here); one that does must add a durable receipt
        // check before this.
        let visible = thread.is_some_and(|thread| client_message_turn_id(thread, &queue_item.client_user_message_id).is_some());
        if !visible
            && matches!(delivery, Some(InputDelivery::Sending { .. } | InputDelivery::Unknown { .. }))
        {
            // Unresolved and not in history: never resent automatically. The
            // queue list shows `delivery` so the owner can decide (remove).
            automatic_flush::observe_outcome("deliveryUnresolved");
            return Ok(changed);
        }
        let already_submitted = visible
            || delivery.is_some() && match resolve_prior_delivery(
                repository,
                cutex_session_id,
                &queue_item.client_user_message_id,
                &thread_id,
                complete,
                Utc::now(),
                UNRESOLVED_DELIVERY_GRACE,
                true,
            )? {
                PriorDelivery::None => false,
                // Accepted earlier (e.g. the flush failed after native took
                // it): only the queue item is left to remove (C-010).
                PriorDelivery::Deduplicated(_) => true,
                // Unresolved: a later flush decides.
                PriorDelivery::InProgress(_) => {
                    automatic_flush::observe_outcome("deliveryUnresolved");
                    return Ok(changed);
                }
            };
        if already_submitted {
            let removed = repository
                .remove(cutex_session_id, &queue_item.queue_id, queue_item.revision)?
                .context("queued user input disappeared during materialization cleanup")?;
            append_queue_removed_event(
                &append_event,
                cutex_session_id,
                &management_request_id,
                &removed,
                "submitted",
                repository.list(cutex_session_id)?.0,
            )?;
            ledger::already_in_context(cutex_session_id, &queue_item.client_user_message_id);
            automatic_flush::observe_outcome("alreadyDelivered");
            changed = true;
            continue;
        }
        let active_turn = match thread {
            Some(thread) => active_turn_id_from_thread(thread),
            None => read_active_turn(cutex_session_id, &thread_id)?,
        };
        if active_turn.is_some() {
            automatic_flush::observe_outcome("turnActive");
            return Ok(changed);
        }
        // Asks (委托) share this session's admission: no flush while an ask
        // holds the lease, and an ask queued earlier goes first (FIFO). An
        // explicit flush is the owner's decision.
        match cutex::asks::pause_admission::owner_gate(&repository.ask_store(), cutex_session_id)? {
            cutex::asks::pause_admission::Gate::Open => {},
            cutex::asks::pause_admission::Gate::Paused => {
                automatic_flush::observe_outcome("paused");
                return Ok(changed);
            }
            cutex::asks::pause_admission::Gate::Deferred => {
                cutex::management::v2::admission::retry_later(cutex_session_id);
                automatic_flush::observe_outcome("hostBusy");
                return Ok(changed);
            }
        }
        if !ignore_pause {
            use cutex::management::v2::user_input::OwnerStart;
            let (start, reason) = repository.owner_start_with_reason(cutex_session_id, Some(&queue_item.queue_id))?;
            match start {
                OwnerStart::Ready => {}
                OwnerStart::Blocked | OwnerStart::Deferred => {
                    automatic_flush::observe_outcome(if start == OwnerStart::Deferred { "hostBusy" } else { reason });
                    return Ok(changed);
                }
            }
        }
        let command = UserInputSubmitCommand {
            management_request_id: management_request_id.clone(),
            cutex_session_id: cutex_session_id.to_string(),
            thread_id: thread_id.clone(),
            params: cutex::management::v2::user_input::UserInputSubmitParams {
                interrupt_send: None,
                join_delegation: None,
                client_user_message_id: queue_item.client_user_message_id.clone(),
                origin: queue_item.origin.clone(),
                strategy: UserInputStrategy::Auto,
                input: queue_item.input.clone(),
                expected_turn_id: None,
            },
        };
        let execution = match send_recorded(
            repository,
            &|command, method, params, disposition| {
                let started = Instant::now();
                let result = send_native(command, method, params, disposition);
                automatic_flush::observe_native(started.elapsed());
                result
            },
            &command,
            "turn/start",
            json!({
                "threadId": thread_id,
                "input": queue_item.input,
                "clientUserMessageId": queue_item.client_user_message_id,
            }),
            UserInputDisposition::Started,
        ) {
            Ok(execution) => {
                automatic_flush::observe_outcome("submitted");
                execution
            }
            // Not idle after all (see `is_native_thread_busy`): the next
            // turn/completed flushes again. The item stays queued: a refused
            // `sending` waits again (decision 3).
            Err(error) if retry_deferred_queue_send(cutex_session_id, &error) => {
                automatic_flush::observe_outcome("hostBusy");
                ledger::native_refused(cutex_session_id, &queue_item.client_user_message_id, Some("hostBusy"));
                return Ok(changed);
            }
            Err(error) if is_native_thread_busy(&error) || error.details["reason"].as_str() == Some("agentPaused") => {
                let reason = if is_native_thread_busy(&error) { "adapterQueued" } else { "paused" };
                automatic_flush::observe_outcome(reason);
                ledger::native_refused(cutex_session_id, &queue_item.client_user_message_id, Some(reason));
                return Ok(changed);
            }
            Err(error) => {
                use cutex::management::v2::user_input::QueueSendHold;
                let hold = if bounded_queue_failure(&error) {
                    repository.queue_send_hold(cutex_session_id, &queue_item.queue_id)?
                } else {
                    None
                };
                if matches!(hold, Some(QueueSendHold::Backoff(at)) if at > Utc::now()) {
                    automatic_flush::observe_outcome("retryBackoff");
                    ledger::native_refused(cutex_session_id, &queue_item.client_user_message_id, None);
                    changed = true;
                    continue;
                }
                automatic_flush::observe_outcome("submitFailed");
                ledger::native_failed(cutex_session_id, &queue_item.client_user_message_id, &error);
                append_event(
                    cutex_session_id,
                    EventCorrelation {
                        thread_id: Some(command.thread_id.clone()),
                        client_user_message_id: Some(command.params.client_user_message_id.clone()),
                        management_request_id: Some(management_request_id.clone()),
                        queue_id: Some(queue_item.queue_id.clone()),
                        ..Default::default()
                    },
                    "cutex/userInput/failed",
                    json!({
                        "managementRequestId": management_request_id,
                        "clientUserMessageId": command.params.client_user_message_id,
                        "origin": command.params.origin,
                        "input": command.params.input,
                        "stage": error.stage,
                        "error": {
                            "source": "cutex",
                            "code": error.code,
                            "message": error.message,
                            "retryable": error.retryable,
                            "details": error.details,
                        },
                        "failedAt": Utc::now().to_rfc3339(),
                    }),
                )?;
                if matches!(hold, Some(QueueSendHold::Failed)) {
                    changed = true;
                    continue;
                }
                anyhow::bail!("queued native user input failed: {}", error.message);
            }
        };
        append_event(
            cutex_session_id,
            EventCorrelation {
                thread_id: Some(command.thread_id.clone()),
                turn_id: execution.turn_id.clone(),
                client_user_message_id: Some(command.params.client_user_message_id.clone()),
                management_request_id: Some(management_request_id.clone()),
                queue_id: Some(queue_item.queue_id.clone()),
                native_request_id: execution.native_request_id.clone(),
                ..Default::default()
            },
            "cutex/userInput/submitted",
            json!({
                "managementRequestId": management_request_id,
                "clientUserMessageId": command.params.client_user_message_id,
                "origin": command.params.origin,
                "input": command.params.input,
                "disposition": execution.disposition,
                "nativeRequestId": execution.native_request_id,
                "nativeMethod": execution.native_method,
                "turnId": execution.turn_id,
                "appServerAccepted": true,
                "submittedAt": Utc::now().to_rfc3339(),
            }),
        )?;
        let removed = repository
            .remove(cutex_session_id, &queue_item.queue_id, queue_item.revision)?
            .context("queued user input disappeared after native submission")?;
        append_queue_removed_event(
            &append_event,
            cutex_session_id,
            &command.management_request_id,
            &removed,
            "submitted",
            repository.list(cutex_session_id)?.0,
        )?;
        return Ok(true);
    }
}

fn bounded_queue_failure(error: &UserInputExecutionError) -> bool {
    !error.outcome_unknown && !is_native_thread_busy(error)
        && !(error.code == "steer_unavailable" && matches!(error.details["reason"].as_str(), Some("agentPaused" | "admissionBusy")))
}

fn deterministic_queue_failure(error: &UserInputExecutionError) -> bool {
    matches!(error.code.as_str(), "attachment_message_conflict" | "invalid_input" | "read_notes_unsupported" | "input_disposed")
}

fn retry_deferred_queue_send(session: &str, error: &UserInputExecutionError) -> bool {
    if error.code != "steer_unavailable" || error.outcome_unknown
        || error.details["reason"].as_str() != Some("admissionBusy") { return false; }
    cutex::management::v2::admission::retry_later(session);
    true
}

/// `cutex/turn/stop` backend: interrupt the session's active native turn and
/// wait until it has stopped. The management layer records the queue pause
/// *before* calling this, so the interrupted turn's `turn/completed` / idle
/// events (which run `flush_queued_if_idle`) already see the pause. The
/// session input lock is held throughout, so no submit or flush can start a
/// turn between the interrupt and its completion. Returns the interrupted
/// turn id, or `None` when no turn was running.
pub(crate) fn interrupt_active_turn_v2(
    cutex_session_id: &str,
    thread_id: &str,
    owner_authorized: bool,
) -> Result<Option<String>, UserInputExecutionError> {
    interrupt_reviewed_turn_v2(cutex_session_id, thread_id, owner_authorized, None)
}

pub(crate) fn interrupt_reviewed_turn_v2(
    cutex_session_id: &str,
    thread_id: &str,
    owner_authorized: bool,
    expected_turn_id: Option<&str>,
) -> Result<Option<String>, UserInputExecutionError> {
    let session_lock = session_input_lock(cutex_session_id)
        .map_err(|error| execution_error("route", "internal_error", error, true, false))?;
    let _session_guard = session_lock.lock().map_err(|_| {
        execution_error_message(
            "route",
            "internal_error",
            "app-server session input lock was poisoned",
            true,
            false,
        )
    })?;
    // The reviewed Stop already wrote its pause under this lane. Other Stops
    // repeat the provenance write here to order it with the native interrupt.
    if expected_turn_id.is_none() {
        cutex::asks::control::owner_stop_default(cutex_session_id,owner_authorized)
            .map_err(|error|execution_error("interrupt","persistence_unavailable",error,true,false))?;
    }
    // Newest turn only (thread/turns/list), not the full thread snapshot.
    let active_turn_id = super::active_turn::active_turn_id(cutex_session_id, thread_id)
        .map_err(|error| {
            execution_error("native_request", "app_server_unavailable", error, true, false)
        })?;
    let Some(active_turn_id) = active_turn_id else {
        return Ok(None);
    };
    if expected_turn_id.is_some_and(|expected| expected != active_turn_id) {
        return Err(execution_error_message("interrupt", "turn_conflict", "active turn changed since account cleanup review", true, false));
    }
    let generation = session_manager(cutex_session_id).status(cutex_session_id).ok().flatten()
        .filter(|status| status.connected && status.thread_id == thread_id)
        .map(|status| status.runtime_generation);
    session_manager(cutex_session_id)
        .commands(cutex_session_id)
        .and_then(|commands| {
            commands
                .turn_interrupt(&TurnInterruptParams {
                    thread_id: thread_id.to_string(),
                    turn_id: active_turn_id.clone(),
                })
                .map(|_| ())
                .map_err(Into::into)
        })
        .map_err(|error| execution_error("interrupt", "app_server_unavailable", error, true, true))?;
    wait_for_turn_to_stop(cutex_session_id, &active_turn_id)
        .map_err(|error| execution_error("interrupt", "interrupt_timeout", error, true, true))?;
    if let Some(generation) = generation {
        interrupt_send::park_stopped_steers(cutex_session_id, thread_id, &active_turn_id, generation);
    }
    Ok(Some(active_turn_id))
}

fn append_queue_removed_event(
    append_event: &impl Fn(&str, EventCorrelation, &str, Value) -> anyhow::Result<()>,
    cutex_session_id: &str,
    management_request_id: &str,
    removed: &cutex::management::v2::user_input::UserInputQueueItem,
    reason: &str,
    queue_revision: u64,
) -> anyhow::Result<()> {
    append_event(
        cutex_session_id,
        EventCorrelation {
            client_user_message_id: Some(removed.client_user_message_id.clone()),
            management_request_id: Some(management_request_id.to_string()),
            queue_id: Some(removed.queue_id.clone()),
            ..Default::default()
        },
        "cutex/userInput/queueRemoved",
        json!({
            "queueId": removed.queue_id,
            "clientUserMessageId": removed.client_user_message_id,
            "revision": removed.revision,
            "queueRevision": queue_revision,
            "reason": reason,
            "removedAt": Utc::now().to_rfc3339(),
        }),
    )
}

fn append_input_event(
    cutex_session_id: &str,
    correlation: EventCorrelation,
    method: &str,
    params: Value,
) -> anyhow::Result<()> {
    management_v2_repository()?.append(PendingEvent {
        cutex_session_id: cutex_session_id.to_string(),
        host_id: current_host_name(),
        source: EventSource::Cutex,
        schema: None,
        correlation,
        native: None,
        cutex: Some(CutexMessage {
            method: method.to_string(),
            params,
        }),
    })?;
    Ok(())
}

fn read_thread(cutex_session_id: &str, thread_id: &str) -> anyhow::Result<Value> {
    let started = Instant::now();
    let result: anyhow::Result<Value> = (|| {
        timed_input(TimingPath::InputHistory, TimingStage::ContextRead, || Ok(session_manager(cutex_session_id)
            .commands(cutex_session_id)?
            .thread_read(&ThreadReadParams {
                thread_id: thread_id.to_string(),
                include_turns: true,
            })?))
    })();
    if started.elapsed() >= Duration::from_secs(1) {
        let turns = result.as_ref().ok()
            .and_then(|value| value.pointer("/thread/turns"))
            .and_then(Value::as_array).map_or(0, Vec::len);
        // No input, response body, or error text; do not serialize the large
        // response again merely to measure its size.
        eprintln!(
            "cutex-input-history session={cutex_session_id} elapsed_ms={} success={} turns={turns}",
            started.elapsed().as_millis(), result.is_ok(),
        );
    }
    result
}

/// Concurrent observations of the same input share one full-history request.
/// Remove the flight after the RPC so a later revert or event is read afresh.
fn read_retry_thread(
    repository: &cutex::management::v2::user_input::UserInputRepository,
    session: &str,
    thread: &str,
    message: &str,
) -> anyhow::Result<Value> {
    use std::sync::{Arc, LazyLock, Mutex, OnceLock};
    type Key = (String, String, u64, String);
    type Flight = Arc<OnceLock<Result<Value, String>>>;
    static FLIGHTS: LazyLock<Mutex<std::collections::HashMap<Key, Flight>>> = LazyLock::new(Default::default);
    let manager = session_manager(session);
    let Some(status) = manager.status(session)?.filter(|status| status.connected && status.thread_id == thread) else {
        return read_thread(session, thread);
    };
    let key = (session.into(), thread.into(), status.runtime_generation, message.into());
    let flight = FLIGHTS.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
        .entry(key.clone()).or_default().clone();
    let result = flight.get_or_init(|| {
        (|| -> anyhow::Result<Value> {
            let delivery = repository.delivery(session, message)?;
            if let Some(delivery) = delivery.as_ref().filter(|delivery| delivery.thread_id() == thread) {
                if matches!(delivery, InputDelivery::Accepted { turn_id: None, .. }) {
                    return Ok(json!({"cutexBoundedRetryEvidence":true}));
                }
                let unresolved = matches!(delivery, InputDelivery::Sending { .. } | InputDelivery::Unknown { .. });
                if let Ok(handle) = manager.handle_for_generation(session, status.runtime_generation) {
                    let page = timed_input(TimingPath::InputHistory, TimingStage::Dispatch, || handle.request(
                        "thread/turns/list",
                        json!({"threadId":thread,"limit":1,"sortDirection":"desc","itemsView":"full"}),
                    ));
                    if let Ok(page) = page {
                        if let Some(turns) = page["data"].as_array() {
                            let recent = json!({"thread":{"turns":turns},"cutexBoundedRetryEvidence":true});
                            if client_message_turn_id(&recent, message).is_some()
                                || unresolved && active_turn_id_from_thread(&recent).is_some()
                                || matches!(delivery, InputDelivery::Accepted { turn_id: Some(id), .. } if thread_lists_turn(&recent, id))
                            {
                                return Ok(recent);
                            }
                        }
                    }
                }
            }
            read_thread(session, thread)
        })().and_then(|result| {
            anyhow::ensure!(manager.status(session)?.is_some_and(|status| status.connected
                && status.thread_id == thread && status.runtime_generation == key.2), "native history binding changed");
            Ok(result)
        }).map_err(|error| format!("{error:#}"))
    }).as_ref().map(Clone::clone).map_err(|error| anyhow::anyhow!("{error}"));
    let mut flights = FLIGHTS.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    if flights.get(&key).is_some_and(|current| Arc::ptr_eq(current, &flight)) { flights.remove(&key); }
    result
}

fn active_turn_id_from_thread(response: &Value) -> Option<String> {
    response
        .pointer("/thread/turns")
        .and_then(Value::as_array)
        .and_then(|turns| {
            turns
                .iter()
                .rev()
                .find(|turn| turn.get("status").and_then(Value::as_str) == Some("inProgress"))
        })
        .and_then(|turn| turn.get("id"))
        .and_then(Value::as_str)
        .map(str::to_string)
}

fn thread_lists_turn(response: &Value, turn_id: &str) -> bool {
    response
        .pointer("/thread/turns")
        .and_then(Value::as_array)
        .is_some_and(|turns| {
            turns
                .iter()
                .any(|turn| turn.get("id").and_then(Value::as_str) == Some(turn_id))
        })
}

fn client_message_turn_id(response: &Value, client_message_id: &str) -> Option<String> {
    response
        .pointer("/thread/turns")
        .and_then(Value::as_array)?
        .iter()
        .find(|turn| {
            turn.get("items")
                .and_then(Value::as_array)
                .is_some_and(|items| {
                    items.iter().any(|item| {
                        item.get("type").and_then(Value::as_str) == Some("userMessage")
                            && item.get("clientId").and_then(Value::as_str)
                                == Some(client_message_id)
                    })
                })
        })
        .and_then(|turn| turn.get("id"))
        .and_then(Value::as_str)
        .map(str::to_string)
}

fn wait_for_turn_to_stop(cutex_session_id: &str, turn_id: &str) -> anyhow::Result<()> {
    let manager = session_manager(cutex_session_id);
    let deadline = Instant::now() + INTERRUPT_WAIT_TIMEOUT;
    loop {
        let active_turn_id = manager
            .status(cutex_session_id)?
            .and_then(|status| status.active_turn_id);
        if active_turn_id.as_deref() != Some(turn_id) {
            return Ok(());
        }
        if Instant::now() >= deadline {
            anyhow::bail!("timed out waiting for interrupted turn {turn_id} to stop");
        }
        checked_operation!(RetrySleep, std::thread::sleep(INTERRUPT_POLL_INTERVAL));
    }
}

/// Claude sessions are served by their own adapter runtime manager; every
/// other app-server session by the Codex runtime manager.
/// The connected Claude adapter generation of this session steers
/// (`claude/capabilities` `input.sameTurnSteering`, cached per generation).
fn claude_steering_accepts(input: &[Value]) -> bool {
    image_steering::claude_path_steering_accepts(input)
}

fn claude_live_steers(cutex_session_id: &str) -> bool {
    let Ok(Some(status)) = session_manager(cutex_session_id).status(cutex_session_id) else {
        return false;
    };
    status.connected
        && super::asks_claude::adapter_capabilities(cutex_session_id, status.runtime_generation)
            .is_some_and(|caps| caps.pointer("/input/sameTurnSteering").and_then(Value::as_bool) == Some(true))
}

pub(crate) fn is_claude_session(cutex_session_id: &str) -> bool {
    cutex::session::store::session_uses_claude(cutex_session_id).unwrap_or(false)
}

pub(crate) fn session_manager(
    cutex_session_id: &str,
) -> &'static cutex::app_server::manager::AppServerRuntimeManager {
    if is_claude_session(cutex_session_id) {
        super::claude_runtime::manager()
    } else {
        app_server_runtime::runtime_manager()
    }
}

/// All leases block starts; only Ask leases block same-turn owner input.
/// An unbound or stale Ask turn id stays conservative (asks §5.3).
fn admission_lease_blocks_owner_input(cutex_session_id: &str, active_turn_id: Option<&str>) -> bool {
    cutex::asks::store::AskStore::open_default()
        .and_then(|store| store.inspect_owner_controls(cutex_session_id, None, |state| {
            state.leases.get(cutex_session_id).is_some_and(|lease| active_turn_id.is_none()
                || matches!(lease.holder, cutex::asks::model::LeaseHolder::Ask { .. }))
        }))
        .unwrap_or(true)
}

/// Never infer that the lease is absent from a failed read.
fn ask_lease_held(cutex_session_id: &str) -> bool {
    admission_lease_blocks_owner_input(cutex_session_id, None)
}

pub(crate) fn session_input_lock(cutex_session_id: &str) -> anyhow::Result<std::sync::Arc<cutex::management::v2::session_coordination::OperationLane>> {
    cutex::management::v2::user_input::session_input_lock(cutex_session_id)
}

#[cfg(test)]
mod control_load_tests {
    include!("control_load_tests.rs");
}

pub(super) mod automatic_flush {
    include!("automatic_flush.rs");
}

#[cfg(test)]
mod reservation_tests {
    include!("reservation_tests.rs");
}

#[cfg(test)]
mod control_read_queue_tests {
    include!("control_read_queue_tests.rs");
}

#[cfg(test)]
mod tests {
    include!("app_server_user_input/image_tests.rs");
    include!("app_server_user_input/owner_sink_tests.rs");
    include!("app_server_user_input/owner_carry_retry_tests.rs");
    include!("app_server_user_input/read_note_tests.rs");
    include!("app_server_user_input/merge_resend_tests.rs");
    mod ingress_claim { include!("app_server_user_input/ingress_claim_tests.rs"); }
    use super::*;
    use cutex::management::v2::user_input::UserInputOrigin;
    use cutex::management::v2::user_input::UserInputOriginKind;
    use cutex::management::v2::user_input::UserInputRepository;

    #[test]
    fn claude_gate_refusals_are_recognized_for_owner_input_only() {
        assert!(is_claude_gate_refusal(&json!({"code": -32009,
            "message": "queue paused without a terminal failed/interrupted turn; inspect the runtime"})));
        assert!(is_claude_gate_refusal(&json!({"code": -32009, "message": "interruption gate is closed; resume before retry"})));
        assert!(!is_claude_gate_refusal(&json!({"code": -32009, "message": "thread busy; use claude/input/submit",
            "data": {"reason": "threadBusy"}})));
        assert!(!is_claude_gate_refusal(&json!({"code": -32011, "message": "queue paused"})));
        let mut command = queue_command("cutex.s", "c");
        assert!(owner_reopens_gate(&command));
        // r290 P1: a shared-access user's input (any origin) never reopens it.
        cutex::management::users::set_current_principal(Some(cutex::management::users::Principal::User {
            id: "u-000000000001".into(), name: "Shared".into(), grant: Default::default() }));
        assert!(!owner_reopens_gate(&command));
        cutex::management::users::set_current_principal(Some(cutex::management::users::Principal::Owner));
        assert!(owner_reopens_gate(&command));
        cutex::management::users::set_current_principal(None);
        command.params.origin.kind = UserInputOriginKind::AgentBus;
        assert!(!owner_reopens_gate(&command));
    }

    /// r290 P1: the Claude resume path (reopen the closed input gate, then
    /// send again) is the owner's only: a shared-access user's message, an
    /// unproven held record (run as pending) or an Agent Bus delivery keeps
    /// the refusal.
    #[test]
    fn claude_resume_path_reopens_the_gate_for_the_owner_only() {
        use cutex::management::users::{set_current_principal, Principal};
        let refused = json!({"error": {"code": -32009, "message": "interruption gate is closed; resume before retry"}});
        let claude = |_: &str| true;
        let mut command = queue_command("cutex.claude-resume", "c");
        set_current_principal(None);
        assert!(reopens_claude_gate(&command, "turn/start", &refused, claude), "local owner");
        set_current_principal(Some(Principal::Owner));
        assert!(reopens_claude_gate(&command, "turn/start", &refused, claude), "owner device");
        assert!(!reopens_claude_gate(&command, "turn/steer", &refused, claude), "only turn/start");
        assert!(!reopens_claude_gate(&command, "turn/start", &json!({"error": {"code": -32011, "message": "queue paused"}}), claude));
        assert!(!reopens_claude_gate(&command, "turn/start", &refused, |_: &str| false), "no Claude gate on other runtimes");
        for principal in [
            Principal::User { id: "u-000000000001".into(), name: "Collaborator".into(), grant: Default::default() },
            Principal::Pending,
        ] {
            set_current_principal(Some(principal.clone()));
            assert!(!reopens_claude_gate(&command, "turn/start", &refused, claude), "{principal:?}");
        }
        set_current_principal(Some(Principal::Owner));
        command.params.origin.kind = UserInputOriginKind::AgentBus;
        assert!(!reopens_claude_gate(&command, "turn/start", &refused, claude), "agent delivery");
        set_current_principal(None);
    }

    #[test]
    fn native_thread_history_correlates_user_client_message_id() {
        let thread = serde_json::json!({
            "thread": {
                "turns": [
                    {
                        "id": "turn-1",
                        "status": "completed",
                        "items": [
                            {
                                "type": "userMessage",
                                "id": "item-1",
                                "clientId": "message-1",
                                "content": [{"type": "text", "text": "hello"}]
                            }
                        ]
                    },
                    {
                        "id": "turn-2",
                        "status": "inProgress",
                        "items": []
                    }
                ]
            }
        });

        assert_eq!(
            client_message_turn_id(&thread, "message-1").as_deref(),
            Some("turn-1")
        );
        assert_eq!(
            active_turn_id_from_thread(&thread).as_deref(),
            Some("turn-2")
        );
        assert!(client_message_turn_id(&thread, "missing").is_none());
    }

    #[test]
    fn explicit_queue_is_durable_while_app_server_is_offline() {
        let (root, repository) = queue_repository("offline-user-input-queue");
        let command = UserInputSubmitCommand {
            management_request_id: "management-offline-queue-1".to_string(),
            cutex_session_id: "cutex.offline-queue".to_string(),
            thread_id: "thread-offline-queue".to_string(),
            params: cutex::management::v2::user_input::UserInputSubmitParams {
                interrupt_send: None,
                join_delegation: None,
                client_user_message_id: "client-offline-queue-1".to_string(),
                origin: UserInputOrigin {
                    kind: UserInputOriginKind::Android,
                    client_id: "integration-phone".to_string(),
                },
                strategy: UserInputStrategy::Queue,
                input: vec![json!({
                    "type": "text",
                    "text": "queue while offline",
                    "text_elements": []
                })],
                expected_turn_id: None,
            },
        };

        let execution = submit_v2_with_repository(
            command,
            &repository,
            |_, _| None,
            |_, _| anyhow::bail!("app-server is offline"),
            |_, _, _, _| panic!("an explicit queue never reaches the native runtime"),
            no_flush,
        )
        .expect("explicit queue must not require app-server state");

        assert_eq!(execution.disposition, UserInputDisposition::Queued);
        assert!(!execution.app_server_accepted);
        assert_eq!(execution.turn_id, None);
        assert!(execution.queue.is_some());
        let (revision, items) = repository
            .list("cutex.offline-queue")
            .expect("read durable queue");
        assert_eq!(revision, 1);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].client_user_message_id, "client-offline-queue-1");
        drop(repository);
        std::fs::remove_dir_all(root).expect("remove user-input repository");
    }

    #[test]
    fn busy_claude_adapter_keeps_the_input_in_the_management_queue() {
        let (root, repository) = queue_repository("busy-user-input-queue");
        let command = |client: &str| UserInputSubmitCommand {
            management_request_id: format!("management-{client}"),
            cutex_session_id: "cutex.busy-claude".to_string(),
            thread_id: "thread-busy".to_string(),
            params: cutex::management::v2::user_input::UserInputSubmitParams {
                interrupt_send: None,
                join_delegation: None,
                client_user_message_id: client.to_string(),
                origin: UserInputOrigin {
                    kind: UserInputOriginKind::Other,
                    client_id: "desktop".to_string(),
                },
                strategy: UserInputStrategy::Auto,
                input: vec![json!({"type": "text", "text": "hello", "text_elements": []})],
                expected_turn_id: None,
            },
        };
        let idle = |_: &str, _: &str| Ok(json!({"thread": {"id": "thread-busy", "turns": []}}));
        let native_error = |reason: &str| UserInputExecutionError {
            stage: "native_request".to_string(),
            code: "native_request_failed".to_string(),
            message: "thread busy".to_string(),
            retryable: false,
            details: json!({"nativeError": {"code": -32009, "message": "thread busy", "data": {"reason": reason}}}),
            outcome_unknown: false,
        };
        let queued = submit_v2_with_repository(command("busy-1"), &repository, |_, _| None, idle, |_, method, _, _| {
            assert_eq!(method, "turn/start");
            Err(native_error("threadBusy"))
        }, no_flush)
        .expect("a busy Claude adapter queues instead of failing");
        assert_eq!(queued.disposition, UserInputDisposition::Queued);
        assert_eq!(repository.list("cutex.busy-claude").unwrap().1.len(), 1);
        // A new idle auto input follows existing admission instead of passing it.
        let behind = submit_v2_with_repository(command("busy-2"), &repository, |_, _| None, idle, never_sent, no_flush).unwrap();
        assert_eq!(behind.disposition, UserInputDisposition::Queued);
        for item in repository.list("cutex.busy-claude").unwrap().1 {
            repository.remove("cutex.busy-claude", &item.queue_id, item.revision).unwrap();
        }
        // Any other native refusal still fails the submit.
        let failed = submit_v2_with_repository(command("busy-3"), &repository, |_, _| None, idle, |_, _, _, _| {
            Err(native_error("somethingElse"))
        }, no_flush)
        .expect_err("other native errors are not queued");
        assert_eq!(failed.code, "native_request_failed");
        assert_eq!(repository.list("cutex.busy-claude").unwrap().1.len(), 0);
        drop(repository);
        std::fs::remove_dir_all(root).expect("remove user-input repository");
    }

    #[test]
    fn new_client_message_routes_from_tracked_turn_without_reading_history() {
        let (root, repository) = queue_repository("fast-submit");
        let command = |client: &str| UserInputSubmitCommand {
            management_request_id: format!("management-{client}"),
            cutex_session_id: "cutex.fast-submit".to_string(),
            thread_id: "thread-fast".to_string(),
            params: cutex::management::v2::user_input::UserInputSubmitParams {
                interrupt_send: None,
                join_delegation: None,
                client_user_message_id: client.to_string(),
                origin: UserInputOrigin {
                    kind: UserInputOriginKind::Other,
                    client_id: "desktop".to_string(),
                },
                strategy: UserInputStrategy::Auto,
                input: vec![json!({"type": "text", "text": "hello", "text_elements": []})],
                expected_turn_id: None,
            },
        };
        let ok = |method: &str, disposition| UserInputSubmitExecution {
            join_refusal: None, queued_reason: None,
            disposition,
            app_server_accepted: true,
            native_request_id: None,
            native_method: Some(method.to_string()),
            turn_id: Some("turn-x".to_string()),
            queue: None,
            queue_paused: false, passive_notes: None,
        };
        let no_history = |_: &str, _: &str| -> anyhow::Result<Value> {
            panic!("a new clientUserMessageId must not read the native history")
        };
        // Idle runtime: turn/start without a thread read.
        let started = submit_v2_with_repository(
            command("fast-1"),
            &repository,
            |_, _| Some(None),
            no_history,
            |_, method, _, disposition| Ok(ok(method, disposition)),
            no_flush,
        )
        .expect("fast start");
        assert_eq!(started.disposition, UserInputDisposition::Started);
        // Running turn: steer with the tracked turn id.
        let steered = submit_v2_with_repository(
            command("fast-2"),
            &repository,
            |_, _| Some(Some("turn-live".to_string())),
            no_history,
            |_, method, params, disposition| {
                assert_eq!(method, "turn/steer");
                assert_eq!(params["expectedTurnId"], "turn-live");
                Ok(ok(method, disposition))
            },
            no_flush,
        )
        .expect("fast steer");
        assert_eq!(steered.disposition, UserInputDisposition::Steered);
        // Stale tracked turn: the refused steer refreshes active-turn state.
        let reads = std::cell::Cell::new(0);
        let fallback = submit_v2_with_repository(
            command("fast-3"),
            &repository,
            |_, _| Some(Some("turn-gone".to_string())),
            |_, _| {
                reads.set(reads.get() + 1);
                Ok(json!({"thread": {"id": "thread-fast", "turns": []}}))
            },
            |_, method, _, disposition| {
                if method == "turn/steer" {
                    return Err(UserInputExecutionError {
                        stage: "native_request".to_string(),
                        code: "native_request_failed".to_string(),
                        message: "no active turn".to_string(),
                        retryable: false,
                        details: json!({}),
                        outcome_unknown: false,
                    });
                }
                Ok(ok(method, disposition))
            },
            no_flush,
        )
        .expect("fallback start");
        assert_eq!(fallback.disposition, UserInputDisposition::Started);
        assert_eq!(reads.get(), 1);
        // A repeated clientUserMessageId always consults the history (dedupe).
        let deduplicated = submit_v2_with_repository(
            command("fast-1"),
            &repository,
            |_, _| Some(None),
            |_, _| {
                Ok(json!({"thread": {"id": "thread-fast", "turns": [{
                    "id": "turn-1",
                    "status": "completed",
                    "items": [{"type": "userMessage", "id": "i", "clientId": "fast-1", "content": []}]
                }]}}))
            },
            |_, _, _, _| panic!("a deduplicated submit sends nothing"),
            no_flush,
        )
        .expect("dedupe");
        assert_eq!(deduplicated.disposition, UserInputDisposition::Deduplicated);
        assert_eq!(deduplicated.turn_id.as_deref(), Some("turn-1"));
        drop(repository);
        std::fs::remove_dir_all(root).expect("remove user-input repository");
    }

    #[test]
    fn missing_tracking_routes_new_input_with_only_a_turn_summary() {
        for active in [None, Some("turn-live".to_string())] {
            let (root, repository) = queue_repository("summary-new");
            let reads = std::cell::Cell::new(0);
            let result = super::submit_v2_with_repository_and_image_settings(
                retry_command("cutex.summary-new", "request-1"), &repository, ImageInputSettings::default(),
                |_, _| None,
                |_, _| { reads.set(reads.get() + 1); Ok(active.clone()) },
                no_history,
                |command, method, params, disposition| {
                    assert_eq!(method, if active.is_some() { "turn/steer" } else { "turn/start" });
                    assert_eq!(params.get("expectedTurnId").and_then(Value::as_str), active.as_deref());
                    accepted("turn-result")(command, method, params, disposition)
                }, no_flush,
            ).unwrap();
            assert!(result.app_server_accepted);
            assert_eq!(reads.get(), 1);
            drop(repository);
            std::fs::remove_dir_all(root).unwrap();
        }
    }

    #[test]
    fn ingress_registration_skips_history_only_while_input_has_no_prior_attempt() {
        let name = "ingress_registration_skips_history_only_while_input_has_no_prior_attempt";
        if test_runs_in_private_home(name) { return; }
        for (proof, unresolved) in [(true, false), (false, false), (true, true)] {
            let (root, repository) = queue_repository("ingress-registration");
            let command = retry_command("cutex.ingress-registration", "request");
            let session = &command.cutex_session_id;
            let id = &command.params.client_user_message_id;
            assert_eq!(repository.register_identity(session, &command.params).unwrap(), ClientIdentityDecision::New);
            if unresolved {
                let delivery = InputDelivery::Unknown {
                    thread_id: command.thread_id.clone(),
                    since: Utc::now().to_rfc3339(),
                };
                assert!(repository.set_delivery(session, id, None, Some(delivery)).unwrap());
            }
            let reads = std::cell::Cell::new(0);
            let result = cutex::management::v2::user_input::with_owner_submit_registration(proof, command, |command| {
                super::submit_v2_with_repository_and_image_settings(
                    command, &repository, ImageInputSettings::default(),
                    |_, _| Some(None),
                    |_, _| panic!("the tracked turn is current"),
                    |_, _| {
                        reads.set(reads.get() + 1);
                        idle_thread("", "")
                    },
                    |command, method, params, disposition| {
                        assert!(!unresolved, "C-010 must retain the unresolved send");
                        accepted("new-turn")(command, method, params, disposition)
                    },
                    no_flush,
                )
            });
            assert_eq!(reads.get(), usize::from(!proof || unresolved));
            if unresolved {
                assert_eq!(result.unwrap_err().code, "user_input_in_progress");
            } else {
                assert!(result.unwrap().app_server_accepted);
            }
            drop(repository);
            std::fs::remove_dir_all(root).unwrap();
        }
    }

    #[test]
    fn tracked_turn_refusal_refreshes_summary_but_unknown_outcome_never_retries() {
        if test_runs_in_private_home("tracked_turn_refusal_refreshes_summary_but_unknown_outcome_never_retries") { return; }
        for unknown in [false, true] {
            let (root, repository) = queue_repository("summary-refusal");
            let reads = std::cell::Cell::new(0);
            let sends = std::cell::Cell::new(0);
            let result = super::submit_v2_with_repository_and_image_settings(
                retry_command("cutex.summary-refusal", "request-1"), &repository, ImageInputSettings::default(),
                |_, _| Some(Some("turn-stale".into())),
                |_, _| { reads.set(reads.get() + 1); Ok(None) },
                no_history,
                |command, method, params, disposition| {
                    sends.set(sends.get() + 1);
                    if sends.get() == 1 {
                        assert_eq!(method, "turn/steer");
                        assert_eq!(params["expectedTurnId"], "turn-stale");
                        return Err(UserInputExecutionError {
                            code: "native_request_failed".into(),
                            outcome_unknown: unknown,
                            ..outcome_unknown_error()
                        });
                    }
                    assert_eq!(method, "turn/start");
                    accepted("turn-fresh")(command, method, params, disposition)
                }, no_flush,
            );
            if unknown {
                assert!(result.unwrap_err().outcome_unknown);
                assert_eq!((reads.get(), sends.get()), (0, 1));
                // A repeated ID must still check history and respect the
                // durable unknown reservation, even if tracking says idle.
                let retry = super::submit_v2_with_repository_and_image_settings(
                    retry_command("cutex.summary-refusal", "request-2"), &repository, ImageInputSettings::default(),
                    |_, _| Some(None),
                    |_, _| panic!("C-010 requires history for an existing identity"),
                    thread_with(json!([])), never_sent, no_flush,
                ).unwrap_err();
                assert_eq!(retry.code, "user_input_in_progress");
            } else {
                assert_eq!(result.unwrap().disposition, UserInputDisposition::Started);
                assert_eq!((reads.get(), sends.get()), (1, 2));
            }
            drop(repository);
            std::fs::remove_dir_all(root).unwrap();
        }
    }

    #[test]
    fn fresh_summary_preserves_expected_turn_conflicts_and_offline_queue() {
        for queue in [false, true] {
            let (root, repository) = queue_repository("summary-guards");
            let mut command = retry_command("cutex.summary-guards", "request-1");
            if queue {
                command.params.strategy = UserInputStrategy::Queue;
            } else {
                command.params.expected_turn_id = Some("turn-expected".into());
            }
            let result = super::submit_v2_with_repository_and_image_settings(
                command, &repository, ImageInputSettings::default(),
                |_, _| None,
                |_, _| if queue { anyhow::bail!("offline") } else { Ok(None) },
                no_history, never_sent, no_flush,
            );
            if queue {
                assert_eq!(result.unwrap().disposition, UserInputDisposition::Queued);
            } else {
                assert_eq!(result.unwrap_err().code, "turn_conflict");
            }
            drop(repository);
            std::fs::remove_dir_all(root).unwrap();
        }
    }

    fn submit_v2_with_repository(
        command: UserInputSubmitCommand,
        repository: &UserInputRepository,
        tracked_active_turn: impl Fn(&str, &str) -> Option<Option<String>>,
        read_native_thread: impl Fn(&str, &str) -> anyhow::Result<Value>,
        send_native_raw: impl Fn(&UserInputSubmitCommand, &str, Value, UserInputDisposition)
            -> Result<UserInputSubmitExecution, UserInputExecutionError>,
        flush_ahead: impl Fn(&str, Option<&str>) -> anyhow::Result<bool>,
    ) -> Result<UserInputSubmitExecution, UserInputExecutionError> {
        super::submit_v2_with_repository_and_image_settings(
            command, repository, ImageInputSettings::default(), tracked_active_turn,
            |session, thread| read_native_thread(session, thread)
                .map(|snapshot| active_turn_id_from_thread(&snapshot)),
            &read_native_thread, send_native_raw, flush_ahead,
        )
    }

    fn no_flush(_: &str, _: Option<&str>) -> anyhow::Result<bool> {
        Ok(false)
    }

    pub(super) fn test_runs_in_private_home(name: &str) -> bool {
        const CHILD: &str = "CUTEX_OWNER_INPUT_TEST_CHILD";
        if std::env::var(CHILD).ok().as_deref() == Some(name) { return false; }
        // Under the shared env lock: an IsolatedTestHome swaps CUTEX_TEST_PRIVATE_HOME for the
        // process while it lives and deletes that dir on drop (a root made in it would vanish).
        let parent = {
            let _env = crate::cli_app::test_home::environment_lock().lock().expect("shared test environment lock is infallible");
            std::env::var_os("CUTEX_TEST_PRIVATE_HOME").map(std::path::PathBuf::from)
                .expect("owner input tests require the private test home")
        };
        let root = parent.join(format!("owner-input-{}", uuid::Uuid::new_v4()));
        cutex::profiles::materialize::create_private_dir_all(&root).unwrap();
        std::fs::write(root.join(".cutex-test-private-home"), b"owner input isolated test\n").unwrap();
        // Nested cases such as tests::ingress_claim keep the tests prefix.
        // Only the two sibling modules live directly under app_server_user_input.
        let test = if name.starts_with("reservation_tests::")
            || name.starts_with("control_read_queue_tests::") {
            format!("cli_app::app_server_user_input::{name}")
        } else {
            format!("cli_app::app_server_user_input::tests::{name}")
        };
        let mut child = std::process::Command::new(std::env::current_exe().unwrap());
        if name.starts_with("held_expiry_") {
            child.env("CUTEX_TEST_LOCK_TRACE_DIR", &root).env_remove("CUTEX_TEST_LOCK_TRACE_PID");
        }
        let result = child
            .args(["--exact", &test, "--include-ignored", "--nocapture"])
            .env("HOME", &root).env_remove("TETHYS_UNE_HOME").env_remove("CUTEX_HOME")
            .env_remove("TETHYS_UNE_TEST_PRIVATE_HOME")
            .env("CUTEX_TEST_PRIVATE_HOME", &root).env(CHILD, name)
            .output().unwrap();
        std::fs::remove_dir_all(root).unwrap();
        let stdout = String::from_utf8_lossy(&result.stdout);
        let stderr = String::from_utf8_lossy(&result.stderr);
        assert!(result.status.success() && stdout.lines().any(|line|
            line.starts_with("test result: ok. 1 passed; 0 failed; 0 ignored;")),
            "isolated owner input test did not pass exactly once: {name}\n{stdout}\n{stderr}");
        true
    }

    fn queue_repository(name: &str) -> (std::path::PathBuf, UserInputRepository) {
        // Even with a private repository, owner_gate probes default sessions
        // and ask_lease_held probes the default management database. A lib
        // test may have left either WAL cold. Keep idle readers, never a
        // transaction or admission result. The Mutex only provides Sync.
        type RevisionProbe = Box<dyn Fn() -> anyhow::Result<u64> + Send>;
        type Readers = (Option<RevisionProbe>, Option<rusqlite::Connection>);
        static WAL: std::sync::OnceLock<Mutex<Readers>> = std::sync::OnceLock::new();
        WAL.get_or_init(|| {
            let sessions = cutex::session::store::keep_management_wal_open()
                .expect("open inherited session WAL")
                .map(|probe| Box::new(probe) as RevisionProbe);
            let path = cutex::config::paths::runtime_dir().unwrap()
                .join("management-v2/management-state.sqlite3");
            let asks = path.try_exists().unwrap().then(|| {
                use rusqlite::{Connection, OpenFlags};
                let reader = Connection::open_with_flags(path,
                    OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NOFOLLOW).unwrap();
                reader.busy_timeout(std::time::Duration::ZERO).unwrap();
                // Opening alone does not attach the WAL. Do not create Ask rows.
                reader.pragma_query_value(None, "user_version", |r| r.get::<_, i64>(0)).unwrap();
                reader
            });
            Mutex::new((sessions, asks))
        });
        let root = std::env::temp_dir().join(format!("cutex-v2-{name}-{}", uuid::Uuid::new_v4()));
        let repository = UserInputRepository::open(&root).expect("open user-input repository");
        (root, repository)
    }

    #[test]
    fn queue_fixture_keeps_inherited_wal_open_and_observes_new_migrations() {
        if test_runs_in_private_home("queue_fixture_keeps_inherited_wal_open_and_observes_new_migrations") { return; }
        use cutex::asks::pause_admission::{Gate, owner_gate};
        use cutex::session::store::{cutex_sessions_path, session_database_path, update_session_row};

        let (session, _) = claude_image_session();
        let path = cutex_sessions_path().unwrap();
        let (root, repository) = queue_repository("inherited-wal");
        let gate = || owner_gate(&repository.ask_store(), &session).unwrap();
        assert_eq!(gate(), Gate::Open);
        for migration in [Some(uuid::Uuid::new_v4()), None] {
            update_session_row(&path, &session, |record| {
                record.workspace_migration_id = migration;
                Ok(())
            }).unwrap().expect("fixture session");
            assert!(session_database_path(&path).with_extension("sqlite3-wal").exists());
            assert_eq!(gate(), if migration.is_some() { Gate::Deferred } else { Gate::Open });
        }
        drop(repository);
        std::fs::remove_dir_all(root).unwrap();
    }

    fn queue_command(session: &str, client: &str) -> UserInputSubmitCommand {
        UserInputSubmitCommand {
            management_request_id: format!("management-{client}"),
            cutex_session_id: session.to_string(),
            thread_id: "thread-q".to_string(),
            params: cutex::management::v2::user_input::UserInputSubmitParams {
                interrupt_send: None,
                join_delegation: None,
                client_user_message_id: client.to_string(),
                origin: UserInputOrigin {
                    kind: UserInputOriginKind::Other,
                    client_id: "desktop".to_string(),
                },
                strategy: UserInputStrategy::Queue,
                input: vec![json!({"type": "text", "text": client, "text_elements": []})],
                expected_turn_id: None,
            },
        }
    }

    // A verified Bus snapshot bypasses the file lock. Force a real locked
    // fallback only in a marked private host, restoring verification before
    // releasing the writer fence in each test.
    fn hold_private_bus_fallback() -> (rusqlite::Connection, std::fs::File) {
        let home = std::path::PathBuf::from(std::env::var_os("CUTEX_TEST_PRIVATE_HOME").unwrap());
        assert!(home.join(".cutex-test-private-home").is_file());
        let db = cutex::config::paths::runtime_dir().unwrap()
            .join("management-v2/management-state.sqlite3");
        assert!(db.canonicalize().unwrap().starts_with(home.canonicalize().unwrap()));
        let fixture = rusqlite::Connection::open_with_flags(db, rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE).unwrap();
        assert_eq!(fixture.execute("UPDATE hot_store_meta SET verified=0 WHERE store='agent_bus' AND verified=1", []).unwrap(), 1);
        let path = cutex::config::paths::runtime_dir().unwrap()
            .join("management-v2/agent-bus-message-state.lock");
        let lock = std::fs::OpenOptions::new().read(true).write(true).open(path).unwrap();
        fs2::FileExt::lock_exclusive(&lock).unwrap();
        (fixture, lock)
    }

    #[test]
    fn slow_bus_pause_and_reopened_queue_preserve_native_input_order() {
        const NAME: &str = "slow_bus_pause_and_reopened_queue_preserve_native_input_order";
        const RESTART_ASK: &str = "CUTEX_R334_FIXTURE_RESTART_ASK";
        if test_runs_in_private_home(NAME) { return; }
        let session = "cutex.r334-admission-fixture";
        let _owner_first = cutex::management::v2::input_ledger::pin_enabled(Some(true));
        if let Ok(ask) = std::env::var(RESTART_ASK) {
            check_restarted_queue(session, &ask);
            return;
        }
        let store = cutex::asks::store::AskStore::open_default().unwrap();
        let repository = store.queue_repository().unwrap();
        let ask = admission_ask(&repository, session);
        // Materialize a real Bus store without adding messages to the queue
        // under test. A never-used Bus has no writer lock or verified rows.
        seed_triggering_bus_message("cutex.r334-bus-control", "r334-bus-control");
        repository.admission(session).unwrap();
        let (fixture, lock) = hold_private_bus_fallback();
        let started = Instant::now();
        let (mutated_tx, mutated_rx) = std::sync::mpsc::channel();
        let (projected_tx, projected_rx) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            let queue = &repository;
            scope.spawn(move || {
                for id in ["first", "second"] {
                    let mut input = queue_command(session, id);
                    input.params.strategy = UserInputStrategy::Auto;
                    queue.enqueue(session, &input.thread_id, &input.management_request_id, &input.params).unwrap();
                }
                cutex::asks::agent_pause::pause_in_store(&queue.ask_store(), session, "owner", None, Utc::now()).unwrap();
                mutated_tx.send(started.elapsed()).unwrap();
            });
            scope.spawn(move || {
                projected_tx.send(queue.admission(session)).unwrap();
            });
            let mutated = mutated_rx.recv_timeout(Duration::from_secs(2));
            let projection_blocked = projected_rx.recv_timeout(Duration::from_millis(350)).is_err();
            assert_eq!(fixture.execute("UPDATE hot_store_meta SET verified=1 WHERE store='agent_bus' AND verified=0", []).unwrap(), 1);
            fs2::FileExt::unlock(&lock).unwrap();
            let mutated = mutated.expect("numbered enqueue and pause must finish while Bus remains locked");
            assert!(projection_blocked, "the full projection is the blocked control");
            projected_rx.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
            eprintln!("admission lock fixture: numbered_queue_and_pause_ms={} bus_control_ms={}",
                mutated.as_millis(), started.elapsed().as_millis());
        });
        let sending = InputDelivery::Sending { thread_id: "thread-q".into(), since: Utc::now().to_rfc3339() };
        assert!(repository.set_delivery(session, "first", None, Some(sending)).unwrap());
        drop(repository);
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", &format!("cli_app::app_server_user_input::tests::{NAME}"), "--nocapture", "--test-threads=1"])
            .env(RESTART_ASK, ask)
            .status().unwrap();
        assert!(child.success(), "the restarted queue must reconcile the native receipt");
    }

    fn check_restarted_queue(session: &str, ask: &str) {
        let reopened = cutex::asks::store::AskStore::open_default().unwrap().queue_repository().unwrap();
        assert!(matches!(reopened.delivery(session, "first").unwrap(),
            Some(InputDelivery::Sending { thread_id, .. }) if thread_id == "thread-q"));
        let sent = std::cell::RefCell::new(Vec::new());
        let events = std::cell::RefCell::new(Vec::new());
        let history = |_: &str, _: &str| Ok(json!({"thread":{"turns":[
            {"id":"turn-first","status":"completed","items":[{"type":"userMessage","clientId":"first"}]}
        ]}}));
        let flush = |read: fn(&str, &str) -> anyhow::Result<Value>| {
            flush_queued_locked(session, false, &reopened, None, read, recording_sender(&sent), recording_events(&events))
        };
        assert!(!flush(idle_thread).unwrap());
        assert!(sent.borrow().is_empty());
        cutex::asks::agent_pause::resume_in_store(&reopened.ask_store(), session).unwrap();
        assert!(!flush(idle_thread).unwrap(), "absence cannot release an unresolved queue send");
        assert!(sent.borrow().is_empty());
        assert!(flush(history).unwrap());
        assert_eq!(*sent.borrow(), ["turn/start second"]);
        assert!(reopened.list(session).unwrap().1.is_empty());
        assert!(reopened.ask_store().snapshot().unwrap().asks[ask].attempts.is_empty());
    }

    #[test]
    fn owner_queue_drains_in_order_after_a_slow_receipt_probe_releases_the_lane() {
        let (root, repository) = queue_repository("receipt-lane-queue-drain");
        let session = format!("cutex.probe-drain-{}", uuid::Uuid::new_v4());
        for id in ["first", "second", "third"] {
            let command = queue_command(&session, id);
            repository.enqueue(&session, &command.thread_id, &command.management_request_id, &command.params).unwrap();
        }

        let lane = session_input_lock(&session).unwrap();
        let (ready, blocked) = std::sync::mpsc::channel();
        let elapsed = std::thread::scope(|scope| {
            let probe = scope.spawn(|| {
                let _held = lane.reserve().unwrap();
                ready.send(()).unwrap();
                std::thread::sleep(Duration::from_millis(250));
            });
            blocked.recv_timeout(Duration::from_secs(5)).unwrap();
            let turn_ended = Instant::now();
            let mut first_ack = None;
            let sent = std::cell::RefCell::new(Vec::new());
            let events = std::cell::RefCell::new(Vec::new());
            for _ in 0..3 {
                let _flush = lane.reserve().unwrap();
                assert!(flush_queued_locked(
                    &session, false, &repository, None, idle_thread,
                    recording_sender(&sent), recording_events(&events),
                ).unwrap());
                first_ack.get_or_insert_with(|| turn_ended.elapsed());
            }
            let _flush = lane.reserve().unwrap();
            assert!(!flush_queued_locked(
                &session, false, &repository, None, idle_thread,
                recording_sender(&sent), recording_events(&events),
            ).unwrap());
            assert_eq!(sent.into_inner(), ["turn/start first", "turn/start second", "turn/start third"]);
            assert!(repository.list(&session).unwrap().1.is_empty());
            probe.join().unwrap();
            first_ack.unwrap()
        });
        eprintln!("owner-queue-slow-probe first_ack_ms={}", elapsed.as_millis());
        assert!(elapsed < Duration::from_secs(5));
        drop(repository);
        let _ = std::fs::remove_dir_all(root);
    }

    fn idle_thread(_: &str, _: &str) -> anyhow::Result<Value> {
        Ok(json!({"thread": {"id": "thread-q", "turns": []}}))
    }

    fn no_history(_: &str, _: &str) -> anyhow::Result<Value> {
        panic!("a new clientUserMessageId on a tracked thread reads no history")
    }

    fn never_sent(
        _: &UserInputSubmitCommand,
        method: &str,
        _: Value,
        _: UserInputDisposition,
    ) -> Result<UserInputSubmitExecution, UserInputExecutionError> {
        panic!("nothing may reach the native runtime ({method})")
    }

    /// Records each native request as `method clientUserMessageId`.
    fn recording_sender(
        sent: &std::cell::RefCell<Vec<String>>,
    ) -> impl Fn(
        &UserInputSubmitCommand,
        &str,
        Value,
        UserInputDisposition,
    ) -> Result<UserInputSubmitExecution, UserInputExecutionError>
           + '_ {
        move |command, method, params, disposition| {
            assert_eq!(params["clientUserMessageId"], json!(command.params.client_user_message_id));
            sent.borrow_mut()
                .push(format!("{method} {}", command.params.client_user_message_id));
            Ok(UserInputSubmitExecution {
                join_refusal: None, queued_reason: None,
                disposition,
                app_server_accepted: true,
                native_request_id: None,
                native_method: Some(method.to_string()),
                turn_id: Some("turn-new".to_string()),
                queue: None,
                queue_paused: false, passive_notes: None,
            })
        }
    }

    fn recording_events(
        events: &std::cell::RefCell<Vec<String>>,
    ) -> impl Fn(&str, EventCorrelation, &str, Value) -> anyhow::Result<()> + '_ {
        move |_, _, method, _| {
            events.borrow_mut().push(method.to_string());
            Ok(())
        }
    }

    fn clients(repository: &UserInputRepository, session: &str) -> Vec<String> {
        repository
            .list(session)
            .expect("list queue")
            .1
            .into_iter()
            .map(|item| item.client_user_message_id)
            .collect()
    }

    #[test]
    fn queue_on_an_idle_unpaused_agent_starts_at_once() {
        let (root, repository) = queue_repository("queue-idle-start");
        let session = "cutex.queue-idle-start";
        let sent = std::cell::RefCell::new(Vec::new());
        // Runtime tracks the thread as idle.
        let started = submit_v2_with_repository(
            queue_command(session, "idle-1"),
            &repository,
            |_, _| Some(None),
            no_history,
            recording_sender(&sent),
            no_flush,
        )
        .expect("queue on idle");
        assert_eq!(started.disposition, UserInputDisposition::Started);
        assert!(started.queue.is_none());
        // Not tracked, but the thread read shows no running turn.
        let read = submit_v2_with_repository(
            queue_command(session, "idle-2"),
            &repository,
            |_, _| None,
            idle_thread,
            recording_sender(&sent),
            no_flush,
        )
        .expect("queue on idle after a thread read");
        assert_eq!(read.disposition, UserInputDisposition::Started);
        assert_eq!(*sent.borrow(), ["turn/start idle-1", "turn/start idle-2"]);
        assert!(clients(&repository, session).is_empty());
        drop(repository);
        std::fs::remove_dir_all(root).expect("remove user-input repository");
    }

    #[test]
    fn queue_steer_routes_original_identity_and_records_delivery() {
        let (root, repository) = queue_repository("queue-steer-routes");
        for active in [Some("turn-running".to_string()), None] {
            let client = if active.is_some() {
                "busy"
            } else {
                "idle-claude"
            };
            let command = queue_command("queue-steer-routes", client);
            repository
                .enqueue(
                    &command.cutex_session_id,
                    &command.thread_id,
                    &command.management_request_id,
                    &command.params,
                )
                .unwrap();
            let execution = steer_queued_with_repository(
                &command,
                true,
                &repository,
                active.clone(),
                false,
                || {
                    assert!(active.is_some(), "idle start never checks steer capability");
                    true
                },
                |sent, method, params, disposition| {
                    assert_eq!(sent.params.origin, command.params.origin);
                    assert_eq!(params["input"], json!(command.params.input));
                    assert_eq!(params["clientUserMessageId"], client);
                    if let Some(active) = &active {
                        assert_eq!(method, "turn/steer");
                        assert_eq!(params["expectedTurnId"], *active);
                        assert_eq!(disposition, UserInputDisposition::Steered);
                    } else {
                        assert_eq!(method, "turn/start");
                        assert!(params.get("expectedTurnId").is_none());
                        assert_eq!(disposition, UserInputDisposition::Started);
                    }
                    accepted("turn-running")(sent, method, params, disposition)
                },
            )
            .unwrap();
            assert!(execution.app_server_accepted);
            assert!(matches!(
                repository
                    .delivery(&command.cutex_session_id, client)
                    .unwrap(),
                Some(InputDelivery::Accepted { .. })
            ));
        }
        drop(repository);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn final_sending_reservation_holds_project_pause_without_native_call_or_identity_loss() {
        use cutex::asks::{project_control as p,routing_policy::{RoutingContext,RoutingActor}};
        let (root,repository)=queue_repository("project-pause-final-sending");
        let command=queue_command("cutex.pause-final-owner","original-client");
        repository.enqueue(&command.cutex_session_id,&command.thread_id,&command.management_request_id,&command.params).unwrap();
        repository.ask_store().with_state(|state|{
            let ctx=RoutingContext{project_id:"paused-project".into(),authority_epoch:0,current_director:None,actor:RoutingActor::Owner,operator_may_route:false};
            p::pause(state,&ctx,&p::PauseRequest{action_id:"pause".into(),expected_epoch:0,mode:p::Mode::AfterTurn,scope:p::Scope::Members, note: None },
                &p::Membership{revision:0,members:[command.cutex_session_id.clone()].into(),excluded:Default::default()},"test-host",Utc::now()).unwrap();
        }).unwrap();
        let error=send_recorded(&repository,&|_,_,_,_|panic!("paused owner input must not reach native"),&command,
            "turn/start",json!({}),UserInputDisposition::Started).unwrap_err();
        assert_eq!(error.details["reason"],"agentPaused");
        assert!(repository.delivery(&command.cutex_session_id,&command.params.client_user_message_id).unwrap().is_none());
        assert_eq!(repository.list(&command.cutex_session_id).unwrap().1[0].client_user_message_id,"original-client");
        drop(repository);
        let _=std::fs::remove_dir_all(root);
    }

    #[test]
    fn known_refusal_then_project_pause_blocks_retry_and_clears_only_own_sending() {
        use cutex::asks::{project_control as p,routing_policy::{RoutingContext,RoutingActor}};
        let (root,repository)=queue_repository("late-retry-pause");
        let command=queue_command("cutex.late-retry-owner","same-owner-client");
        repository.enqueue(&command.cutex_session_id,&command.thread_id,&command.management_request_id,&command.params).unwrap();
        let calls=std::cell::Cell::new(0);
        let result=send_recorded(&repository,&|_,_,_,_|{
            calls.set(calls.get()+1); // first native request definitely refused
            repository.ask_store().with_state(|s|{
                let ctx=RoutingContext{project_id:"late-retry".into(),authority_epoch:0,current_director:None,actor:RoutingActor::Owner,operator_may_route:false};
                p::pause(s,&ctx,&p::PauseRequest{action_id:"pause".into(),expected_epoch:0,mode:p::Mode::AfterTurn,scope:p::Scope::Members, note: None },
                    &p::Membership{revision:0,members:[command.cutex_session_id.clone()].into(),excluded:Default::default()},"test-host",Utc::now()).unwrap();
            }).unwrap();
            ensure_native_input_open(&repository,&command.cutex_session_id)?;
            calls.set(calls.get()+1);panic!("late pause allowed retry/reopen")
        },&command,"turn/start",json!({}),UserInputDisposition::Started).unwrap_err();
        assert_eq!(result.details["reason"],"agentPaused");assert!(!result.outcome_unknown);
        assert_eq!(calls.get(),1);
        assert!(repository.delivery(&command.cutex_session_id,&command.params.client_user_message_id).unwrap().is_none());
        let items=repository.list(&command.cutex_session_id).unwrap().1;
        assert_eq!(items.len(),1);assert_eq!(items[0].client_user_message_id,command.params.client_user_message_id);
        drop(repository);
        let _=std::fs::remove_dir_all(root);
    }

    #[test]
    fn lifecycle_contention_allows_final_sending_without_fake_pause() {
        if test_runs_in_private_home("lifecycle_contention_allows_final_sending_without_fake_pause") { return; }
        let (root, repository) = queue_repository("lifecycle-final-sending");
        let command = queue_command("cutex.lifecycle-owner", "original-client");
        let session = &command.cutex_session_id;
        repository.enqueue(session, &command.thread_id, &command.management_request_id, &command.params).unwrap();
        let (release, holder) = hold_host_fence();
        send_recorded(&repository, &|command, _, _, _| Ok(started(command)), &command,
            "turn/start", json!({}), UserInputDisposition::Started).unwrap();
        assert!(matches!(repository.delivery(session, &command.params.client_user_message_id).unwrap(),
            Some(InputDelivery::Accepted { .. })));
        release.send(()).unwrap();
        holder.join().unwrap();
        assert!(!repository.ask_store().snapshot().unwrap().presence.get(session).is_some_and(|p| p.paused));
        drop(repository);
        let _ = std::fs::remove_dir_all(root);
    }

    /// Another holder of the host authority fence (a lifecycle action) until
    /// the returned sender fires.
    fn hold_host_fence() -> (std::sync::mpsc::Sender<()>, std::thread::JoinHandle<()>) {
        let (held_tx, held_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let holder = std::thread::spawn(move || {
            cutex::asks::pause_admission::acquire_worker_fence().unwrap();
            held_tx.send(()).unwrap();
            let _ = release_rx.recv();
            cutex::asks::pause_admission::release_worker_fence();
        });
        held_rx.recv().unwrap();
        (release_tx, holder)
    }

    fn started(command: &UserInputSubmitCommand) -> UserInputSubmitExecution {
        UserInputSubmitExecution {
            disposition: UserInputDisposition::Started,
            app_server_accepted: true,
            native_request_id: Some(json!(format!("native-{}", command.params.client_user_message_id))),
            native_method: Some("turn/start".into()),
            turn_id: Some(format!("turn-{}", command.params.client_user_message_id)),
            queue: None,
            queue_paused: false, passive_notes: None,
            join_refusal: None,
            queued_reason: None,
        }
    }

    fn auto_command(session: &str, client: &str) -> UserInputSubmitCommand {
        let mut command = queue_command(session, client);
        command.params.strategy = UserInputStrategy::Auto;
        command
    }

    fn seed_triggering_bus_message(session: &str, bus_id: &str) {
        use cutex::agent_bus::{delivery::AgentDeliveryMode, model::{AgentBusEnvelopeKind, AgentBusMessage, AgentMessageKind}};
        use cutex::management::v2::agent_bus_state::{agent_bus_message_repository, AgentBusQueuedMessage};
        let record = cutex::session::model::CutexSessionRecord::new(
            session.into(), None, current_host_name(), std::env::temp_dir().display().to_string(), None,
        ).unwrap();
        cutex::session::store::with_locked_session_rows(&cutex::session::store::cutex_sessions_path().unwrap(), |rows| {
            rows.insert_session(session, record);
            rows.commit()?;
            Ok(())
        }).unwrap();
        let now = Utc::now();
        let content = "next Bus delivery";
        agent_bus_message_repository().unwrap().record_queued(AgentBusQueuedMessage {
            owner_cutex_session_id: session.into(),
            message_id: bus_id.into(),
            from_cutex_session_id: Some("cutex.sender".into()),
            to_cutex_session_id: session.into(),
            from_runtime_agent_id: Some("sender".into()),
            to_runtime_agent_id: Some("recipient".into()),
            delivery_mode: "after_turn".into(),
            content: content.into(),
            queued_at: now,
            canonical_envelope: AgentBusMessage {
                id: bus_id.into(),
                kind: AgentBusEnvelopeKind::Message,
                from: "sender".into(),
                to: "recipient".into(),
                from_cutex_session_id: Some("cutex.sender".into()),
                to_cutex_session_id: Some(session.into()),
                content: content.into(),
                delivery_mode: AgentDeliveryMode::AfterTurn,
                trigger_turn: true,
                created_at_epoch_secs: now.timestamp() as u64,
                sender_kind: AgentMessageKind::Agent,
                display_source: None,
                submit_mode: None,
                control_type: None,
                control_payload: None,
                external_action_id: None,
                external_message_id: None,
            },
            semantic_sha256: cutex::role_revision::sha256_bytes(content.as_bytes()).as_str().into(),
        }).unwrap();
    }

    #[test]
    fn slow_bridge_projection_does_not_block_owner_enqueue_pause_or_delegation() {
        const NAME: &str = "slow_bridge_projection_does_not_block_owner_enqueue_pause_or_delegation";
        if test_runs_in_private_home(NAME) { return; }
        use cutex::asks::pause_admission::{self, Admission};
        use cutex::management::v2::admission;
        let _owner_first = cutex::management::v2::input_ledger::pin_enabled(Some(true));
        let repository = user_input_repository().unwrap();
        let store = repository.ask_store();

        for legacy in [true, false] {
            let session = if legacy { "cutex.bridge-legacy" } else { "cutex.bridge-prepared" };
            let bus_id = if legacy { "legacy-bus" } else { "prepared-bus" };
            seed_triggering_bus_message(session, bus_id);
            assert!(admission::delivery_may_start(session, bus_id).unwrap());

            // A verified WAL snapshot bypasses the writer lock. Temporarily
            // mark only the private fixture's Bus snapshot unverified so both
            // arms enter the locked fallback. Restore it before releasing the lock.
            let (fixture, lock) = hold_private_bus_fallback();
            let (entered_tx, entered_rx) = std::sync::mpsc::channel();
            let (decision_tx, decision_rx) = std::sync::mpsc::channel();
            let (mutation_tx, mutation_rx) = std::sync::mpsc::channel();
            std::thread::scope(|scope| {
                let store = &store;
                scope.spawn(move || {
                    let decision = if legacy {
                        // Control arm uses the former lock boundary.
                        pause_admission::with_state_or(store, Ok(false), |state, _| {
                            entered_tx.send(()).unwrap();
                            let view = repository.admission_with_state(session, state)?;
                            Ok(view.next_step.iter().any(|entry| entry.id == bus_id && entry.eligible))
                        }).and_then(|decision| decision)
                    } else {
                        entered_tx.send(()).unwrap();
                        admission::delivery_may_start(session, bus_id)
                    };
                    decision_tx.send(decision).unwrap();
                });
                let entered = entered_rx.recv_timeout(Duration::from_secs(5));
                let projection_blocked = decision_rx.recv_timeout(Duration::from_millis(100));
                let authority = pause_admission::try_with_authority(|_| Ok(()));
                let started = Instant::now();
                scope.spawn(move || {
                    let input = auto_command(session, "owner-ahead");
                    let owner = repository.enqueue(session, &input.thread_id, &input.management_request_id, &input.params).unwrap();
                    let pause = cutex::asks::agent_pause::pause_in_store(store, session, "owner", None, Utc::now()).unwrap();
                    let ask = admission_ask(repository, session);
                    mutation_tx.send((started.elapsed(), owner, pause, ask)).unwrap();
                });
                let during_hold = mutation_rx.recv_timeout(Duration::from_millis(350));
                assert_eq!(fixture.execute("UPDATE hot_store_meta SET verified=1 WHERE store='agent_bus' AND verified=0", []).unwrap(), 1);
                fs2::FileExt::unlock(&lock).unwrap();

                entered.unwrap();
                assert!(matches!(projection_blocked, Err(std::sync::mpsc::RecvTimeoutError::Timeout)));
                assert_eq!(matches!(authority.unwrap(), Admission::Ready(())), !legacy);
                let finished_during_hold = during_hold.is_ok();
                let (elapsed, owner, _, ask) = during_hold.unwrap_or_else(|_| {
                    mutation_rx.recv_timeout(Duration::from_secs(5)).unwrap()
                });
                let admitted = decision_rx.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
                eprintln!("bridge admission fixture: legacy={legacy} mutations_ms={} elapsed_ms={}",
                    elapsed.as_millis(), started.elapsed().as_millis());
                assert_eq!(finished_during_hold, !legacy);
                assert_eq!(admitted, legacy);
                assert!(store.snapshot().unwrap().asks[&ask].attempts.is_empty());
                assert!(!admission::delivery_may_start(session, bus_id).unwrap(), "pause still holds");
                cutex::asks::agent_pause::resume_in_store(store, session).unwrap();
                assert!(!admission::delivery_may_start(session, bus_id).unwrap(), "waiting owner stays first");
                let QueueEnqueueDecision::Queued(owner) = owner else { panic!("owner was not queued"); };
                repository.remove(session, &owner.queue_id, owner.revision).unwrap().unwrap();
                assert!(admission::delivery_may_start(session, bus_id).unwrap(), "the queued delegation still yields to an eligible ride-along");
            });
        }
    }

    #[test]
    fn held_owner_device_revocation_blocks_worker_delivery() {
        if test_runs_in_private_home("held_owner_device_revocation_blocks_worker_delivery") { return; }
        use cutex::management::v2::owner_held;
        let session = "cutex.held-device";
        let command = auto_command(session, "held-owner");
        let mut held = owner_held::HeldOwnerInput::new(
            session, "held-owner", &command.management_request_id, &command.thread_id,
            json!({"clientUserMessageId":"held-owner","origin":{"kind":"other","clientId":"test"},
                "strategy":"auto","input":[{"type":"text","text":"held"}]}), false, Utc::now(),
        );
        held.sender = Some(serde_json::from_value(json!({
            "tokenId":"revoked-device", "full":true, "interrupt":false
        })).unwrap());
        owner_held::hold(held).unwrap();
        assert!(super::super::owner_admission::admit_one(&|_| panic!("revoked device reached submit")).unwrap());
        assert!(owner_held::find(session, "held-owner").unwrap().is_none());
        assert!(user_input_repository().unwrap().delivery(session, "held-owner").unwrap().is_none());
        assert!(user_input_repository().unwrap().list(session).unwrap().1.is_empty());
    }

    fn finish_held_lock_trace() -> Vec<Value> {
        use std::time::{Duration, Instant};
        let root = std::path::PathBuf::from(std::env::var_os("CUTEX_TEST_LOCK_TRACE_DIR").unwrap());
        let pid = std::process::id();
        std::fs::File::create_new(root.join(format!("stop-{pid}"))).unwrap();
        let deadline = Instant::now() + Duration::from_secs(15);
        let trace = loop {
            let data = std::fs::read_to_string(root.join(format!("{pid}.jsonl"))).unwrap();
            if data.contains("\"event\":\"end\"") && data.ends_with('\n') { break data; }
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(10));
        };
        let rows: Vec<Value> = trace.lines().map(|line| serde_json::from_str(line).unwrap()).collect();
        let end = rows.last().unwrap();
        assert_eq!(end["dropped"], 0);
        assert_eq!(end["released"], end["acquired"]);
        rows
    }

    #[test]
    fn held_queued_restart_worker_skips_offline_route() {
        queued_restart("held_queued_restart_worker_skips_offline_route", false);
    }

    #[test]
    fn held_queued_restart_expiry_never_reports_not_sent() {
        queued_restart("held_queued_restart_expiry_never_reports_not_sent", true);
    }

    fn queued_restart(name: &str, expired: bool) {
        if test_runs_in_private_home(name) { return; }
        use cutex::management::v2::{input_ledger as il, owner_held, repository};
        use super::super::owner_admission::{admit_one, expire_held};
        const CHILD: &str = "CUTEX_TEST_QUEUED_RESTART_SESSION";
        let _enabled = il::pin_enabled(Some(true));
        let id = "offline-restart";
        let Ok(session) = std::env::var(CHILD) else {
            let session = interrupt_send::seed_failed_held_cleanup(id, expired);
            let test = format!("cli_app::app_server_user_input::tests::{name}");
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", &test, "--nocapture"])
                .env(CHILD, session).status().unwrap();
            assert!(status.success());
            return;
        };
        let session = session.as_str();
        let queue = user_input_repository().unwrap();
        let held = owner_held::find(session, id).unwrap().unwrap();
        assert_eq!(held.expired(Utc::now()), expired);
        assert_eq!(clients(queue, session), [id]);
        if expired {
            expire_held();
        } else {
            assert!(admit_one(&|_| panic!("queued owner re-entered the offline route")).unwrap());
        }
        assert!(owner_held::find(session, id).unwrap().is_none());
        assert_eq!(clients(queue, session), [id]);
        let events = repository::management_v2_repository().unwrap().page(repository::ReplayQuery {
            cutex_session_id: Some(session.into()), ..Default::default()
        }).unwrap().events;
        assert!(!events.iter().filter_map(|event| event.cutex.as_ref())
            .any(|event| event.method == "cutex/userInput/failed"));
        let record = il::default_ledger().unwrap().get(session, &[id.into()]).unwrap().records.pop().unwrap();
        assert_eq!(record.state, il::InputState::Waiting);
        assert_eq!(record.reason.as_deref(), Some("agentOffline"));

        // Once online, only the queue may send. A second flush is a no-op.
        let sent = std::cell::RefCell::new(Vec::new());
        let flush = || flush_queued_locked(session, false, queue, None, idle_thread,
            recording_sender(&sent), |_, _, _, _| Ok(())).unwrap();
        assert!(flush());
        assert!(!flush());
        assert_eq!(*sent.borrow(), ["turn/start offline-restart"]);
        assert!(clients(queue, session).is_empty());
    }

    #[test]
    fn held_expiry_snapshot_trace_separates_wait_from_every_acquisition() {
        if test_runs_in_private_home("held_expiry_snapshot_trace_separates_wait_from_every_acquisition") {
            return;
        }
        use cutex::management::v2::owner_held;
        cutex::platform::lock_accounting::runtime::start().unwrap();
        // Cold read takes the snapshot lock twice, then one warm read,
        // one claim try, one diagnostic try and both sides of the wait.
        assert!(owner_held::find("s", "m").unwrap().is_none());
        assert!(!owner_held::any_waiting().unwrap());
        let lane = session_input_lock("s").unwrap();
        let guard = lane.try_lock().unwrap();
        assert!(owner_held::claim_head("s").unwrap().is_none());
        drop(guard);
        assert_eq!(owner_held::claim_diagnostics()["available"], true);
        owner_held::wait_for_work(std::time::Duration::from_millis(100));
        let rows = finish_held_lock_trace();
        let samples: Vec<_> = rows.iter().filter(|row| row["lock"] == "owner_held_snapshot")
            .map(|row| (row["waitNs"].as_u64().unwrap(), row["holdNs"].as_u64().unwrap())).collect();
        eprintln!("held snapshot (wait, hold) ns {samples:?}");
        assert_eq!(samples.len(), 7);
        assert!(samples.iter().all(|(_, hold)| *hold <= 50_000_000));
        assert!(samples.last().unwrap().0 >= 50_000_000, "sleep missing from wait: {samples:?}");
    }

    #[test]
    fn held_expiry_releases_the_lane_during_evidence_and_rechecks_before_removal() {
        if test_runs_in_private_home("held_expiry_releases_the_lane_during_evidence_and_rechecks_before_removal") {
            return;
        }
        use super::super::owner_admission::{expire_held, AFTER_EXPIRY_READ};
        use cutex::management::v2::{input_ledger as il, owner_held};
        use std::time::{Duration, Instant};
        cutex::platform::lock_accounting::runtime::start().unwrap();
        let _enabled = il::pin_enabled(Some(true));
        let session = "cutex.expiry-race";
        let id = "expired";
        let ledger = il::default_ledger().unwrap();
        let input = il::NewInput {
            kind: il::InputKind::Owner,
            sender: il::InputSender {
                kind: il::SenderKind::Owner, id: "owner".into(), name: "owner".into(),
                host: None, cutex_session_id: None,
            },
            intent: il::InputIntent {
                strategy: Some(il::Strategy::Auto), delivery_mode: None, timing: il::Timing::NextStep,
            },
            preview: id.into(), ask_id: None, remote: None,
        };
        ledger.transition(session, id, il::Expect::NEW, il::Next::held("hostBusy").create(input)).unwrap();
        let old = owner_held::HeldOwnerInput::new(
            session, id, "old", "thread", json!({
                "clientUserMessageId": id, "strategy": "auto",
                "origin": {"kind": "other", "clientId": "test"},
                "input": [{"type": "text", "text": "held expiry"}],
            }), false, Utc::now() - chrono::Duration::seconds(61),
        );
        owner_held::hold(old.clone()).unwrap();
        let lane = session_input_lock(session).unwrap();
        let (start, begin) = std::sync::mpsc::channel();
        let (checked, observed) = std::sync::mpsc::channel();
        let control = std::thread::spawn(move || {
            begin.recv_timeout(Duration::from_secs(10)).unwrap();
            let at = Instant::now();
            let first = lane.try_lock();
            checked.send(first.is_ok()).unwrap();
            let _reservation = first.unwrap_or_else(|_| lane.reserve().unwrap());
            at.elapsed()
        });
        let (send, recv) = std::sync::mpsc::channel();
        AFTER_EXPIRY_READ.set(Some(Box::new(move || {
            start.send(()).unwrap();
            send.send(observed.recv_timeout(Duration::from_secs(10)).unwrap()).unwrap();
            std::thread::sleep(Duration::from_millis(150));
        })));
        expire_held();
        let waited = control.join().unwrap();
        eprintln!("held expiry: 150 ms injected C-010 delay, concurrent lane wait {waited:?}");
        assert!(recv.recv().unwrap(), "same-session control blocked during expiry evidence");
        assert_eq!(owner_held::find(session, id).unwrap(), Some(old), "stale pass must defer");
        expire_held();
        assert!(owner_held::find(session, id).unwrap().is_none());
        let record = ledger.get(session, &[id.into()]).unwrap().records.pop().unwrap();
        assert_eq!(record.state, il::InputState::Failed);
        assert_eq!(record.reason.as_deref(), Some("admission_timeout"));
        let events = cutex::management::v2::repository::management_v2_repository().unwrap()
            .page(cutex::management::v2::repository::ReplayQuery {
                cutex_session_id: Some(session.to_string()), ..Default::default()
            }).unwrap().events;
        let failures: Vec<_> = events.iter().filter_map(|event| event.cutex.as_ref())
            .filter(|event| event.method == "cutex/userInput/failed").collect();
        assert_eq!(failures.len(), 1, "only the committed pass emits a failure");
        assert_eq!(failures[0].params["clientUserMessageId"], id);
        assert_eq!(failures[0].params["error"]["code"], "admission_timeout");
        let rows = finish_held_lock_trace();
        let holds: Vec<_> = rows.iter().filter(|row| row["lock"] == "held_expiry_commit_lane")
            .map(|row| row["holdNs"].as_u64().unwrap()).collect();
        eprintln!("held expiry: stale and committed session lane hold ns {holds:?}");
        assert_eq!(holds.len(), 2);
        assert!(holds.iter().all(|ns| *ns <= 50_000_000), "expiry commit exceeded 50 ms: {holds:?}");
    }

    #[test]
    fn timed_out_owner_input_precedes_the_next_bus_delivery() {
        if test_runs_in_private_home("timed_out_owner_input_precedes_the_next_bus_delivery") { return; }
        use cutex::management::v2::{admission, owner_held};
        let session = "cutex.busy-recipient-lane";
        let bus_id = "next-bus-message";
        let now = Utc::now();
        seed_triggering_bus_message(session, bus_id);
        let lane = session_input_lock(session).unwrap();
        assert!(admission::delivery_may_start(session, bus_id).unwrap());
        let publishing = owner_held::pending_admission(session);
        assert!(!admission::delivery_may_start(session, bus_id).unwrap());
        drop(publishing);
        let (ready, ready_rx) = std::sync::mpsc::channel();
        let (release, release_rx) = std::sync::mpsc::channel();
        let first_bus_lane = lane.clone();
        let holder = std::thread::spawn(move || {
            let _reservation = first_bus_lane.reserve().unwrap();
            ready.send(()).unwrap();
            let _ = release_rx.recv_timeout(Duration::from_secs(5));
        });
        ready_rx.recv().unwrap();
        let result = owner_held::with_allow_held(true, false, || {
            submit_v2_with_image_settings(auto_command(session, "behind-native"), ImageInputSettings::default())
        }).unwrap();
        assert_eq!(result.disposition, UserInputDisposition::Held);
        let original = owner_held::find(session, "behind-native").unwrap().unwrap();
        release.send(()).unwrap();
        holder.join().unwrap();

        let sent = Mutex::new(Vec::new());
        let try_next_bus = || {
            let _reservation = lane.try_lock().unwrap();
            if admission::delivery_may_start(session, bus_id).unwrap() {
                sent.lock().unwrap().push(bus_id.to_owned());
            }
        };
        try_next_bus();
        assert!(sent.lock().unwrap().is_empty());
        let projection = user_input_repository().unwrap().admission(session).unwrap();
        assert!(admission::owner_defers_delivery(session, &projection).unwrap());
        let error = super::super::owner_admission::admit_one(&|_| {
            assert!(owner_held::find(session, "behind-native").unwrap().unwrap().claimed);
            panic!("injected held admission failure")
        }).unwrap_err();
        assert_eq!(error.to_string(), "held owner input admission panicked");
        assert_eq!(owner_held::find(session, "behind-native").unwrap().unwrap(), original);
        try_next_bus();
        assert!(sent.lock().unwrap().is_empty());
        assert!(super::super::owner_admission::admit_one(&|command| {
            assert!(user_input_repository().unwrap().owner_may_start(session, None).unwrap());
            sent.lock().unwrap().push(command.params.client_user_message_id.clone());
            Ok(started(&command))
        }).unwrap());
        try_next_bus();
        assert_eq!(*sent.lock().unwrap(), ["behind-native", bus_id]);
        assert!(!original.expired(Utc::now()), "Bus resumes before the original held deadline");

        let expired = owner_held::HeldOwnerInput::new(
            session, "expired", "expired-request", "thread-q", json!({}), false,
            now - chrono::Duration::seconds(61),
        );
        owner_held::hold(expired).unwrap();
        assert!(admission::delivery_may_start(session, bus_id).unwrap());
        super::super::owner_admission::expire_held();
        assert!(owner_held::find(session, "expired").unwrap().is_none());
    }

    #[test]
    fn owner_rechecks_pause_after_reservation_and_before_retry_without_host_fence() {
        if test_runs_in_private_home("owner_rechecks_pause_after_reservation_and_before_retry_without_host_fence") { return; }
        let (root, repository) = queue_repository("reserved-send");
        let session = "cutex.reserved-send";
        let command = auto_command(session, "owner");
        repository.register_identity(session, &command.params).unwrap();
        let (release, holder) = hold_host_fence();
        let sending = InputDelivery::Sending { thread_id: command.thread_id.clone(), since: Utc::now().to_rfc3339() };
        assert_eq!(repository.try_reserve_delivery(session, "owner", None, sending).unwrap(), Some(true));
        assert!(ensure_native_input_open(&repository, session).is_ok());
        std::fs::create_dir_all(root.join("asks")).unwrap();
        let legacy = root.join("asks/asks-v1.json");
        std::fs::write(&legacy, b"{}").unwrap();
        let refused = ensure_native_input_open(&repository, session).unwrap_err();
        assert_eq!(refused.details["reason"], "admissionBusy");
        std::fs::remove_file(legacy).unwrap();
        let asks = repository.ask_store();
        cutex::asks::agent_pause::pause_in_store(&asks, session, "owner", None, Utc::now()).unwrap();
        assert_eq!(ensure_native_input_open(&repository, session).unwrap_err().details["reason"], "agentPaused");
        cutex::asks::agent_pause::resume_in_store(&asks, session).unwrap();
        assert!(ensure_native_input_open(&repository, session).is_ok());
        release.send(()).unwrap();
        holder.join().unwrap();
        drop(repository);
        let _ = std::fs::remove_dir_all(root);
    }

    /// r274 decision 1 (051): the admission projection (`list_admission`, the
    /// `cutex-admission` thread's recompute) is computed without the host
    /// fence, so it neither waits for nor blocks an owner route's fence try.
    #[test]
    fn admission_projection_runs_while_the_host_fence_is_held() {
        if test_runs_in_private_home("admission_projection_runs_while_the_host_fence_is_held") { return; }
        let (root, repository) = queue_repository("projection-unfenced");
        let session = "cutex.projection-unfenced";
        repository.enqueue(session, "thread-q", "request", &queue_command(session, "q1").params).unwrap();
        let (release, holder) = hold_host_fence();
        let (_, items, _, _) = repository.list_admission(session).unwrap();
        assert_eq!(items.len(), 1);
        let (_, _, _, _, fresh) = repository.list_admission_or_committed(session).unwrap();
        assert!(fresh);
        release.send(()).unwrap();
        holder.join().unwrap();
        drop(repository);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn busy_host_and_ask_fences_allow_idle_owner_send_without_hold_or_queue() {
        if test_runs_in_private_home("busy_host_and_ask_fences_allow_idle_owner_send_without_hold_or_queue") { return; }
        let (root, repository) = queue_repository("busy-host-fence");
        let session = "cutex.busy-host-fence";
        repository.ask_store().with_state(|_| ()).unwrap();
        let (release, holder) = hold_host_fence();
        let lock = std::fs::OpenOptions::new().read(true).write(true).open(root.join("asks/asks-v1.lock")).unwrap();
        fs2::FileExt::lock_exclusive(&lock).unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            let sends = std::cell::Cell::new(0);
            for (allow_held, id) in [(false, "legacy-client"), (true, "held-client")] {
                let routed = cutex::management::v2::owner_held::with_allow_held(allow_held, false, || {
                    submit_v2_with_repository(auto_command(session, id), &repository, |_, _| Some(None), idle_thread,
                        |command, _, _, _| { sends.set(sends.get() + 1); Ok(started(command)) }, no_flush)
                }).unwrap();
                assert_eq!(routed.disposition, UserInputDisposition::Started);
                assert!(matches!(repository.delivery(session, id).unwrap(), Some(InputDelivery::Accepted { .. })));
            }
            assert_eq!(sends.get(), 2);
            assert!(repository.list(session).unwrap().1.is_empty());
            tx.send(()).unwrap();
        });
        let result = rx.recv_timeout(Duration::from_secs(5));
        drop(lock);
        release.send(()).unwrap();
        holder.join().unwrap();
        worker.join().unwrap();
        result.expect("an owner send waited on a host-wide lock");
        let _ = std::fs::remove_dir_all(root);
    }

    /// Alice GO (2): A held, B sent 100 ms later -> A then B, B never takes
    /// the fast path past A; a repeated identity answers held again.
    #[test]
    fn held_owner_inputs_of_a_session_are_admitted_in_order() {
        if test_runs_in_private_home("held_owner_inputs_of_a_session_are_admitted_in_order") { return; }
        use cutex::management::v2::owner_held;
        let session = "cutex.held-order";
        let (release, holder) = hold_host_fence();
        owner_held::with_allow_held(true, false, || super::super::owner_admission::hold(&auto_command(session, "A"))).unwrap();
        std::thread::sleep(Duration::from_millis(100));
        let b = owner_held::with_allow_held(true, false, || held_entry(&auto_command(session, "B"))).expect("B waits behind A").unwrap();
        assert_eq!(b.disposition, UserInputDisposition::Held);
        let again = held_entry(&auto_command(session, "A")).expect("held identity").unwrap();
        assert_eq!(again.disposition, UserInputDisposition::Held);
        assert!(held_entry(&auto_command(session, "other")).is_none(), "a client without allowHeld keeps today's route");
        let held: Vec<String> = owner_held::held_for(session).unwrap().into_iter().map(|held| held.client_user_message_id).collect();
        assert_eq!(held, ["A", "B"]);
        let (tx, rx) = std::sync::mpsc::channel();
        let order = std::sync::Mutex::new(Vec::new());
        let submit = |command: UserInputSubmitCommand| {
            order.lock().unwrap().push(command.params.client_user_message_id.clone());
            Ok(started(&command))
        };
        std::thread::scope(|scope| {
            let worker = scope.spawn(|| {
                cutex::management::v2::session_coordination::set_thread_lane_try_only(true);
                while super::super::owner_admission::admit_one(&submit).unwrap() {}
                tx.send(()).unwrap();
            });
            let result = rx.recv_timeout(Duration::from_secs(5));
            release.send(()).unwrap();
            holder.join().unwrap();
            worker.join().unwrap();
            result.expect("held replay waited for the host authority fence");
        });
        assert_eq!(*order.lock().unwrap(), ["A", "B"]);
        assert!(!owner_held::has_session(session).unwrap());
    }

    #[test]
    fn held_owner_workers_skip_in_flight_heads_and_preserve_fifo() {
        if test_runs_in_private_home("held_owner_workers_skip_in_flight_heads_and_preserve_fifo") {
            return;
        }
        use cutex::management::v2::owner_held;
        use cutex::management::v2::session_coordination::{session_lane, set_thread_lane_try_only};
        use super::super::owner_admission::{admit_one, hold};

        let slow = "cutex.held-slow";
        let peer = "cutex.held-peer";
        for (session, input) in [(slow, "slow-head"), (slow, "slow-tail"), (peer, "peer-head")] {
            hold(&auto_command(session, input)).unwrap();
        }

        let timeout = Duration::from_secs(10);
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            let first = scope.spawn(move || {
                set_thread_lane_try_only(true);
                admit_one(&|command| {
                    assert_eq!(command.params.client_user_message_id, "slow-head");
                    assert!(!cutex::asks::pause_admission::worker_fence_held());
                    started_tx.send(()).unwrap();
                    release_rx.recv_timeout(timeout).unwrap();
                    Ok(started(&command))
                }).unwrap()
            });
            started_rx.recv_timeout(timeout).unwrap();
            assert!(session_lane(slow).unwrap().try_lock().is_err());
            assert_eq!(owner_held::claim_diagnostics()["claimed"], 1);

            let second = scope.spawn(|| {
                set_thread_lane_try_only(true);
                assert!(admit_one(&|command| {
                    assert_eq!(command.params.client_user_message_id, "peer-head");
                    assert!(!cutex::asks::pause_admission::worker_fence_held());
                    Ok(started(&command))
                }).unwrap());
                assert!(!admit_one(&|_| panic!("the in-flight head blocks its tail")).unwrap());
            });
            second.join().unwrap();
            assert!(!owner_held::has_session(peer).unwrap());
            release_tx.send(()).unwrap();
            assert!(first.join().unwrap());
        });

        assert!(admit_one(&|command| {
            assert_eq!(command.params.client_user_message_id, "slow-tail");
            Ok(started(&command))
        }).unwrap());
        assert_eq!(owner_held::claim_diagnostics()["claimed"], 0);
        assert!(!owner_held::has_session(slow).unwrap());
    }

    /// Plan §7.2: lifecycle holds the fence and then waits for the session
    /// lane (native stop) while the owner sends on that lane. Nobody waits
    /// for the fence under a lane, so all three finish.
    #[test]
    fn lifecycle_fence_then_lane_never_deadlocks_with_owner_send() {
        if test_runs_in_private_home("lifecycle_fence_then_lane_never_deadlocks_with_owner_send") { return; }
        use cutex::management::v2::owner_held;
        let session = "cutex.lifecycle-deadlock";
        let (root, repository) = queue_repository("lifecycle-deadlock");
        let repository = std::sync::Arc::new(repository);
        let lane = cutex::management::v2::session_coordination::session_lane(session).unwrap();
        let (http_lane_tx, http_lane_rx) = std::sync::mpsc::channel();
        let (fence_tx, fence_rx) = std::sync::mpsc::channel();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let http = {
            let (lane, repository, done) = (lane.clone(), repository.clone(), done_tx.clone());
            std::thread::spawn(move || {
                let reservation = lane.reserve().unwrap();
                http_lane_tx.send(()).unwrap();
                fence_rx.recv().unwrap();
                let command = auto_command(session, "owner-send");
                let routed = owner_held::with_allow_held(true, false, || {
                    submit_v2_with_repository(command.clone(), &repository, |_, _| Some(None), idle_thread,
                        |command, _, _, _| Ok(started(command)), no_flush)
                });
                assert_eq!(routed.unwrap().disposition, UserInputDisposition::Started);
                // A separate held identity still has to acquire this lane.
                super::super::owner_admission::hold(&auto_command(session, "second")).unwrap();
                drop(reservation);
                done.send("http").unwrap();
            })
        };
        let lifecycle = {
            let (lane, done) = (lane.clone(), done_tx.clone());
            std::thread::spawn(move || {
                http_lane_rx.recv().unwrap();
                cutex::asks::pause_admission::acquire_worker_fence().unwrap();
                fence_tx.send(()).unwrap();
                let reservation = lane.reserve().unwrap(); // fence -> lane, as native_stop
                std::thread::sleep(Duration::from_millis(100));
                drop(reservation);
                cutex::asks::pause_admission::release_worker_fence();
                done.send("lifecycle").unwrap();
            })
        };
        let worker = {
            let done = done_tx.clone();
            std::thread::spawn(move || {
                cutex::management::v2::session_coordination::set_thread_lane_try_only(true);
                let deadline = std::time::Instant::now() + Duration::from_secs(20);
                let submit = |command: UserInputSubmitCommand| Ok(started(&command));
                let mut admitted = 0;
                while admitted == 0 {
                    assert!(std::time::Instant::now() < deadline, "owner admission did not finish");
                    if owner_held::any_waiting().unwrap() && super::super::owner_admission::admit_one(&submit).unwrap() {
                        admitted += 1;
                    } else {
                        std::thread::sleep(Duration::from_millis(20));
                    }
                }
                done.send("worker").unwrap();
            })
        };
        let mut finished = Vec::new();
        for _ in 0..3 {
            finished.push(done_rx.recv_timeout(Duration::from_secs(30)).expect("deadlock: a thread never finished"));
        }
        for thread in [http, lifecycle, worker] { thread.join().unwrap(); }
        finished.sort();
        assert_eq!(finished, ["http", "lifecycle", "worker"]);
        assert!(!owner_held::has_session(session).unwrap());
        drop(repository);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn queue_steer_refuses_no_capability_delegation_idle_fail_and_stale_turn() {
        let (root, repository) = queue_repository("queue-steer-refusals");
        let mut command = queue_command("queue-steer-refusals", "queued");
        repository
            .enqueue(
                &command.cutex_session_id,
                &command.thread_id,
                &command.management_request_id,
                &command.params,
            )
            .unwrap();
        let before = repository.list(&command.cutex_session_id).unwrap();
        for (active, lease, start, reason) in [
            (Some("turn".to_string()), false, true, "runtimeNoSteer"),
            (Some("turn".to_string()), true, true, "delegationTurn"),
            (None, true, true, "delegationTurn"),
            (None, false, false, "noActiveTurn"),
        ] {
            let error = steer_queued_with_repository(
                &command,
                start,
                &repository,
                active,
                lease,
                || false,
                never_sent,
            )
            .unwrap_err();
            assert_eq!(error.code, "steer_unavailable");
            assert_eq!(error.details["reason"], reason);
            assert_eq!(repository.list(&command.cutex_session_id).unwrap(), before);
        }
        command.params.expected_turn_id = Some("old".into());
        let error = steer_queued_with_repository(
            &command,
            true,
            &repository,
            Some("new".into()),
            false,
            || true,
            never_sent,
        )
        .unwrap_err();
        assert_eq!(error.code, "turn_conflict");
        assert_eq!(error.details["activeTurnId"], "new");
        assert!(repository
            .delivery(&command.cutex_session_id, "queued")
            .unwrap()
            .is_none());
        drop(repository);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn queue_steer_keeps_the_item_while_the_agent_is_paused() {
        let (root, repository) = queue_repository("queue-steer-agent-paused");
        let session = format!("queue-steer-agent-paused-{}", uuid::Uuid::new_v4());
        let command = queue_command(&session, "queued");
        repository
            .enqueue(
                &command.cutex_session_id,
                &command.thread_id,
                &command.management_request_id,
                &command.params,
            )
            .unwrap();
        let before = repository.list(&command.cutex_session_id).unwrap();
        cutex::asks::agent_pause::pause_in_store(
            &repository.ask_store(),
            &command.cutex_session_id,
            "owner",
            None,
            Utc::now(),
        )
        .unwrap();

        let error = steer_queued_with_repository(
            &command,
            true,
            &repository,
            Some("turn".into()),
            false,
            || true,
            never_sent,
        )
        .unwrap_err();

        assert_eq!(error.code, "steer_unavailable");
        assert_eq!(error.details["reason"], "agentPaused");
        assert_eq!(repository.list(&command.cutex_session_id).unwrap(), before);
        assert!(repository
            .delivery(&command.cutex_session_id, "queued")
            .unwrap()
            .is_none());
        drop(repository);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn owner_input_routes_by_lease_holder_and_active_turn() {
        if test_runs_in_private_home("owner_input_routes_by_lease_holder_and_active_turn") { return; }
        use cutex::asks::model::{AdmissionLease, LeaseHolder};

        let store = cutex::asks::store::AskStore::open_default().unwrap();
        // Model an inherited default DB, then commit leases after the queue
        // fixture opens it. Its reader must not pin an old snapshot.
        store.with_state(|_| ()).unwrap();
        let (root, repository) = queue_repository("steer-lease");
        assert!(cutex::config::paths::runtime_dir().unwrap()
            .join("management-v2/management-state.sqlite3-wal").is_file());
        for holder in [
            LeaseHolder::Ask {
                ask_id: "ask".into(),
                attempt: 1,
            },
            LeaseHolder::Event {
                event_id: "event".into(),
            },
            LeaseHolder::Owner,
        ] {
            for bound_turn in [None, Some("active"), Some("old")] {
                for active in [None, Some("active")] {
                    let session = format!("steer-lease-{}", uuid::Uuid::new_v4());
                    assert!(!ask_lease_held(&session));
                    store
                        .with_state(|state| {
                            state.leases.insert(
                                session.clone(),
                                AdmissionLease {
                                    cutex_session_id: session.clone(),
                                    holder: holder.clone(),
                                    native_message_id: "native".into(),
                                    runtime_generation: 1,
                                    turn_id: bound_turn.map(str::to_string),
                                    since: Utc::now().to_rfc3339(),
                                },
                            );
                        })
                        .unwrap();
                    let blocked = active.is_none() || matches!(holder, LeaseHolder::Ask { .. });
                    let command = queue_command(&session, "queued");
                    repository
                        .enqueue(
                            &session,
                            &command.thread_id,
                            &command.management_request_id,
                            &command.params,
                        )
                        .unwrap();
                    let before = repository.list(&session).unwrap();
                    let sent = std::cell::RefCell::new(Vec::new());
                    let result = steer_queued_with_repository(
                        &command,
                        true,
                        &repository,
                        active.map(str::to_string),
                        admission_lease_blocks_owner_input(&session, active),
                        || true,
                        recording_sender(&sent),
                    );
                    if blocked {
                        let error = result.unwrap_err();
                        assert_eq!(error.code, "steer_unavailable");
                        assert_eq!(error.details["reason"], "delegationTurn");
                        assert!(sent.borrow().is_empty());
                        assert_eq!(repository.list(&session).unwrap(), before);
                        assert!(repository.delivery(&session, "queued").unwrap().is_none());
                    } else {
                        assert_eq!(result.unwrap().disposition, UserInputDisposition::Steered);
                        assert_eq!(*sent.borrow(), ["turn/steer queued"]);
                    }
                    sent.borrow_mut().clear();
                    let mut auto = queue_command(&session, "auto");
                    auto.params.strategy = UserInputStrategy::Auto;
                    let result = route_submit(
                        &auto,
                        &repository,
                        active.map(str::to_string),
                        true,
                        &recording_sender(&sent),
                        &no_flush,
                    )
                    .unwrap();
                    if blocked {
                        assert_eq!(result.disposition, UserInputDisposition::Queued);
                        assert!(clients(&repository, &session).contains(&"auto".to_string()));
                        assert!(sent.borrow().is_empty());
                    } else {
                        assert_eq!(result.disposition, UserInputDisposition::Steered);
                        assert_eq!(*sent.borrow(), ["turn/steer auto"]);
                    }
                    // Queue/flush scheduling still treats every holder as occupied.
                    assert!(ask_lease_held(&session));
                    store
                        .with_state(|state| {
                            state.leases.remove(&session);
                        })
                        .unwrap();
                }
            }
        }
        drop(repository);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn steer_failures_map_to_the_queue_contract() {
        let native = |code: i64, message: &str, data: Value| {
            native_user_input_failure(&json!({"code": code, "message": message, "data": data}))
        };
        let mapped = |method: &str, error| steer_failure(method, error);
        // The turn moved on: retry.
        for message in ["no active turn to steer", "expected active turn id `a` but found `b`"] {
            let error = mapped("turn/steer", native(-32600, message, Value::Null));
            assert_eq!((error.code.as_str(), error.retryable), ("turn_conflict", true), "{message}");
        }
        // claude-r34: the turn is finishing; never reported as steered.
        let error = mapped("turn/steer", native(-32009, "turn is finishing", json!({"reason": "turnFinishing"})));
        assert_eq!((error.code.as_str(), error.details["reason"].as_str()), ("steer_unavailable", Some("turnFinishing")));
        assert_eq!(error.details["nativeError"]["code"], -32009);
        // A runtime without steer.
        let error = mapped("turn/steer", native(-32601, "Claude cannot add input", json!({"unsupported": true})));
        assert_eq!((error.code.as_str(), error.details["reason"].as_str()), ("steer_unavailable", Some("runtimeNoSteer")));
        assert_eq!(error.details["nativeError"]["code"], -32601);
        // Other refusals (review / compact turn, draining, guarded phase).
        let error = mapped("turn/steer", native(-32600, "cannot steer a review turn", json!({"codexErrorInfo": {}})));
        assert_eq!((error.code.as_str(), error.details["reason"].as_str()), ("steer_unavailable", Some("runtimeRefused")));
        assert_eq!(error.details["nativeError"]["message"], "cannot steer a review turn");
        // A refused idle start: a turn started meanwhile.
        let error = mapped("turn/start", native(-32600, "turn already active", Value::Null));
        assert_eq!(error.code, "turn_conflict");
        // The runtime went away mid-request.
        let error = mapped(
            "turn/steer",
            execution_error_message("native_request", "app_server_unavailable", "closed", true, false),
        );
        assert_eq!((error.code.as_str(), error.retryable), ("app_server_unavailable", true));
        assert_eq!(error.message, "closed");
        for message in ["socket reset", "server is busy", "app-server client is shut down"] {
            let error = mapped("turn/steer", execution_error_message(
                "native_request", "app_server_unavailable", message, true, false,
            ));
            assert_eq!(error.code, "app_server_unavailable");
            assert_eq!(error.message, message);
        }
        let error = mapped("turn/start", native(-32600, "runtime is draining", Value::Null));
        assert_eq!(error.code, "steer_unavailable");
        assert_eq!(error.message, "runtime is draining");
        // Unknown outcome stays unknown and is never retried.
        let error = mapped("turn/steer", native(-32603, "x", json!({"outcomeUnknown": true})));
        assert_eq!((error.code.as_str(), error.retryable), ("outcome_unknown", false));
    }

    #[test]
    fn queue_steer_known_failure_can_retry_but_unknown_never_auto_resends() {
        let (root, repository) = queue_repository("queue-steer-failures");
        let command = queue_command("queue-steer-failures", "queued");
        repository
            .enqueue(
                &command.cutex_session_id,
                &command.thread_id,
                &command.management_request_id,
                &command.params,
            )
            .unwrap();
        let before = repository.list(&command.cutex_session_id).unwrap();
        let error = steer_queued_with_repository(
            &command,
            true,
            &repository,
            Some("turn".into()),
            false,
            || true,
            |_, _, _, _| {
                Err(execution_error_message(
                    "native_request",
                    "native_request_failed",
                    "no active turn to steer",
                    false,
                    false,
                ))
            },
        )
        .unwrap_err();
        assert_eq!(error.code, "turn_conflict");
        assert!(error.retryable);
        assert!(repository
            .delivery(&command.cutex_session_id, "queued")
            .unwrap()
            .is_none());
        assert_eq!(repository.list(&command.cutex_session_id).unwrap(), before);
        let error = steer_queued_with_repository(
            &command,
            true,
            &repository,
            Some("turn".into()),
            false,
            || true,
            |_, _, _, _| Err(outcome_unknown_error()),
        )
        .unwrap_err();
        assert_eq!(error.code, "outcome_unknown");
        assert!(error.outcome_unknown);
        assert!(!error.retryable);
        let delivery = repository
            .delivery(&command.cutex_session_id, "queued")
            .unwrap()
            .unwrap();
        let old = InputDelivery::Unknown {
            thread_id: command.thread_id.clone(),
            since: (Utc::now() - chrono::Duration::days(1)).to_rfc3339(),
        };
        repository
            .set_delivery(
                &command.cutex_session_id,
                "queued",
                Some(&delivery),
                Some(old.clone()),
            )
            .unwrap();
        for ignore_pause in [false, true] {
            assert!(!flush_queued_locked(
                &command.cutex_session_id,
                ignore_pause,
                &repository,
                None,
                idle_thread,
                never_sent,
                |_, _, _, _| panic!("unresolved input emits no success")
            )
            .unwrap());
        }
        assert_eq!(
            repository
                .delivery(&command.cutex_session_id, "queued")
                .unwrap(),
            Some(old)
        );
        // Integration review: the unresolved state is visible in the list
        // (the owner decides); nothing else about the item changed.
        let mut unknown = before.clone();
        unknown.1[0].delivery = Some("unknown".into());
        assert_eq!(repository.list(&command.cutex_session_id).unwrap(), unknown);
        assert!(matches!(
            resolve_prior_delivery(
                &repository,
                &command.cutex_session_id,
                "queued",
                "new-binding",
                Some(&idle_thread("", "").unwrap()),
                Utc::now(),
                Duration::ZERO,
                false,
            )
            .unwrap(),
            PriorDelivery::InProgress(_)
        ));
        // Once native history shows the input (the lost response did reach
        // native), flush removes the item as submitted and sends nothing;
        // it no longer holds the queue.
        let removed = std::cell::RefCell::new(Vec::new());
        assert!(flush_queued_locked(
            &command.cutex_session_id,
            false,
            &repository,
            None,
            |_, _| Ok(json!({"thread": {"id": "thread-q", "turns": [
                {"id": "turn-steered", "status": "completed",
                 "items": [{"type": "userMessage", "clientId": "queued"}]}
            ]}})),
            never_sent,
            |_, _, method, params| { removed.borrow_mut().push((method.to_string(), params)); Ok(()) }
        )
        .unwrap());
        assert!(repository.list(&command.cutex_session_id).unwrap().1.is_empty());
        assert_eq!(removed.borrow().len(), 1);
        assert_eq!(removed.borrow()[0].0, "cutex/userInput/queueRemoved");
        assert_eq!(removed.borrow()[0].1["reason"], "submitted");
        drop(repository);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn expired_queue_retry_exits_after_reservation_write_fails() {
        let session = "expired-queue-retry";
        let (root, repository) = queue_repository(session);
        let command = queue_command(session, "retry");
        repository.enqueue(session, &command.thread_id, &command.management_request_id, &command.params).unwrap();
        let sending = InputDelivery::Sending { thread_id: command.thread_id.clone(), since: Utc::now().to_rfc3339() };
        assert!(repository.set_delivery(session, "retry", None, Some(sending.clone())).unwrap());
        assert!(repository.fail_queued_delivery(session, "retry", &sending, false).unwrap());
        let id = repository.list(session).unwrap().1[0].queue_id.clone();
        let Some(cutex::management::v2::user_input::QueueSendHold::Backoff(deadline)) =
            repository.queue_send_hold(session, &id).unwrap() else { panic!("missing initial backoff") };
        let db = rusqlite::Connection::open(root.join("owner-input.sqlite3")).unwrap();
        db.execute_batch("CREATE TRIGGER fail_reservation BEFORE UPDATE ON owner_identities
            WHEN NEW.delivery = 'sending' BEGIN SELECT RAISE(ABORT, 'fixture: reservation write failed'); END;").unwrap();
        drop(db);
        if let Ok(remaining) = (deadline - Utc::now()).to_std() {
            std::thread::sleep(remaining + Duration::from_millis(10));
        }
        let observations = std::cell::Cell::new(0);
        let events = std::cell::Cell::new(0);
        let error = flush_queued_locked_with(session, false, &repository, None,
            |_, _, _| panic!("an unsent input needs no full history read"),
            |_, _| {
                observations.set(observations.get() + 1);
                assert_eq!(observations.get(), 1, "the failed reservation must end this flush");
                Ok(None)
            }, never_sent, |_, _, method, payload| {
                assert_eq!(method, "cutex/userInput/failed");
                assert_eq!(payload["error"]["code"], "event_persistence_unavailable");
                events.set(events.get() + 1);
                Ok(())
            }).unwrap_err();
        assert!(error.to_string().contains("queued native user input failed"), "{error:#}");
        assert_eq!((observations.get(), events.get()), (1, 1));
        assert!(repository.delivery(session, "retry").unwrap().is_none());
        assert_eq!(clients(&repository, session), ["retry"]);
        drop(repository);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn transient_adapter_errors_use_bounded_queue_retry_even_with_false_wire_retryable() {
        let session = "transient-queue-failure";
        let (root, repository) = queue_repository(session);
        for id in ["temporary", "next"] {
            let command = queue_command(session, id);
            repository.enqueue(session, &command.thread_id, &command.management_request_id, &command.params).unwrap();
        }
        let error = native_user_input_failure(&json!({"code":-32603,"message":"adapter temporarily unavailable"}));
        assert!(!error.retryable);
        assert!(bounded_queue_failure(&error));
        assert!(!deterministic_queue_failure(&error));
        assert!(!bounded_queue_failure(&outcome_unknown_error()));
        let calls = std::cell::RefCell::new(Vec::new());
        assert!(flush_queued_locked(session, false, &repository, None, idle_thread,
            |command, method, params, disposition| {
                if command.params.client_user_message_id == "temporary" {
                    calls.borrow_mut().push("turn/start temporary".into());
                    return Err(native_user_input_failure(&json!({"code":-32603,"message":"adapter temporarily unavailable"})));
                }
                recording_sender(&calls)(command, method, params, disposition)
            }, |_, _, method, _| {
                assert_ne!(method, "cutex/userInput/failed");
                Ok(())
            }).unwrap());
        assert_eq!(*calls.borrow(), ["turn/start temporary", "turn/start next"]);
        assert_eq!(clients(&repository, session), ["temporary"]);
        assert!(repository.next_queue_retry(session).unwrap().is_some());
        drop(repository);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn permanent_queue_failure_only_attempts_once_and_leaves_other_inputs_eligible() {
        if crate::cli_app::test_home::runs_in_private_process(
            "cli_app::app_server_user_input::tests::permanent_queue_failure_only_attempts_once_and_leaves_other_inputs_eligible",
        ) { return; }
        use cutex::management::v2::input_ledger as il;
        let _pin = il::pin_enabled(Some(true));
        let session = "permanent-queue-failure";
        let ledger = il::default_ledger().unwrap();
        let (root, repository) = queue_repository(session);
        for id in ["bad", "good"] {
            let command = queue_command(session, id);
            repository.enqueue(session, &command.thread_id, &command.management_request_id, &command.params).unwrap();
        }
        let sends = std::cell::RefCell::new(Vec::new());
        let failures = std::cell::Cell::new(0);
        let sender = |command: &UserInputSubmitCommand, method: &str, params: Value, disposition: UserInputDisposition| {
            if command.params.client_user_message_id == "bad" {
                sends.borrow_mut().push("turn/start bad".to_string());
                return Err(execution_error_message("queue", "attachment_message_conflict", "fixture conflict", false, false));
            }
            let mut result = recording_sender(&sends)(command, method, params, disposition)?;
            result.native_request_id = Some(json!("fixture-native-request"));
            Ok(result)
        };
        let append = |_: &str, _: EventCorrelation, method: &str, event: Value| {
            if method == "cutex/userInput/failed" {
                assert_eq!(event["clientUserMessageId"], "bad");
                assert_eq!(event["error"]["retryable"], false);
                failures.set(failures.get() + 1);
            }
            Ok(())
        };
        assert!(flush_queued_locked(session, false, &repository, None, idle_thread, sender, append).unwrap());
        assert_eq!(*sends.borrow(), ["turn/start bad", "turn/start good"]);
        assert_eq!(clients(&repository, session), ["bad"]);
        assert_eq!(repository.admission(session).unwrap().items[0].state, "held");
        assert_eq!(repository.delivery(session, "bad").unwrap(), None);
        let ledger_failure = || ledger.get(session, &["bad".into()]).unwrap().records.remove(0);
        let failed_rev = ledger_failure().rev;
        assert_eq!(ledger_failure().state, il::InputState::Failed);
        drop(repository);

        let repository = UserInputRepository::open(&root).unwrap();
        for _ in 0..3 {
            assert!(!flush_queued_locked(session, false, &repository, None, idle_thread, never_sent, append).unwrap());
        }
        assert_eq!(failures.get(), 1);
        assert_eq!(ledger_failure().rev, failed_rev);
        let failed = repository.list(session).unwrap().1.pop().unwrap();
        repository.update(session, &failed.queue_id, failed.revision, vec![json!({"type":"text","text":"edited"})]).unwrap();
        assert!(repository.next_flushable(session, false).unwrap().is_some());
        drop(repository);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn queue_move_changes_the_next_native_flush_and_removal_revision() {
        let (root, repository) = queue_repository("queue-move-flush");
        let session = "queue-move-flush";
        for client in ["a", "b", "c"] {
            let command = queue_command(session, client);
            repository
                .enqueue(
                    session,
                    &command.thread_id,
                    &command.management_request_id,
                    &command.params,
                )
                .unwrap();
        }
        let (_, items) = repository.list(session).unwrap();
        repository
            .move_admission_item(
                session,
                &items[2].queue_id,
                repository.admission(session).unwrap().order_revision,
                Some(&cutex::management::v2::admission::AdmissionRef::owner(items[0].queue_id.clone())),
                true,
            )
            .unwrap();
        let sent = std::cell::RefCell::new(Vec::new());
        assert!(flush_queued_locked(
            session,
            false,
            &repository,
            None,
            idle_thread,
            |command, method, params, disposition| {
                let mut execution = recording_sender(&sent)(command, method, params, disposition)?;
                execution.native_request_id = Some(json!("fixture-native-request"));
                Ok(execution)
            },
            |_, _, method, params| {
                cutex::management::v2::contract_validation::validate_cutex_event_message(
                    &json!({"method":method,"params":params}),
                )
                .unwrap();
                if method == "cutex/userInput/queueRemoved" {
                    assert_eq!(params["queueRevision"], 5);
                }
                Ok(())
            }
        )
        .unwrap());
        assert_eq!(*sent.borrow(), ["turn/start c"]);
        assert_eq!(clients(&repository, session), ["a", "b"]);
        drop(repository);
        std::fs::remove_dir_all(root).unwrap();
    }

    fn admission_ask(repository: &UserInputRepository, session: &str) -> String {
        use cutex::asks::model::{AskBody, AskOptions, Requester};
        repository.ask_store().with_state(|state| {
            state.create_ask(cutex::asks::store::NewAsk {
                owner_project: None,
                ask_id: None, action_id: format!("waiting-ask-{session}"), requester: Requester::Owner,
                target_cutex_session_id: session.into(), target_name: None, project_id: None,
                body: AskBody {
                    text: "waiting".into(), text_artifact: None, text_bytes: 7,
                    text_sha256: cutex::asks::sha256_hex(b"waiting"), attachments: Vec::new(),
                },
                title: None, options: AskOptions::default(), follow_up_of: None, parent_ask: None, gate: None,
            }, Utc::now()).unwrap().0.ask_id
        }).unwrap()
    }

    fn claude_history_1352() -> Vec<u8> {
        let turns: Vec<_> = (0..1352).map(|index| json!({
            "id": format!("turn-{index}"), "status": "completed",
            "items": [{"type":"userMessage", "id": format!("item-{index}"),
                       "clientId":format!("previous-{index}"), "content":[]}]
        })).collect();
        serde_json::to_vec(&json!({"thread":{"id":"thread-q","turns":turns}})).unwrap()
    }

    #[test]
    fn claude_http_image_receipt_precedes_1352_turn_dispatch_and_native_start() {
        use cutex::management::v2::{contract_validation, owner_ingress};
        use std::sync::{OnceLock, atomic::{AtomicUsize, Ordering}};
        const NAME: &str = "claude_http_image_receipt_precedes_1352_turn_dispatch_and_native_start";
        if test_runs_in_private_home(NAME) { return; }
        static HISTORY: OnceLock<Vec<u8>> = OnceLock::new();
        static READS: AtomicUsize = AtomicUsize::new(0);
        static STARTS: AtomicUsize = AtomicUsize::new(0);
        const GIF: &[u8] = b"GIF89a\x02\0\x03\0fixture";
        let (session, private) = claude_image_session();
        let source = private.join("temporary.gif");
        std::fs::write(&source, GIF).unwrap();
        HISTORY.set(claude_history_1352()).unwrap();
        management_v2_repository().unwrap().materialize_recovery_reset(&[], true).unwrap();
        let mut context = super::control_load_tests::http_context();
        context.load_runtime_status = |id| {
            let mut status = (super::control_load_tests::http_context().load_runtime_status)(id)?.unwrap();
            status.thread_id = "thread-q".into();
            status.active_turn_id = None;
            status.thread_status = Some(json!({"type":"idle"}));
            Ok(Some(status))
        };
        context.handle_user_input = |command| {
            assert!(command.has_fresh_registration_proof());
            super::submit_v2_with_repository(
                command, user_input_repository().unwrap(), |_, _| Some(None),
                |_, _| panic!("tracked idle turn must suffice"),
                |_, _| {
                    READS.fetch_add(1, Ordering::SeqCst);
                    Ok(serde_json::from_slice(HISTORY.get().unwrap())?)
                },
                |cmd, method, params, disposition| {
                    assert_eq!(method, "turn/start");
                    assert_eq!(params["input"][0]["text"], "inspect");
                    let path = params["input"][1]["path"].as_str().unwrap();
                    assert_eq!(std::fs::read(path).unwrap(), GIF);
                    assert_eq!(disposition, UserInputDisposition::Started);
                    STARTS.fetch_add(1, Ordering::SeqCst);
                    Ok(started(cmd))
                },
                no_flush,
            )
        };
        let body = json!({"requestId":"image-1","method":"cutex/userInput/submit","params":{
            "clientUserMessageId":"screenshot","strategy":"auto","ingress":true,
            "origin":{"kind":"other","clientId":"desktop"},
            "input":[{"type":"text","text":"inspect"},{"type":"localImage","path":source}]
        }});
        // Match the server's startup schema preparation. No HTTP warm-up.
        contract_validation::validate_cutex_request(&body).unwrap();
        contract_validation::prepare_cutex_event_validation();
        let path = format!("/v2/sessions/{session}/cutex/requests");
        let post = |body| super::control_load_tests::http_post_with_context(&path, body, context);
        let lane = session_input_lock(&session).unwrap();
        let reservation = lane.reserve().unwrap();
        owner_ingress::spawn(context).unwrap();
        let started = std::time::Instant::now();
        let (status, response) = post(body.clone());
        let receipt = started.elapsed();
        assert_eq!(status, 200, "{response}");
        let result = &response["cutex"]["result"];
        assert_eq!(result["disposition"], "received");
        assert_eq!(result["durable"], true);
        assert_eq!(result["inputId"], "screenshot");
        let row = || owner_ingress::find(&session, "screenshot").unwrap().unwrap();
        assert_eq!(row()["state"], owner_ingress::RECEIVED);
        assert_eq!(row()["sequence"], result["sequence"]);
        assert_eq!(READS.load(Ordering::SeqCst), 0);
        assert_eq!(STARTS.load(Ordering::SeqCst), 0);
        std::fs::remove_file(source).unwrap();
        let released = std::time::Instant::now();
        drop(reservation);
        let end = loop {
            let current = row();
            if current["state"] == owner_ingress::HANDED_OFF { break current; }
            assert!(current["state"] == owner_ingress::RECEIVED || current["state"] == owner_ingress::DISPATCHING,
                "{current}");
            assert!(released.elapsed() < std::time::Duration::from_secs(15), "{current}");
            std::thread::sleep(std::time::Duration::from_millis(5));
        };
        println!("Claude 1352 turns HTTP receipt={receipt:?}, lane release to handoff={:?}", released.elapsed());
        assert_eq!(end["outcome"]["disposition"], "started");
        let mut retry = body;
        retry["requestId"] = json!("image-2");
        let (status, duplicate) = post(retry);
        assert_eq!(status, 200, "{duplicate}");
        assert_eq!(duplicate["cutex"]["result"]["sequence"], result["sequence"]);
        assert_eq!(READS.load(Ordering::SeqCst), 0);
        assert_eq!(STARTS.load(Ordering::SeqCst), 1);
        assert!(receipt <= std::time::Duration::from_millis(300), "{receipt:?}");
    }

    fn claude_image_session() -> (String, std::path::PathBuf) {
        let session = format!("cutex.{}", uuid::Uuid::new_v4());
        let private = std::path::PathBuf::from(std::env::var_os("CUTEX_TEST_PRIVATE_HOME").unwrap());
        let mut record = cutex::session::model::CutexSessionRecord::new(
            session.clone(), None, current_host_name(), private.display().to_string(), None).unwrap();
        record.runtime_generation = 1;
        record.runtime_backend = cutex::session::model::CutexSessionRuntimeBackend::ClaudeSubscription;
        record.registration_class = cutex::agent_bus::model::AgentRegistrationClass::LocalOnly;
        record.claude_session = Some(serde_json::from_value(json!({
            "deployment": {"python":private.join("python.exe"), "adapter_source":&private,
                "claude_cli":private.join("claude.exe"), "claude_home":&private, "tui_binary":private.join("tui.exe")},
            "thread_id":"thread-q", "state_dir":private.join("state"), "model":"opus"
        })).unwrap());
        let mut sessions = cutex::session::model::CutexSessionStore::default();
        sessions.sessions.insert(session.clone(), record);
        cutex::session::store::save_cutex_session_store(&sessions).unwrap();
        assert!(is_claude_session(&session));
        (session, private)
    }

    #[test]
    fn claude_image_registration_1352_turns_only_reads_history_for_prior_attempts() {
        let name = "claude_image_registration_1352_turns_only_reads_history_for_prior_attempts";
        if test_runs_in_private_home(name) { return; }
        let (session, private) = claude_image_session();
        let image = private.join("screenshot.gif");
        std::fs::write(&image, b"GIF89a\x02\0\x03\0fixture").unwrap();
        let history = claude_history_1352();
        let (root, repository) = queue_repository("image-registration");
        for (id, fresh, unresolved) in [
            ("fresh", true, false), ("previous-1351", false, false), ("unknown", true, true),
            ("previous-1350", true, false),
        ] {
            let mut command = queue_command(&session, id);
            command.params.strategy = UserInputStrategy::Auto;
            command.params.input.push(json!({"type":"localImage", "path":image}));
            let started = std::time::Instant::now();
            assert_eq!(repository.register_identity(&session, &command.params).unwrap(), ClientIdentityDecision::New);
            if unresolved {
                let delivery = InputDelivery::Unknown {
                    thread_id: command.thread_id.clone(), since: Utc::now().to_rfc3339(),
                };
                assert!(repository.set_delivery(&session, id, None, Some(delivery)).unwrap());
            }
            let queued = id == "previous-1350";
            if queued {
                repository.enqueue(&session, &command.thread_id, &command.management_request_id, &command.params).unwrap();
                assert!(repository.ingress_evidence(&session, id).unwrap().0);
            }
            let reads = std::cell::Cell::new(0);
            let sends = std::cell::Cell::new(0);
            let result = cutex::management::v2::user_input::with_owner_submit_registration(fresh, command, |cmd| {
                super::submit_v2_with_repository(
                    cmd, &repository, |_, _| Some(None),
                    |_, _| panic!("tracked idle turn must suffice"),
                    |_, _| {
                        reads.set(reads.get() + 1);
                        Ok(serde_json::from_slice(&history)?)
                    },
                    |cmd, method, params, disposition| {
                        sends.set(sends.get() + 1);
                        assert_eq!(id, "fresh");
                        assert_eq!(method, "turn/start");
                        assert_eq!(params["input"], json!(cmd.params.input));
                        accepted("new-turn")(cmd, method, params, disposition)
                    },
                    no_flush,
                )
            });
            println!("Claude 1352 turns {id}: reads={} sends={} registration through routing={:?}",
                reads.get(), sends.get(), started.elapsed());
            assert_eq!(reads.get(), usize::from(!fresh || unresolved || queued));
            assert_eq!(sends.get(), usize::from(fresh && !unresolved && !queued));
            if unresolved {
                assert_eq!(result.unwrap_err().code, "user_input_in_progress");
            } else if fresh && !queued {
                assert_eq!(result.unwrap().disposition, UserInputDisposition::Started);
            } else {
                let outcome = result.unwrap();
                assert_eq!(outcome.disposition, UserInputDisposition::Deduplicated);
                assert_eq!(outcome.turn_id.as_deref(), Some(if queued { "turn-1350" } else { "turn-1351" }));
            }
        }
        drop(repository);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn claude_image_input_stays_queued_when_steering_or_stopping() {
        if test_runs_in_private_home("claude_image_input_stays_queued_when_steering_or_stopping") { return; }
        let (session, private) = claude_image_session();
        for kind in ["image", "localImage"] {
            let (root, repository) = queue_repository("claude-image-steer");
            let mut command = queue_command(&session, kind);
            command.params.strategy = UserInputStrategy::Auto;
            command.params.input.push(if kind == "image" {
                json!({"type":"image","url":"data:image/png;base64,fixture"})
            } else { json!({"type":"localImage","path":private.join("screenshot.png")}) });
            assert!(supports_owner_steer_for_input(&session, 1, &command.params.input),
                "an unknown capability may be tried by an explicit owner steer");
            let execution = route_submit(&command, &repository, Some("running".into()), true, &never_sent, &no_flush).unwrap();
            assert_eq!(execution.disposition, UserInputDisposition::Queued);
            let before = repository.list(&session).unwrap();
            assert_eq!(before.1[0].input, command.params.input);
            let error = steer_queued_with_repository(&command, false, &repository, Some("running".into()), false,
                || supports_owner_steer_for(OwnerSteerRuntime::Claude, 1,
                    |_| Some(json!({"input":{"sameTurnSteering":false}}))), never_sent).unwrap_err();
            assert_eq!(error.code, "steer_unavailable");
            assert_eq!(error.details["reason"], "runtimeNoSteer");
            assert_eq!(repository.list(&session).unwrap(), before);
            assert!(repository.delivery(&session, kind).unwrap().is_none(), "not falsely accepted/steered");
            repository.pause(&session, "ownerStop", Some("running".into())).unwrap();
            let retained = repository.list(&session).unwrap().1;
            assert_eq!(retained.len(), 1);
            assert_eq!(retained[0].input, command.params.input, "stop preserves image and text");
            drop(repository);
            std::fs::remove_dir_all(root).unwrap();
        }
        assert!(claude_steering_accepts(&[json!({"type":"text","text":"ordinary steer"})]));
    }

    #[test]
    fn idle_send_passes_unstarted_delegation_and_explicit_queue_waits() {
        for strategy in [UserInputStrategy::Auto, UserInputStrategy::Queue] {
            let (root, repository) = queue_repository("owner-send-before-ask");
            let session = format!("cutex.owner-send-{}", uuid::Uuid::new_v4());
            let ask = admission_ask(&repository, &session);
            let mut command = queue_command(&session, "send");
            command.params.strategy = strategy;
            let sent = std::cell::RefCell::new(Vec::new());
            let execution = route_submit(&command, &repository, None, true, &recording_sender(&sent), &no_flush).unwrap();
            if strategy == UserInputStrategy::Auto {
                assert_eq!(execution.disposition, UserInputDisposition::Started);
                assert_eq!(*sent.borrow(), ["turn/start send"]);
            } else {
                assert_eq!(execution.disposition, UserInputDisposition::Queued);
                assert!(sent.borrow().is_empty());
                assert_eq!(repository.admission(&session).unwrap().items[0].id, ask);
            }
            drop(repository);
            std::fs::remove_dir_all(root).unwrap();
        }
    }

    #[test]
    fn idle_owner_starts_with_staged_results_without_queueing() {
        use cutex::asks::model::{AnswerMetadata, AnswerRecord, AnswerStatus, Requester};
        for strategy in [UserInputStrategy::Auto, UserInputStrategy::Queue] {
            let (root, repository) = queue_repository("owner-result-same-turn");
            let session = format!("cutex.owner-result-{}", uuid::Uuid::new_v4());
            let ask = admission_ask(&repository, "cutex.worker");
            repository.ask_store().with_state(|state| {
                let record = state.asks.get_mut(&ask).unwrap();
                record.requester = Requester::Agent { cutex_session_id: session.clone(), name: None };
                let record = record.clone();
                state.answers.insert("answer".into(), AnswerRecord {
                    answer_id: "answer".into(), ask_id: ask.clone(), attempt: 1, revision: 1,
                    status: AnswerStatus::Completed, artifact_id: None, bytes: 0,
                    metadata: AnswerMetadata::default(), created_at: Utc::now().to_rfc3339(), preview: Some("done".into()),
                });
                cutex::asks::delivery::record_answer_delivery(state, &record, "answer", Utc::now());
            }).unwrap();
            assert!(!repository.owner_may_start(&session, None).unwrap());
            let staged = std::cell::Cell::new(false);
            assert!(cutex::asks::returns::stage_owner_results(&repository.ask_store(), &session, 1, false,
                Default::default(), Utc::now(), |submission| {
                    assert!(cutex::asks::returns::is_owner_note(&submission.message_id));
                    staged.set(true);
                    Ok(())
                }).unwrap());
            let mut command = queue_command(&session, "owner-message");
            command.params.strategy = strategy;
            let sent = std::cell::RefCell::new(Vec::new());
            let execution = route_submit(&command, &repository, None, true, &recording_sender(&sent), &no_flush).unwrap();
            assert!(staged.get());
            assert_eq!(execution.disposition, UserInputDisposition::Started);
            assert_eq!(*sent.borrow(), ["turn/start owner-message"]);
            assert!(clients(&repository, &session).is_empty());
            assert!(repository.ask_store().snapshot().unwrap().next_step_leases.contains_key(&session));
            drop(repository);
            std::fs::remove_dir_all(root).unwrap();
        }
    }

    /// 051 / S17: a flush pass reads the whole history only for an item with
    /// a recorded delivery, at most once; never-sent items need only the
    /// newest turn.
    #[test]
    fn flush_reads_history_only_for_recorded_deliveries_and_once_per_pass() {
        let (root, repository) = queue_repository("flush-history-reads");
        let session = format!("cutex.flush-reads-{}", uuid::Uuid::new_v4());
        let mut ids = Vec::new();
        for client in ["q0", "q1", "q2", "q3"] {
            let command = queue_command(&session, client);
            repository.enqueue(&session, &command.thread_id, &command.management_request_id, &command.params).unwrap();
            ids.push(command);
        }
        // q0 and q1 were accepted earlier (their flush reply was lost).
        for command in &ids[..2] {
            assert!(repository.set_delivery(&session, &command.params.client_user_message_id, None,
                Some(InputDelivery::Accepted { thread_id: command.thread_id.clone(), turn_id: None,
                    accepted_at: Utc::now().to_rfc3339() })).unwrap());
        }
        let full = std::cell::Cell::new(0);
        let newest = std::cell::Cell::new(0);
        let sent = std::cell::RefCell::new(Vec::new());
        let events = std::cell::RefCell::new(Vec::new());
        let pass = || flush_queued_locked_with(&session, false, &repository, None,
            |s, t, _| { full.set(full.get() + 1); idle_thread(s, t) },
            |_, _| { newest.set(newest.get() + 1); Ok(None) },
            recording_sender(&sent), recording_events(&events)).unwrap();
        assert!(pass());
        assert_eq!(full.get(), 1, "one whole-history read for the two recorded deliveries");
        assert_eq!(newest.get(), 1, "the never-sent q2 needs only the newest turn");
        assert_eq!(*sent.borrow(), ["turn/start q2"]);
        // The next pass (turn completed): q3 never sent, no history at all.
        assert!(pass());
        assert_eq!((full.get(), newest.get()), (1, 2));
        assert_eq!(*sent.borrow(), ["turn/start q2", "turn/start q3"]);
        // A running newest turn keeps a never-sent item queued.
        let command = queue_command(&session, "q4");
        repository.enqueue(&session, &command.thread_id, &command.management_request_id, &command.params).unwrap();
        assert!(!flush_queued_locked_with(&session, false, &repository, None,
            |_, _, _| panic!("no history for a never-sent item"), |_, _| Ok(Some("running".into())),
            recording_sender(&sent), recording_events(&events)).unwrap());
        assert_eq!(sent.borrow().len(), 2);
        drop(repository);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn idle_cancelled_head_ask_triggers_changed_hook_and_owner_dispatch() {
        use cutex::asks::model::{CloseOutcome, ExecutionState};
        let (root, repository) = queue_repository("cancel-head-flush");
        let session = format!("cutex.cancel-head-{}", uuid::Uuid::new_v4());
        let ask = admission_ask(&repository, &session);
        let command = queue_command(&session, "waiting-owner");
        repository.enqueue(&session, &command.thread_id, &command.management_request_id, &command.params).unwrap();
        let sent = std::cell::RefCell::new(Vec::new());
        let events = std::cell::RefCell::new(Vec::new());
        assert!(!flush_queued_locked(&session, false, &repository, None, idle_thread,
            recording_sender(&sent), recording_events(&events)).unwrap());
        cutex::management::v2::admission::take_change(&session);
        repository.ask_store().with_state(|state| {
            state.update_ask(&ask, Utc::now(), |ask| {
                ask.execution = ExecutionState::Cancelled;
                ask.closed = Some(CloseOutcome::Cancelled);
            });
        }).unwrap();
        assert!(cutex::management::v2::admission::take_change(&session));
        assert!(flush_queued_locked(&session, false, &repository, None, idle_thread,
            recording_sender(&sent), recording_events(&events)).unwrap());
        assert_eq!(*sent.borrow(), ["turn/start waiting-owner"]);
        assert!(clients(&repository, &session).is_empty());
        drop(repository);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn idle_owner_admission_retries_image_after_final_unsent_reservation_refusal() {
        let (root, repository) = queue_repository("idle-image-admission-retry");
        let session = format!("cutex.idle-image-{}", uuid::Uuid::new_v4());
        let mut command = queue_command(&session, "image-only");
        command.params.input = vec![json!({"type":"localImage","path":"/fixture/owner.png"})];
        repository.enqueue(&session, &command.thread_id, &command.management_request_id, &command.params).unwrap();
        cutex::management::v2::admission::take_change(&session);
        let sent = std::cell::RefCell::new(Vec::new());
        let events = std::cell::RefCell::new(Vec::new());
        let sender = |command: &UserInputSubmitCommand, method: &str, params: Value, disposition| {
            assert_eq!(params["input"][0]["type"], "localImage");
            recording_sender(&sent)(command, method, params, disposition)
        };
        // Contend at send_recorded's final reservation, before it writes Sending or calls native.
        let fence = rusqlite::Connection::open(root.join("owner-input.sqlite3")).unwrap();
        fence.execute_batch("BEGIN IMMEDIATE").unwrap();
        let error = send_recorded(&repository, &sender, &command, "turn/start",
            json!({"threadId":command.thread_id,"input":command.params.input}), UserInputDisposition::Started).unwrap_err();
        assert!(retry_deferred_queue_send(&session, &error));
        assert!(sent.borrow().is_empty(), "busy final reservation must never reach native");
        assert_eq!(repository.list(&session).unwrap().1.len(), 1);
        assert!(!cutex::management::v2::admission::take_change(&session));
        drop(fence);
        std::thread::sleep(std::time::Duration::from_millis(1100));
        assert!(cutex::management::v2::admission::take_change(&session), "no new source event should be required");
        assert!(flush_queued_locked(&session, false, &repository, None, idle_thread, &sender, recording_events(&events)).unwrap());
        assert!(repository.list(&session).unwrap().1.is_empty());
        assert_eq!(*sent.borrow(), ["turn/start image-only"]);
        assert!(!flush_queued_locked(&session, false, &repository, None, idle_thread, &sender, recording_events(&events)).unwrap());
        assert_eq!(sent.borrow().len(), 1, "coalesced retry must not submit twice");
        drop(repository);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn idle_move_owner_to_head_triggers_changed_hook_and_dispatch() {
        let (root, repository) = queue_repository("move-head-flush");
        let session = format!("cutex.move-head-{}", uuid::Uuid::new_v4());
        let ask = admission_ask(&repository, &session);
        let command = queue_command(&session, "moved-owner");
        repository.enqueue(&session, &command.thread_id, &command.management_request_id, &command.params).unwrap();
        let sent = std::cell::RefCell::new(Vec::new());
        let events = std::cell::RefCell::new(Vec::new());
        assert!(!flush_queued_locked(&session, false, &repository, None, idle_thread,
            recording_sender(&sent), recording_events(&events)).unwrap());
        let owner = repository.list(&session).unwrap().1.remove(0);
        let admission = repository.admission(&session).unwrap();
        cutex::management::v2::admission::take_change(&session);
        repository.move_admission_item(&session, &owner.queue_id, admission.order_revision,
            Some(&cutex::management::v2::admission::AdmissionRef::ask(ask)), true).unwrap();
        assert!(cutex::management::v2::admission::take_change(&session));
        assert!(flush_queued_locked(&session, false, &repository, None, idle_thread,
            recording_sender(&sent), recording_events(&events)).unwrap());
        assert_eq!(*sent.borrow(), ["turn/start moved-owner"]);
        assert!(clients(&repository, &session).is_empty());
        drop(repository);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn queue_on_an_idle_agent_with_a_paused_queue_is_held() {
        let (root, repository) = queue_repository("queue-idle-paused");
        let session = "cutex.queue-idle-paused";
        let held = queue_command(session, "held-1");
        repository
            .enqueue(session, &held.thread_id, &held.management_request_id, &held.params)
            .expect("enqueue");
        assert!(matches!(
            repository.pause(session, "interrupted", Some("turn-stopped".to_string())).unwrap(),
            cutex::management::v2::user_input::QueuePauseDecision::Paused { .. }
        ));
        let queued = submit_v2_with_repository(
            queue_command(session, "held-2"),
            &repository,
            |_, _| Some(None),
            no_history,
            never_sent,
            |_: &str, _: Option<&str>| -> anyhow::Result<bool> {
                panic!("a paused queue is not flushed")
            },
        )
        .expect("queue into a paused queue");
        assert_eq!(queued.disposition, UserInputDisposition::Queued);
        assert!(queued.queue_paused);
        assert_eq!(clients(&repository, session), ["held-1", "held-2"]);
        assert!(repository.pause_state(session).unwrap().is_some());
        drop(repository);
        std::fs::remove_dir_all(root).expect("remove user-input repository");
    }

    #[test]
    fn auto_on_idle_after_interrupt_skips_paused_owner_queue() {
        let (root, repository) = queue_repository("auto-idle-paused");
        let session = format!("cutex.auto-idle-paused-{}", uuid::Uuid::new_v4());
        let held = queue_command(&session, "held");
        repository.enqueue(&session, &held.thread_id, &held.management_request_id, &held.params).unwrap();
        repository.pause(&session, "interrupted", Some("turn-stopped".into())).unwrap();
        let sent = std::cell::RefCell::new(Vec::new());
        let mut command = queue_command(&session, "fresh");
        command.params.strategy = UserInputStrategy::Auto;
        let started = submit_v2_with_repository(command, &repository, |_, _| Some(None), no_history,
            recording_sender(&sent), |_, _| panic!("paused messages must not flush")).unwrap();
        assert_eq!(started.disposition, UserInputDisposition::Started);
        assert_eq!(*sent.borrow(), ["turn/start fresh"]);
        assert_eq!(clients(&repository, &session), ["held"]);
        assert!(repository.pause_state(&session).unwrap().is_some());

        let ask = admission_ask(&repository, &session);
        let mut command = queue_command(&session, "after-ask");
        command.params.strategy = UserInputStrategy::Auto;
        let started = submit_v2_with_repository(command, &repository, |_, _| Some(None), no_history,
            recording_sender(&sent), no_flush).unwrap();
        assert_eq!(started.disposition, UserInputDisposition::Started);
        assert!(repository.admission(&session).unwrap().items.iter().any(|item| item.id == ask));
        assert_eq!(*sent.borrow(), ["turn/start fresh", "turn/start after-ask"]);
        assert_eq!(clients(&repository, &session), ["held"]);
        drop(repository);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn queue_while_busy_waits_for_the_turn_end_flush() {
        let (root, repository) = queue_repository("queue-busy");
        let session = "cutex.queue-busy";
        let queued = submit_v2_with_repository(
            queue_command(session, "busy-1"),
            &repository,
            |_, _| Some(Some("turn-live".to_string())),
            no_history,
            never_sent,
            no_flush,
        )
        .expect("queue while busy");
        assert_eq!(queued.disposition, UserInputDisposition::Queued);
        assert!(!queued.queue_paused);
        assert_eq!(queued.turn_id.as_deref(), Some("turn-live"));
        assert_eq!(clients(&repository, session), ["busy-1"]);
        // turn/completed: the idle flush sends it.
        let sent = std::cell::RefCell::new(Vec::new());
        let events = std::cell::RefCell::new(Vec::new());
        let flushed = flush_queued_locked(
            session,
            false,
            &repository,
            None,
            idle_thread,
            recording_sender(&sent),
            recording_events(&events),
        )
        .expect("flush on turn end");
        assert!(flushed);
        assert_eq!(*sent.borrow(), ["turn/start busy-1"]);
        assert_eq!(
            *events.borrow(),
            ["cutex/userInput/submitted", "cutex/userInput/queueRemoved"]
        );
        assert!(clients(&repository, session).is_empty());
        drop(repository);
        std::fs::remove_dir_all(root).expect("remove user-input repository");
    }

    /// Unverified snapshots defer before any history read.
    #[test]
    fn deferred_flush_reads_no_native_history_and_keeps_its_retry() {
        // The retry probes the default session store after a delay. Keep its
        // HOME stable while parallel pause tests swap the process environment.
        if test_runs_in_private_home("deferred_flush_reads_no_native_history_and_keeps_its_retry") {
            return;
        }
        let (root, repository) = queue_repository("deferred-no-history");
        let session = "cutex.deferred-no-history";
        let command = queue_command(session, "waiting-owner");
        repository.enqueue(session, &command.thread_id, &command.management_request_id, &command.params).unwrap();
        std::fs::create_dir_all(root.join("asks")).unwrap();
        let legacy = root.join("asks/asks-v1.json");
        std::fs::write(&legacy, b"{}").unwrap();
        let _ = cutex::management::v2::admission::take_change(session);
        let events = std::cell::RefCell::new(Vec::new());
        assert!(!flush_queued_locked(session, false, &repository, None, no_history, never_sent,
            recording_events(&events)).unwrap());
        std::fs::remove_file(legacy).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(1100));
        assert!(cutex::management::v2::admission::take_change(session), "the deferral keeps its retry wake");
        assert_eq!(repository.list(session).unwrap().1.len(), 1, "queued input is kept");
        let sent = std::cell::RefCell::new(Vec::new());
        assert!(flush_queued_locked(session, false, &repository, None, idle_thread,
            recording_sender(&sent), recording_events(&events)).unwrap());
        assert_eq!(*sent.borrow(), ["turn/start waiting-owner"]);
        cutex::management::v2::admission::admission_settled(session);
        drop(repository);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn missed_event_completion_unblocks_queued_owner_exactly_once() {
        use cutex::asks::model::{AdmissionLease, EventOutboxRecord, LeaseHolder};
        let (root, repository) = queue_repository("missed-event-owner");
        let session = "cutex.missed-event-owner";
        let command = queue_command(session, "waiting-owner");
        repository.enqueue(session, &command.thread_id, &command.management_request_id, &command.params).unwrap();
        let store = repository.ask_store();
        let now = Utc::now();
        let lease = AdmissionLease {
            cutex_session_id: session.into(), holder: LeaseHolder::Event { event_id: "old-event".into() },
            native_message_id: "accepted-event".into(), runtime_generation: 7,
            turn_id: Some("old-turn".into()), since: now.to_rfc3339(),
        };
        store.with_state(|state| {
            state.leases.insert(session.into(), lease.clone());
            state.events.insert("old-event".into(), EventOutboxRecord {
                delegation_source_v1: false, automatic_batch_id: None,
                held_runtime_generation: None,
                event_id: "old-event".into(), cutex_session_id: session.into(), delivery_ids: vec![],
                native_message_id: "accepted-event".into(), event_artifact: None,
                turn_id: Some("old-turn".into()), acknowledged: true, created_at: now.to_rfc3339(),
                view: None, compacted_at: None, compaction_reminder_pending: false,
            });
        }).unwrap();
        let sent = std::cell::RefCell::new(Vec::new());
        let events = std::cell::RefCell::new(Vec::new());
        assert!(!flush_queued_locked(session, false, &repository, None, idle_thread,
            recording_sender(&sent), recording_events(&events)).unwrap());
        super::super::claude_runtime::reconcile_observed_history(&store, &lease, "thread-q",
            &json!({"thread":{"id":"thread-q","turns":[{"id":"old-turn","status":"completed"}]}})).unwrap();
        assert!(flush_queued_locked(session, false, &repository, None, idle_thread,
            recording_sender(&sent), recording_events(&events)).unwrap());
        assert!(!flush_queued_locked(session, false, &repository, None, idle_thread,
            recording_sender(&sent), recording_events(&events)).unwrap());
        assert_eq!(*sent.borrow(), ["turn/start waiting-owner"]);
        assert!(clients(&repository, session).is_empty());
        assert!(store.inspect(|state| state.events["old-event"].acknowledged).unwrap());
        drop(repository);
        std::fs::remove_dir_all(root).unwrap();
    }

    /// The race: the turn ends and its idle flush runs on an empty queue; the
    /// client, which still saw the turn running, then submits `queue`. Before,
    /// the item waited for the next turn end / reconnect; now it goes out.
    #[test]
    fn queue_right_after_the_idle_flush_goes_out() {
        let (root, repository) = queue_repository("queue-race");
        let session = "cutex.queue-race";
        let events = std::cell::RefCell::new(Vec::new());
        let flushed = flush_queued_locked(
            session,
            false,
            &repository,
            None,
            idle_thread,
            never_sent,
            recording_events(&events),
        )
        .expect("idle flush on an empty queue");
        assert!(!flushed);
        let sent = std::cell::RefCell::new(Vec::new());
        let execution = submit_v2_with_repository(
            queue_command(session, "late-1"),
            &repository,
            |_, _| Some(None),
            no_history,
            recording_sender(&sent),
            no_flush,
        )
        .expect("late queue submit");
        assert_eq!(execution.disposition, UserInputDisposition::Started);
        assert_eq!(execution.turn_id.as_deref(), Some("turn-new"));
        assert_eq!(*sent.borrow(), ["turn/start late-1"]);
        assert!(clients(&repository, session).is_empty());
        drop(repository);
        std::fs::remove_dir_all(root).expect("remove user-input repository");
    }

    #[test]
    fn queue_on_an_idle_agent_sends_older_waiting_items_first() {
        let (root, repository) = queue_repository("queue-idle-older");
        let session = "cutex.queue-idle-older";
        let older = queue_command(session, "older-1");
        repository
            .enqueue(session, &older.thread_id, &older.management_request_id, &older.params)
            .expect("enqueue");
        let sent = std::cell::RefCell::new(Vec::new());
        let events = std::cell::RefCell::new(Vec::new());
        let execution = submit_v2_with_repository(
            queue_command(session, "newer-1"),
            &repository,
            |_, _| Some(None),
            no_history,
            never_sent,
            |session: &str, stop_before: Option<&str>| {
                assert_eq!(stop_before, Some("newer-1"));
                flush_queued_locked(
                    session,
                    false,
                    &repository,
                    stop_before,
                    idle_thread,
                    recording_sender(&sent),
                    recording_events(&events),
                )
            },
        )
        .expect("queue behind an older item");
        assert_eq!(execution.disposition, UserInputDisposition::Queued);
        assert!(!execution.queue_paused);
        assert_eq!(*sent.borrow(), ["turn/start older-1"]);
        assert_eq!(clients(&repository, session), ["newer-1"]);
        // The flush never sends the item the submit has not announced yet.
        let none = flush_queued_locked(
            session,
            false,
            &repository,
            Some("newer-1"),
            idle_thread,
            never_sent,
            recording_events(&events),
        )
        .expect("stop before the new item");
        assert!(!none);
        drop(repository);
        std::fs::remove_dir_all(root).expect("remove user-input repository");
    }

    /// A fake native thread whose accepted input stays invisible: a started
    /// turn is listed `inProgress` with no items (the userMessage shows up
    /// late, as native r50 does right after `turn/start` / `turn/steer`).
    struct LateVisibleNative {
        turns: Mutex<Vec<String>>,
        sends: Mutex<Vec<String>>,
    }

    impl LateVisibleNative {
        fn new() -> Self {
            Self { turns: Mutex::new(Vec::new()), sends: Mutex::new(Vec::new()) }
        }

        fn read(&self, thread_id: &str) -> anyhow::Result<Value> {
            let turns = self.turns.lock().unwrap();
            Ok(json!({"thread": {"id": thread_id, "turns": turns.iter().map(|id| json!({
                "id": id, "status": "inProgress", "items": []
            })).collect::<Vec<_>>()}}))
        }

        fn send(
            &self,
            command: &UserInputSubmitCommand,
            method: &str,
            disposition: UserInputDisposition,
        ) -> Result<UserInputSubmitExecution, UserInputExecutionError> {
            self.sends
                .lock()
                .unwrap()
                .push(format!("{method} {}", command.params.client_user_message_id));
            let mut turns = self.turns.lock().unwrap();
            if method == "turn/start" {
                let next = format!("turn-{}", turns.len() + 1);
                turns.push(next);
            }
            Ok(UserInputSubmitExecution {
                join_refusal: None, queued_reason: None,
                disposition,
                app_server_accepted: true,
                native_request_id: None,
                native_method: Some(method.to_string()),
                turn_id: turns.last().cloned(),
                queue: None,
                queue_paused: false, passive_notes: None,
            })
        }

        fn active(&self) -> Option<Option<String>> {
            Some(self.turns.lock().unwrap().last().cloned())
        }
    }

    fn retry_command(session: &str, request: &str) -> UserInputSubmitCommand {
        UserInputSubmitCommand {
            management_request_id: request.to_string(),
            cutex_session_id: session.to_string(),
            thread_id: "thread-c010".to_string(),
            params: cutex::management::v2::user_input::UserInputSubmitParams {
                interrupt_send: None,
                join_delegation: None,
                client_user_message_id: "same-client-message".to_string(),
                origin: UserInputOrigin {
                    kind: UserInputOriginKind::Other,
                    client_id: "desktop".to_string(),
                },
                strategy: UserInputStrategy::Auto,
                input: vec![json!({"type": "text", "text": "hello", "text_elements": []})],
                expected_turn_id: None,
            },
        }
    }

    /// C-010 (Kutex): concurrent retries of one clientUserMessageId under
    /// different management requestIds. The session input lock serializes
    /// them, but the first one's userMessage is not yet visible in
    /// `thread/read` when the next runs, so history-based dedupe missed it
    /// and the retries steered the same input again.
    #[test]
    fn concurrent_retries_of_one_client_message_reach_native_once() {
        let (root, repository) = queue_repository("c010-concurrent");
        let session = "cutex.c010";
        let native = LateVisibleNative::new();
        let session_lock = Mutex::new(());
        let barrier = std::sync::Barrier::new(3);
        let results: Vec<_> = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..3)
                .map(|attempt| {
                    let (native, repository, session_lock, barrier) =
                        (&native, &repository, &session_lock, &barrier);
                    scope.spawn(move || {
                        barrier.wait();
                        let _guard = session_lock.lock().unwrap();
                        submit_v2_with_repository(
                            retry_command(session, &format!("request-{attempt}")),
                            repository,
                            |_, _| native.active(),
                            |_, thread| native.read(thread),
                            |command, method, _, disposition| native.send(command, method, disposition),
                            no_flush,
                        )
                    })
                })
                .collect();
            handles.into_iter().map(|handle| handle.join().unwrap()).collect()
        });
        assert_eq!(*native.sends.lock().unwrap(), ["turn/start same-client-message"]);
        let mut dispositions: Vec<_> = results
            .into_iter()
            .map(|result| result.expect("every retry succeeds").disposition)
            .collect();
        dispositions.sort_by_key(|disposition| format!("{disposition:?}"));
        assert_eq!(
            dispositions,
            [
                UserInputDisposition::Deduplicated,
                UserInputDisposition::Deduplicated,
                UserInputDisposition::Started
            ]
        );
        drop(repository);
        std::fs::remove_dir_all(root).expect("remove user-input repository");
    }

    fn accepted(turn: &str) -> impl Fn(
        &UserInputSubmitCommand,
        &str,
        Value,
        UserInputDisposition,
    ) -> Result<UserInputSubmitExecution, UserInputExecutionError>
           + '_ {
        move |_, method, _, disposition| {
            Ok(UserInputSubmitExecution {
                join_refusal: None, queued_reason: None,
                disposition,
                app_server_accepted: true,
                native_request_id: None,
                native_method: Some(method.to_string()),
                turn_id: Some(turn.to_string()),
                queue: None,
                queue_paused: false, passive_notes: None,
            })
        }
    }

    fn thread_with(turns: Value) -> impl Fn(&str, &str) -> anyhow::Result<Value> {
        move |_, thread| Ok(json!({"thread": {"id": thread, "turns": turns.clone()}}))
    }

    fn outcome_unknown_error() -> UserInputExecutionError {
        UserInputExecutionError {
            stage: "native_request".to_string(),
            code: "request_outcome_unknown".to_string(),
            message: "transport closed".to_string(),
            retryable: false,
            details: json!({}),
            outcome_unknown: true,
        }
    }

    /// The accepted delivery is durable: a retry after a management restart,
    /// still before the userMessage is visible, sends nothing.
    #[test]
    fn accepted_delivery_dedupes_late_visible_retries_across_reopen() {
        let (root, repository) = queue_repository("c010-reopen");
        let session = "cutex.c010-reopen";
        submit_v2_with_repository(
            retry_command(session, "request-1"),
            &repository,
            |_, _| Some(None),
            no_history,
            accepted("turn-a"),
            no_flush,
        )
        .expect("first submit starts");
        drop(repository);
        let repository = UserInputRepository::open(&root).expect("reopen");
        for attempt in 2..5 {
            let retry = submit_v2_with_repository(
                retry_command(session, &format!("request-{attempt}")),
                &repository,
                |_, _| Some(Some("turn-a".to_string())),
                thread_with(json!([{"id": "turn-a", "status": "inProgress", "items": []}])),
                never_sent,
                no_flush,
            )
            .expect("retry is deduplicated");
            assert_eq!(retry.disposition, UserInputDisposition::Deduplicated);
            assert_eq!(retry.turn_id.as_deref(), Some("turn-a"));
        }
        drop(repository);
        std::fs::remove_dir_all(root).expect("remove user-input repository");
    }

    /// Same id with other input or origin is still a conflict, never a dedupe.
    #[test]
    fn accepted_delivery_keeps_payload_and_origin_conflicts() {
        let (root, repository) = queue_repository("c010-conflict");
        let session = "cutex.c010-conflict";
        submit_v2_with_repository(
            retry_command(session, "request-1"),
            &repository,
            |_, _| Some(None),
            no_history,
            accepted("turn-a"),
            no_flush,
        )
        .expect("first submit starts");
        for change_origin in [false, true] {
            let mut command = retry_command(session, "request-2");
            if change_origin {
                command.params.origin.client_id = "another-client".to_string();
            } else {
                command.params.input = vec![json!({"type": "text", "text": "other", "text_elements": []})];
            }
            let error = submit_v2_with_repository(
                command,
                &repository,
                |_, _| panic!("conflict before routing"),
                |_, _| panic!("conflict before the history read"),
                never_sent,
                no_flush,
            )
            .expect_err("conflict");
            assert_eq!(error.code, "idempotency_conflict");
        }
        drop(repository);
        std::fs::remove_dir_all(root).expect("remove user-input repository");
    }

    /// A receipt only proves delivery into the thread it names and while that
    /// turn is still listed: after a history revert (turn gone) or on another
    /// native thread the input is sent again; a forked session has its own ids.
    #[test]
    fn accepted_delivery_does_not_survive_revert_other_thread_or_fork() {
        if crate::cli_app::test_home::runs_in_private_process(
            "cli_app::app_server_user_input::tests::accepted_delivery_does_not_survive_revert_other_thread_or_fork",
        ) { return; }
        for case in ["revert", "thread", "fork"] {
            let (root, repository) = queue_repository(&format!("c010-scope-{case}"));
            submit_v2_with_repository(
                retry_command("cutex.c010-scope", "request-1"),
                &repository,
                |_, _| Some(None),
                no_history,
                accepted("turn-a"),
                no_flush,
            )
            .expect("first submit starts");
            let mut command = retry_command(
                if case == "fork" { "cutex.c010-fork" } else { "cutex.c010-scope" },
                "request-2",
            );
            if case == "thread" {
                command.thread_id = "thread-other".to_string();
            }
            let turns = if case == "revert" {
                json!([])
            } else {
                json!([{"id": "turn-a", "status": "completed", "items": []}])
            };
            let sends = std::cell::Cell::new(0);
            let result = submit_v2_with_repository(
                command,
                &repository,
                |_, _| None,
                thread_with(turns),
                |command, method, params, disposition| {
                    sends.set(sends.get() + 1);
                    accepted("turn-b")(command, method, params, disposition)
                },
                no_flush,
            )
            .expect("resubmit");
            assert_eq!(sends.get(), 1, "{case}: sent again");
            assert_eq!(result.disposition, UserInputDisposition::Started);
            drop(repository);
            std::fs::remove_dir_all(root).expect("remove user-input repository");
        }
    }

    /// Outcome unknown (transport failure after the request left): a retry
    /// neither sends nor claims success while the input may still land
    /// (`user_input_in_progress`); the history settles it: the input shows up
    /// (deduplicated), or the thread is idle without it past the grace period
    /// (sent again).
    #[test]
    fn unknown_delivery_blocks_resend_until_the_history_settles_it() {
        if test_runs_in_private_home("unknown_delivery_blocks_resend_until_the_history_settles_it") { return; }
        let (root, repository) = queue_repository("c010-unknown");
        let session = "cutex.c010-unknown";
        let client = "same-client-message";
        let error = submit_v2_with_repository(
            retry_command(session, "request-1"),
            &repository,
            |_, _| Some(None),
            no_history,
            |_, _, _, _| Err(outcome_unknown_error()),
            no_flush,
        )
        .expect_err("outcome unknown");
        assert!(error.outcome_unknown);
        let unknown = repository.delivery(session, client).unwrap().expect("recorded");
        assert!(matches!(unknown, InputDelivery::Unknown { .. }));
        // A turn runs (maybe ours, history not caught up yet), or the thread
        // is idle but the unknown send is recent: wait.
        for turns in [
            json!([{"id": "turn-x", "status": "inProgress", "items": []}]),
            json!([]),
        ] {
            let pending = submit_v2_with_repository(
                retry_command(session, "request-2"),
                &repository,
                |_, _| Some(None),
                thread_with(turns),
                never_sent,
                no_flush,
            )
            .expect_err("in progress");
            assert_eq!(pending.code, "user_input_in_progress");
            assert!(pending.retryable);
            assert!(!pending.outcome_unknown);
            assert_eq!(pending.details["delivery"], "unknown");
        }
        // It landed after all: deduplicated, nothing sent.
        let landed = submit_v2_with_repository(
            retry_command(session, "request-3"),
            &repository,
            |_, _| Some(None),
            thread_with(json!([{"id": "turn-x", "status": "completed", "items": [
                {"type": "userMessage", "id": "i", "clientId": client, "content": []}
            ]}])),
            never_sent,
            no_flush,
        )
        .expect("landed");
        assert_eq!(landed.disposition, UserInputDisposition::Deduplicated);
        assert_eq!(landed.turn_id.as_deref(), Some("turn-x"));
        // It did not land: idle thread without it, past the grace period.
        let old = InputDelivery::Unknown {
            thread_id: "thread-c010".to_string(),
            since: (Utc::now() - chrono::Duration::hours(1)).to_rfc3339(),
        };
        assert!(repository
            .set_delivery(session, client, Some(&unknown), Some(old))
            .unwrap());
        let sends = std::cell::Cell::new(0);
        let resent = submit_v2_with_repository(
            retry_command(session, "request-4"),
            &repository,
            |_, _| Some(None),
            thread_with(json!([])),
            |command, method, params, disposition| {
                sends.set(sends.get() + 1);
                accepted("turn-y")(command, method, params, disposition)
            },
            no_flush,
        )
        .expect("resent");
        assert_eq!(sends.get(), 1);
        assert_eq!(resent.disposition, UserInputDisposition::Started);
        assert!(matches!(
            repository.delivery(session, client).unwrap(),
            Some(InputDelivery::Accepted { turn_id: Some(turn), .. }) if turn == "turn-y"
        ));
        drop(repository);
        std::fs::remove_dir_all(root).expect("remove user-input repository");
    }

    /// The reservation: while a send is recorded in flight (another process,
    /// or a crash mid-send), a submit never sends a second native request; a
    /// definite native refusal clears the reservation so a retry may send.
    #[test]
    fn in_flight_reservation_admits_one_sender_and_refusal_releases_it() {
        if test_runs_in_private_home("in_flight_reservation_admits_one_sender_and_refusal_releases_it") { return; }
        let (root, repository) = queue_repository("c010-reserve");
        let session = "cutex.c010-reserve";
        let client = "same-client-message";
        let command = retry_command(session, "request-1");
        assert_eq!(
            repository.register_identity(session, &command.params).unwrap(),
            ClientIdentityDecision::New
        );
        let sending = InputDelivery::Sending {
            thread_id: "thread-c010".to_string(),
            since: Utc::now().to_rfc3339(),
        };
        assert!(repository.set_delivery(session, client, None, Some(sending.clone())).unwrap());
        // A second reservation loses the compare-and-set.
        assert!(!repository.set_delivery(session, client, None, Some(sending.clone())).unwrap());
        let busy = send_recorded(
            &repository,
            &never_sent,
            &command,
            "turn/start",
            json!({}),
            UserInputDisposition::Started,
        )
        .expect_err("reserved by another sender");
        assert_eq!(busy.code, "user_input_in_progress");
        assert_eq!(busy.details["delivery"], "sending");
        let retry = submit_v2_with_repository(
            retry_command(session, "request-2"),
            &repository,
            |_, _| Some(None),
            thread_with(json!([])),
            never_sent,
            no_flush,
        )
        .expect_err("in flight");
        assert_eq!(retry.code, "user_input_in_progress");
        // A definite refusal releases the reservation.
        assert!(repository.set_delivery(session, client, Some(&sending), None).unwrap());
        let refused = send_recorded(
            &repository,
            &|_: &UserInputSubmitCommand, _: &str, _: Value, _: UserInputDisposition| {
                Err(UserInputExecutionError {
                    stage: "native_request".to_string(),
                    code: "native_request_failed".to_string(),
                    message: "refused".to_string(),
                    retryable: false,
                    details: json!({}),
                    outcome_unknown: false,
                })
            },
            &command,
            "turn/start",
            json!({}),
            UserInputDisposition::Started,
        )
        .expect_err("refused");
        assert_eq!(refused.code, "native_request_failed");
        assert_eq!(repository.delivery(session, client).unwrap(), None);
        drop(repository);
        std::fs::remove_dir_all(root).expect("remove user-input repository");
    }

    /// Native accepted it but the acceptance could not be recorded: the
    /// outcome is reported unknown and not blindly retryable.
    #[test]
    fn unrecorded_acceptance_is_outcome_unknown() {
        let (root, repository) = queue_repository("c010-record-failure");
        let session = "cutex.c010-record-failure";
        let error = submit_v2_with_repository(
            retry_command(session, "request-1"),
            &repository,
            |_, _| Some(None),
            no_history,
            |command, method, params, disposition| {
                // Lose the identity after native accepted, before the record.
                repository.clear_session(session).unwrap();
                accepted("turn-a")(command, method, params, disposition)
            },
            no_flush,
        )
        .expect_err("unrecorded");
        assert!(error.outcome_unknown);
        assert!(!error.retryable);
        assert_eq!(error.stage, "post_submit");
        drop(repository);
        std::fs::remove_dir_all(root).expect("remove user-input repository");
    }

    /// A queue flush whose native send was accepted but whose event append
    /// failed leaves the item queued; the next flush removes it without a
    /// second native send, even before the userMessage is visible.
    #[test]
    fn accepted_queue_flush_is_not_resent_after_an_event_failure() {
        let (root, repository) = queue_repository("c010-flush");
        let session = "cutex.c010-flush";
        let command = queue_command(session, "queued-1");
        repository
            .enqueue(session, &command.thread_id, &command.management_request_id, &command.params)
            .unwrap();
        let sent = std::cell::RefCell::new(Vec::new());
        assert!(flush_queued_locked(
            session,
            false,
            &repository,
            None,
            idle_thread,
            recording_sender(&sent),
            |_, _, _, _| anyhow::bail!("injected event failure"),
        )
        .is_err());
        assert_eq!(*sent.borrow(), ["turn/start queued-1"]);
        assert_eq!(clients(&repository, session), ["queued-1"]);
        // Accepted queue items cannot be edited any more.
        let item = repository.list(session).unwrap().1.remove(0);
        let edit = repository
            .update(
                session,
                &item.queue_id,
                item.revision,
                vec![json!({"type": "text", "text": "edited", "text_elements": []})],
            )
            .expect_err("edit after acceptance");
        assert!(edit
            .downcast_ref::<cutex::management::v2::user_input::QueueInputAlreadySubmitted>()
            .is_some());
        drop(repository);
        let repository = UserInputRepository::open(&root).unwrap();
        let events = std::cell::RefCell::new(Vec::new());
        assert!(flush_queued_locked(
            session,
            false,
            &repository,
            None,
            thread_with(json!([{"id": "turn-new", "status": "inProgress", "items": []}])),
            never_sent,
            recording_events(&events),
        )
        .unwrap());
        assert!(clients(&repository, session).is_empty());
        assert_eq!(*events.borrow(), ["cutex/userInput/queueRemoved"]);
        drop(repository);
        std::fs::remove_dir_all(root).expect("remove user-input repository");
    }
    fn owner_join_fixture(label: &str) -> (std::path::PathBuf, cutex::management::v2::user_input::UserInputRepository, UserInputSubmitCommand) {
        use cutex::asks::model::{AskBody, AskOptions, Requester, AttemptRecord, AttemptState, ExecutionState, AdmissionLease, LeaseHolder};
        use cutex::asks::store::NewAsk;
        let (root, repository) = queue_repository(label);
        let mut command = queue_command(label, "owner-input");
        command.params.strategy = UserInputStrategy::Auto;
        let now = Utc::now();
        let ask = repository.ask_store().with_state(|state| {
            let new = NewAsk { owner_project: None, ask_id: None, action_id: "fixture".into(),
                requester: Requester::Agent { cutex_session_id: "cutex.requester".into(), name: None },
                target_cutex_session_id: label.into(), target_name: None, project_id: None,
                body: AskBody { text: "brief".into(), text_bytes: 5, text_sha256: "brief-hash".into(), text_artifact: None, attachments: vec![] },
                title: None, options: AskOptions::default(), follow_up_of: None, parent_ask: None, gate: None };
            let mut ask = state.create_ask(new, now).unwrap().0;
            let mut attempt = AttemptRecord::submitting(1, "native-ask".into(), 7, now.to_rfc3339());
            attempt.state = AttemptState::Running;
            attempt.turn_id = Some("delegation-turn".into());
            ask.attempts.push(attempt);
            ask.execution = ExecutionState::Running;
            state.asks.insert(ask.ask_id.clone(), ask.clone().into());
            state.leases.insert(label.into(), AdmissionLease { cutex_session_id: label.into(),
                holder: LeaseHolder::Ask { ask_id: ask.ask_id.clone(), attempt: 1 },
                native_message_id: "native-ask".into(), runtime_generation: 7,
                turn_id: Some("delegation-turn".into()), since: now.to_rfc3339() });
            ask
        }).unwrap();
        command.params.join_delegation = Some(cutex::management::v2::user_input::OwnerJoinDelegation {
            ask_id: ask.ask_id, attempt: 1, expected_turn_id: "delegation-turn".into(), runtime_generation: 7 });
        repository.register_identity(label, &command.params).unwrap();
        (root, repository, command)
    }

    #[test]
    fn owner_join_direct_and_queued_steer_native_and_claude_and_return_owner_flag() {
        for (provider, runtime) in [("native", OwnerSteerRuntime::Native), ("claude-steering", OwnerSteerRuntime::Claude)] {
            for queued in [false, true] {
                let label = format!("join-{provider}-{queued}");
                let (root, repository, command) = owner_join_fixture(&label);
                if queued { repository.enqueue(&label, &command.thread_id, &command.management_request_id, &command.params).unwrap(); }
                let before = repository.list(&label).unwrap();
                let calls = std::cell::RefCell::new(Vec::new());
                let sender = |cmd: &UserInputSubmitCommand, method: &str, params: Value, disposition| {
                    assert_eq!(method, "turn/steer");
                    assert_eq!(params["expectedTurnId"], "delegation-turn");
                    assert!(params.get("joinDelegation").is_none(), "consent is daemon-only");
                    let mut result = recording_sender(&calls)(cmd, method, params, disposition)?;
                    result.turn_id = Some("delegation-turn".into());
                    // Both adapters emit the native item notification before the turn completes.
                    cutex::asks::observe::observe(&repository.ask_store(), &label, "item/started",
                        &json!({"threadId": "thread-q", "turnId": "delegation-turn", "item": {"type": "userMessage", "id": cmd.params.client_user_message_id}}), Utc::now()).unwrap();
                    Ok(result)
                };
                let result = if queued {
                    steer_queued_at_generation(7, &command, true, &repository, Some("delegation-turn".into()), true, || supports_owner_steer_for(runtime, 7, |generation| { assert_eq!(generation, 7); Some(json!({"input":{"sameTurnSteering":true}})) }), sender)
                } else {
                    route_owner_join(&command, &repository, Some("delegation-turn".into()), 7, || supports_owner_steer_for(runtime, 7, |generation| { assert_eq!(generation, 7); Some(json!({"input":{"sameTurnSteering":true}})) }), &|cmd, method, params, disposition| send_recorded(&repository, &sender, cmd, method, params, disposition))
                }.unwrap();
                assert_eq!(result.disposition, UserInputDisposition::Steered);
                assert_eq!(*calls.borrow(), ["turn/steer owner-input"]);
                assert_eq!(repository.list(&label).unwrap(), before, "only queue dispatch removes an accepted item");
                cutex::asks::observe::observe(&repository.ask_store(), &label, "turn/completed",
                    &json!({"threadId": "thread-q", "turn": {"id": "delegation-turn", "status": "completed", "items": []}}), Utc::now()).unwrap();
                let state = repository.ask_store().snapshot().unwrap();
                let answer = state.answers.values().next().unwrap();
                assert!(answer.metadata.owner_steered);
                assert_eq!(state.deliveries.len(), 1, "result returned to requester");
                let returned = cutex::asks::returns::return_item(&repository.ask_store(), &state, state.deliveries.values().next().unwrap()).unwrap();
                let returned = cutex::asks::returns::item_json(&returned);
                assert!(returned["flags"].as_array().unwrap().contains(&json!("ownerSteered")));
                drop(repository);
                std::fs::remove_dir_all(root).unwrap();
            }
        }
    }

    #[test]
    fn owner_join_stale_identity_or_lease_never_steers_or_starts() {
        for changed in ["ask", "attempt", "turn", "generation", "liveGeneration", "idle", "leaseTurn", "leaseGeneration", "leaseOwner", "closed", "askClosed", "target", "newAttempt"] {
            let label = format!("join-stale-{changed}");
            let (root, repository, mut command) = owner_join_fixture(&label);
            repository.enqueue(&label, &command.thread_id, &command.management_request_id, &command.params).unwrap();
            let before = repository.list(&label).unwrap();
            let join = command.params.join_delegation.as_mut().unwrap();
            let fixture_ask_id = join.ask_id.clone();
            match changed {
                "ask" => join.ask_id = "other".into(),
                "attempt" => join.attempt = 2,
                "turn" => join.expected_turn_id = "old".into(),
                "generation" => join.runtime_generation = 8,
                _ => {}
            }
            repository.ask_store().with_state(|state| {
                let lease = state.leases.get_mut(&label).unwrap();
                match changed {
                    "leaseTurn" => lease.turn_id = Some("other".into()),
                    "leaseGeneration" => lease.runtime_generation = 8,
                    "leaseOwner" => lease.holder = cutex::asks::model::LeaseHolder::Owner,
                    "closed" => state.asks.get_mut(&fixture_ask_id).unwrap().execution = cutex::asks::model::ExecutionState::Answered,
                    "askClosed" => state.asks.get_mut(&fixture_ask_id).unwrap().closed = Some(cutex::asks::model::CloseOutcome::Abandoned),
                    "target" => state.asks.get_mut(&fixture_ask_id).unwrap().target_cutex_session_id = "other-agent".into(),
                    "newAttempt" => state.asks.get_mut(&fixture_ask_id).unwrap().attempts.last_mut().unwrap().n = 2,
                    _ => {}
                }
            }).unwrap();
            let active = (changed != "idle").then(|| "delegation-turn".into());
            let generation = if changed == "liveGeneration" { 8 } else { 7 };
            let error = steer_queued_at_generation(generation, &command, true, &repository, active.clone(), true, || true, never_sent).unwrap_err();
            assert_eq!(error.details["reason"], "joinChanged", "{changed}");
            assert_eq!(repository.list(&label).unwrap(), before);
            assert!(repository.delivery(&label, "owner-input").unwrap().is_none());
            let direct = route_owner_join(&command, &repository, active, generation, || true, &never_sent).unwrap();
            assert!(direct.queue.is_some());
            assert_eq!(direct.join_refusal.as_deref(), Some("joinChanged"));
            drop(repository);
            std::fs::remove_dir_all(root).unwrap();
        }
    }

    #[test]
    fn owner_join_runtime_refusals_keep_input_queued_and_unknown_is_never_retried() {
        for reason in ["runtimeNoSteer", "runtimeRefused", "unknown"] {
            let label = format!("join-refuse-{reason}");
            let (root, repository, command) = owner_join_fixture(&label);
            let calls = std::cell::Cell::new(0);
            let sender = |_: &UserInputSubmitCommand, _: &str, _: Value, _: UserInputDisposition| {
                calls.set(calls.get() + 1);
                Err(UserInputExecutionError { stage: "native".into(), code: "native_request_failed".into(), message: "guarded phase".into(),
                    retryable: false, outcome_unknown: reason == "unknown", details: json!({"nativeError": {"code": -32000, "message": "guarded phase"}}) })
            };
            let direct = route_owner_join(&command, &repository, Some("delegation-turn".into()), 7, || reason != "runtimeNoSteer", &|cmd, method, params, disposition| send_recorded(&repository, &sender, cmd, method, params, disposition));
            if reason == "unknown" {
                assert_eq!(direct.unwrap_err().code, "outcome_unknown");
                assert!(repository.delivery(&label, "owner-input").unwrap().is_some());
            } else {
                let result = direct.unwrap();
                assert_eq!(result.disposition, UserInputDisposition::Queued);
                assert_eq!(result.join_refusal.as_deref(), Some(reason));
                assert_eq!(repository.list(&label).unwrap().1.len(), 1);
                // The queue item has no join intent: subsequent automatic delivery is a separate turn.
                assert!(serde_json::to_value(result.queue).unwrap().get("joinDelegation").is_none());
            }
            assert_eq!(calls.get(), usize::from(reason != "runtimeNoSteer"));
            drop(repository);
            std::fs::remove_dir_all(root).unwrap();
        }
    }

    #[test]
    fn owner_join_claude_only_refuses_explicit_current_generation_unsupported() {
        for caps in [None, Some(json!({})), Some(json!({"input":{"sameTurnSteering":true}}))] {
            assert!(supports_owner_steer_for(OwnerSteerRuntime::Claude, 7, |generation| { assert_eq!(generation,7); caps }));
        }
        assert!(!supports_owner_steer_for(OwnerSteerRuntime::Claude, 7, |_| Some(json!({"input":{"sameTurnSteering":false}}))));
        assert!(supports_owner_steer_for(OwnerSteerRuntime::Native, 7, |_| panic!("native does not use Claude capability files")));
        assert!(!supports_owner_steer_for(OwnerSteerRuntime::Unsupported, 7, |_| panic!("unsupported runtime cannot steer")));
        assert!(supports_owner_steer_for(OwnerSteerRuntime::Claude, 8, |generation| {
            assert_eq!(generation, 8);
            // An old explicit refusal must not veto a restarted adapter.
            if generation == 7 { Some(json!({"input":{"sameTurnSteering":false}})) } else { None }
        }));
    }

    #[test]
    fn queue_claude_capability_unknown_or_supported_sends_once_but_false_keeps_input() {
        for (label, caps, allowed) in [
            ("transient-rpc", None, true),
            ("missing-flag", Some(json!({})), true),
            ("supported", Some(json!({"input":{"sameTurnSteering":true}})), true),
            ("unsupported", Some(json!({"input":{"sameTurnSteering":false}})), false),
        ] {
            let (root, repository) = queue_repository(label);
            let command = queue_command(label, "original-client");
            repository.enqueue(&command.cutex_session_id, &command.thread_id,
                &command.management_request_id, &command.params).unwrap();
            let calls = std::cell::Cell::new(0);
            let result = steer_queued_at_generation(7, &command, false, &repository,
                Some("running-turn".into()), false,
                || supports_owner_steer_for(OwnerSteerRuntime::Claude, 7, |generation| {
                    assert_eq!(generation, 7);
                    caps
                }),
                |sent, method, params, disposition| {
                    calls.set(calls.get() + 1);
                    assert_eq!(method, "turn/steer");
                    assert_eq!(params["expectedTurnId"], "running-turn");
                    assert_eq!(params["clientUserMessageId"], "original-client");
                    assert_eq!(params["input"], json!(command.params.input));
                    accepted("running-turn")(sent, method, params, disposition)
                });
            assert_eq!(calls.get(), usize::from(allowed));
            if allowed {
                assert!(result.unwrap().app_server_accepted);
                assert!(matches!(repository.delivery(label, "original-client").unwrap(), Some(InputDelivery::Accepted { .. })));
            } else {
                let error = result.unwrap_err();
                assert_eq!(error.details["reason"], "runtimeNoSteer");
                assert!(error.details.get("nativeError").is_none());
                assert_eq!(clients(&repository, label), ["original-client"]);
            }
            drop(repository);
            std::fs::remove_dir_all(root).unwrap();
        }
    }

    #[test]
    fn queue_claude_unknown_capability_native_unsupported_is_definite_and_not_resent() {
        let (root, repository) = queue_repository("unknown-native-unsupported");
        let command = queue_command("unknown-native-unsupported", "original-client");
        repository.enqueue(&command.cutex_session_id, &command.thread_id,
            &command.management_request_id, &command.params).unwrap();
        let calls = std::cell::Cell::new(0);
        let error = steer_queued_at_generation(7, &command, false, &repository,
            Some("running-turn".into()), false,
            || supports_owner_steer_for(OwnerSteerRuntime::Claude, 7, |_| None),
            |_, _, _, _| {
                calls.set(calls.get() + 1);
                Err(UserInputExecutionError {
                    stage: "native_request".into(),
                    code: "native_request_failed".into(), message: "unsupported".into(),
                    retryable: false, outcome_unknown: false,
                    details: json!({"nativeError":{"code":-32601,"message":"unsupported"}}),
                })
            }).unwrap_err();
        assert_eq!(calls.get(), 1);
        assert_eq!(error.details["reason"], "runtimeNoSteer");
        assert_eq!(error.details["nativeError"]["code"], -32601);
        assert!(!error.outcome_unknown);
        assert_eq!(clients(&repository, &command.cutex_session_id), ["original-client"]);
        drop(repository);
        std::fs::remove_dir_all(root).unwrap();
    }


    /// r289 (fail-closed provenance): in a cold process, held records are
    /// read from disk. A record without `ownerAuthorized` (written by r288)
    /// or with `false` lands but keeps the owner's Stop hold and gate; only a
    /// record with `true` lifts it.
    #[test]
    fn cold_loaded_held_input_lifts_the_stop_hold_only_with_owner_provenance() {
        if test_runs_in_private_home("cold_loaded_held_input_lifts_the_stop_hold_only_with_owner_provenance") { return; }
        use cutex::asks::store::{AskStore, RuntimeCommand};
        use cutex::management::v2::owner_held::HeldOwnerInput;
        let cases = [("cutex.held-legacy", None), ("cutex.held-shared", Some(false)), ("cutex.held-owner", Some(true))];
        let store = AskStore::open_default().unwrap();
        let mut inputs = Vec::new();
        for (session, flag) in cases {
            store.with_state(|state| cutex::asks::control::owner_stop(state, session, chrono::Utc::now())).unwrap();
            let held = HeldOwnerInput::new(session, &format!("{session}-input"), &format!("{session}-req"), "thread-q",
                super::super::owner_admission::wire_params(&auto_command(session, &format!("{session}-input"))), false, chrono::Utc::now());
            let mut record = serde_json::to_value(&held).unwrap();
            match flag {
                None => { record.as_object_mut().unwrap().remove("ownerAuthorized"); }
                Some(flag) => record["ownerAuthorized"] = json!(flag),
            }
            inputs.push(record);
        }
        // Written before this process touches the held store: a cold load.
        let path = cutex::config::paths::runtime_dir().unwrap().join("management-v2").join("owner-held-inputs.json");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, serde_json::to_vec(&json!({"inputs": inputs})).unwrap()).unwrap();
        let landed = std::sync::Mutex::new(Vec::new());
        let submit = |command: UserInputSubmitCommand| {
            landed.lock().unwrap().push(command.cutex_session_id.clone());
            // r290 P1: the route runs as the owner only for owner-proven records.
            assert_eq!(cutex::management::users::caller_is_owner(), command.cutex_session_id == "cutex.held-owner",
                "{}", command.cutex_session_id);
            Ok(started(&command))
        };
        std::thread::scope(|scope| scope.spawn(|| {
            cutex::management::v2::session_coordination::set_thread_lane_try_only(true);
            while super::super::owner_admission::admit_one(&submit).unwrap() {}
        }).join().unwrap());
        assert_eq!(landed.lock().unwrap().len(), 3, "every held input is delivered");
        let state = store.snapshot().unwrap();
        for (session, flag) in cases {
            let gate = state.commands.iter().any(|queued|
                matches!(&queued.command, RuntimeCommand::ResumeGate { cutex_session_id } if cutex_session_id == session));
            if flag == Some(true) {
                assert!(!state.pauses.contains_key(session), "the owner's held input lifts the Stop hold");
                assert!(gate, "and reopens the native gate");
            } else {
                assert!(state.pauses.get(session).is_some_and(|pause| pause.stop_hold), "{session}: the Stop hold stays");
                assert!(!gate, "{session}: the gate stays closed");
            }
        }
    }
}

#[cfg(test)]
mod held_rerun_tests {
    use super::*;

    /// review-5: the held worker's automatic re-run (e.g. after a restart
    /// 30-60 s after its last attempt) never clears an unresolved send by
    /// the idle-history heuristic; an image input keeps it as well; only an
    /// owner's own text resend may.
    #[test]
    fn only_an_owner_resend_may_clear_an_unresolved_send() {
        assert!(!retains_unresolved(false, false));
        assert!(retains_unresolved(true, false));
        assert!(retains_unresolved(false, true));
        assert!(retains_unresolved(true, true));
    }

    /// chief follow-up: an automatic held re-run never sends what native
    /// already accepted, even with an empty history and a rebound thread
    /// (the owner's own resend keeps today's revert/rebind handling).
    #[test]
    fn a_held_rerun_deduplicates_an_accepted_send_without_history_or_binding() {
        use cutex::management::v2::user_input::{UserInputOrigin, UserInputOriginKind, UserInputRepository};
        let root = std::env::temp_dir().join(format!("cutex-v2-held-accepted-{}", uuid::Uuid::new_v4()));
        let repository = UserInputRepository::open(&root).unwrap();
        let command = UserInputSubmitCommand {
            management_request_id: "management-held".into(),
            cutex_session_id: "cutex.held-accepted".into(),
            thread_id: "thread-new".into(),
            params: cutex::management::v2::user_input::UserInputSubmitParams {
                interrupt_send: None, join_delegation: None,
                client_user_message_id: "held-1".into(),
                origin: UserInputOrigin { kind: UserInputOriginKind::Other, client_id: "desktop".into() },
                strategy: UserInputStrategy::Auto,
                input: vec![json!({"type": "text", "text": "hi", "text_elements": []})],
                expected_turn_id: None,
            },
        };
        repository.register_identity(&command.cutex_session_id, &command.params).unwrap();
        assert!(repository.set_delivery(&command.cutex_session_id, "held-1", None, Some(InputDelivery::Accepted {
            thread_id: "thread-old".into(), turn_id: Some("turn-gone".into()), accepted_at: Utc::now().to_rfc3339(),
        })).unwrap());
        for history in [true, false] {
            let execution = super::super::owner_admission::as_worker_for_test(|| submit_v2_with_repository(
                command.clone(), &repository, |_, _| None, |_, _| Ok(None),
                move |_, _| if history { Ok(json!({"thread": {"id": "thread-new", "turns": []}})) }
                    else { anyhow::bail!("runtime not connected yet") },
                |_, method, _, _| panic!("an accepted held input is never sent again ({method})"),
                |_, _| Ok(false),
            )).unwrap();
            assert_eq!(execution.disposition, UserInputDisposition::Deduplicated);
            assert_eq!(execution.turn_id.as_deref(), Some("turn-gone"));
        }
        drop(repository);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn a_held_rerun_with_an_unresolved_send_settles_as_unknown_not_retry() {
        for (delivery, state) in [
            (InputDelivery::Sending { thread_id: "t".into(), since: "2026-12-27T00:00:00Z".into() }, "sending"),
            (InputDelivery::Unknown { thread_id: "t".into(), since: "2026-12-27T00:00:00Z".into() }, "unknown"),
        ] {
            let error = held_rerun_outcome_unknown("m-1", &delivery);
            assert!(error.outcome_unknown && !error.retryable);
            assert_eq!(error.code, "user_input_outcome_unknown");
            assert_eq!((error.details["delivery"].as_str(), error.details["reason"].as_str()),
                (Some(state), Some("heldRerunUnresolved")));
            // outcome_unknown maps to ledger `uncertain{outcomeUnknown}`
            // (input_ledger_owner_tests::error_step), never a retry.
        }
    }
}

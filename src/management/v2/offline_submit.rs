//! `cutex/userInput/submit` with `startIfOffline: true`.
//!
//! When the session's app-server is not connected (but a native thread is
//! bound), the input is put into the durable Cutex user-input queue instead of
//! failing, and the runtime is started in the background through the same
//! path as `cutex/runtime/online`. Connecting a runtime already flushes the
//! queue (`connect_runtime` -> `flush_queued_if_idle`), one item per idle
//! turn, so queued items are delivered in order with the usual queue
//! semantics; after the start returns, one more flush picks up items queued
//! while it was running. The queued item stays listable, editable and
//! removable through `cutex/userInput/queue/*` until it is sent, which is how
//! a user withdraws it. If the start fails, the items stay queued and
//! `cutex/userInput/startFailed` is emitted (after `cutex/runtime/failed`).
//!
//! With the runtime connected, or without the flag, the request behaves
//! exactly like a plain submit.

use crate::platform::lock_accounting::checked_operation;
use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::OnceLock;

use serde_json::json;
use serde_json::Value;

use super::repository::management_v2_repository;
use super::repository::EventRepository;
use super::server::append_cutex_event;
use super::server::dispatch_runtime_mutation_with_fence;
use super::server::dispatch_user_input_submit;
use super::server::invalid_user_input_error;
use super::server::ValidatedCutexRequest;
use super::user_input::user_input_repository;
use super::user_input::UserInputExecutionError;
use crate::management::control_plane::HumanManagementPrincipal;
use crate::management::server::ManagementRequestContext;
use crate::management::server::ManagementUserInputHandler;

pub const START_IF_OFFLINE: &str = "startIfOffline";
pub const START_REASON: &str = "offline-submit";
/// Internal callback parameter, added after public runtime validation.
pub const EXPECTED_RUNTIME_STOP: &str = "expectedRuntimeStop";

#[derive(Default)]
struct PendingStart {
    stopped: bool,
}

fn pending_starts() -> std::sync::MutexGuard<'static, HashMap<String, PendingStart>> {
    static STARTS: OnceLock<Mutex<HashMap<String, PendingStart>>> = OnceLock::new();
    STARTS.get_or_init(Default::default).lock().unwrap_or_else(|error| error.into_inner())
}

/// Called after a successful stop, still under the canonical session reservation.
pub fn record_runtime_stop(id: &str) -> anyhow::Result<()> {
    use crate::session::store::{cutex_sessions_path, update_session_row};

    record_runtime_stop_with(id, || {
        update_session_row(&cutex_sessions_path()?, id, |record| {
            record.last_runtime_stop = Some(uuid::Uuid::new_v4());
            Ok(())
        })?.ok_or_else(|| anyhow::anyhow!("session disappeared after runtime stop"))
    })
}

fn record_runtime_stop_with(id: &str, write: impl FnOnce() -> anyhow::Result<()>) -> anyhow::Result<()> {
    write().inspect_err(|_| {
        // An already-offline stop may also leave the generation unchanged.
        // Only this process's live worker can outlast the failed write.
        // Keep the error for the caller and the cancellation until slot drop.
        if let Some(start) = pending_starts().get_mut(id) {
            start.stopped = true;
        }
    })
}

/// Check under the session reservation retained through launch on every attempt.
pub fn check_offline_submit_stop(
    id: &str,
    expected: Option<uuid::Uuid>,
    current: Option<uuid::Uuid>,
) -> Result<(), UserInputExecutionError> {
    if current != expected || pending_starts().get(id).is_some_and(|start| start.stopped) {
        return Err(UserInputExecutionError {
            stage: "route".into(), code: "revision_conflict".into(),
            message: "a newer runtime stop superseded the queued start".into(),
            retryable: false, outcome_unknown: false,
            details: json!({"reason": "runtime_intent_changed"}),
        });
    }
    Ok(())
}

/// How long one background start keeps retrying a busy host (r271.1): the
/// 050 `admission_busy` / `hostBusy` answer means nothing started, so the
/// start is tried again after `retryAfterMs` instead of failing the queue.
#[cfg(not(test))]
const HOST_BUSY_START_BUDGET: std::time::Duration = std::time::Duration::from_secs(300);
#[cfg(test)]
const HOST_BUSY_START_BUDGET: std::time::Duration = std::time::Duration::from_millis(300);

/// The last background start of a session (this process), for callers that
/// must not call the queued input done before its runtime is up (owner
/// rotation's first message to the new Director).
#[derive(Clone, Debug, PartialEq)]
pub enum StartOutcome {
    Starting,
    Online,
    Failed { code: String, message: String, retryable: bool },
}

static START_OUTCOMES: OnceLock<Mutex<std::collections::HashMap<String, StartOutcome>>> = OnceLock::new();

fn note_start_outcome(cutex_session_id: &str, outcome: StartOutcome) {
    START_OUTCOMES
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .insert(cutex_session_id.to_string(), outcome);
}

/// See [`StartOutcome`]; `None` when no background start ran in this process.
pub fn start_outcome(cutex_session_id: &str) -> Option<StartOutcome> {
    START_OUTCOMES
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .get(cutex_session_id)
        .cloned()
}

/// `online` again while the host answers `admission_busy` (nothing started),
/// pausing `retryAfterMs` plus jitter, holding no lane or fence, within
/// [`HOST_BUSY_START_BUDGET`]. Any other answer is returned as is.
fn retry_host_busy<P>(
    id: &str,
    permit: &mut Option<P>,
    reader: &mut Option<super::history::OfflineReaderFence>,
    mut online: impl FnMut() -> Result<Value, UserInputExecutionError>,
    reserve: impl Fn() -> anyhow::Result<P>,
    mut sleep: impl FnMut(std::time::Duration),
) -> Result<Value, UserInputExecutionError> {
    let deadline = std::time::Instant::now() + HOST_BUSY_START_BUDGET;
    loop {
        match online() {
            Err(error)
                if error.code == crate::asks::pause_admission::ADMISSION_BUSY_CODE
                    && error.retryable && !error.outcome_unknown
                    && matches!(error.details["reason"].as_str(),
                        Some(crate::asks::pause_admission::HOST_BUSY_REASON | "pa_lifecycle_busy"))
                    && std::time::Instant::now() < deadline =>
            {
                let after = error.details.get("retryAfterMs").and_then(Value::as_u64).unwrap_or(1_000);
                let jitter = (uuid::Uuid::new_v4().as_u128() % 500) as u64;
                let pause = std::time::Duration::from_millis(after + jitter);
                #[cfg(test)]
                let pause = pause.min(std::time::Duration::from_millis(20));
                // Only a definite pre-launch refusal can yield these guards.
                // A real or uncertain launch keeps both through settlement.
                drop(reader.take());
                drop(permit.take());
                checked_operation!(RetrySleep, sleep(pause.min(deadline.saturating_duration_since(std::time::Instant::now()))));
                if std::time::Instant::now() >= deadline { return Err(error); }
                *permit = Some(reserve().map_err(|failure| {
                    let (_, _, code, message, details) = super::server::maintenance_dispatch_refusal(&failure);
                    UserInputExecutionError {
                        stage: "runtime".into(), code: code.into(), message: message.into(),
                        retryable: true, details, outcome_unknown: false,
                    }
                })?);
                *reader = Some(super::history::fence_offline_reader(id));
            }
            other => return other,
        }
    }
}

/// What the background start needs, captured from the submit request.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct StartPlan {
    pub cutex_session_id: String,
    pub session: Value,
    pub submit_request_id: String,
}

/// `cutex/userInput/submit` from the HTTP route. With the input ledger on, an
/// owner message ALWAYS starts an offline agent (owner decision 8, r274
/// Director decision 2), with or without `startIfOffline`; other callers and
/// the switch off keep the flag's behaviour.
pub(super) fn dispatch_owner_submit(
    event_repository: &EventRepository,
    context: ManagementRequestContext,
    owner: Option<HumanManagementPrincipal>,
    cutex_session_id: &str,
    session: &Value,
    request: &ValidatedCutexRequest,
) -> Result<Value, UserInputExecutionError> {
    if request.params.get("interruptSend").is_some() {
        if owner.is_none() || !crate::management::users::caller_is_owner() {
            return Err(super::input_ledger::route_error("owner_required","interruptSend batches require the owner".into(),false));
        }
        if !super::input_ledger::enabled() {
            return Err(super::input_ledger::route_error("interrupt_send_many_unsupported","interruptSend batches require the input ledger".into(),false));
        }
    }
    if let Some(id)=request.params.get("clientUserMessageId").and_then(Value::as_str) {
        super::input_disposal::check(cutex_session_id,[id])
            .map_err(|error|super::input_ledger::route_error("input_disposed",error.to_string(),false))?;
    }
    let request = owner_starts_offline(owner.is_some() && crate::management::users::caller_is_owner() && super::input_ledger::enabled(), request);
    if request.params.get("mentionGrants").is_some() {
        let full_owner = owner.is_some() && crate::management::users::caller_is_owner()
            && crate::management::listeners::current_client_token()
                .is_none_or(|t|t.scope==crate::management::client_tokens::DeviceScope::Full);
        let _claim=request.params.get("clientUserMessageId").and_then(Value::as_str)
            .map(|id|super::mention_grants::claim_input(cutex_session_id,id,true)).transpose()?;
        return super::mention_grants::submit(event_repository, cutex_session_id, &request, full_owner,
            |clean| dispatch(event_repository, context, owner, cutex_session_id, session, clean));
    }
    dispatch(event_repository, context, owner, cutex_session_id, session, &request)
}

/// `request` with `startIfOffline: true` when `always` (an owner message,
/// switch on); unchanged otherwise. A malformed flag is left for the usual
/// validation error.
fn owner_starts_offline(always: bool, request: &ValidatedCutexRequest) -> ValidatedCutexRequest {
    let mut request = request.clone();
    if always {
        if let Some(params) = request.params.as_object_mut() {
            if params.get(START_IF_OFFLINE).is_none_or(Value::is_boolean) {
                params.insert(START_IF_OFFLINE.to_string(), Value::Bool(true));
            }
        }
    }
    request
}

/// `cutex/userInput/queue/steer` refused because the agent is offline
/// (`session_offline` / `app_server_unavailable`): with the input ledger on
/// and the owner asking, the agent is started (Director decision 2): the item
/// stays queued, goes past a queue pause like an offline submit, waits
/// `waiting{agentOffline}` (nextUp) and is flushed when the runtime connects.
/// The refusal itself is unchanged on the wire except `details.runtimeStarting:
/// true` (the steer result schema has no queued disposition).
pub(super) fn start_for_offline_steer(
    context: ManagementRequestContext,
    owner: Option<HumanManagementPrincipal>,
    cutex_session_id: &str,
    session: &Value,
    request: &ValidatedCutexRequest,
    error: UserInputExecutionError,
) -> UserInputExecutionError {
    let owner_on = owner.is_some() && crate::management::users::caller_is_owner() && super::input_ledger::enabled();
    let Some(queue_id) = offline_steer_item(owner_on, session, request, &error) else {
        return error;
    };
    let Some(item) = user_input_repository().ok()
        .and_then(|queue| queue.list(cutex_session_id).ok())
        .and_then(|(_, items)| items.into_iter().find(|item| item.queue_id == queue_id))
    else {
        return error;
    };
    if let Err(mark) = user_input_repository().and_then(|queue| queue.mark_bypass_pause(cutex_session_id, &queue_id)) {
        eprintln!("\x1b[33mwarning:\x1b[0m failed to let offline steer {queue_id} through the queue pause: {mark:#}");
    }
    super::input_ledger_owner::offline_waiting(cutex_session_id, &item.client_user_message_id);
    let starting = session.pointer("/runtime/status").and_then(Value::as_str) == Some("starting")
        || spawn_start(context, owner, StartPlan {
            cutex_session_id: cutex_session_id.to_string(),
            session: session.clone(),
            submit_request_id: request.request_id.clone(),
        });
    let mut error = error;
    if !error.details.is_object() {
        error.details = json!({});
    }
    error.details["runtimeStarting"] = Value::Bool(starting);
    error
}

/// `cutex/input/interruptSend` found the runtime gone (owner decision 8):
/// its input waits first in the queue (`waiting{agentOffline}`); start the
/// agent, unless a start is running already.
pub(super) fn start_for_interrupt_send(
    context: ManagementRequestContext,
    owner: Option<HumanManagementPrincipal>,
    cutex_session_id: &str,
    session: &Value,
    request_id: &str,
) {
    if session.pointer("/runtime/status").and_then(Value::as_str) == Some("starting") {
        return;
    }
    spawn_start(context, owner, StartPlan {
        cutex_session_id: cutex_session_id.to_string(),
        session: session.clone(),
        submit_request_id: request_id.to_string(),
    });
}

/// The queue item an offline `queue/steer` refusal should start the agent
/// for (pure): the owner asked with the switch on, the refusal says the
/// runtime is offline, a native thread is bound (a start can resume it) and
/// the runtime is not connected.
fn offline_steer_item(owner_on: bool, session: &Value, request: &ValidatedCutexRequest, error: &UserInputExecutionError) -> Option<String> {
    if !owner_on || error.outcome_unknown || !matches!(error.code.as_str(), "session_offline" | "app_server_unavailable") {
        return None;
    }
    let connected = session.pointer("/runtime/appServerConnected").and_then(Value::as_bool).unwrap_or(false);
    let thread_bound = session.pointer("/native/threadId").and_then(Value::as_str).is_some_and(|thread| !thread.is_empty());
    if connected || !thread_bound {
        return None;
    }
    request.params.get("queueId").and_then(Value::as_str).filter(|id| !id.is_empty()).map(str::to_string)
}

pub(super) fn dispatch(
    event_repository: &EventRepository,
    context: ManagementRequestContext,
    owner: Option<HumanManagementPrincipal>,
    cutex_session_id: &str,
    session: &Value,
    request: &ValidatedCutexRequest,
) -> Result<Value, UserInputExecutionError> {
    dispatch_marking_bypass(
        event_repository,
        context.handle_user_input,
        cutex_session_id,
        session,
        request,
        |plan| spawn_start(context, owner, plan),
        |queue_id| {
            if let Err(error) = user_input_repository()
                .and_then(|queue| queue.mark_bypass_pause(cutex_session_id, queue_id))
            {
                eprintln!(
                    "\x1b[33mwarning:\x1b[0m failed to let offline input {queue_id} through the queue pause: {error:#}"
                );
            }
        },
    )
}

#[cfg(test)]
pub(super) fn dispatch_with(
    event_repository: &EventRepository,
    handle_user_input: ManagementUserInputHandler,
    cutex_session_id: &str,
    session: &Value,
    request: &ValidatedCutexRequest,
    start: impl FnOnce(StartPlan),
) -> Result<Value, UserInputExecutionError> {
    dispatch_marking_bypass(
        event_repository,
        handle_user_input,
        cutex_session_id,
        session,
        request,
        |plan| { start(plan); true },
        |_| {},
    )
}

/// `mark_bypass(queueId)`: the input was not a queued follow-up (strategy
/// `auto` / `interrupt`, queued only because the runtime is offline), so it
/// must go out even when the session's queue is paused after a stop. Called
/// before the start is requested, so the connect-time flush already sees it.
pub(super) fn dispatch_marking_bypass(
    event_repository: &EventRepository,
    handle_user_input: ManagementUserInputHandler,
    cutex_session_id: &str,
    session: &Value,
    request: &ValidatedCutexRequest,
    start: impl FnOnce(StartPlan) -> bool,
    mark_bypass: impl FnOnce(&str),
) -> Result<Value, UserInputExecutionError> {
    let mut request = request.clone();
    let start_if_offline = take_start_flag(&mut request.params)?;
    let connected = session
        .pointer("/runtime/appServerConnected")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    // Never turn an original owner batch into an offline draft-only queue item.
    if !connected && request.params.get("interruptSend").is_some() {
        return Err(super::input_ledger::route_error("input_not_interruptible",
            "owner batch requires the connected runtime of the selected turn; nothing queued or started".into(),false));
    }
    let thread_bound = session
        .pointer("/native/threadId")
        .and_then(Value::as_str)
        .is_some_and(|thread_id| !thread_id.is_empty());
    // Without a bound thread there is nothing to resume; the plain path
    // returns the established `session_offline` error.
    if !start_if_offline || connected || !thread_bound {
        return dispatch_user_input_submit(
            event_repository,
            handle_user_input,
            cutex_session_id,
            session,
            &request,
        );
    }
    // An offline start queues the input; `allowHeld` only shapes an online
    // submit's busy-host answer.
    if let Some(object) = request.params.as_object_mut() { object.remove("allowHeld"); }
    // Claude agents too: `cutex/runtime/online` starts the adapter runtime and
    // the post-start flush submits through the Claude runtime manager.
    let params = request
        .params
        .as_object_mut()
        .expect("validated submit params object");
    let follow_up = params.get("strategy").and_then(Value::as_str) == Some("queue");
    let original_strategy = match params.get("strategy").and_then(Value::as_str) {
        Some("queue") => super::user_input::UserInputStrategy::Queue,
        Some("interrupt") => super::user_input::UserInputStrategy::Interrupt,
        _ => super::user_input::UserInputStrategy::Auto,
    };
    let agent_paused = session.get("agentPause").is_some_and(Value::is_object);
    // Offline there is no active turn to steer, interrupt or match.
    params.insert("strategy".to_string(), json!("queue"));
    params.remove("expectedTurnId");
    // Owner decision 8: the input ledger records it on nextUp,
    // waiting{agentOffline} (no-op while the switch is off).
    let mut result = super::input_ledger_owner::with_offline_start(original_strategy, agent_paused, || {
        dispatch_user_input_submit(
            event_repository,
            handle_user_input,
            cutex_session_id,
            session,
            &request,
        )
    })?;
    if result.get("queue").is_some_and(Value::is_object) {
        if agent_paused {
            return Ok(result);
        }
        // Only the owner's offline input goes out past the owner's queue
        // pause; a shared-access user's input waits behind it.
        if !follow_up && crate::management::users::caller_is_owner() {
            if let Some(queue_id) = result.pointer("/queue/queueId").and_then(Value::as_str) {
                mark_bypass(queue_id);
            }
            // It goes out past a pause, so it is not held by one.
            if result.get("paused").is_some() {
                result["paused"] = Value::Bool(false);
            }
        }
        // A start already requested elsewhere flushes the queue itself.
        let starting = session.pointer("/runtime/status").and_then(Value::as_str) == Some("starting")
            || start(StartPlan {
                cutex_session_id: cutex_session_id.to_string(),
                session: session.clone(),
                submit_request_id: request.request_id.clone(),
            });
        result
            .as_object_mut()
            .expect("submit result object")
            .insert("runtimeStarting".to_string(), Value::Bool(starting));
    }
    Ok(result)
}

fn take_start_flag(params: &mut Value) -> Result<bool, UserInputExecutionError> {
    let object = params
        .as_object_mut()
        .ok_or_else(|| invalid_user_input_error("params must be an object"))?;
    match object.remove(START_IF_OFFLINE) {
        None => Ok(false),
        Some(Value::Bool(flag)) => Ok(flag),
        Some(_) => Err(invalid_user_input_error("startIfOffline must be a boolean")),
    }
}

// The task owns the slot even before the OS accepts the thread. Dropping
// an unstarted closure and unwinding a worker both release it.
struct StartSlot(String);

impl Drop for StartSlot {
    fn drop(&mut self) {
        if start_outcome(&self.0) == Some(StartOutcome::Starting) {
            let panicked = std::thread::panicking();
            note_start_outcome(&self.0, StartOutcome::Failed {
                code: if panicked { "runtime_start_interrupted" } else { "runtime_start_unavailable" }.into(),
                message: "The background runtime start did not complete.".into(),
                retryable: !panicked,
            });
        }
        pending_starts().remove(&self.0);
    }
}

fn launch_once(id: &str, spawn: impl FnOnce(StartSlot) -> std::io::Result<()>) -> bool {
    {
        let mut starts = pending_starts();
        let std::collections::hash_map::Entry::Vacant(entry) = starts.entry(id.to_owned()) else {
            return true;
        };
        entry.insert(PendingStart::default());
    }
    let slot = StartSlot(id.to_owned());
    note_start_outcome(id, StartOutcome::Starting);
    if let Err(error) = spawn(slot) {
        eprintln!("failed to spawn offline submit start: {error}");
        return false;
    }
    true
}

fn spawn_start(
    context: ManagementRequestContext,
    owner: Option<HumanManagementPrincipal>,
    plan: StartPlan,
) -> bool {
    debug_assert!(super::user_input::session_input_lock(&plan.cutex_session_id)
        .is_ok_and(|lane| lane.held_by_current_thread()));
    launch_once(&plan.cutex_session_id.clone(), |slot| {
        // The submitting route retains the session lane through this capture.
        // None is the persisted default for a session without a recorded stop.
        let expected_stop = crate::session::store::shared_session_row(&plan.cutex_session_id)
            .and_then(|row| row.map(|row| row.last_runtime_stop)
                .ok_or_else(|| anyhow::anyhow!("session disappeared before offline submit could schedule its start")))
            .map_err(super::server::persistence_user_input_error);
        std::thread::Builder::new().name("cutex-offline-submit-start".to_string()).spawn(move || {
            let _slot = slot;
            let outcome = (|| {
                let repository = management_v2_repository()?;
                run_start(
                    repository,
                    &plan,
                    expected_stop,
                    |id, params| (context.online_session)(owner.as_ref(), id, params),
                    |id| (context.flush_user_input_queue)(id, 100, false),
                    queued_queue_ids,
                    crate::asks::wake::note_owner_start,
                )
            })();
            if let Err(error) = outcome {
                let (code, message) = if error.is::<crate::maintenance::Hold>() {
                    ("maintenance_in_progress", error.to_string())
                } else {
                    ("persistence_unavailable", format!("{error:#}"))
                };
                note_start_outcome(&plan.cutex_session_id, StartOutcome::Failed {
                    code: code.into(), message, retryable: true,
                });
                eprintln!(
                    "\x1b[33mwarning:\x1b[0m offline submit start for {} failed: {error:#}",
                    plan.cutex_session_id
                );
            }
        }).map(drop)
    })
}

/// Start the runtime for queued offline input. Returns `Ok(true)` when the
/// runtime came online, `Ok(false)` when the start failed (reported through
/// events; the queue is left untouched).
pub(super) fn run_start(
    repository: &EventRepository,
    plan: &StartPlan,
    expected_stop: Result<Option<uuid::Uuid>, UserInputExecutionError>,
    online: impl Fn(&str, Value) -> Result<Value, UserInputExecutionError>,
    flush: impl Fn(&str) -> anyhow::Result<usize>,
    queued_ids: impl Fn(&str) -> Vec<String>,
    clear_owner_stop: impl FnOnce(&str),
) -> anyhow::Result<bool> {
    let id = plan.cutex_session_id.as_str();
    let start_request = ValidatedCutexRequest {
        request_id: format!("cutex-offline-start-{}", uuid::Uuid::new_v4()),
        method: "cutex/runtime/online".to_string(),
        params: json!({
            "expectedRuntimeGeneration": plan
                .session
                .pointer("/runtime/runtimeGeneration")
                .and_then(Value::as_u64)
                .unwrap_or(0),
            "reason": START_REASON,
            // The submitting client is a GUI; no "attach from a terminal" hint.
            "openVisibleTerminal": false,
        }),
    };
    let reserve = || crate::maintenance::reserve_recipient_dispatch(id);
    let mut permit = Some(reserve()?);
    match dispatch_runtime_mutation_with_fence(
        repository,
        // One start: a busy host is retried inside it, so its events are one
        // `onlineRequested` and one outcome (r271.1).
        |session_id, _method, mut params, reader| {
            let expected_stop = expected_stop.as_ref().map_err(Clone::clone)?;
            params[EXPECTED_RUNTIME_STOP] = json!(expected_stop);
            retry_host_busy(
                session_id, &mut permit, reader, || online(session_id, params.clone()), reserve, std::thread::sleep,
            )
        },
        id,
        &plan.session,
        &start_request,
    ) {
        Ok(_) => {
            // The owner's submit started it: no longer owner-stopped
            // (`asks::wake::note_owner_start`; after the start, like every
            // owner start, so no asks relaunch races it).
            clear_owner_stop(id);
            note_start_outcome(id, StartOutcome::Online);
            // Items queued while the start was running may have missed the
            // connect-time flush. A flush failure is reported by the flush
            // itself (`cutex/userInput/failed`); the items stay queued.
            if let Err(error) = flush(id) {
                eprintln!(
                    "\x1b[33mwarning:\x1b[0m post-start queue flush for {id} failed: {error:#}"
                );
            }
            Ok(true)
        }
        Err(error) => {
            note_start_outcome(id, StartOutcome::Failed {
                code: error.code.clone(), message: error.message.clone(), retryable: error.retryable,
            });
            let queue_ids = queued_ids(id);
            let details = if error.details.is_object() {
                error.details.clone()
            } else {
                json!({})
            };
            append_cutex_event(
                repository,
                id,
                super::model::EventCorrelation {
                    thread_id: plan
                        .session
                        .pointer("/native/threadId")
                        .and_then(Value::as_str)
                        .map(str::to_string),
                    management_request_id: Some(plan.submit_request_id.clone()),
                    ..Default::default()
                },
                "cutex/userInput/startFailed",
                json!({
                    "managementRequestId": plan.submit_request_id,
                    "startRequestId": start_request.request_id,
                    "queueIds": queue_ids,
                    "error": {
                        "source": "cutex",
                        "code": error.code,
                        "message": error.message,
                        "retryable": error.retryable,
                        "details": details,
                    },
                    "failedAt": chrono::Utc::now().to_rfc3339(),
                }),
            )?;
            Ok(false)
        }
    }
}

fn queued_queue_ids(cutex_session_id: &str) -> Vec<String> {
    user_input_repository()
        .and_then(|queue| queue.list(cutex_session_id))
        .map(|(_, items)| items.into_iter().map(|item| item.queue_id).collect())
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::management::v2::repository::ReplayQuery;
    use crate::management::v2::user_input::UserInputDisposition;
    use crate::management::v2::user_input::UserInputQueueItem;
    use crate::management::v2::user_input::UserInputStrategy;
    use crate::management::v2::user_input::UserInputSubmitCommand;
    use crate::management::v2::user_input::UserInputSubmitExecution;
    use std::cell::RefCell;

    #[test]
    fn offline_owner_batch_never_queues_or_starts_a_draft_alone() {
        let (root,repository)=repository();
        let mut request=request(Some(json!(true)));
        request.params["strategy"]=json!("interrupt");
        request.params["interruptSend"]=json!({"inputIds":["old"],"expectedRevs":{"old":1},
            "expectedTurnId":"turn-old","expectedRuntimeGeneration":1});
        let error=dispatch_marking_bypass(&repository,fake_submit,"batch-offline",&session(false,"offline"),&request,
            |_|panic!("batch cannot start an offline runtime"),|_|panic!("batch cannot queue its draft alone")).unwrap_err();
        assert_eq!(error.code,"input_not_interruptible");assert!(seen("batch-offline").is_empty());
        drop(repository);std::fs::remove_dir_all(root).unwrap();
    }

    static SEEN: Mutex<Vec<(String, UserInputStrategy, Option<String>)>> = Mutex::new(Vec::new());

    fn seen(session: &str) -> Vec<(UserInputStrategy, Option<String>)> {
        SEEN.lock()
            .unwrap()
            .iter()
            .filter(|(id, _, _)| id == session)
            .map(|(_, strategy, turn)| (*strategy, turn.clone()))
            .collect()
    }

    fn fake_submit(
        command: UserInputSubmitCommand,
    ) -> Result<UserInputSubmitExecution, UserInputExecutionError> {
        SEEN.lock().unwrap().push((
            command.cutex_session_id.clone(),
            command.params.strategy,
            command.params.expected_turn_id.clone(),
        ));
        if command.params.strategy == UserInputStrategy::Queue {
            return Ok(UserInputSubmitExecution {
                join_refusal: None, queued_reason: None,
                disposition: UserInputDisposition::Queued,
                app_server_accepted: false,
                native_request_id: None,
                native_method: None,
                turn_id: None,
                queue: Some(UserInputQueueItem {
                    queue_id: "queue-1".into(),
                    client_user_message_id: command.params.client_user_message_id.clone(),
                    origin: command.params.origin.clone(),
                    input: command.params.input.clone(),
                    position: 0,
                    revision: 1,
                    state: "queued".into(),
                    created_at: "2026-10-06T00:00:00Z".into(),
                    updated_at: "2026-10-06T00:00:00Z".into(),
                    bypass_pause: false,
                    delivery: None,
                }),
                queue_paused: false, passive_notes: None,
            });
        }
        Ok(UserInputSubmitExecution {
            join_refusal: None, queued_reason: None,
            disposition: UserInputDisposition::Started,
            app_server_accepted: true,
            native_request_id: Some(json!("native-1")),
            native_method: Some("turn/start".into()),
            turn_id: Some("turn-1".into()),
            queue: None,
            queue_paused: false, passive_notes: None,
        })
    }

    fn repository() -> (std::path::PathBuf, EventRepository) {
        let root = std::env::temp_dir()
            .join(format!("cutex-v2-offline-submit-{}", uuid::Uuid::new_v4()));
        let repository = EventRepository::open(&root, crate::platform::host::current_host_name())
            .expect("open event repository");
        (root, repository)
    }

    fn request(start: Option<Value>) -> ValidatedCutexRequest {
        let mut params = json!({
            "clientUserMessageId": "client-1",
            "origin": { "kind": "other", "clientId": "desktop" },
            "strategy": "auto",
            "input": [{ "type": "text", "text": "hello", "text_elements": [] }],
            "expectedTurnId": "turn-old",
        });
        if let Some(start) = start {
            params[START_IF_OFFLINE] = start;
        }
        ValidatedCutexRequest {
            request_id: "management-1".into(),
            method: "cutex/userInput/submit".into(),
            params,
        }
    }

    fn session(connected: bool, status: &str) -> Value {
        json!({
            "updatedAt": "2026-12-30T00:00:00Z",
            "native": { "threadId": "thread-1" },
            "runtime": {
                "backend": "host",
                "status": status,
                "appServerConnected": connected,
                "runtimeGeneration": 3,
                "runtimeAgentId": null,
            },
        })
    }

    fn methods(repository: &EventRepository, session: &str) -> Vec<String> {
        repository
            .page(ReplayQuery {
                cutex_session_id: Some(session.into()),
                ..Default::default()
            })
            .expect("read events")
            .events
            .into_iter()
            .filter_map(|event| event.cutex.map(|cutex| cutex.method))
            .collect()
    }

    #[test]
    fn offline_submit_marks_non_queue_input_to_bypass_a_queue_pause() {
        let (root, repository) = repository();
        let marked = RefCell::new(Vec::<String>::new());
        let starts = RefCell::new(0);
        dispatch_marking_bypass(
            &repository,
            fake_submit,
            "bypass-a",
            &session(false, "offline"),
            &request(Some(json!(true))),
            |_| {
                // Marked before the start is requested.
                assert_eq!(marked.borrow().len(), 1);
                *starts.borrow_mut() += 1;
                true
            },
            |queue_id| marked.borrow_mut().push(queue_id.to_string()),
        )
        .expect("queued");
        assert_eq!(marked.borrow().as_slice(), ["queue-1"]);
        assert_eq!(*starts.borrow(), 1);

        // An explicit queue submit is a follow-up: it stays behind a pause.
        let mut queued = request(Some(json!(true)));
        queued.params["strategy"] = json!("queue");
        queued.params.as_object_mut().unwrap().remove("expectedTurnId");
        dispatch_marking_bypass(
            &repository,
            fake_submit,
            "bypass-b",
            &session(false, "offline"),
            &queued,
            |_| true,
            |_| panic!("queue submits must not bypass a pause"),
        )
        .expect("queued");
        std::fs::remove_dir_all(root).expect("remove event repository");
    }

    #[test]
    fn failed_start_spawn_keeps_the_queue_and_releases_the_session() {
        let (root, repository) = repository();
        let id = format!("spawn-{}", uuid::Uuid::new_v4());
        let result = dispatch_marking_bypass(
            &repository, fake_submit, &id, &session(false, "offline"), &request(Some(json!(true))),
            |plan| launch_once(&plan.cutex_session_id, |_slot| Err(std::io::Error::other("no threads"))),
            |_| {},
        ).unwrap();
        assert_eq!(result["queue"]["queueId"], "queue-1");
        assert_eq!(result["runtimeStarting"], false);
        assert!(matches!(start_outcome(&id), Some(StartOutcome::Failed { retryable: true, .. })));
        assert!(launch_once(&id, |_slot| {
            assert_eq!(start_outcome(&id), Some(StartOutcome::Starting));
            assert!(launch_once(&id, |_| panic!("duplicate start")));
            note_start_outcome(&id, StartOutcome::Online);
            Ok(())
        }));
        assert_eq!(start_outcome(&id), Some(StartOutcome::Online));
        drop(repository);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn unwinding_start_is_not_left_in_flight() {
        let id = format!("unwind-{}", uuid::Uuid::new_v4());
        assert!(std::panic::catch_unwind(|| launch_once(&id, |_slot| panic!("worker"))).is_err());
        assert!(matches!(start_outcome(&id), Some(StartOutcome::Failed { retryable: false, .. })));
        assert!(launch_once(&id, |_slot| {
            note_start_outcome(&id, StartOutcome::Online);
            Ok(())
        }));
        assert_eq!(start_outcome(&id), Some(StartOutcome::Online));
    }

    #[test]
    fn offline_submit_queues_and_requests_a_start() {
        let (root, repository) = repository();
        let plans = RefCell::new(Vec::new());
        let result = dispatch_with(
            &repository,
            fake_submit,
            "offline-a",
            &session(false, "offline"),
            &request(Some(json!(true))),
            |plan| plans.borrow_mut().push(plan),
        )
        .expect("queued");
        assert_eq!(result["disposition"], "queued");
        assert_eq!(result["runtimeStarting"], true);
        assert_eq!(result["queue"]["queueId"], "queue-1");
        assert_eq!(seen("offline-a"), [(UserInputStrategy::Queue, None)]);
        let plans = plans.into_inner();
        assert_eq!(plans.len(), 1);
        assert_eq!(plans[0].submit_request_id, "management-1");
        assert_eq!(
            methods(&repository, "offline-a"),
            ["cutex/userInput/routeAccepted", "cutex/userInput/queued"]
        );
        super::super::contract_validation::validate_cutex_response(&json!({
            "contractVersion": 2,
            "requestId": "management-1",
            "cutexSessionId": "offline-a",
            "cutex": { "method": "cutex/userInput/submit", "result": result },
        }))
        .expect("result matches the published schema");
        super::super::contract_validation::validate_cutex_request(&json!({
            "requestId": "management-1",
            "method": "cutex/userInput/submit",
            "params": request(Some(json!(true))).params,
        }))
        .expect("startIfOffline is part of the published request schema");
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn flag_is_inert_when_online_or_absent() {
        let (root, repository) = repository();
        let never = |_: StartPlan| panic!("no start");
        let online = dispatch_with(
            &repository,
            fake_submit,
            "online-b",
            &session(true, "online"),
            &request(Some(json!(true))),
            never,
        )
        .expect("started");
        assert_eq!(online["disposition"], "started");
        assert!(online.get("runtimeStarting").is_none());
        assert_eq!(
            seen("online-b"),
            [(UserInputStrategy::Auto, Some("turn-old".into()))]
        );
        dispatch_with(
            &repository,
            fake_submit,
            "plain-b",
            &session(false, "offline"),
            &request(Some(json!(false))),
            never,
        )
        .expect("plain path reaches the handler");
        assert_eq!(
            seen("plain-b"),
            [(UserInputStrategy::Auto, Some("turn-old".into()))]
        );
        let invalid = dispatch_with(
            &repository,
            fake_submit,
            "bad-b",
            &session(false, "offline"),
            &request(Some(json!("yes"))),
            never,
        )
        .expect_err("non-boolean flag");
        assert_eq!(invalid.code, "invalid_request");
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn unbound_claude_and_already_starting_sessions() {
        let (root, repository) = repository();
        let never = |_: StartPlan| panic!("no start");
        let unbound = json!({
            "native": { "threadId": null },
            "runtime": { "backend": "host", "appServerConnected": false },
        });
        let error = dispatch_with(
            &repository,
            fake_submit,
            "unbound-c",
            &unbound,
            &request(Some(json!(true))),
            never,
        )
        .expect_err("no thread");
        assert_eq!(error.code, "session_offline");
        let mut claude = session(false, "offline");
        claude["runtime"]["backend"] = json!("claude_subscription");
        let started = RefCell::new(Vec::new());
        let queued = dispatch_with(
            &repository,
            fake_submit,
            "claude-c",
            &claude,
            &request(Some(json!(true))),
            |plan| started.borrow_mut().push(plan.cutex_session_id),
        )
        .expect("an offline Claude agent queues and starts like Codex");
        assert_eq!(queued["runtimeStarting"], true);
        assert_eq!(started.into_inner(), ["claude-c"]);
        let starting = dispatch_with(
            &repository,
            fake_submit,
            "starting-c",
            &session(false, "starting"),
            &request(Some(json!(true))),
            never,
        )
        .expect("queued behind the running start");
        assert_eq!(starting["runtimeStarting"], true);
        std::fs::remove_dir_all(root).unwrap();
    }

    fn plan(id: &str) -> StartPlan {
        StartPlan {
            cutex_session_id: id.into(),
            session: session(false, "offline"),
            submit_request_id: "management-1".into(),
        }
    }

    #[test]
    fn start_success_emits_online_and_flushes_again() {
        let (root, repository) = repository();
        let flushed = RefCell::new(0);
        let order = RefCell::new(Vec::new());
        let online = |id: &str, params: Value| {
            order.borrow_mut().push(format!("online {id}"));
            assert_eq!(id, "start-d");
            assert_eq!(params["expectedRuntimeGeneration"], 3);
            assert_eq!(params.get(EXPECTED_RUNTIME_STOP), Some(&Value::Null));
            assert!(params.get("expectedRuntimeUpdatedAt").is_none());
            assert_eq!(params["reason"], START_REASON);
            Ok(json!({ "runtimeGeneration": 4, "status": "online", "runtimeAgentId": "agent-1" }))
        };
        let started = run_start(
            &repository,
            &plan("start-d"),
            Ok(None),
            online,
            |_| {
                *flushed.borrow_mut() += 1;
                Ok(1)
            },
            |_| Vec::new(),
            |id| order.borrow_mut().push(format!("clear {id}")),
        )
        .expect("start");
        assert!(started);
        // The owner's start clears the asks owner-stop mark once it ran.
        assert_eq!(*order.borrow(), ["online start-d", "clear start-d"]);
        assert_eq!(*flushed.borrow(), 1);
        assert_eq!(
            methods(&repository, "start-d"),
            ["cutex/runtime/onlineRequested", "cutex/runtime/online"]
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    fn host_busy() -> UserInputExecutionError {
        crate::management::v2::server::admission_busy_user_input_error(
            "route",
            anyhow::anyhow!("hostBusy: fence contention"),
        )
    }

    #[test]
    fn busy_retry_yields_both_guards_and_observes_new_maintenance() {
        use crate::management::v2::history::{fence_offline_reader, is_fenced};
        let home = crate::profiles::lifecycle::tests::TestHome::new();
        let root = home.root().join("maintenance");
        #[cfg(unix)]
        crate::profiles::materialize::create_private_dir_all(&root).unwrap();
        #[cfg(windows)]
        crate::platform::private_fs::create_private_directory(&root).unwrap();
        let store = crate::maintenance::Store::open(root, "test".into()).unwrap();
        let id = "offline-retry-maintenance";
        let mut permit = Some(store.reserve_dispatch().unwrap());
        let mut fence = Some(fence_offline_reader(id));
        let mut maintenance = None;
        let mut calls = 0;
        let error = retry_host_busy(id, &mut permit, &mut fence, || {
            calls += 1;
            assert!(is_fenced(id));
            assert!(store.try_dispatch_lock(true).unwrap().is_none());
            Err(host_busy())
        }, || store.reserve_dispatch(), |_| {
            assert!(!is_fenced(id));
            maintenance = Some(store.try_dispatch_lock(true).unwrap().expect("maintenance can drain"));
        }).unwrap_err();
        assert_eq!(calls, 1);
        assert_eq!(error.code, "maintenance_in_progress");
        assert!(permit.is_none() && fence.is_none());
    }

    #[test]
    fn unknown_start_never_releases_protection_for_another_attempt() {
        let id = "offline-uncertain";
        let mut permit = Some(());
        let mut fence = Some(crate::management::v2::history::fence_offline_reader(id));
        let error = retry_host_busy(id, &mut permit, &mut fence, || {
            Err(UserInputExecutionError { outcome_unknown: true, ..host_busy() })
        }, || panic!("no retry"), |_| panic!("no sleep")).unwrap_err();
        assert!(error.outcome_unknown);
        assert!(permit.is_some() && fence.is_some());
    }

    #[test]
    fn failed_stop_write_invalidates_only_the_waiting_offline_start() {
        let (root, repository) = repository();
        let id = "offline-stop-write-failed";
        let lane = super::super::user_input::session_input_lock(id).unwrap();
        let current = Some(uuid::Uuid::new_v4());
        assert!(launch_once(id, |_slot| {
            {
                let _stop = lane.reserve().unwrap();
                let error = record_runtime_stop_with(id, || anyhow::bail!("stop write failed")).unwrap_err();
                assert_eq!(error.to_string(), "stop write failed");
            }
            assert!(launch_once(id, |_| panic!("duplicate must not replace a cancelled start")));
            assert!(!run_start(&repository, &plan(id), Ok(current), |session, params| {
                let _launch = lane.reserve().unwrap();
                assert_eq!(params["expectedRuntimeGeneration"], 3);
                let expected = serde_json::from_value(params[EXPECTED_RUNTIME_STOP].clone()).unwrap();
                assert_eq!(expected, current);
                check_offline_submit_stop(session, expected, current)?;
                panic!("a failed token write let the queued start reach launch")
            }, |_| panic!("must not flush"), |_| vec!["queued".into()],
                |_| panic!("must not clear the owner stop")).unwrap());
            Ok(())
        }));
        let events = repository.page(ReplayQuery {
            cutex_session_id: Some(id.into()), ..Default::default()
        }).unwrap().events;
        for method in ["cutex/runtime/failed", "cutex/userInput/startFailed"] {
            let failed = events.iter().filter_map(|event| event.cutex.as_ref())
                .find(|event| event.method == method).unwrap();
            if method == "cutex/runtime/failed" {
                assert_eq!(failed.params["reason"], START_REASON);
            } else {
                assert_eq!(failed.params["queueIds"], json!(["queued"]));
            }
            assert_eq!(failed.params["error"]["source"], "cutex");
            assert_eq!(failed.params["error"]["code"], "revision_conflict");
            assert_eq!(failed.params["error"]["details"]["reason"], "runtime_intent_changed");
            assert_eq!(failed.params["error"]["retryable"], false);
        }
        assert!(launch_once(id, |_slot| {
            let _launch = lane.reserve().unwrap();
            check_offline_submit_stop(id, current, current).unwrap();
            note_start_outcome(id, StartOutcome::Online);
            Ok(())
        }));
        drop(repository);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn a_busy_start_keeps_the_newer_offline_intent_and_queued_input() {
        let (root, repository) = repository();
        use super::super::user_input::{parse_user_input_submit_params, UserInputRepository};

        let plan = plan("busy-owner-stopped");
        let queue = UserInputRepository::open(root.join("input")).unwrap();
        let input = parse_user_input_submit_params(&json!({
            "clientUserMessageId": "client-1", "origin": {"kind": "other", "clientId": "desktop"},
            "strategy": "queue", "input": [{"type": "text", "text": "hello", "text_elements": []}]
        })).unwrap();
        queue.enqueue_from_submit(&plan.cutex_session_id, "thread-1", "request", &input).unwrap();
        let persisted = RefCell::new(plan.session.clone());
        let original_stop = uuid::Uuid::new_v4();
        persisted.borrow_mut()[EXPECTED_RUNTIME_STOP] = json!(original_stop);
        let attempts = std::cell::Cell::new(0);
        let online = |_: &str, params: Value| {
            attempts.set(attempts.get() + 1);
            let mut current = persisted.borrow_mut();
            assert_eq!(params["expectedRuntimeGeneration"], current["runtime"]["runtimeGeneration"]);
            if attempts.get() == 1 {
                // A repeated explicit offline during the retry hold writes the
                // row without incrementing its runtime generation.
                current["updatedAt"] = json!("2026-12-30T00:00:01Z");
                current[EXPECTED_RUNTIME_STOP] = json!(uuid::Uuid::new_v4());
                return Err(host_busy());
            }
            if params.get(EXPECTED_RUNTIME_STOP).is_some_and(|token| token != &current[EXPECTED_RUNTIME_STOP]) {
                return Err(super::super::input_ledger::route_error(
                    "revision_conflict", "newer owner offline".into(), false));
            }
            panic!("stale offline submit reached launch after explicit offline");
        };
        let id = plan.cutex_session_id.clone();
        let started = run_start(&repository, &plan, Ok(Some(original_stop)), online,
            |_| panic!("superseded start must not flush"),
            |id| queue.list(id).unwrap().1.into_iter().map(|item| item.queue_id).collect(),
            |_| panic!("superseded start must keep the owner stop"),
        ).unwrap();
        assert!(!started);
        assert_eq!(attempts.get(), 2);
        let (_, queued) = queue.list(&id).unwrap();
        assert_eq!(queued.len(), 1);
        assert_eq!(queued[0].client_user_message_id, "client-1");
        assert_eq!(methods(&repository, &id), ["cutex/runtime/onlineRequested", "cutex/runtime/failed", "cutex/userInput/startFailed"]);
        drop(queue);
        drop(repository);
        std::fs::remove_dir_all(root).unwrap();
    }

    /// r271.1: a busy host (`admission_busy`, nothing started) is retried
    /// inside the one background start: one `onlineRequested`, no failure
    /// events, the queue flushed once it is up.
    #[test]
    fn a_busy_host_is_retried_inside_the_start() {
        let (root, repository) = repository();
        // Each retry resolves maintenance admission again after dropping its permit.
        let _instance = crate::config::instance::scoped_test_selection(
            crate::config::instance::Selection::Custom(root.join("instance")),
        );
        let calls = RefCell::new(0);
        let flushed = RefCell::new(0);
        let mut plan = plan("busy-f");
        let captured_stop = uuid::Uuid::new_v4();
        let persisted = RefCell::new(plan.session.clone());
        plan.session.as_object_mut().unwrap().remove("updatedAt");
        let online = |_: &str, params: Value| {
            *calls.borrow_mut() += 1;
            assert_eq!(params[EXPECTED_RUNTIME_STOP], json!(captured_stop));
            assert!(params.get("expectedRuntimeUpdatedAt").is_none());
            match *calls.borrow() {
                1 => {
                    // The owner renamed the session during retry backoff.
                    persisted.borrow_mut()["displayName"] = json!("renamed");
                    persisted.borrow_mut()["updatedAt"] = json!("2026-12-30T00:00:01Z");
                    return Err(host_busy());
                }
                2 => {
                    // The next launch attempt repaired an alias before finding the host busy.
                    persisted.borrow_mut()["updatedAt"] = json!("2026-12-30T00:00:02Z");
                    return Err(host_busy());
                }
                _ => {}
            }
            Ok(json!({ "runtimeGeneration": 4, "status": "online", "runtimeAgentId": "agent-1" }))
        };
        let started = run_start(
            &repository,
            &plan,
            Ok(Some(captured_stop)),
            online,
            |_| {
                *flushed.borrow_mut() += 1;
                Ok(1)
            },
            |_| vec!["queue-1".into()],
            |_| {},
        )
        .expect("start");
        if !started {
            eprintln!(
                "busy-f start outcome after {} attempts: {:?}",
                *calls.borrow(), start_outcome("busy-f")
            );
        }
        assert!(started);
        assert_eq!(*calls.borrow(), 3);
        assert_eq!(*flushed.borrow(), 1);
        assert_eq!(
            methods(&repository, "busy-f"),
            ["cutex/runtime/onlineRequested", "cutex/runtime/online"]
        );
        assert_eq!(start_outcome("busy-f"), Some(StartOutcome::Online));
        std::fs::remove_dir_all(root).unwrap();
    }

    /// Past the budget the busy host is the start's real outcome, reported
    /// once (and recorded for owner rotation as a retryable failure).
    #[test]
    fn a_host_busy_past_the_budget_fails_the_start_once() {
        let (root, repository) = repository();
        // Every retry reacquires maintenance admission from the selected instance.
        let _instance = crate::config::instance::scoped_test_selection(
            crate::config::instance::Selection::Custom(root.join("instance")),
        );
        let calls = RefCell::new(0);
        let online = |_: &str, _: Value| {
            *calls.borrow_mut() += 1;
            Err(host_busy())
        };
        let started = run_start(
            &repository,
            &plan("busy-g"),
            Ok(None),
            online,
            |_| panic!("no flush"),
            |_| vec!["queue-1".into()],
            |_| panic!("a failed start keeps the owner-stop mark"),
        )
        .expect("failure is reported, not raised");
        assert!(!started);
        assert!(*calls.borrow() > 2, "retried: {}", calls.borrow());
        assert_eq!(
            methods(&repository, "busy-g"),
            [
                "cutex/runtime/onlineRequested",
                "cutex/runtime/failed",
                "cutex/userInput/startFailed"
            ]
        );
        let Some(StartOutcome::Failed { code, retryable, .. }) = start_outcome("busy-g") else {
            panic!("failed outcome")
        };
        assert_eq!(code, crate::asks::pause_admission::ADMISSION_BUSY_CODE);
        assert!(retryable);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn start_failure_keeps_queue_and_reports_it() {
        let (root, repository) = repository();
        let online = |_: &str, _: Value| {
            Err(UserInputExecutionError {
                stage: "route".into(),
                code: "runtime_cutover_required".into(),
                message: "no".into(),
                retryable: true,
                details: json!({ "reason": "test" }),
                outcome_unknown: false,
            })
        };
        let started = run_start(
            &repository,
            &plan("fail-e"),
            Ok(None),
            online,
            |_| panic!("no flush"),
            |_| vec!["queue-1".into(), "queue-2".into()],
            |_| panic!("a failed start keeps the owner-stop mark"),
        )
        .expect("failure is reported, not raised");
        assert!(!started);
        assert_eq!(
            methods(&repository, "fail-e"),
            [
                "cutex/runtime/onlineRequested",
                "cutex/runtime/failed",
                "cutex/userInput/startFailed"
            ]
        );
        let page = repository
            .page(ReplayQuery {
                cutex_session_id: Some("fail-e".into()),
                ..Default::default()
            })
            .unwrap();
        let failed = page.events[2].cutex.as_ref().unwrap();
        assert_eq!(failed.params["queueIds"], json!(["queue-1", "queue-2"]));
        assert_eq!(failed.params["error"]["code"], "runtime_cutover_required");
        assert_eq!(
            page.events[2].correlation.management_request_id.as_deref(),
            Some("management-1")
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    /// Owner decision 8 / r274 decision 2 (switch on): an owner submit to an
    /// offline agent always asks for the start, with or without the flag;
    /// with the switch off (or another caller) the request is unchanged.
    #[test]
    fn owner_submits_always_start_an_offline_agent_with_the_switch_on() {
        for start in [None, Some(json!(false)), Some(json!(true))] {
            let request = request(start.clone());
            let owner = owner_starts_offline(true, &request);
            assert_eq!(owner.params[START_IF_OFFLINE], json!(true), "{start:?}");
            assert_eq!(owner_starts_offline(false, &request).params, request.params, "{start:?}: unchanged");
        }
        // A malformed flag keeps its validation error.
        let malformed = owner_starts_offline(true, &request(Some(json!("yes"))));
        assert_eq!(malformed.params[START_IF_OFFLINE], json!("yes"));
        // Through the dispatch: no flag, offline, owner default → queued + start.
        let (root, repository) = repository();
        let starts = RefCell::new(0);
        let result = dispatch_marking_bypass(&repository, fake_submit, "owner-default", &session(false, "offline"),
            &owner_starts_offline(true, &request(None)), |_| { *starts.borrow_mut() += 1; true }, |_| {}).expect("queued");
        assert_eq!(result["runtimeStarting"], json!(true));
        assert_eq!(*starts.borrow(), 1);
        std::fs::remove_dir_all(root).unwrap();
    }

    /// r274 decision 2: an offline `queue/steer` refusal starts the agent for
    /// its item only for the owner with the switch on, a bound thread and a
    /// disconnected runtime; an unknown outcome or another error never does.
    #[test]
    fn an_offline_queue_steer_starts_the_agent_only_for_the_owner() {
        let steer = |queue_id: &str| ValidatedCutexRequest {
            request_id: "steer-1".into(),
            method: super::super::queue_order::STEER_METHOD.into(),
            params: json!({"queueId": queue_id, "expectedRevision": 1}),
        };
        let offline = super::super::queue_order::session_offline();
        let unavailable = UserInputExecutionError { stage: "queue".into(), code: "app_server_unavailable".into(),
            message: String::new(), retryable: true, details: json!({}), outcome_unknown: false };
        assert_eq!(offline_steer_item(true, &session(false, "offline"), &steer("q1"), &offline), Some("q1".into()));
        assert_eq!(offline_steer_item(true, &session(false, "offline"), &steer("q1"), &unavailable), Some("q1".into()));
        assert_eq!(offline_steer_item(false, &session(false, "offline"), &steer("q1"), &offline), None, "switch off / not the owner");
        assert_eq!(offline_steer_item(true, &session(true, "online"), &steer("q1"), &offline), None, "connected");
        let mut unbound = session(false, "offline");
        unbound["native"]["threadId"] = json!("");
        assert_eq!(offline_steer_item(true, &unbound, &steer("q1"), &offline), None, "no bound thread: nothing to resume");
        let mut unknown = unavailable.clone();
        unknown.outcome_unknown = true;
        assert_eq!(offline_steer_item(true, &session(false, "offline"), &steer("q1"), &unknown), None);
        let refused = super::super::queue_order::steer_unavailable("turnFinishing");
        assert_eq!(offline_steer_item(true, &session(false, "offline"), &steer("q1"), &refused), None);
    }
}

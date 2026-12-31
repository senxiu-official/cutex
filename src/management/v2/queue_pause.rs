//! Queue pause ("stop = pause everything", capability `queue-pause`).
//!
//! Cutex auto-flushes the user-input queue whenever the native thread goes
//! idle (`turn/completed`, idle `thread/status/changed`, runtime connect).
//! Without a pause, stopping a turn therefore immediately started the next
//! queued message. A plain stop now pauses the queue instead:
//!
//! - `cutex/turn/stop {}`: records the pause (reason `interrupted`) *first*,
//!   then interrupts the active native turn and waits for it to stop, holding
//!   the session input lock (`ManagementRequestContext::interrupt_active_turn`).
//!   Because the pause is durable before the interrupt is sent, the
//!   interrupted turn's completion events can never flush the queue, whatever
//!   order they arrive in. A queue with no items is not paused (nothing to
//!   hold back).
//! - Interrupt-and-send never pauses: `cutex/userInput/submit` with strategy
//!   `interrupt` interrupts and starts the new turn under the same session
//!   lock, so the completion flush finds a running turn and the queue simply
//!   continues after that turn. Clients tell the two apart by the method they
//!   call; Cutex does not guess from a turn's `interrupted` status (a raw
//!   native `turn/interrupt`, e.g. from the TUI, keeps the old auto-flush).
//! - `cutex/userInput/queue/pause {}`: manual pause (reason `manual`).
//! - `cutex/userInput/queue/resume {}`: clears the pause, then flushes if the
//!   thread is idle (one item per idle turn, as usual).
//! - `cutex/userInput/queue/flush` still sends the front item while paused
//!   and leaves the pause in place. New submits (`auto` / `interrupt`) start
//!   turns as usual; `queue` submits join the paused queue. Offline submits
//!   (`startIfOffline`, strategy not `queue`) are marked `bypassPause`, so the
//!   runtime start delivers them past a paused queue.
//! - Removing the last item drops the pause (not the stop hold below).
//! - Stop holds everything (owner decision 2026-10-12, "停止 = everything
//!   waits", replaces the 2026-10-08 rule that a stop never pauses asks):
//!   before the interrupt, `cutex/turn/stop` also records a durable stop
//!   hold in the ask store (`crate::asks::control::owner_stop`), even with
//!   an empty queue. Until it is released no ask is admitted and no
//!   ride-along (ask results, bus wakes / tells, alarms) starts a turn.
//!   `cutex/userInput/queue/resume` releases it (before its flush), as do
//!   `cutex/asks/resume` and the owner's next message that starts or steers
//!   a turn (submit, queue steer, explicit queue flush). The admission
//!   snapshot shows it as `ridealongsHeld: "ownerStop"` and `held:
//!   "ownerStop"` on each `nextStep` item.
//!
//! State: `cutex/userInput/queue/list` returns `paused` and `pause
//! {pausedAt, reason, turnId}`; bootstrap carries `userInputQueuePause`.
//! Events: `cutex/userInput/queuePaused`, `cutex/userInput/queueResumed`.

use serde_json::json;
use serde_json::Value;

use crate::management::server::ManagementTurnInterruptHandler;
use crate::management::server::ManagementUserInputQueueFlusher;

use super::repository::EventRepository;
use super::server::append_cutex_event;
use super::server::invalid_user_input_error;
use super::server::persistence_user_input_error;
use super::server::post_operation_persistence_error;
use super::server::ValidatedCutexRequest;
use super::user_input::QueuePauseDecision;
use super::user_input::UserInputExecutionError;
use super::user_input::UserInputQueuePause;
use super::user_input::UserInputRepository;

pub const STOP_METHOD: &str = "cutex/turn/stop";
pub const PAUSE_METHOD: &str = "cutex/userInput/queue/pause";
pub const RESUME_METHOD: &str = "cutex/userInput/queue/resume";
pub const PAUSED_EVENT: &str = "cutex/userInput/queuePaused";
pub const RESUMED_EVENT: &str = "cutex/userInput/queueResumed";
pub const REASON_INTERRUPTED: &str = "interrupted";
pub const REASON_MANUAL: &str = "manual";

pub fn is_method(method: &str) -> bool {
    matches!(method, STOP_METHOD | PAUSE_METHOD | RESUME_METHOD)
}

/// `{paused, pause}` fields shared by the queue list and these methods.
pub fn pause_fields(pause: Option<&UserInputQueuePause>) -> (Value, Value) {
    (
        Value::Bool(pause.is_some()),
        pause
            .map(|pause| serde_json::to_value(pause).expect("queue pause serialization"))
            .unwrap_or(Value::Null),
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn dispatch(
    event_repository: &EventRepository,
    queue: &UserInputRepository,
    interrupt: ManagementTurnInterruptHandler,
    flush: ManagementUserInputQueueFlusher,
    cutex_session_id: &str,
    session: &Value,
    request: &ValidatedCutexRequest,
    owner_authorized: bool,
) -> Result<Value, UserInputExecutionError> {
    if !request
        .params
        .as_object()
        .is_some_and(|params| params.is_empty())
    {
        return Err(invalid_user_input_error("params must be an empty object"));
    }
    match request.method.as_str() {
        STOP_METHOD => {
            let lane = super::user_input::session_input_lock(cutex_session_id)
                .map_err(persistence_user_input_error)?;
            let _reservation = lane.reserve().map_err(|error| persistence_user_input_error(error.into()))?;
            // Owner decision 2026-10-12: a stop holds everything. The hold
            // (asks, ask results, bus ride-alongs) is durable before the
            // interrupt, like the queue pause, so the interrupted turn's
            // completion can't start a delivery turn. It also ends the
            // session's delegation_wait calls and leaves the native
            // external-input gate closed until the hold is released.
            crate::asks::waits::cancel_waits_default(cutex_session_id);
            crate::asks::control::owner_stop_default(cutex_session_id,owner_authorized).map_err(persistence_user_input_error)?;
            dispatch_stop(
                event_repository,
                queue,
                |id, thread| interrupt(id, thread, owner_authorized, None),
                cutex_session_id,
                session,
                request,
            )
        }
        PAUSE_METHOD => {
            let (decision, _) = record_pause(
                event_repository,
                queue,
                cutex_session_id,
                request,
                REASON_MANUAL,
                None,
            )?;
            Ok(decision)
        }
        RESUME_METHOD => {
            let lane = super::user_input::session_input_lock(cutex_session_id)
                .map_err(persistence_user_input_error)?;
            let _reservation = lane.reserve().map_err(|error| persistence_user_input_error(error.into()))?;
            require_owner_for_stopped_queue(queue, cutex_session_id, owner_authorized)?;
            // Release the stop hold first: ride-alongs then go by the usual
            // admission rules (idle ride-alongs before numbered owner turns).
            crate::asks::control::release_stop_hold_default(cutex_session_id);
            let mut result = dispatch_resume(
                event_repository, queue, |id| flush(id, 100, false), cutex_session_id, request,
            )?;
            if owner_authorized && super::owner_ingress::resume_stopped(cutex_session_id)
                .map_err(persistence_user_input_error)?
            {
                result["resumed"] = json!(true);
            }
            Ok(result)
        }
        _ => unreachable!("queue_pause::dispatch called for {}", request.method),
    }
}

pub(super) fn require_owner_for_stopped_queue(
    queue: &UserInputRepository,
    session: &str,
    is_owner: bool,
) -> Result<(), UserInputExecutionError> {
    if !is_owner && (queue.pause_state(session).map_err(persistence_user_input_error)?
        .is_some_and(|pause| pause.reason == REASON_INTERRUPTED)
        || crate::asks::control::pause_state_default(session)["stopHold"] == true)
    {
        return Err(UserInputExecutionError {
            stage: "queue".into(),
            code: "owner_required".into(),
            message: "only the owner can send a message paused by Stop".into(),
            retryable: false,
            details: json!({}),
            outcome_unknown: false,
        });
    }
    Ok(())
}

/// Persist each queue row before retiring its held record. Both stores use
/// the original input identity, so a crash can safely repeat the transfer.
fn park_held_inputs(
    events: &EventRepository,
    queue: &UserInputRepository,
    session: &str,
    pending: Vec<super::owner_held::HeldOwnerInput>,
) -> Result<(), UserInputExecutionError> {
    use super::user_input::{parse_user_input_submit_params, InputDelivery};

    for held in pending {
        let delivery = queue.delivery(session, &held.client_user_message_id)
            .map_err(persistence_user_input_error)?;
        if !matches!(&delivery, Some(InputDelivery::Accepted { .. })) {
            let params = parse_user_input_submit_params(&held.params)
                .map_err(|error| invalid_user_input_error(&error))?;
            park_checked_input(events, queue, &held, &params, delivery)?;
        }
        super::owner_held::finish(session, &held.client_user_message_id)
            .map_err(persistence_user_input_error)?;
    }
    Ok(())
}

/// Enqueue and publish before the caller retires the held source. Expiry
/// commits its own prepared replacement, ordinary Stop uses finish().
fn park_checked_input(
    events: &EventRepository,
    queue: &UserInputRepository,
    held: &super::owner_held::HeldOwnerInput,
    params: &super::user_input::UserInputSubmitParams,
    delivery: Option<super::user_input::InputDelivery>,
) -> Result<(), UserInputExecutionError> {
    use super::user_input::QueueEnqueueDecision;
    let session = held.cutex_session_id.as_str();
    // Stop must not split an interrupt selection or turn a revoked
    // held receipt into a fresh queue entry with no provenance.
    if let Some(Err(error)) = held.sender.as_ref().map(|sender| sender.may_park()) {
        if delivery.is_none() {
            let _ = super::server::publish_submit_outcome(events, session, &held.thread_id,
                &held.management_request_id, params, held.claude_backend, Err(error));
        }
        return Ok(());
    }
    let decision = queue.enqueue_stop_input(session, &held.thread_id, &held.management_request_id, params)
        .map_err(persistence_user_input_error)?;
    let item = match decision {
        QueueEnqueueDecision::Queued(item) | QueueEnqueueDecision::Deduplicated(item) => item,
        QueueEnqueueDecision::ClientMessageConflict => {
            return Err(persistence_user_input_error(anyhow::anyhow!("held input identity changed")));
        }
    };
    if delivery.is_none() {
        publish_parked_input(events, session, &held.thread_id, &held.management_request_id,
            params, held.claude_backend, item)?;
    }
    Ok(())
}

/// The expiry caller validated the original lane ticket and held source.
/// Check the durable Stop cutoff again before using the prepared payload.
pub(super) fn park_expired_input(
    held: &super::owner_held::HeldOwnerInput,
    queue: &UserInputRepository,
    prepared: &Result<super::user_input::UserInputSubmitParams, String>,
) -> Result<bool, UserInputExecutionError> {
    let session = held.cutex_session_id.as_str();
    let Some(needs_pause) = stop_recovery_plan(held, queue)? else { return Ok(false) };
    if needs_pause {
        queue.stop_queue(session, None, true).map_err(persistence_user_input_error)?;
    }
    let params = prepared.as_ref().map_err(|error| invalid_user_input_error(error))?;
    if params.client_user_message_id != held.client_user_message_id {
        return Err(invalid_user_input_error("held Stop identity changed"));
    }
    let events = super::repository::management_v2_repository().map_err(persistence_user_input_error)?;
    park_checked_input(events, queue, held, params, None)?;
    Ok(true)
}

pub fn publish_parked_input(
    events: &EventRepository, session: &str, thread: &str, request: &str,
    params: &super::user_input::UserInputSubmitParams, claude_backend: bool,
    item: super::user_input::UserInputQueueItem,
) -> Result<(), UserInputExecutionError> {
    use super::user_input::{UserInputDisposition, UserInputSubmitExecution};
    super::server::publish_submit_outcome(events, session, thread, request, params, claude_backend,
        Ok(UserInputSubmitExecution {
            disposition: UserInputDisposition::Queued,
            app_server_accepted: false,
            native_request_id: None,
            native_method: None,
            turn_id: None,
            queue: Some(item),
            queue_paused: true,
            passive_notes: None,
            join_refusal: None,
            queued_reason: Some("paused"),
        }))?;
    Ok(())
}

/// Read-only check for a Stop interrupted before parking. Expiry may read
/// this outside the lane. The transfer itself rechecks under its reservation.
/// Some(true) means that the interrupted pause also needs to be restored.
pub(super) fn stop_recovery_plan(
    held: &super::owner_held::HeldOwnerInput, queue: &UserInputRepository,
) -> Result<Option<bool>, UserInputExecutionError> {
    let session = &held.cutex_session_id;
    let queue_pause = queue.pause_state(session).map_err(persistence_user_input_error)?;
    let asks_pause = crate::asks::control::pause_state_default(session);
    let cutoff = [
        queue_pause.as_ref().filter(|pause| pause.reason == REASON_INTERRUPTED)
            .and_then(|pause| crate::asks::parse_time(&pause.paused_at)),
        asks_pause["since"].as_str().filter(|_| asks_pause["stopHold"] == true)
            .and_then(crate::asks::parse_time),
    ].into_iter().flatten().max();
    let Some(cutoff) = cutoff else { return Ok(None) };
    if crate::asks::parse_time(&held.held_since).is_some_and(|received| received > cutoff) {
        return Ok(None);
    }
    Ok(Some(queue_pause.is_none()))
}

/// Complete a Stop transfer interrupted by a daemon shutdown. The caller
/// holds the session lane, and the timestamp excludes newer owner input.
pub fn recover_held_after_stop(held: &super::owner_held::HeldOwnerInput) -> Result<bool, UserInputExecutionError> {
    recover_after_stop(held, None)
}

pub(super) fn recover_after_stop(
    held: &super::owner_held::HeldOwnerInput,
    ingress: Option<&super::owner_ingress::Pending>,
) -> Result<bool, UserInputExecutionError> {
    let session = &held.cutex_session_id;
    let queue = super::user_input::user_input_repository().map_err(persistence_user_input_error)?;
    let Some(needs_pause) = stop_recovery_plan(held, queue)? else { return Ok(false) };
    if needs_pause {
        queue.stop_queue(session, None, true).map_err(persistence_user_input_error)?;
    }
    let events = super::repository::management_v2_repository().map_err(persistence_user_input_error)?;
    if let Some(record) = ingress {
        if super::owner_ingress::hold_at_stop(record, true).map_err(persistence_user_input_error)? {
            return Ok(true);
        }
        if !super::owner_ingress::begin_parking(record, true).map_err(persistence_user_input_error)? {
            return Err(persistence_user_input_error(anyhow::anyhow!("stale ingress stop receipt")));
        }
    }
    park_held_inputs(events, queue, session, vec![held.clone()])?;
    // As `dispatch_stop`: the parked input waits for the stop hold
    // (`waiting{stopHold}`), not a plain pause.
    super::input_ledger_owner::queue_stop_state(session, &held.client_user_message_id, true);
    Ok(true)
}

/// Pause (if anything is queued) and report `{revision, paused, pause,
/// alreadyPaused}`; the bool says whether this call created the pause.
fn record_pause(
    event_repository: &EventRepository,
    queue: &UserInputRepository,
    cutex_session_id: &str,
    request: &ValidatedCutexRequest,
    reason: &str,
    turn_id: Option<String>,
) -> Result<(Value, bool), UserInputExecutionError> {
    let decision = if reason == REASON_INTERRUPTED {
        let pending = super::owner_held::has_session(cutex_session_id).map_err(persistence_user_input_error)?
            || super::owner_ingress::has_open_for_stop(cutex_session_id);
        queue.stop_queue(cutex_session_id, turn_id, pending)
    } else {
        queue.pause(cutex_session_id, reason, turn_id)
    }
        .map_err(persistence_user_input_error)?;
    let (revision, pause, already, created) = match decision {
        QueuePauseDecision::Paused { pause, revision } => (revision, Some(pause), false, true),
        QueuePauseDecision::AlreadyPaused { pause, revision } => {
            (revision, Some(pause), true, false)
        }
        QueuePauseDecision::Empty { revision } => (revision, None, false, false),
    };
    if created {
        let pause = pause.as_ref().expect("created pause");
        publish_pause(event_repository, cutex_session_id, request, pause, revision)?;
    }
    let (paused, pause) = pause_fields(pause.as_ref());
    Ok((
        json!({
            "revision": revision,
            "paused": paused,
            "pause": pause,
            "alreadyPaused": already,
        }),
        created,
    ))
}

fn publish_pause(
    events: &EventRepository, session: &str, request: &ValidatedCutexRequest,
    pause: &UserInputQueuePause, revision: u64,
) -> Result<(), UserInputExecutionError> {
    append_cutex_event(events, session, super::model::EventCorrelation {
        management_request_id: Some(request.request_id.clone()),
        turn_id: pause.turn_id.clone(),
        ..Default::default()
    }, PAUSED_EVENT, json!({
        "pausedAt": pause.paused_at,
        "reason": pause.reason,
        "turnId": pause.turn_id,
        "revision": revision,
    })).map_err(post_operation_persistence_error)?;
    Ok(())
}

pub(super) fn dispatch_reviewed_stop(
    event_repository: &EventRepository,
    queue: &UserInputRepository,
    interrupt: ManagementTurnInterruptHandler,
    cutex_session_id: &str,
    session: &Value,
    request: &ValidatedCutexRequest,
    expected_turn: Option<&str>,
    on_owner_stop: impl FnOnce(crate::asks::model::AdmissionPause) -> Result<(), UserInputExecutionError>,
) -> Result<Value, UserInputExecutionError> {
    let lane = super::user_input::session_input_lock(cutex_session_id).map_err(persistence_user_input_error)?;
    let _reservation = lane.reserve().map_err(|error| persistence_user_input_error(error.into()))?;
    crate::asks::waits::cancel_waits_default(cutex_session_id);
    let pause = crate::asks::control::owner_stop_with_pause(cutex_session_id, true).map_err(persistence_user_input_error)?;
    on_owner_stop(pause)?;
    dispatch_stop(event_repository, queue, |id, thread| interrupt(id, thread, true, expected_turn),
        cutex_session_id, session, request)
}

pub(super) fn dispatch_stop(
    event_repository: &EventRepository,
    queue: &UserInputRepository,
    interrupt: impl FnOnce(&str, &str) -> Result<Option<String>, UserInputExecutionError>,
    cutex_session_id: &str,
    session: &Value,
    request: &ValidatedCutexRequest,
) -> Result<Value, UserInputExecutionError> {
    let thread_id = session
        .pointer("/native/threadId")
        .and_then(Value::as_str)
        .filter(|thread| !thread.is_empty())
        .map(str::to_string);
    let connected = session
        .pointer("/runtime/appServerConnected")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let active_turn_id = session
        .pointer("/runtime/activeTurnId")
        .and_then(Value::as_str)
        .map(str::to_string);
    // Read the upper bound before the durable pause. Thus every captured
    // receipt predates the pause even if we crash as soon as native stops.
    // Recover_after_stop rechecks that durable timestamp before dispatch.
    let snapshot = super::owner_ingress::stop_receipts(cutex_session_id);
    // 1. Pause first: from here on no idle/completion event can flush.
    let (mut result, _) = record_pause(
        event_repository,
        queue,
        cutex_session_id,
        request,
        REASON_INTERRUPTED,
        active_turn_id,
    )?;
    // 2. Interrupt promptly. Even a failed RPC must leave the pause and
    // finish parking. Keep the original result until those steps are done.
    let interrupted = match (connected, thread_id) {
        (true, Some(thread_id)) => interrupt(cutex_session_id, &thread_id),
        _ => Ok(None),
    };
    // review-7 B6: parking held input never prevents the native interrupt
    // either (a damaged record must not make every Stop fail); what stays
    // held is parked by the stop time before any send.
    let park_held = || -> Result<bool, UserInputExecutionError> {
        let held = super::owner_held::held_for(cutex_session_id).map_err(persistence_user_input_error)?;
        let mut parked = false;
        // One by one: a damaged record leaves only its own input held.
        for input in held {
            match park_held_inputs(event_repository, queue, cutex_session_id, vec![input]) {
                Ok(_) => parked = true,
                Err(_) => super::owner_held::note_unreadable(cutex_session_id, "held parking at stop"),
            }
        }
        Ok(parked)
    };
    match park_held() {
        Ok(true) => {
            if let Ok((revision, _)) = queue.list(cutex_session_id) {
                result["revision"] = json!(revision);
            }
        }
        Ok(false) => {}
        Err(_) => super::owner_held::note_unreadable(cutex_session_id, "held parking at stop"),
    }
    // owner-ingress-v1: owner input received before this Stop and not yet
    // dispatched is parked the same way (this request holds the session lane,
    // so the dispatcher is not running it); it never starts a turn by itself.
    // Parking runs after the native interrupt: on a failure the
    // unclaimed records stay received. Interrupted transfers are settled
    // from durable parking intent before any resend.
    let park_received = || -> Result<bool, UserInputExecutionError> {
        let mut received = snapshot.map_err(persistence_user_input_error)?;
        let mut found = false;
        loop {
            let mut page = received.next_page().map_err(persistence_user_input_error)?;
            if page.is_empty() { break }
            found = true;
            super::owner_ingress::retain_stop_page(&mut page).map_err(persistence_user_input_error)?;
            for record in &page {
                if super::owner_ingress::hold_at_stop(record, false).map_err(persistence_user_input_error)? {
                    continue;
                }
                if !super::owner_ingress::begin_parking(record, false).map_err(persistence_user_input_error)? {
                    continue;
                }
                park_held_inputs(event_repository, queue, cutex_session_id,
                    vec![super::owner_ingress::as_held(record)])?;
                if !super::owner_ingress::mark_parked(record).map_err(persistence_user_input_error)? {
                    return Err(persistence_user_input_error(anyhow::anyhow!("lost ingress stop receipt")));
                }
            }
        }
        Ok(found)
    };
    match park_received() {
        Ok(true) => {
            if let Ok((revision, _)) = queue.list(cutex_session_id) {
                result["revision"] = json!(revision);
            }
        }
        Ok(false) => {}
        Err(error) => eprintln!("owner ingress: {cutex_session_id}: parking at stop: {}: {}", error.code, error.message),
    }
    // The pause and RPC are complete. Refresh the projection once, retaining
    // the committed pause snapshot if the queue is no longer readable.
    let refresh = || -> Result<(u64, Option<UserInputQueuePause>), UserInputExecutionError> {
        let (revision, items) = queue.list(cutex_session_id).map_err(persistence_user_input_error)?;
        for item in items {
            super::input_ledger_owner::queue_stop_state(cutex_session_id, &item.client_user_message_id, true);
        }
        let pause = queue.pause_state(cutex_session_id).map_err(persistence_user_input_error)?;
        if result["paused"] == false {
            if let Some(pause) = &pause {
                publish_pause(event_repository, cutex_session_id, request, pause, revision)?;
            }
        }
        Ok((revision, pause))
    };
    let projection = refresh();
    finish_stop(result, interrupted, projection)
}

fn finish_stop(
    mut result: Value,
    interrupted: Result<Option<String>, UserInputExecutionError>,
    projection: Result<(u64, Option<UserInputQueuePause>), UserInputExecutionError>,
) -> Result<Value, UserInputExecutionError> {
    match projection {
        Ok((revision, pause)) => {
            let (paused, pause) = pause_fields(pause.as_ref());
            result["revision"] = json!(revision);
            result["paused"] = paused;
            result["pause"] = pause;
        }
        Err(error) => eprintln!("owner Stop projection refresh failed: {}", error.code),
    }
    let interrupted = interrupted?;
    result
        .as_object_mut()
        .expect("pause result object")
        .insert(
            "interruptedTurnId".to_string(),
            interrupted.map(Value::String).unwrap_or(Value::Null),
        );
    Ok(result)
}

pub(super) fn dispatch_resume(
    event_repository: &EventRepository,
    queue: &UserInputRepository,
    flush: impl FnOnce(&str) -> anyhow::Result<usize>,
    cutex_session_id: &str,
    request: &ValidatedCutexRequest,
) -> Result<Value, UserInputExecutionError> {
    let (_, before_items) = queue
        .list(cutex_session_id)
        .map_err(persistence_user_input_error)?;
    let resumed = queue
        .resume(cutex_session_id)
        .map_err(persistence_user_input_error)?;
    if let Some((_, revision)) = &resumed {
        for item in &before_items {
            super::input_ledger_owner::queue_stop_state(cutex_session_id, &item.client_user_message_id, false);
        }
        append_cutex_event(
            event_repository,
            cutex_session_id,
            super::model::EventCorrelation {
                management_request_id: Some(request.request_id.clone()),
                ..Default::default()
            },
            RESUMED_EVENT,
            json!({
                "resumedAt": chrono::Utc::now().to_rfc3339(),
                "reason": "resumed",
                "revision": revision,
            }),
        )
        .map_err(post_operation_persistence_error)?;
    }
    // Idle now: send the next item. Busy or offline: the next completion /
    // connect flushes. A failure is reported by the flush itself
    // (`cutex/userInput/failed`) and the items stay queued, unpaused.
    if let Err(error) = flush(cutex_session_id) {
        eprintln!(
            "\x1b[33mwarning:\x1b[0m queue flush after resume for {cutex_session_id} failed: {error:#}"
        );
    }
    let (revision, after_items) = queue
        .list(cutex_session_id)
        .map_err(persistence_user_input_error)?;
    let remaining = after_items
        .iter()
        .map(|item| item.queue_id.as_str())
        .collect::<std::collections::HashSet<_>>();
    let affected = before_items
        .into_iter()
        .filter_map(|item| (!remaining.contains(item.queue_id.as_str())).then_some(item.queue_id))
        .collect::<Vec<_>>();
    Ok(json!({
        "revision": revision,
        "paused": false,
        "pause": Value::Null,
        "resumed": resumed.is_some(),
        "affectedQueueIds": affected,
    }))
}

pub(super) fn restore_cleanup_queue_pause(
    events: &EventRepository, queue: &UserInputRepository, session: &str, request_id: &str,
    expected: &UserInputQueuePause, previous: Option<UserInputQueuePause>,
) -> Result<bool, UserInputExecutionError> {
    let Some(revision) = queue.restore_cleanup_pause(session, expected, previous.clone())
        .map_err(persistence_user_input_error)? else { return Ok(false); };
    if let Some(pause) = previous {
        let request = ValidatedCutexRequest { request_id: request_id.into(), method: PAUSE_METHOD.into(), params: json!({}) };
        publish_pause(events, session, &request, &pause, revision)?;
        return Ok(false);
    }
    for item in queue.list(session).map_err(persistence_user_input_error)?.1 {
        super::input_ledger_owner::queue_stop_state(session, &item.client_user_message_id, false);
    }
    append_cutex_event(events, session, super::model::EventCorrelation {
        management_request_id: Some(request_id.into()), ..Default::default()
    }, RESUMED_EVENT, json!({"resumedAt":chrono::Utc::now().to_rfc3339(),"reason":"resumed","revision":revision}))
        .map_err(post_operation_persistence_error)?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use super::*;
    use crate::management::v2::user_input::parse_user_input_submit_params;
    use crate::management::v2::user_input::QueueEnqueueDecision;

    fn fixture() -> (std::path::PathBuf, EventRepository, UserInputRepository) {
        let root = std::env::temp_dir().join(format!("cutex-v2-queue-pause-{}", uuid::Uuid::new_v4()));
        let events = EventRepository::open(root.join("events"), crate::platform::host::current_host_name())
            .expect("event repository");
        let queue = UserInputRepository::open(root.join("queue")).expect("queue repository");
        (root, events, queue)
    }

    fn enqueue(queue: &UserInputRepository, id: &str) -> String {
        let params = parse_user_input_submit_params(&json!({
            "clientUserMessageId": id,
            "origin": { "kind": "other", "clientId": "desktop" },
            "strategy": "queue",
            "input": [{ "type": "text", "text": id, "text_elements": [] }]
        }))
        .expect("params");
        match queue.enqueue("session-a", "thread-a", "request-q", &params).expect("enqueue") {
            QueueEnqueueDecision::Queued(item) => item.queue_id,
            other => panic!("unexpected {other:?}"),
        }
    }

    fn request(method: &str) -> ValidatedCutexRequest {
        ValidatedCutexRequest {
            request_id: format!("request-{}", uuid::Uuid::new_v4()),
            method: method.to_string(),
            params: json!({}),
        }
    }

    fn online_session() -> Value {
        json!({
            "native": { "threadId": "thread-a" },
            "runtime": { "appServerConnected": true, "activeTurnId": "turn-1" }
        })
    }

    fn methods(events: &EventRepository) -> Vec<(String, Value)> {
        events
            .page(crate::management::v2::repository::ReplayQuery {
                cutex_session_id: Some("session-a".into()),
                ..Default::default()
            })
            .expect("events")
            .events
            .into_iter()
            .filter_map(|event| event.cutex.map(|cutex| (cutex.method, cutex.params)))
            .collect()
    }

    #[test]
    fn stop_never_converts_revoked_or_interrupt_receipts_to_ordinary_queue_entries() {
        if crate::test_support::test_runs_in_private_home(
            "management::v2::queue_pause::tests::stop_never_converts_revoked_or_interrupt_receipts_to_ordinary_queue_entries",
        ) { return; }
        use crate::management::v2::owner_held;
        let (root, events, queue) = fixture();
        for (id, token, interrupt) in [("one", None, true), ("two", Some("removed-device"), false)] {
            let mut held = owner_held::HeldOwnerInput::new(
                "session-a", id, "req", "thread-a", json!({
                    "clientUserMessageId":id, "origin":{"kind":"other","clientId":"test"},
                    "strategy":"interrupt", "input":[{"type":"text","text":id}]
                }), false, chrono::Utc::now(),
            );
            held.sender = Some(serde_json::from_value(json!({
                "tokenId":token, "full":true, "interrupt":interrupt
            })).unwrap());
            let held = owner_held::hold(held).unwrap();
            park_held_inputs(&events, &queue, "session-a", vec![held]).unwrap();
            assert!(owner_held::find("session-a", id).unwrap().is_none());
        }
        assert!(queue.list("session-a").unwrap().1.is_empty());
        let failed: Vec<_> = methods(&events).into_iter().filter(|(method, _)| method == "cutex/userInput/failed")
            .map(|(_, params)| params["error"]["code"].clone()).collect();
        assert_eq!(failed, [json!("owner_stopped"), json!("owner_authorization_revoked")]);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn stop_pauses_before_interrupting_and_reports_both() {
        let (root, events, queue) = fixture();
        enqueue(&queue, "m-1");
        enqueue(&queue, "m-2");
        let seen_paused = RefCell::new(None);
        let result = dispatch_stop(
            &events,
            &queue,
            |id, thread| {
                assert_eq!((id, thread), ("session-a", "thread-a"));
                // The pause is durable before the interrupt is sent.
                *seen_paused.borrow_mut() = Some(queue.pause_state(id).expect("state").is_some());
                Ok(Some("turn-1".to_string()))
            },
            "session-a",
            &online_session(),
            &request(STOP_METHOD),
        )
        .expect("stop");
        assert_eq!(*seen_paused.borrow(), Some(true));
        assert_eq!(result["paused"], json!(true));
        assert_eq!(result["alreadyPaused"], json!(false));
        assert_eq!(result["interruptedTurnId"], json!("turn-1"));
        assert_eq!(result["pause"]["reason"], json!("interrupted"));
        assert_eq!(result["pause"]["turnId"], json!("turn-1"));
        let emitted = methods(&events);
        assert_eq!(emitted.len(), 1);
        assert_eq!(emitted[0].0, PAUSED_EVENT);
        assert_eq!(emitted[0].1["reason"], json!("interrupted"));
        super::super::contract_validation::validate_cutex_event_message(&json!({
            "method": emitted[0].0, "params": emitted[0].1,
        }))
        .expect("paused event matches the schema");
        // Auto flush is now held back.
        assert!(queue.next_flushable("session-a", false).expect("next").is_none());

        // A second stop keeps the original pause (no second event).
        let again = dispatch_stop(
            &events,
            &queue,
            |_, _| Ok(None),
            "session-a",
            &online_session(),
            &request(STOP_METHOD),
        )
        .expect("stop again");
        assert_eq!(again["alreadyPaused"], json!(true));
        assert_eq!(again["interruptedTurnId"], Value::Null);
        assert_eq!(methods(&events).len(), 1);
        drop(queue);
        std::fs::remove_dir_all(root).expect("cleanup");
    }

    #[test]
    fn stop_with_empty_queue_interrupts_without_pausing() {
        // Stop also reads held input and ingress receipts for session-a outside the explicit queue.
        if crate::test_support::test_runs_in_private_home(
            "management::v2::queue_pause::tests::stop_with_empty_queue_interrupts_without_pausing",
        ) {
            return;
        }
        let (root, events, queue) = fixture();
        let result = dispatch_stop(
            &events,
            &queue,
            |_, _| Ok(Some("turn-1".to_string())),
            "session-a",
            &online_session(),
            &request(STOP_METHOD),
        )
        .expect("stop");
        assert_eq!(result["paused"], json!(false));
        assert_eq!(result["pause"], Value::Null);
        assert_eq!(result["interruptedTurnId"], json!("turn-1"));
        assert!(methods(&events).is_empty());
        drop(queue);
        std::fs::remove_dir_all(root).expect("cleanup");
    }

    #[test]
    fn another_stop_repauses_bypassed_inputs_without_reordering() {
        let (root, events, queue) = fixture();
        let first = enqueue(&queue, "before-stop");
        let stop = || dispatch_stop(&events, &queue, |_, _| Ok(None), "session-a", &online_session(), &request(STOP_METHOD)).unwrap();
        assert_eq!(stop()["paused"], true);
        let fresh = parse_user_input_submit_params(&json!({
            "clientUserMessageId": "fresh-after-stop",
            "origin": {"kind":"other","clientId":"desktop"},
            "strategy": "auto",
            "input": [{"type":"text","text":"fresh"}]
        })).unwrap();
        let QueueEnqueueDecision::Queued(fresh) = queue
            .enqueue_from_submit("session-a", "thread-a", "fresh-request", &fresh).unwrap()
        else { panic!("new message should have a queue item") };
        assert!(fresh.bypass_pause);
        assert_eq!(queue.next_flushable("session-a", false).unwrap().unwrap().2.queue_id, fresh.queue_id);
        assert_eq!(stop()["alreadyPaused"], true);
        assert!(queue.next_flushable("session-a", false).unwrap().is_none());
        let (_, rows) = queue.list("session-a").unwrap();
        assert_eq!(rows.iter().map(|item| &item.queue_id).collect::<Vec<_>>(), [&first, &fresh.queue_id]);
        assert!(rows.iter().all(|item| !item.bypass_pause));
        assert_eq!(require_owner_for_stopped_queue(&queue, "session-a", false).unwrap_err().code, "owner_required");
        drop(queue);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn stop_offline_pauses_without_calling_the_runtime() {
        let (root, events, queue) = fixture();
        enqueue(&queue, "m-1");
        let result = dispatch_stop(
            &events,
            &queue,
            |_, _| panic!("no runtime to interrupt"),
            "session-a",
            &json!({ "native": { "threadId": "thread-a" }, "runtime": { "appServerConnected": false } }),
            &request(STOP_METHOD),
        )
        .expect("stop");
        assert_eq!(result["paused"], json!(true));
        assert_eq!(result["interruptedTurnId"], Value::Null);
        drop(queue);
        std::fs::remove_dir_all(root).expect("cleanup");
    }

    #[test]
    fn stop_projection_failure_cannot_replace_the_interrupt_outcome() {
        let snapshot = json!({"revision":9,"paused":true,"pause":{"reason":"interrupted"}});
        let broken = || Err(persistence_user_input_error(anyhow::anyhow!("queue unavailable")));
        let success = finish_stop(snapshot.clone(), Ok(Some("original".into())), broken()).unwrap();
        assert_eq!(success["interruptedTurnId"], "original");
        assert_eq!(success["revision"], 9);
        assert_eq!(success["paused"], true);
        let failure = super::super::input_ledger::route_error("interrupt_timeout", "timeout".into(), false);
        assert_eq!(finish_stop(snapshot, Err(failure), broken()).unwrap_err().code, "interrupt_timeout");
    }

    #[test]
    fn stop_keeps_the_pause_when_the_interrupt_fails() {
        let (root, events, queue) = fixture();
        enqueue(&queue, "m-1");
        let error = dispatch_stop(
            &events,
            &queue,
            |_, _| {
                Err(UserInputExecutionError {
                    stage: "interrupt".into(),
                    code: "interrupt_timeout".into(),
                    message: "timed out".into(),
                    retryable: true,
                    details: json!({}),
                    outcome_unknown: true,
                })
            },
            "session-a",
            &online_session(),
            &request(STOP_METHOD),
        )
        .expect_err("interrupt failed");
        assert_eq!(error.code, "interrupt_timeout");
        assert!(queue.pause_state("session-a").expect("state").is_some());
        drop(queue);
        std::fs::remove_dir_all(root).expect("cleanup");
    }

    #[test]
    fn resume_clears_the_pause_then_flushes() {
        let (root, events, queue) = fixture();
        let first = enqueue(&queue, "m-1");
        enqueue(&queue, "m-2");
        queue.pause("session-a", REASON_INTERRUPTED, None).expect("pause");
        let result = dispatch_resume(
            &events,
            &queue,
            |id| {
                // The flush runs unpaused and sends the front item.
                assert!(queue.pause_state(id).expect("state").is_none());
                let (_, _, item) = queue.next_flushable(id, false).expect("next").expect("item");
                queue.remove(id, &item.queue_id, item.revision).expect("remove");
                Ok(1)
            },
            "session-a",
            &request(RESUME_METHOD),
        )
        .expect("resume");
        assert_eq!(result["paused"], json!(false));
        assert_eq!(result["resumed"], json!(true));
        assert_eq!(result["affectedQueueIds"], json!([first]));
        let emitted = methods(&events);
        assert_eq!(emitted.len(), 1);
        assert_eq!(emitted[0].0, RESUMED_EVENT);
        super::super::contract_validation::validate_cutex_event_message(&json!({
            "method": emitted[0].0, "params": emitted[0].1,
        }))
        .expect("resumed event matches the schema");

        // Not paused: resume is a harmless flush, no event.
        let again = dispatch_resume(&events, &queue, |_| Ok(0), "session-a", &request(RESUME_METHOD))
            .expect("resume again");
        assert_eq!(again["resumed"], json!(false));
        assert_eq!(methods(&events).len(), 1);
        drop(queue);
        std::fs::remove_dir_all(root).expect("cleanup");
    }

    #[test]
    fn manual_pause_and_response_shapes_match_the_schema() {
        let (root, events, queue) = fixture();
        enqueue(&queue, "m-1");
        let (paused, created) = record_pause(
            &events,
            &queue,
            "session-a",
            &request(PAUSE_METHOD),
            REASON_MANUAL,
            None,
        )
        .expect("pause");
        assert!(created);
        assert_eq!(paused["pause"]["reason"], json!("manual"));
        let mut stopped = paused.clone();
        stopped["interruptedTurnId"] = Value::Null;
        for (method, result) in [
            (PAUSE_METHOD, paused.clone()),
            (STOP_METHOD, stopped),
            (
                RESUME_METHOD,
                json!({ "revision": 3, "paused": false, "pause": null, "resumed": true, "affectedQueueIds": [] }),
            ),
            (
                "cutex/userInput/queue/list",
                json!({ "revision": 2, "items": queue.list("session-a").unwrap().1, "admission": queue.admission("session-a").unwrap(), "paused": true, "pause": paused["pause"].clone() }),
            ),
        ] {
            super::super::contract_validation::validate_cutex_response(&json!({
                "contractVersion": 2,
                "requestId": "request-1",
                "cutexSessionId": "session-a",
                "cutex": { "method": method, "result": result },
            }))
            .unwrap_or_else(|error| panic!("{method}: {error}"));
            super::super::contract_validation::validate_cutex_request(&json!({
                "requestId": "request-1",
                "method": method,
                "params": {},
            }))
            .unwrap_or_else(|error| panic!("{method} request: {error}"));
        }
        assert!(crate::management::v2::session::cutex_method_is_registered(STOP_METHOD));
        assert!(crate::management::v2::session::cutex_method_is_registered(PAUSE_METHOD));
        assert!(crate::management::v2::session::cutex_method_is_registered(RESUME_METHOD));
        drop(queue);
        std::fs::remove_dir_all(root).expect("cleanup");
    }
}

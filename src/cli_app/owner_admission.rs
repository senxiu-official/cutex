//! r271 owner admission worker (desktop design 050 §5, `owner-admission-held-v1`).
//!
//! Two independent delivery workers per Management process. They wait for the
//! host authority fence holding no session lane, then only try a session lane.
//! Release the fence after claiming the head. The ordinary submit route
//! revalidates authority at C-010 before dispatching outside the fence.
//! Keep the session lane through dispatch and settlement for per-session FIFO.
use cutex::platform::lock_accounting::checked_operation;
use std::cell::Cell;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::time::{Duration, Instant};

use cutex::management::v2::owner_held::{self, HeldOwnerInput};
use cutex::management::v2::user_input::{
    UserInputDisposition, UserInputExecutionError, UserInputSubmitCommand, UserInputSubmitExecution,
};
use serde_json::{json, Value};

use super::app_server_user_input;

const WORKER_COUNT: usize = 2;

thread_local! {
    static ON_WORKER: Cell<bool> = const { Cell::new(false) };
}

pub(crate) fn on_worker_thread() -> bool {
    ON_WORKER.with(Cell::get)
}

pub(crate) fn held_execution() -> UserInputSubmitExecution {
    UserInputSubmitExecution {
        disposition: UserInputDisposition::Held,
        app_server_accepted: false,
        native_request_id: None,
        native_method: None,
        turn_id: None,
        queue: None,
        queue_paused: false, passive_notes: None,
        join_refusal: None,
        queued_reason: None,
    }
}

/// The submit params of `command` in their wire form (re-parsed on admission).
pub(crate) fn wire_params(command: &UserInputSubmitCommand) -> Value {
    let params = &command.params;
    let mut wire = json!({
        "clientUserMessageId": params.client_user_message_id,
        "origin": params.origin,
        "strategy": params.strategy,
        "input": params.input,
    });
    if let Some(turn) = &params.expected_turn_id {
        wire["expectedTurnId"] = json!(turn);
    }
    if let Some(join) = &params.join_delegation {
        wire["joinDelegation"] = json!(join);
    }
    if let Some(interrupt) = &params.interrupt_send {
        wire["interruptSend"] = json!(interrupt);
    }
    wire
}

/// Record `command` as held (idempotent by identity) and wake the worker.
/// Only the worker admits the record to the runtime, under the session lane.
pub(crate) fn hold(
    command: &UserInputSubmitCommand,
) -> Result<UserInputSubmitExecution, UserInputExecutionError> {
    if on_worker_thread() {
        // The existing durable claim will be released back to its original
        // queue position. A transient fence miss needs no second hold write.
        return Ok(held_execution());
    }
    let mut held = HeldOwnerInput::new(
        &command.cutex_session_id,
        &command.params.client_user_message_id,
        &command.management_request_id,
        &command.thread_id,
        wire_params(command),
        owner_held::held_claude_backend(),
        chrono::Utc::now(),
    );
    held.fresh_ingress = command.has_fresh_registration_proof();
    owner_held::hold(held)
    .map_err(|error| UserInputExecutionError {
        stage: "route".into(),
        code: "event_persistence_unavailable".into(),
        message: format!("owner held input could not be recorded: {error:#}"),
        retryable: true,
        details: json!({}),
        outcome_unknown: false,
    })?;
    Ok(held_execution())
}

pub(crate) fn spawn() -> anyhow::Result<()> {
    // A claim of a previous process re-runs; C-010 decides whether it was sent.
    owner_held::unclaim_all()?;
    for worker in 0..WORKER_COUNT {
        std::thread::Builder::new()
            .name(format!("cutex-owner-admission-{worker}"))
            .spawn(move || {
                cutex::management::v2::session_coordination::set_thread_lane_try_only(true);
                let mut backoff = Duration::from_millis(50);
                loop {
                    owner_held::wait_for_work(Duration::from_secs(1));
                    if !owner_held::any_waiting().unwrap_or(false) {
                        continue;
                    }
                    match admit_one(&app_server_user_input::submit_v2) {
                        Ok(true) => backoff = Duration::from_millis(50),
                        Ok(false) => {
                            // Stagger retries if another worker owned the fence
                            // when this submission tried to reserve delivery.
                            checked_operation!(RetrySleep, std::thread::sleep(backoff + Duration::from_millis(23 * worker as u64)));
                            backoff = (backoff * 2).min(Duration::from_millis(200));
                        }
                        Err(error) => {
                            eprintln!("owner admission: {error:#}");
                            checked_operation!(RetrySleep, std::thread::sleep(Duration::from_secs(1)));
                        }
                    }
                }
            })?;
    }
    // r271 (051 §2 decision A): dead launch claims a lane holder could not
    // clear (busy fence) are cleared here, lane-free, once the fence is free.
    // Rules (051 §2): queued only on hostBusy; lane-free; under the fence only
    // claim / roster record changes (a wedged runtime is stopped after the
    // fence is released, holding only its lane); retries at least 1 s apart
    // with jitter; fence holds go through the step-0 lock accounting.
    std::thread::Builder::new()
        .name("cutex-launch-claim-sweep".into())
        .spawn(|| loop {
            wait_for_sweeps(Duration::from_secs(1));
            sweep_launch_claims_once();
            if sweep_queue()
                .0
                .lock()
                .is_ok_and(|pending| !pending.is_empty())
            {
                let jitter = (uuid::Uuid::new_v4().as_u128() % 500) as u64;
                checked_operation!(RetrySleep, std::thread::sleep(Duration::from_millis(1_000 + jitter)));
            }
        })?;
    // Its own thread: the worker may wait for the fence longer than the budget.
    std::thread::Builder::new()
        .name("cutex-owner-held-expiry".into())
        .spawn(|| loop {
            checked_operation!(RetrySleep, std::thread::sleep(Duration::from_secs(1)));
            expire_held();
        })?;
    Ok(())
}

pub(crate) type Submit<'a> =
    &'a dyn Fn(UserInputSubmitCommand) -> Result<UserInputSubmitExecution, UserInputExecutionError>;

pub(crate) fn admit_one(submit: Submit<'_>) -> anyhow::Result<bool> {
    use cutex::asks::pause_admission::{acquire_worker_fence, release_worker_fence};
    use cutex::management::v2::control_timing::{
        record_input_phase, start_input_attempt, InputPhase, Path, Trace,
    };
    use cutex::management::v2::session_coordination::session_lane;
    // Sort the candidate heads before the authority fence. claim_head rechecks
    // under the lane and fence, so a stale candidate cannot overtake its head.
    let sessions = owner_held::sessions_in_order()?;
    if sessions.is_empty() {
        return Ok(false);
    }
    let claim_started = Instant::now();
    acquire_worker_fence()?;
    struct FenceRelease;
    impl Drop for FenceRelease {
        fn drop(&mut self) {
            release_worker_fence();
        }
    }
    let fence_release = FenceRelease;
    for session in sessions {
        let Some(_dispatch) =
            cutex::maintenance::reserve_background_for_recipient(&session)?
        else {
            // The ordinary predecessor's durable queue owns this input.
            // Leave its head in place until this recipient is released.
            continue;
        };
        let lane = session_lane(&session)?;
        let Ok(reservation) = lane.try_lock() else { continue };
        let Some(held) = owner_held::claim_head(&session)? else { continue };
        drop(fence_release);
        // Catch inside the reservation. Letting the panic reach its drop
        // would poison the session lane and prevent both retry and expiry.
        let outcome = catch_unwind(AssertUnwindSafe(|| {
            let _attempt = start_input_attempt(Some(&held.client_user_message_id));
            record_input_phase(InputPhase::OwnerClaim, claim_started.elapsed());
            let mut timing = Trace::new(Path::OwnerHeldDelivery);
            admit(&held, submit, &mut timing)
        })).unwrap_or_else(|_| Err(anyhow::anyhow!("held owner input admission panicked")));
        if outcome.is_err() {
            // Retain the original deadline. A later pass consults the
            // durable C-010 record before repeating any native operation.
            owner_held::unclaim(&session, &held.client_user_message_id)?;
        }
        drop(reservation);
        let (landed, deferred) = outcome?;
        if let Some(disposition) = landed {
            // As for HTTP submit, lift the owner's holds after delivery and
            // after releasing both locks.
            cutex::asks::control::owner_message_default(&session, &disposition);
        }
        return Ok(!deferred);
    }
    Ok(false)
}

/// The worker role is scoped to re-running the route. It skips the outer
/// duplicate-hold lookup and treats a fresh fence miss as definitely unsent.
fn with_worker<T>(run: impl FnOnce() -> T) -> T {
    struct RestoreWorker(bool);
    impl Drop for RestoreWorker {
        fn drop(&mut self) {
            ON_WORKER.with(|flag| flag.set(self.0));
        }
    }
    let _restore = RestoreWorker(ON_WORKER.with(|flag| flag.replace(true)));
    run()
}

/// Sets the current principal; the previous one is restored when dropped
/// (also when the route panics).
struct RestorePrincipal(Option<cutex::management::users::Principal>);

impl RestorePrincipal {
    fn set(principal: cutex::management::users::Principal) -> Self {
        let previous = cutex::management::users::current_principal();
        cutex::management::users::set_current_principal(Some(principal));
        Self(previous)
    }
}

impl Drop for RestorePrincipal {
    fn drop(&mut self) {
        cutex::management::users::set_current_principal(self.0.take());
    }
}

/// Re-run the route with only the session lane held. If authority is busy
/// again, put the same head back without extending its original expiry.
fn admit(
    held: &HeldOwnerInput, submit: Submit<'_>, timing: &mut cutex::management::v2::control_timing::Trace,
) -> anyhow::Result<(Option<String>, bool)> {
    use cutex::management::v2::control_timing::Stage;

    if cutex::management::v2::queue_pause::recover_held_after_stop(held)
        .map_err(|error| anyhow::anyhow!("{}: {}", error.code, error.message))? {
        timing.status(200);
        return Ok((None, false));
    }
    timing.stage(Stage::Dispatch);
    let execution = match cutex::management::v2::user_input::parse_user_input_submit_params(&held.params) {
        Ok(params) => {
            let command = UserInputSubmitCommand {
                management_request_id: held.management_request_id.clone(),
                cutex_session_id: held.cutex_session_id.clone(),
                thread_id: held.thread_id.clone(),
                params: params.clone(),
            };
            let principal = (!held.proven_owner())
                .then(|| RestorePrincipal::set(cutex::management::users::Principal::Pending));
            let deadline = Instant::now() + owner_held::CLAIM_BUDGET;
            let execution = with_worker(|| owner_held::with_allow_held(true, held.claude_backend, || {
                cutex::app_server::client::with_rpc_deadline(deadline, || {
                    cutex::management::v2::user_input::with_owner_submit_registration(
                        held.fresh_ingress, command, submit,
                    )
                })
            }));
            drop(principal);
            if execution.as_ref().is_ok_and(|result| result.disposition == UserInputDisposition::Held) {
                timing.status(503);
                owner_held::unclaim(&held.cutex_session_id, &held.client_user_message_id)?;
                return Ok((None, true));
            }
            timing.status(if Instant::now() >= deadline { 504 } else if execution.is_ok() { 200 } else { 500 });
            Some((params, execution))
        }
        Err(message) => {
            timing.status(500);
            eprintln!("owner admission: {}: unreadable held input: {message}", held.cutex_session_id);
            None
        }
    };

    let mut landed = None;
    if let Some((params, execution)) = execution {
        timing.stage(Stage::StoreWrite);
        match cutex::management::v2::repository::management_v2_repository() {
            Ok(events) => match cutex::management::v2::server::publish_submit_outcome(
                events, &held.cutex_session_id, &held.thread_id, &held.management_request_id,
                &params, held.claude_backend, execution,
            ) {
                Ok(result) if held.proven_owner() && cutex::management::v2::server::owner_message_landed(&result) => {
                    landed = result.get("disposition").and_then(Value::as_str).map(str::to_owned);
                }
                Ok(_) => {}
                Err(error) => eprintln!("owner admission: {}: {}: {}", held.cutex_session_id, error.code, error.message),
            },
            Err(error) => eprintln!("owner admission: {}: outcome repository: {error:#}", held.cutex_session_id),
        }
    }
    owner_held::finish(&held.cutex_session_id, &held.client_user_message_id)?;
    Ok((landed, false))
}

/// Lane-free follow-ups of work a lane holder could not do with the host
/// fence busy (051 §2 decision A): clear a dead launch claim, drop the
/// roster row of a deleted session, or finish permanent retirement cleanup.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Sweep {
    LaunchClaim(String),
    ForgetDeleted(String),
    ForgetRetiredNotificationSettings(String),
}

fn sweep_queue() -> &'static (
    std::sync::Mutex<std::collections::BTreeSet<Sweep>>,
    std::sync::Condvar,
) {
    static SWEEPS: std::sync::OnceLock<(
        std::sync::Mutex<std::collections::BTreeSet<Sweep>>,
        std::sync::Condvar,
    )> = std::sync::OnceLock::new();
    SWEEPS.get_or_init(Default::default)
}

fn queue_sweep(sweep: Sweep) {
    let (pending, wake) = sweep_queue();
    if let Ok(mut pending) = pending.lock() {
        pending.insert(sweep);
        wake.notify_all();
    }
}

/// Session delete removed the record but met a busy fence for its roster row.
pub(crate) fn sweep_forget_deleted_session(key: &str) {
    queue_sweep(Sweep::ForgetDeleted(key.to_string()));
}

pub(crate) fn sweep_retired_notification_settings(key: &str) {
    queue_sweep(Sweep::ForgetRetiredNotificationSettings(key.to_string()));
}

/// A lane holder met a busy host fence while checking `key`'s launch claim.
/// The sweep thread re-runs the check on the lane-free (blocking) path, so a
/// dead claim is cleared as soon as the fence is free.
pub(crate) fn sweep_launch_claim(key: &str) {
    queue_sweep(Sweep::LaunchClaim(key.to_string()));
}

fn wait_for_sweeps(timeout: Duration) {
    let (pending, wake) = sweep_queue();
    if let Ok(guard) = pending.lock() {
        if guard.is_empty() {
            let _ = wake.wait_timeout(guard, timeout);
        }
    }
}

/// Check every pending claim once on this (lane-free) thread. A cleared or
/// live claim leaves the set; only a still-busy host keeps it pending.
pub(crate) fn sweep_launch_claims_once() {
    let sweeps: Vec<Sweep> = match sweep_queue().0.lock() {
        Ok(pending) => pending.iter().cloned().collect(),
        Err(_) => return,
    };
    for sweep in sweeps {
        debug_assert!(!cutex::management::v2::session_coordination::thread_holds_lane());
        let busy = match &sweep {
            Sweep::LaunchClaim(key) => {
                match cutex::agent_management::with_wedged_stop_outside_fence(|| {
                    super::management_context::clear_dead_launch_claim_once(key)
                }) {
                    Err(error) if cutex::asks::pause_admission::is_deferred(&error) => true,
                    Err(error) => {
                        eprintln!("launch claim sweep: {key}: {error:#}");
                        false
                    }
                    Ok(()) => false,
                }
            }
            Sweep::ForgetDeleted(key) => {
                let result = cutex::role_revision::CutexSessionId::new(key.clone())
                    .map_err(|_| anyhow::anyhow!("invalid durable Agent ID"))
                    .and_then(|id| {
                        cutex::agent_management::AgentManagementProvider::open_default()
                            .map_err(|error| anyhow::anyhow!("{error:#}"))?
                            .forget_deleted_session(&id)
                            .map_err(anyhow::Error::from)
                    });
                match result {
                    Err(error)
                        if error
                            .downcast_ref::<cutex::agent_management::AgentManagementError>()
                            .is_some_and(|error| {
                                matches!(
                                    error,
                                    cutex::agent_management::AgentManagementError::HostBusy(_)
                                )
                            }) =>
                    {
                        true
                    }
                    Err(error) => {
                        eprintln!(
                            "session delete sweep: roster cleanup failed for {key}: {error:#}"
                        );
                        false
                    }
                    Ok(_) => false,
                }
            }
            Sweep::ForgetRetiredNotificationSettings(key) => {
                match cutex::config::owner_notify::forget_deleted_agent(key) {
                    Ok(()) => false,
                    Err(error) if cutex::config::store::is_config_busy(&error) => true,
                    Err(error) => {
                        eprintln!("permanent retirement sweep: notification settings cleanup failed for {key}: {error:#}");
                        false
                    }
                }
            }
        };
        if !busy {
            if let Ok(mut pending) = sweep_queue().0.lock() {
                pending.remove(&sweep);
            }
        }
    }
}

#[cfg(test)]
pub(crate) fn launch_claim_sweep_pending(key: &str) -> bool {
    sweep_queue()
        .0
        .lock()
        .is_ok_and(|pending| pending.contains(&Sweep::LaunchClaim(key.to_string())))
}

/// Every second: held inputs past their budget (never one the worker has
/// claimed) fail visibly. Nothing was sent; the owner decides (no automatic
/// queue or mode change).
pub(crate) fn expire_held() {
    let now = chrono::Utc::now();
    let sessions = match owner_held::expired_sessions(now) {
        Ok(sessions) => sessions,
        Err(error) => {
            eprintln!("owner admission: expiry: {error:#}");
            return;
        }
    };
    for session in sessions {
        if let Err(error) = expire_held_session(&session, now) {
            eprintln!("owner admission: {session}: expiry: {error:#}");
        }
    }
}

fn expire_held_session(session: &str, now: chrono::DateTime<chrono::Utc>) -> anyhow::Result<()> {
    let lane = cutex::management::v2::session_coordination::session_lane(session)?;
    let Ok(_reservation) = lane.try_lock() else { return Ok(()) };
    for held in owner_held::held_for(session)?.into_iter().filter(|held| !held.claimed && held.expired(now)) {
        cutex::management::v2::queue_pause::recover_held_after_stop(&held)
            .map_err(|error| anyhow::anyhow!("{}: {}", error.code, error.message))?;
    }
    for held in owner_held::take_expired(now, session)? {
        let result = cutex::management::v2::repository::management_v2_repository().and_then(|events| {
            events.append(cutex::management::v2::model::PendingEvent {
                cutex_session_id: held.cutex_session_id.clone(),
                host_id: cutex::platform::host::current_host_name(),
                source: cutex::management::v2::model::EventSource::Cutex,
                schema: None,
                correlation: cutex::management::v2::model::EventCorrelation {
                    thread_id: Some(held.thread_id.clone()),
                    client_user_message_id: Some(held.client_user_message_id.clone()),
                    management_request_id: Some(held.management_request_id.clone()),
                    ..Default::default()
                },
                native: None,
                cutex: Some(cutex::management::v2::model::CutexMessage {
                    method: "cutex/userInput/failed".into(),
                    params: json!({
                        "managementRequestId": held.management_request_id,
                        "clientUserMessageId": held.client_user_message_id,
                        "origin": held.params["origin"],
                        "input": held.params["input"],
                        "stage": "admission",
                        "error": {
                            "source": "cutex",
                            "code": owner_held::ADMISSION_TIMEOUT_CODE,
                            "message": "the host stayed busy; the message was not sent",
                            "retryable": true,
                            "details": { "reason": owner_held::HELD_BY_HOST_BUSY, "heldSince": held.held_since },
                        },
                        "failedAt": chrono::Utc::now().to_rfc3339(),
                    }),
                }),
            })?;
            Ok(())
        });
        if let Err(error) = result {
            eprintln!(
                "owner admission: {}: timeout event: {error:#}",
                held.cutex_session_id
            );
        }
        // 054 §2.9: held past its budget → failed{admission_timeout}.
        cutex::management::v2::user_input::ledger::held_expired(&held.cutex_session_id, &held.client_user_message_id);
    }
    Ok(())
}

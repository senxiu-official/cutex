//! r271 owner admission worker (desktop design 050 §5, `owner-admission-held-v1`).
//!
//! Each worker tries a recipient permit and session lane, then claims the
//! current head in the held queue. This process-local claim grants no runtime
//! permission. The ordinary route checks admission again at C-010 and before
//! sending. Keep the lane through settlement for per-session FIFO.
use cutex::management::v2::control_timing::http::input::Step as InputStep;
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
        // queue position. A deferred retry needs no second hold write.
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
                    match admit_pass(&app_server_user_input::submit_v2) {
                        // A deferred head has its own timer, shared by both
                        // workers. Do not sleep through another session's turn.
                        Ok(Pass::Finished | Pass::Deferred) => backoff = Duration::from_millis(50),
                        Ok(Pass::Unavailable) => {
                            // Stagger retries when all eligible heads are busy.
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
    spawn_background_sweeps()?;
    // Expiry must continue even when both workers are busy with native IO.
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

enum Pass { Finished, Deferred, Unavailable }

#[cfg(test)]
pub(crate) fn admit_one(submit: Submit<'_>) -> anyhow::Result<bool> {
    Ok(matches!(admit_pass(submit)?, Pass::Finished))
}

fn admit_pass(submit: Submit<'_>) -> anyhow::Result<Pass> {
    use cutex::management::v2::control_timing::{
        record_input_phase, start_input_attempt, InputPhase, Path, Trace,
    };
    use cutex::management::v2::session_coordination::session_lane;
    // Sorting is only a hint. claim_head rechecks the first record under
    // the session lane and the held queue's own exclusion with its writer.
    let sessions = owner_held::sessions_in_order()?;
    if sessions.is_empty() {
        return Ok(Pass::Unavailable);
    }
    let claim_started = Instant::now();
    for session in sessions {
        let Some(_dispatch) =
            cutex::maintenance::reserve_background_for_recipient(&session)?
        else {
            // The ordinary predecessor's durable queue owns this input.
            // Leave its head in place until this recipient is released.
            continue;
        };
        let lane = session_lane(&session)?;
        let Ok(reservation) = lane.try_lock() else {
            cutex::management::v2::control_timing::admission::Reason::HeldLaneBusy.count();
            continue;
        };
        let Some(held) = owner_held::claim_head(&session)? else { continue };
        // Catch inside the reservation. Letting the panic reach its drop
        // would poison the session lane and prevent both retry and expiry.
        let outcome = catch_unwind(AssertUnwindSafe(|| {
            let _worker = cutex::management::v2::control_timing::http::worker(&held.management_request_id);
            let _detail = InputStep::HeldAdmission.enter();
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
        if deferred {
            cutex::management::v2::control_timing::admission::Reason::HeldDeferredAfterClaim.count();
        }
        if let Some(disposition) = landed {
            // As for HTTP submit, lift the owner's holds after delivery and
            // after releasing the session lane.
            cutex::asks::control::owner_message_default(&session, &disposition);
        }
        return Ok(if deferred { Pass::Deferred } else { Pass::Finished });
    }
    Ok(Pass::Unavailable)
}

/// The worker role is scoped to re-running the route. It skips the outer
/// duplicate-hold lookup and defers the same identity on unavailable admission.
#[cfg(test)]
pub(crate) fn as_worker_for_test<T>(run: impl FnOnce() -> T) -> T {
    with_worker(run)
}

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

/// Re-run the route with only the session lane held. If admission is deferred
/// again, put the same head back without extending its original expiry.
fn admit(
    held: &HeldOwnerInput, submit: Submit<'_>, timing: &mut cutex::management::v2::control_timing::Trace,
) -> anyhow::Result<(Option<String>, bool)> {
    use cutex::management::v2::control_timing::Stage;

    // Queue ownership and C-010 decide before any route check. An
    // unreadable record keeps the input for a short grace (a transient
    // failure), then settles it as an unknown outcome so it cannot block
    // the session; the record itself is kept (no automatic resend).
    let mut detail = InputStep::HeldCheck.enter();
    let (session, id) = (held.cutex_session_id.as_str(), held.client_user_message_id.as_str());
    let prior = cutex::app_server::client::with_rpc_deadline(Instant::now() + owner_held::CLAIM_BUDGET,
        || app_server_user_input::held_prior_outcome(session, id));
    let decided = match prior {
        app_server_user_input::HeldPrior::Queued => {
            owner_held::finish(session, id)?;
            owner_held::readable_again(session, id);
            timing.status(200);
            return Ok((None, false));
        }
        app_server_user_input::HeldPrior::Unreadable if !owner_held::unreadable_past_grace(session, id) => {
            owner_held::note_unreadable(session, "held admission");
            timing.status(503);
            owner_held::retry_later(session, id)?;
            return Ok((None, true));
        }
        app_server_user_input::HeldPrior::Unreadable => {
            eprintln!("owner admission: {session}: delivery record unreadable past grace; settled as outcome unknown (record kept)");
            Some(Err(app_server_user_input::held_unreadable_outcome_unknown(id)))
        }
        app_server_user_input::HeldPrior::Settled(execution) => Some(execution),
        app_server_user_input::HeldPrior::Route => None,
    };
    owner_held::readable_again(session, id);
    // Only an input the route would send is parked by a Stop: a settled
    // one (deduplicated / unknown) sends nothing, and a damaged record must
    // not fail here before its grace can end it.
    if decided.is_none() && cutex::management::v2::queue_pause::recover_held_after_stop(held)
        .map_err(|error| anyhow::anyhow!("{}: {}", error.code, error.message))? {
        timing.status(200);
        return Ok((None, false));
    }
    detail.next(InputStep::WorkerRoute);
    timing.stage(Stage::Dispatch);
    let execution = match cutex::management::v2::user_input::parse_user_input_submit_params(&held.params) {
        Ok(params) if decided.is_some() => {
            timing.status(200);
            Some((params, decided.expect("checked")))
        }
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
            let execution = cutex::management::v2::owner_interrupt_ingress::with_sender(
                session, held.sender.clone(), || with_worker(|| owner_held::with_allow_held(true, held.claude_backend, || {
                cutex::app_server::client::with_rpc_deadline(deadline, || {
                    cutex::management::v2::user_input::with_owner_submit_registration(
                        held.fresh_ingress, command, submit,
                    )
                })
            })));
            drop(principal);
            if execution.as_ref().is_ok_and(|result| result.disposition == UserInputDisposition::Held) {
                timing.status(503);
                owner_held::retry_later(&held.cutex_session_id, &held.client_user_message_id)?;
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

    detail.next(InputStep::WorkerSettle);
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

fn sweep_queue() -> &'static SweepQueue {
    static SWEEPS: std::sync::OnceLock<SweepQueue> = std::sync::OnceLock::new();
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

type SweepQueue = (
    std::sync::Mutex<std::collections::BTreeSet<Sweep>>,
    std::sync::Condvar,
);

/// Start this process's background sweep thread, at most once per process.
/// Both the Management service (with its owner admission workers) and the
/// Agent Bus service (alone: its contact wakes and schedules run the same
/// explicit start, which hands a failed launch's stop to this queue) call it
/// (lock-slim-da3d review S1). The thread sleeps while the queue is empty.
///
/// r271 (051 §2 decision A): dead launch claims a lane holder could not
/// clear (busy fence) are cleared here, lane-free, once the fence is free.
/// Rules (051 §2): queued only on hostBusy or a remembered stop failure;
/// lane-free; under the fence only claim / roster record changes (a wedged
/// runtime is stopped after the fence is released, holding its lane and the
/// cross-process launch lock); retries at least 1 s apart with jitter; fence
/// holds go through the step-0 lock accounting.
pub(crate) fn spawn_background_sweeps() -> anyhow::Result<()> {
    use std::sync::atomic::{AtomicBool, Ordering};
    static STARTED: AtomicBool = AtomicBool::new(false);
    if STARTED.swap(true, Ordering::SeqCst) {
        return Ok(());
    }
    let spawned = spawn_sweeper(sweep_queue(), sweep_launch_claims_once, || {
        let jitter = (uuid::Uuid::new_v4().as_u128() % 500) as u64;
        checked_operation!(RetrySleep, std::thread::sleep(Duration::from_millis(1_000 + jitter)));
    });
    if spawned.is_err() {
        STARTED.store(false, Ordering::SeqCst);
    }
    spawned.map(drop).map_err(anyhow::Error::from)
}

fn spawn_sweeper(
    queue: &'static SweepQueue,
    mut pass: impl FnMut() + Send + 'static,
    mut retry_pause: impl FnMut() + Send + 'static,
) -> std::io::Result<std::thread::JoinHandle<()>> {
    std::thread::Builder::new()
        .name("cutex-launch-claim-sweep".into())
        .spawn(move || loop {
            wait_until_pending(queue);
            pass();
            // Only entries still busy remain: try them again after a pause.
            if queue.0.lock().is_ok_and(|pending| !pending.is_empty()) {
                retry_pause();
            }
        })
}

/// Blocks while the queue is empty (no periodic wake-ups when idle);
/// `queue_sweep` notifies.
fn wait_until_pending(queue: &SweepQueue) {
    let (pending, wake) = queue;
    let Ok(mut guard) = pending.lock() else {
        checked_operation!(RetrySleep, std::thread::sleep(Duration::from_secs(1)));
        return;
    };
    while guard.is_empty() {
        guard = match wake.wait(guard) {
            Ok(guard) => guard,
            Err(_) => return,
        };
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
    if sessions.is_empty() { return; }
    // A restarted daemon can expire a held row before any other event.
    // Opening the journal and compiling its schema can take much longer
    // than the actual append. Do both before taking any lane ticket.
    cutex::management::v2::contract_validation::prepare_cutex_event_validation();
    if let Err(error) = cutex::management::v2::repository::management_v2_repository() {
        eprintln!("owner admission: expiry event store unavailable: {error:#}");
        return;
    }
    for session in sessions {
        if let Err(error) = expire_held_session(&session, now) {
            eprintln!("owner admission: {session}: expiry: {error:#}");
        }
    }
}

#[cfg(test)]
thread_local! {
    pub(crate) static AFTER_EXPIRY_READ: Cell<Option<Box<dyn FnOnce()>>> = const { Cell::new(None) };
}

fn expire_held_session(session: &str, now: chrono::DateTime<chrono::Utc>) -> anyhow::Result<()> {
    let lane = cutex::management::v2::session_coordination::session_lane(session)?;
    // review-6 B3: C-010 first. A send the worker began before a restart is
    // never reported as "not sent"; an accepted one settles quietly; an
    // unreadable record keeps the held input for the next pass.
    for held in owner_held::held_for(session)?.into_iter().filter(|held| !held.claimed && held.expired(now)) {
        use cutex::management::v2::owner_held::ExpiryEvidence;
        let (session, id) = (held.cutex_session_id.as_str(), held.client_user_message_id.as_str());
        // Read the slow sources without occupying the session lane. The
        // private replacement must win its very next ticket or be abandoned.
        let Ok(observation) = lane.try_lock() else { return Ok(()) };
        let ticket = observation.token();
        drop(observation);
        let evidence = owner_held::expiry_evidence(session, id);
        #[cfg(test)]
        if let Some(probe) = AFTER_EXPIRY_READ.take() { probe(); }
        if evidence == ExpiryEvidence::Unreadable && !owner_held::unreadable_past_grace(session, id) {
            owner_held::note_unreadable(session, "held expiry");
            continue;
        }
        // A failed replacement for one input cannot block the other rows.
        if let Err(error) = owner_held::finish_expired_if_current(&held, now, ticket, evidence,
            |evidence| settle_expiry(&held, evidence))
        {
            eprintln!("owner admission: {session}: expiry: {error:#}");
        }
    }
    Ok(())
}

fn settle_expiry(held: &HeldOwnerInput, evidence: owner_held::ExpiryEvidence) {
    use owner_held::ExpiryEvidence;
    let (session, id) = (held.cutex_session_id.as_str(), held.client_user_message_id.as_str());
    match evidence {
        // Only retire the held copy. The queue owns the outcome and any
        // outstanding history check, including after a failed cleanup.
        ExpiryEvidence::Queued => {}
        // Unreadable past the grace: an unknown outcome, never "not sent";
        // the record is kept, nothing resends it automatically.
        ExpiryEvidence::Unreadable => {
            eprintln!("owner admission: {session}: delivery record unreadable past grace; settled as outcome unknown (record kept)");
            publish_expiry(held, "user_input_outcome_unknown",
                "the delivery record of this held message cannot be read; whether it reached the agent is unknown and it is not resent automatically",
                false, json!({ "reason": "deliveryRecordUnreadable", "heldSince": held.held_since, "outcomeUnknown": true }));
            cutex::management::v2::user_input::ledger::held_unknown(session, id);
        }
        // Native took it before the worker could report (restart): the
        // same convergence as a deduplicated re-run (events + ledger),
        // never a failure and never left held.
        ExpiryEvidence::Delivered(turn_id) => {
            match cutex::management::v2::user_input::parse_user_input_submit_params(&held.params) {
                Ok(params) => {
                    let published = cutex::management::v2::repository::management_v2_repository()
                        .map_err(|error| error.to_string())
                        .and_then(|events| cutex::management::v2::server::publish_submit_outcome(
                            events, session, &held.thread_id, &held.management_request_id, &params,
                            held.claude_backend, Ok(app_server_user_input::deduplicated_execution(turn_id)),
                        ).map(drop).map_err(|error| error.code));
                    if let Err(code) = published {
                        eprintln!("owner admission: {session}: settling an accepted held input: {code}");
                    }
                }
                Err(_) => owner_held::note_unreadable(session, "held params"),
            }
        }
        ExpiryEvidence::Unknown => {
            publish_expiry(held, "user_input_outcome_unknown",
                "an earlier send of this held message may have reached the agent; it is not resent automatically",
                false, json!({ "reason": "heldExpiredUnresolved", "heldSince": held.held_since, "outcomeUnknown": true }));
            cutex::management::v2::user_input::ledger::held_unknown(session, id);
        }
        ExpiryEvidence::NotSent => {
            publish_expiry(held, owner_held::ADMISSION_TIMEOUT_CODE, "the host stayed busy; the message was not sent",
                true, json!({ "reason": owner_held::HELD_BY_HOST_BUSY, "heldSince": held.held_since }));
            // 054 §2.9: held past its budget → failed{admission_timeout}.
            cutex::management::v2::user_input::ledger::held_expired(session, id);
        }
    }
}

fn publish_expiry(held: &HeldOwnerInput, code: &str, message: &str, retryable: bool, details: Value) {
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
                        "code": code,
                        "message": message,
                        "retryable": retryable,
                        "details": details,
                    },
                    "failedAt": chrono::Utc::now().to_rfc3339(),
                }),
            }),
        })?;
        Ok(())
    });
    if let Err(error) = result {
        eprintln!("owner admission: {}: expiry event: {error:#}", held.cutex_session_id);
    }
}

#[cfg(test)]
mod sweeper_tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Arc;

    /// lock-slim-da3d S1: the background sweeper consumes its queue by
    /// itself (no owner operation, no admission worker), retries an entry
    /// that stayed busy after a pause, and sleeps while the queue is empty
    /// (no periodic wake-ups). A private queue: the process-wide sweeper is
    /// never started by tests.
    #[test]
    fn the_background_sweeper_consumes_its_queue_and_sleeps_when_idle() {
        let queue: &'static SweepQueue = Box::leak(Box::default());
        let passes = Arc::new(AtomicUsize::new(0));
        let pauses = Arc::new(AtomicUsize::new(0));
        let busy_once = Arc::new(AtomicBool::new(true));
        {
            let (passes, pauses, busy_once) = (passes.clone(), pauses.clone(), busy_once.clone());
            spawn_sweeper(
                queue,
                move || {
                    passes.fetch_add(1, Ordering::SeqCst);
                    // First pass: the host is busy, the entry stays queued.
                    if !busy_once.swap(false, Ordering::SeqCst) {
                        queue.0.lock().unwrap().clear();
                    }
                },
                move || {
                    pauses.fetch_add(1, Ordering::SeqCst);
                },
            )
            .unwrap();
        }
        std::thread::sleep(Duration::from_millis(300));
        assert_eq!(passes.load(Ordering::SeqCst), 0, "no pass while the queue is empty");
        queue.0.lock().unwrap().insert(Sweep::LaunchClaim("cutex.bus-only".into()));
        queue.1.notify_all();
        let deadline = Instant::now() + Duration::from_secs(5);
        while !queue.0.lock().unwrap().is_empty() {
            assert!(Instant::now() < deadline, "the sweeper did not consume its queue");
            std::thread::sleep(Duration::from_millis(10));
        }
        std::thread::sleep(Duration::from_millis(100));
        assert_eq!(passes.load(Ordering::SeqCst), 2, "busy once, then retried and cleared");
        assert_eq!(pauses.load(Ordering::SeqCst), 1, "one pause before the retry");
        std::thread::sleep(Duration::from_millis(300));
        assert_eq!(passes.load(Ordering::SeqCst), 2, "idle again: no spinning");
    }

    /// Wiring guard (S1): both service entries start the sweeper; the Agent
    /// Bus starts only the sweeper, not the owner admission workers.
    #[test]
    fn both_services_start_the_background_sweeper() {
        let management = include_str!("management.rs");
        assert!(management.contains("super::owner_admission::spawn()"));
        let admission = include_str!("owner_admission.rs");
        let spawn = &admission[admission.find("pub(crate) fn spawn() ->").unwrap()..];
        let spawn = &spawn[..spawn.find("\n}\n").unwrap()];
        assert!(spawn.contains("spawn_background_sweeps()?"), "Management starts it with its workers");
        let bus = include_str!("agent_bus_server.rs");
        let serve = &bus[bus.find("fn run_agent_bus_with_service_root(").unwrap()..];
        let serve = &serve[..serve.find("for stream in listener.incoming()").unwrap()];
        assert!(serve.contains("super::owner_admission::spawn_background_sweeps()"), "the Agent Bus starts it");
        assert!(!serve.contains("owner_admission::spawn()"), "but not the admission workers");
    }
}

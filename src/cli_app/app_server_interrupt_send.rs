//! Runtime half of `cutex/input/interruptSend` (r274 interrupt-send
//! contract; the route and the pure checks are in
//! `management/v2/input_interrupt_send.rs`).
//!
//! Everything runs under the session input lane (no submit, flush, queue
//! steer or held admission of this session interleaves) and never waits for
//! the host authority fence. C-010 follows a committed owner gate check.
//!
//! Exactly once, same id, never a text copy:
//! - a steered owner input (`accepted` into turn T) is in the runtime's
//!   pending input of T. Both runtimes drop a steer T never read when T is
//!   interrupted (cute-codex `abort_all_tasks` / `finish_turn_abort` →
//!   `input_queue.clear_pending`; the Claude adapter, claude-r18,
//!   `Store.drop_unread_steers` at the `turn/interrupt` request). A steer T
//!   read before the abort is a `userMessage` item of T with the clientId
//!   (Codex records drained pending input before it samples again; the
//!   Claude adapter writes the hook-read steer as a `steered` item of T).
//!   So after T stopped, ONE `thread/items/list` of T decides: found → it is
//!   in context, nothing is sent; absent → it was dropped and goes out once
//!   as `turn/start` with the same clientUserMessageId.
//! - a queued (`waiting`) or held owner input never reached the runtime: its
//!   own store keeps it until the `turn/start` is accepted, then forgets it.
//! - the C-010 delivery record is reserved (`sending`) before the
//!   `turn/start`, so no flush, retry or held admission sends the id at the
//!   same time; the runtimes do not deduplicate `turn/start` by
//!   clientUserMessageId (the Claude adapter gives every `turn/start` a new
//!   inbox message id), so cutex's single send is the guarantee.

use cutex::management::v2::input_interrupt_send::{self as isend, InterruptSendRequest, Outcome};
use cutex::management::v2::input_ledger::{
    self as il, Evidence, Expect, InputLedger, InputRecord, InputState, LedgerError, Next, Stage,
};
use cutex::management::v2::owner_held::{self, HeldOwnerInput};
use cutex::management::v2::user_input::{
    parse_user_input_submit_params, InputDelivery, QueueEnqueueDecision, UserInputQueueItem,
    UserInputRepository, UserInputSubmitParams,
};

use super::*;

#[path = "app_server_interrupt_many.rs"]
mod many;
pub(crate) use many::{interrupt_send_many_v2, submit_many_v2, resume_held_v2};

/// What the live runtime says about the session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct LiveTurn {
    pub thread_id: String,
    pub generation: u64,
    pub active_turn: Option<String>,
}

/// One `thread/items/list` of a turn: does it hold the owner's item?
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TurnCheck {
    Found,
    Absent,
    Unavailable,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum InterruptFailure {
    /// The runtime answered with an error (refused).
    Refused(String),
    /// Transport / timeout: the interrupt may or may not have happened.
    Timeout(String),
    /// No runtime / connection gone.
    Offline(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Reservation {
    Reserved,
    /// No write was attempted or committed. A brief retry may succeed.
    Busy,
    /// An explicit pause is final for this attempt.
    Paused,
    /// The delivery record changed underneath (another sender).
    Changed,
}

/// Share three immediate rechecks across reservation and final admission.
/// The lane protects the stopped input until dispatch or durable handoff.
/// Never wait for a writer here. Persistent contention goes to held admission.
#[derive(Default)]
pub(super) struct BriefAdmission {
    rechecks: std::cell::Cell<usize>,
    first_busy: std::cell::Cell<Option<Instant>>,
}

impl BriefAdmission {
    fn try_recheck(&self) -> bool {
        let n = self.rechecks.get();
        if n >= 3 || cutex::asks::pause_admission::worker_fence_held() {
            return false;
        }
        let start = self.first_busy.get().unwrap_or_else(Instant::now);
        if start.elapsed() >= Duration::from_millis(20) {
            return false;
        }
        self.first_busy.set(Some(start));
        self.rechecks.set(n + 1);
        true
    }

    pub(super) fn check_open(&self, mut check: impl FnMut() -> Result<(), UserInputExecutionError>)
        -> Result<(), UserInputExecutionError>
    {
        loop {
            match check() {
                Err(error) if unsent_gate_refusal(&error) && error.details["reason"] == "admissionBusy"
                    && self.try_recheck() => continue,
                result => return result,
            }
        }
    }
}

/// The runtime and the stores (live, or a test fake).
pub(super) trait Ops {
    fn interrupt_batch(&self, session: &str, thread: &str, turn: &str, generation: u64) -> Result<(), InterruptFailure>;
    fn turn_has_batch(&self, session: &str, thread: &str, turn: &str, client_ids: &[String], generation: u64) -> Vec<TurnCheck>;
    fn interrupt_admission(&self, session: &str, ids: &[String]) -> Result<(), UserInputExecutionError>;
    fn supports_owner_batch(&self, _session: &str, _generation: u64) -> bool { false }
    fn send_batch(&self, _command: &UserInputSubmitCommand, _prefix: &[Value], _generation: u64) -> Result<UserInputSubmitExecution, UserInputExecutionError> {
        Err(execution_error_message("route","interrupt_send_many_unsupported","runtime lacks atomic owner input batches",false,false))
    }
    fn ledger(&self) -> anyhow::Result<&InputLedger>;
    fn repository(&self) -> &UserInputRepository;
    fn enqueue_offline(
        &self, session: &str, thread: &str, request: &str, params: &UserInputSubmitParams,
        expected: Option<&InputDelivery>, unproven_turn: Option<&str>,
    ) -> anyhow::Result<QueueEnqueueDecision> {
        self.repository().enqueue_after_interrupt(session, thread, request, params, expected, unproven_turn)
    }
    /// The session's §2.6 delivery now.
    fn delivery(&self, session: &str) -> Option<Value>;
    /// The connected runtime (`None`: not connected).
    fn live(&self, session: &str) -> Option<LiveTurn>;
    fn claude(&self, session: &str) -> bool;
    fn wait_stopped(&self, session: &str, turn: &str) -> Result<(), InterruptFailure>;
    /// C-010: `expected` → `sending` after rechecking the owner gate.
    fn reserve(&self, session: &str, id: &str, expected: Option<&InputDelivery>, sending: InputDelivery) -> anyhow::Result<Reservation>;
    fn send_start(&self, command: &UserInputSubmitCommand, generation: u64, admission: &BriefAdmission) -> Result<UserInputSubmitExecution, UserInputExecutionError>;
    fn held_find(&self, session: &str, id: &str) -> anyhow::Result<Option<HeldOwnerInput>>;
    fn held_finish(&self, session: &str, id: &str) -> anyhow::Result<()>;
    /// Hold `params` for the owner admission worker (replacing the params of
    /// an input already held).
    fn held_park(&self, session: &str, thread: &str, request_id: &str, params: Value) -> anyhow::Result<()>;
    fn publish(&self, transition: &il::Transition);
    fn publish_delivery(&self, session: &str, change: &il::DeliveryChange);
    fn append_event(&self, session: &str, correlation: EventCorrelation, method: &str, params: Value) -> anyhow::Result<()>;
    fn verify_resend(&self, session: &str, id: &str, payload: &Value) -> Result<(), UserInputExecutionError>;
}

/// Where the owner input is kept, and what goes out.
#[derive(Debug, Clone)]
enum Source {
    /// Steered into the running turn (`accepted`).
    Steered,
    Queued(UserInputQueueItem),
    Held,
}

#[derive(Debug, Clone)]
struct Input {
    source: Source,
    params: UserInputSubmitParams,
    request_id: String,
}

fn ledger_failure(error: LedgerError) -> UserInputExecutionError {
    execution_error_message("route", "event_persistence_unavailable", &error.to_string(), true, false)
}

fn submit_params(value: &Value) -> Option<UserInputSubmitParams> {
    let mut value = value.clone();
    if let Some(object) = value.as_object_mut() {
        object.remove("allowHeld");
        object.remove("startIfOffline");
        object.remove(cutex::management::v2::agent_bus_wake::READ_NOTES_FIELD);
    }
    parse_user_input_submit_params(&value).ok()
}

/// The input of `record` from its own store (the original submit params of
/// a steer, kept by C5 for `cutex/input/retry`). Missing → not interruptible
/// (nothing is done).
fn locate(ops: &dyn Ops, ledger: &InputLedger, session: &str, record: &InputRecord) -> Result<Input, UserInputExecutionError> {
    let id = &record.input_id;
    let missing = || isend::not_interruptible(record);
    let new_request = || format!("input-interrupt-send-{}", Uuid::new_v4());
    match record.state {
        InputState::Accepted => {
            let payload = ledger.payload(session, id).map_err(ledger_failure)?.ok_or_else(missing)?;
            let params = submit_params(&payload).filter(|params| params.client_user_message_id == *id).ok_or_else(missing)?;
            Ok(Input { source: Source::Steered, params, request_id: new_request() })
        }
        InputState::Waiting => {
            let (_, items) = ops.repository().list(session).map_err(queue_persistence_error)?;
            let item = items.into_iter().find(|item| item.client_user_message_id == *id).ok_or_else(missing)?;
            let params = UserInputSubmitParams {
                interrupt_send: None,
                join_delegation: None,
                client_user_message_id: id.clone(),
                origin: item.origin.clone(),
                strategy: UserInputStrategy::Auto,
                input: item.input.clone(),
                expected_turn_id: None,
            };
            Ok(Input { source: Source::Queued(item), params, request_id: new_request() })
        }
        InputState::Held => {
            let held = ops.held_find(session, id).map_err(queue_persistence_error)?.ok_or_else(missing)?;
            let params = submit_params(&held.params).ok_or_else(missing)?;
            Ok(Input { source: Source::Held, params, request_id: held.management_request_id })
        }
        _ => Err(missing()),
    }
}

/// One ledger transition on the observed rev; returns the new rev.
fn step(ops: &dyn Ops, session: &str, id: &str, rev: u64, next: Next) -> Option<u64> {
    let ledger = ops.ledger().ok()?;
    match ledger.transition(session, id, Expect::rev(rev), next) {
        Ok(transition) => {
            ops.publish(&transition);
            Some(transition.record.rev)
        }
        Err(error) => {
            eprintln!("cutex/input/interruptSend: {session}/{id}: {error}");
            None
        }
    }
}

/// Stop has completed and the session lane is still held. The same bound
/// history check used by interruptSend proves whether each accepted steer
/// reached the stopped turn. This routine only parks; no native send follows.
pub(super) fn park_stopped_steers(session: &str, thread: &str, turn: &str, generation: u64) {
    if let Err(error) = park_stopped_steers_inner(session, thread, turn, generation) {
        eprintln!("cutex/turn/stop: {session}: could not restore unread steers: {error:#}");
    }
}

fn park_stopped_steers_inner(session: &str, thread: &str, turn: &str, generation: u64) -> anyhow::Result<()> {
    let repository = user_input_repository()?;
    let ops = Live { repository };
    let ledger = if il::enabled() { Some(ops.ledger()?) } else { None };
    park_stopped_steers_with(&ops, management_v2_repository()?, ledger, session, thread, turn, generation)
}

fn park_stopped_steers_with(
    ops: &dyn Ops,
    events: &cutex::management::v2::repository::EventRepository,
    ledger: Option<&InputLedger>,
    session: &str,
    thread: &str,
    turn: &str,
    generation: u64,
) -> anyhow::Result<()> {
    let repository = ops.repository();
    let mut candidates = repository.stopped_turn_steers(session, thread, turn)?;
    if let Some(ledger) = ledger {
        // Older daemons kept the original payload in the ledger alone.
        let records = ledger.list(session, il::ListQuery::default())?.records;
        for record in records.into_iter().filter(|record| {
            record.kind == il::InputKind::Owner && record.state == InputState::Accepted
                && record.turn_id.as_deref() == Some(turn) && !il::shown_to_agent(record)
        }) {
            let id = record.input_id;
            if candidates.iter().any(|candidate| candidate.id == id) { continue }
            let Some(delivery) = repository.delivery(session, &id)? else { continue };
            if !matches!(&delivery, InputDelivery::Accepted { thread_id, turn_id: Some(found), .. }
                if thread_id == thread && found == turn) { continue }
            if let Some(payload) = ledger.payload(session, &id)? {
                candidates.push(cutex::management::v2::user_input::StopSteerCandidate { id, delivery, payload });
            }
        }
    }
    if candidates.is_empty() {
        return Ok(());
    }
    let ids: Vec<_> = candidates.iter().map(|candidate| candidate.id.clone()).collect();
    let deadline = Instant::now() + Duration::from_secs(3);
    let checks = cutex::app_server::client::with_rpc_deadline(deadline, || {
        ops.turn_has_batch(session, thread, turn, &ids, generation)
    });
    for (candidate, check) in candidates.into_iter().zip(checks) {
        let current = ledger.map(|ledger| ledger.get(session, std::slice::from_ref(&candidate.id)))
            .transpose()?.and_then(|result| result.records.into_iter().next());
        if check != TurnCheck::Absent || current.as_ref().is_some_and(|record| {
            il::shown_to_agent(record) || record.state == InputState::InContext
        }) {
            // An item present in history or already shown stays delivered.
            // Unavailable evidence leaves its original C-010 receipt intact.
            continue;
        }
        let Some(mut params) = submit_params(&candidate.payload)
            .filter(|params| params.client_user_message_id == candidate.id) else { continue };
        params.strategy = UserInputStrategy::Queue;
        params.expected_turn_id = None;
        params.join_delegation = None;
        params.interrupt_send = None;
        let request = format!("stop-park-{}", Uuid::new_v4());
        let item = repository.enqueue_unread_steer_after_stop(session, thread, &request, &params, &candidate.delivery)?;
        let item = match item {
            QueueEnqueueDecision::Queued(item) | QueueEnqueueDecision::Deduplicated(item) => item,
            QueueEnqueueDecision::ClientMessageConflict => continue,
        };
        if let Some(current) = current.filter(|record| matches!(record.state, InputState::Accepted | InputState::Uncertain)) {
            let mut next = Next::waiting("stopHold").surface(il::Surface::NextUp)
                .details(json!({"stopUnreadProven":true}));
            next.carries = Some(Vec::new());
            step(ops, session, &candidate.id, current.rev, next);
        }
        let _ = cutex::management::v2::queue_pause::publish_parked_input(
            events, session, thread, &request, &params, ops.claude(session), item,
        ).map_err(|error| anyhow::anyhow!("{}: {}", error.code, error.message))?;
    }
    Ok(())
}

/// The queue gate declined before dispatch. Native errors, even ones with
/// similar details, cannot establish that a previously sent ID is safe.
fn unsent_gate_refusal(error: &UserInputExecutionError) -> bool {
    !error.outcome_unknown && error.stage == "queue" && error.code == "steer_unavailable"
        && matches!(error.details["reason"].as_str(), Some("admissionBusy" | "agentPaused"))
}

/// The runtime half (see the module docs). Errors only before any side
/// effect; once the first transition is written, every failure is a
/// record state (contract §5).
fn run(ops: &dyn Ops, session: &str, bound_thread: &str, request: &InterruptSendRequest)
    -> Result<Outcome, UserInputExecutionError>
{
    ops.interrupt_admission(session, std::slice::from_ref(&request.input_id))?;
    let ledger = ops.ledger().map_err(|error| execution_error("route", "event_persistence_unavailable", error, true, false))?;
    let id = request.input_id.clone();
    let current = ledger.get(session, std::slice::from_ref(&id)).map_err(ledger_failure)?.records.pop();
    let delivery = ops.delivery(session);
    let record = isend::precheck(current.as_ref(), delivery.as_ref(), request)?.clone();
    let delivery = delivery.expect("precheck saw a running turn");
    let turn = request.expected_turn_id.clone();
    // The connected runtime must agree with the delivery the CAS used.
    let live = ops.live(session)
        .filter(|live| live.active_turn.as_deref() == Some(turn.as_str()) && live.generation == request.expected_runtime_generation)
        .ok_or_else(|| isend::conflict(Some(&record), Some(&delivery)))?;
    let thread = live.thread_id.clone();
    let generation = live.generation;
    let steered = record.state == InputState::Accepted;
    // Retain the pre-interrupt claim for the later CAS. A newer delivery
    // cannot be used as proof of permission to replace it.
    let prior = ops.repository().delivery(session, &id).map_err(queue_persistence_error)?;
    if bound_thread != thread
        || (steered && record.runtime_generation.is_some_and(|g| g != generation))
        || prior.as_ref().is_some_and(|current| !matches!(current,
            InputDelivery::Accepted { thread_id, turn_id: Some(sent), .. }
                if steered && thread_id == &thread && sent == &turn))
    {
        return Err(isend::conflict(Some(&record), Some(&delivery)));
    }
    let check = || ops.turn_has_batch(session, &thread, &turn, std::slice::from_ref(&id), generation)
        .first().copied().unwrap_or(TurnCheck::Unavailable);

    // 2. Already in context: no interrupt, nothing resent.
    if steered {
        let offered = ops.claude(session) && record.stage == Some(Stage::Offered);
        if offered || check() == TurnCheck::Found {
            let transition = ledger
                .transition(session, &id, Expect::rev(record.rev), Next::in_context(Evidence::HistoryRead))
                .map_err(|error| match error {
                    LedgerError::Conflict { .. } => isend::conflict(Some(&record), Some(&delivery)),
                    other => ledger_failure(other),
                })?;
            ops.publish(&transition);
            return Ok(Outcome::AlreadyInContext);
        }
    }

    // Only an actual resend needs its payload. An already-read steer is
    // settled above even if its saved copy is stale or no longer retained.
    let input = locate(ops, ledger, session, &record)?;
    if steered {
        let payload = cutex::management::v2::input_ledger_settle::owner_submit_payload(&input.params);
        ops.verify_resend(session, &id, &payload)?;
    }

    // 3. The first transition and the delivery change of the interrupt,
    // one revision.
    let mark = json!({"interruptedTurnId": turn});
    let first = Next::sending().reason(isend::SENDING_REASON).details(mark.clone());
    let (transitions, change) = ledger
        .transition_batch_with_delivery(session, vec![(id.clone(), Expect::rev(record.rev), first)], &isend::finishing(&delivery))
        .map_err(|error| match error {
            LedgerError::Conflict { .. } => isend::conflict(Some(&record), Some(&delivery)),
            other => ledger_failure(other),
        })?;
    ops.publish_delivery(session, &change);
    for transition in &transitions {
        ops.publish(transition);
    }
    let mut rev = transitions.first().map_or(record.rev, |transition| transition.record.rev);
    let _interrupting = isend::Interrupting::start(session);
    let flow = Flow { ops, session, id: &id, thread: &thread, turn: &turn, input: &input, mark: &mark };

    // 4. Interrupt the turn and wait until it stopped.
    if ops.live(session).is_some_and(|target| target != live) {
        return Ok(flow.failed(rev, "runtimeRefused", steered, true));
    }
    let stopped = ops.interrupt_batch(session, &thread, &turn, generation)
        .and_then(|()| ops.wait_stopped(session, &turn));
    match stopped {
        Ok(()) => {}
        Err(InterruptFailure::Offline(_)) => {
            if ops.live(session).is_some_and(|now| now.thread_id != thread || now.generation != generation) {
                return Ok(flow.failed(rev, "runtimeRefused", steered, false));
            }
            return Ok(flow.offline(&mut rev, steered, false));
        }
        Err(InterruptFailure::Refused(_)) => return Ok(flow.failed(rev, "runtimeRefused", steered, true)),
        Err(InterruptFailure::Timeout(_)) => return Ok(flow.failed(rev, "interrupt_timeout", steered, false)),
    }

    // A replacement cannot certify that the original turn dropped the steer.
    if ops.live(session).is_some_and(|now| now.thread_id != thread || now.generation != generation) {
        if steered {
            flow.unknown_delivery();
            step(ops, session, &id, rev, Next::uncertain("turnInterrupted"));
            return Ok(Outcome::Interrupted { turn_id: turn, started: false });
        }
        return Ok(flow.failed(rev, "runtimeRefused", false, false));
    }
    // 5. A steer the stopped turn read stays read; one it did not read was
    // dropped by the runtime.
    if steered {
        match check() {
            TurnCheck::Found => {
                step(ops, session, &id, rev, Next::in_context(Evidence::HistoryRead).turn(turn.clone()));
                return Ok(Outcome::Interrupted { turn_id: turn, started: false });
            }
            // Dropped, and the bundle it carried with it. That bundle stays
            // reserved (057 §6): this goes out alone (`OwnerCarries::goes_alone`).
            TurnCheck::Absent if !record.carries.is_empty() => {
                let mut alone = Next::sending().reason(isend::SENDING_REASON).details(mark.clone());
                alone.carries = Some(Vec::new());
                if let Some(next) = step(ops, session, &id, rev, alone) {
                    rev = next;
                }
            }
            TurnCheck::Absent => {}
            // Unprovable either way: never resent blindly (owner decision 3).
            TurnCheck::Unavailable => {
                flow.unknown_delivery();
                step(ops, session, &id, rev, Next::uncertain("turnInterrupted"));
                return Ok(Outcome::Interrupted { turn_id: turn, started: false });
            }
        }
    }

    // 6. Recheck admission and reserve the C-010 delivery.
    let idle = |now: &LiveTurn| now.thread_id == thread && now.generation == generation && now.active_turn.is_none();
    let sending = InputDelivery::Sending { thread_id: thread.clone(), since: Utc::now().to_rfc3339() };
    // Only a refused pre-send CAS is retryable. Keep the original claim,
    // generation and interrupt. No retry of an RPC, pause or unknown result.
    // Keep the lane. Each probe rechecks the live occurrence and compares
    // against the original delivery, never a replacement seen after Busy.
    let admission = BriefAdmission::default();
    let reservation = loop {
        let Some(now) = ops.live(session) else { return Ok(flow.offline(&mut rev, steered, true)) };
        if !idle(&now) {
            return Ok(flow.failed(rev, "runtimeRefused", false, false));
        }
        let result = ops.reserve(session, &id, prior.as_ref(), sending.clone());
        if !matches!(result, Ok(Reservation::Busy)) || !admission.try_recheck() { break result; }
    };
    match reservation {
        Ok(Reservation::Reserved) => {}
        Ok(Reservation::Busy | Reservation::Paused) => {
            if ops.live(session).is_some_and(|now| !idle(&now)) {
                return Ok(flow.failed(rev, "runtimeRefused", false, false));
            }
            return Ok(flow.held(rev, prior.as_ref()));
        }
        Ok(Reservation::Changed) | Err(_) => {
            // Someone else holds the id's delivery now (it resolves it); the
            // record stays `sending` until that sender's outcome.
            return Ok(Outcome::Interrupted { turn_id: turn, started: false });
        }
    }

    // 7. The same clientUserMessageId as the next turn's first input.
    let command = UserInputSubmitCommand {
        management_request_id: input.request_id.clone(),
        cutex_session_id: session.to_string(),
        thread_id: live.thread_id.clone(),
        params: input.params.clone(),
    };
    let now = ops.live(session);
    if !now.as_ref().is_some_and(idle) {
        return Ok(match ops.repository().set_delivery(session, &id, Some(&sending), None) {
            Ok(true) if now.is_none() => flow.offline(&mut rev, false, true),
            Ok(true) => flow.failed(rev, "runtimeRefused", false, false),
            Ok(false) | Err(_) => {
                step(ops, session, &id, rev, Next::uncertain("outcomeUnknown"));
                Outcome::Interrupted { turn_id: turn, started: false }
            }
        });
    }
    match ops.send_start(&command, generation, &admission) {
        Ok(execution) => {
            let accepted = InputDelivery::Accepted {
                thread_id: live.thread_id.clone(),
                turn_id: execution.turn_id.clone(),
                accepted_at: Utc::now().to_rfc3339(),
            };
            if let Err(error) = ops.repository().set_delivery(session, &id, Some(&sending), Some(accepted)) {
                eprintln!("cutex/input/interruptSend: {session}/{id}: delivery record: {error:#}");
            }
            let mut next = Next::in_context(Evidence::TurnStartInput);
            if let Some(new_turn) = execution.turn_id.as_deref().filter(|turn| !turn.is_empty()) {
                next = next.turn(new_turn.to_string());
            }
            step(ops, session, &id, rev, next);
            flow.sent(&command, &execution);
            Ok(Outcome::Interrupted { turn_id: turn, started: true })
        }
        Err(error) if unsent_gate_refusal(&error) => {
            // The interrupted steer was proven absent. Only release our
            // exact claim, never a concurrent sender's replacement.
            match ops.repository().set_delivery(session, &id, Some(&sending), None) {
                Ok(true) => Ok(flow.held(rev, None)),
                Ok(false) | Err(_) => {
                    step(ops, session, &id, rev, Next::uncertain("outcomeUnknown"));
                    Ok(Outcome::Interrupted { turn_id: turn, started: false })
                }
            }
        }
        Err(error) if error.outcome_unknown => {
            let unknown = InputDelivery::Unknown { thread_id: live.thread_id.clone(), since: Utc::now().to_rfc3339() };
            let _ = ops.repository().set_delivery(session, &id, Some(&sending), Some(unknown));
            step(ops, session, &id, rev, Next::uncertain("outcomeUnknown"));
            Ok(Outcome::Interrupted { turn_id: turn, started: false })
        }
        Err(error) => {
            let _ = ops.repository().set_delivery(session, &id, Some(&sending), None);
            if matches!(error.code.as_str(), "app_server_unavailable" | "session_offline")
                && !ops.live(session).is_some_and(|now| !idle(&now)) {
                return Ok(flow.offline(&mut rev, false, true));
            }
            Ok(flow.failed(rev, "runtimeRefused", false, false))
        }
    }
}

struct Flow<'a> {
    ops: &'a dyn Ops,
    session: &'a str,
    id: &'a str,
    thread: &'a str,
    turn: &'a str,
    input: &'a Input,
    mark: &'a Value,
}

impl Flow<'_> {
    /// The steer's delivery after an interrupt that may have dropped it:
    /// the C-010 rules decide a later resend (history first).
    fn unknown_delivery(&self) {
        let repository = self.ops.repository();
        let Ok(prior) = repository.delivery(self.session, self.id) else { return };
        if prior.as_ref().is_some_and(|row| !matches!(row,
            InputDelivery::Accepted { thread_id, turn_id: Some(turn), .. }
                if thread_id == self.thread && turn == self.turn)) { return; }
        let unknown = InputDelivery::Unknown { thread_id: self.thread.to_string(), since: Utc::now().to_rfc3339() };
        let _ = repository.set_delivery(self.session, self.id, prior.as_ref(), Some(unknown));
    }

    /// Remove the queue item of a queued input (`reason` on the wire).
    fn remove_queued(&self, reason: &str) {
        let Source::Queued(item) = &self.input.source else { return };
        let repository = self.ops.repository();
        match repository.remove(self.session, &item.queue_id, item.revision) {
            Ok(Some(removed)) => {
                let queue_revision = repository.list(self.session).map(|(revision, _)| revision).unwrap_or(0);
                if let Err(error) = append_queue_removed_event(
                    &|session: &str, correlation: EventCorrelation, method: &str, params: Value| {
                        self.ops.append_event(session, correlation, method, params)
                    },
                    self.session,
                    &self.input.request_id,
                    &removed,
                    reason,
                    queue_revision,
                ) {
                    eprintln!("cutex/input/interruptSend: {}: queueRemoved: {error:#}", self.session);
                }
            }
            Ok(None) => {}
            Err(error) => eprintln!("cutex/input/interruptSend: {}: queue item: {error:#}", self.session),
        }
    }

    /// Interrupt refused or timed out: `failed{reason}` (retry resends the
    /// same id). A refused interrupt leaves the turn running with the steer
    /// in it (the C-010 receipt stays: a retry finds it delivered); a
    /// timed-out one may have dropped it (C-010 `unknown`: history decides).
    fn failed(&self, rev: u64, reason: &str, steered: bool, refused: bool) -> Outcome {
        if steered && !refused {
            self.unknown_delivery();
        }
        self.remove_queued("failed");
        if matches!(self.input.source, Source::Held) {
            let _ = self.ops.held_finish(self.session, self.id);
        }
        step(self.ops, self.session, self.id, rev, Next::failed(reason));
        Outcome::Interrupted { turn_id: self.turn.to_string(), started: false }
    }

    /// The session reservation excludes the held worker. Retire held
    /// custody only after the same identity is durable in the queue.
    fn offline_item(&self, steered: bool, proven: bool) -> anyhow::Result<UserInputQueueItem> {
        use cutex::management::v2::owner_interrupt_ingress;
        owner_interrupt_ingress::check_sender(self.session)?;
        if let Source::Queued(item) = &self.input.source {
            return Ok(item.clone());
        }
        if matches!(self.input.source, Source::Held) {
            let held = self.ops.held_find(self.session, self.id)?
                .ok_or_else(|| anyhow::anyhow!("held input changed before offline transfer"))?;
            owner_interrupt_ingress::with_sender(self.session, held.sender, || Ok(()))?;
        }
        let prior = self.ops.repository().delivery(self.session, self.id)?;
        if let Some(delivery) = &prior {
            anyhow::ensure!(steered && matches!(delivery, InputDelivery::Accepted {
                thread_id, turn_id: Some(turn), ..
            } if thread_id == self.thread && turn == self.turn), "delivery changed before offline transfer");
        }
        let mut params = self.input.params.clone();
        params.strategy = UserInputStrategy::Queue;
        let item = match self.ops.enqueue_offline(self.session, self.thread, &self.input.request_id,
            &params, prior.as_ref(), (steered && !proven).then_some(self.turn))? {
            QueueEnqueueDecision::Queued(item) | QueueEnqueueDecision::Deduplicated(item) => item,
            QueueEnqueueDecision::ClientMessageConflict => anyhow::bail!("offline input identity changed"),
        };
        if matches!(self.input.source, Source::Held) {
            if let Err(error) = self.ops.held_finish(self.session, self.id) {
                eprintln!("interruptSend: could not retire queued held input: {error:#}");
            }
        }
        Ok(item)
    }

    /// An exhausted enqueue has no queue worker. Keep the original held
    /// deadline and sender, or expose a retry against the saved payload.
    fn retain_offline(&self, rev: u64, steered: bool, proven: bool) -> Outcome {
        if matches!(self.input.source, Source::Queued(_)) {
            // Revocation during interruption cannot promote or unpause
            // this pre-existing entry, or authorize a runtime start.
            step(self.ops, self.session, self.id, rev, Next::waiting("agentOffline"));
            return Outcome::Interrupted { turn_id: self.turn.into(), started: false };
        }
        if matches!(self.input.source, Source::Held)
            && matches!(self.ops.held_find(self.session, self.id), Ok(Some(_)))
        {
            step(self.ops, self.session, self.id, rev,
                Next::held("hostBusy").details(json!({"interruptSend":self.mark})));
            return Outcome::Held { turn_id: proven.then(|| self.turn.to_owned()) };
        }
        let next = if steered && !proven {
            // A plain Accepted receipt can be cleared by an explicit retry.
            // Make it history-dependent, but never replace a newer claim.
            let repo = self.ops.repository();
            if let Ok(prior) = repo.delivery(self.session, self.id) {
                if prior.as_ref().is_none_or(|delivery| matches!(delivery, InputDelivery::Accepted {
                    thread_id, turn_id: Some(turn), ..
                } if thread_id == self.thread && turn == self.turn)) {
                    let guard = InputDelivery::Unknown {
                        thread_id: self.thread.into(), since: Utc::now().to_rfc3339(),
                    };
                    if let Err(error) = repo.set_delivery(self.session, self.id, prior.as_ref(), Some(guard)) {
                        eprintln!("interruptSend: could not persist uncertain delivery: {error:#}");
                    }
                }
            }
            Next::uncertain("turnInterrupted")
        } else {
            Next::failed("notDelivered")
        };
        step(self.ops, self.session, self.id, rev, next);
        Outcome::Interrupted { turn_id: self.turn.into(), started: false }
    }

    fn offline(&self, rev: &mut u64, steered: bool, proven: bool) -> Outcome {
        let item = match self.offline_item(steered, proven) {
            Ok(item) => item,
            Err(error) => {
                eprintln!("interruptSend: offline queue transfer failed: {error:#}");
                return self.retain_offline(*rev, steered, proven);
            }
        };
        // An input already in the queue did not go through the offline
        // transfer plan. Only this case needs a separate explicit move.
        if matches!(self.input.source, Source::Queued(_)) {
            let repository = self.ops.repository();
            let _ = repository.mark_bypass_pause(self.session, &item.queue_id);
            first_in_queue(repository, self.session, &item.queue_id);
        }
        if let Some(next) = step(self.ops, self.session, self.id, *rev, Next::waiting("agentOffline")) {
            *rev = next;
        }
        Outcome::AgentOffline { turn_id: Some(self.turn.to_string()) }
    }

    /// The host authority fence is busy: `held{hostBusy}` with
    /// `details.interruptSend`; the owner admission worker runs it with
    /// strategy `interrupt` (a turn started meanwhile is interrupted too; an
    /// idle agent gets it as `turn/start`, never behind the queue).
    fn held(&self, rev: u64, prior: Option<&InputDelivery>) -> Outcome {
        let params = json!({
            "clientUserMessageId": self.id,
            "origin": self.input.params.origin,
            "strategy": UserInputStrategy::Interrupt,
            "input": self.input.params.input,
        });
        if prior.is_some() && matches!(self.input.source, Source::Steered) {
            // Proven absent from the interrupted turn: the admission sends it.
            if !matches!(self.ops.repository().set_delivery(self.session, self.id, prior, None), Ok(true)) {
                step(self.ops, self.session, self.id, rev, Next::uncertain("outcomeUnknown"));
                return Outcome::Interrupted { turn_id: self.turn.to_string(), started: false };
            }
        }
        if let Err(error) = self.ops.held_park(self.session, self.thread, &self.input.request_id, params) {
            eprintln!("cutex/input/interruptSend: {}: hold: {error:#}", self.session);
        }
        self.remove_queued("submitted");
        step(self.ops, self.session, self.id, rev,
            Next::held("hostBusy").details(json!({"interruptSend": self.mark})));
        Outcome::Held { turn_id: Some(self.turn.to_string()) }
    }

    /// `turn/start` accepted: the input's own store forgets it, the usual
    /// `cutex/userInput/submitted` (and `queueRemoved`) go out.
    fn sent(&self, command: &UserInputSubmitCommand, execution: &UserInputSubmitExecution) {
        if matches!(self.input.source, Source::Held) {
            let _ = self.ops.held_finish(self.session, self.id);
        }
        let queue_id = match &self.input.source {
            Source::Queued(item) => Some(item.queue_id.clone()),
            _ => None,
        };
        let submitted = self.ops.append_event(
            self.session,
            EventCorrelation {
                thread_id: Some(command.thread_id.clone()),
                turn_id: execution.turn_id.clone(),
                client_user_message_id: Some(self.id.to_string()),
                management_request_id: Some(command.management_request_id.clone()),
                queue_id,
                native_request_id: execution.native_request_id.clone(),
                ..Default::default()
            },
            "cutex/userInput/submitted",
            json!({
                "managementRequestId": command.management_request_id,
                "clientUserMessageId": self.id,
                "origin": command.params.origin,
                "input": command.params.input,
                "disposition": execution.disposition,
                "nativeRequestId": execution.native_request_id,
                "nativeMethod": execution.native_method,
                "turnId": execution.turn_id,
                "appServerAccepted": true,
                "submittedAt": Utc::now().to_rfc3339(),
            }),
        );
        if let Err(error) = submitted {
            eprintln!("cutex/input/interruptSend: {}: submitted event: {error:#}", self.session);
        }
        self.remove_queued("submitted");
    }
}

/// Move a queued owner item before every other owner item (best effort).
fn first_in_queue(repository: &UserInputRepository, session: &str, queue_id: &str) {
    let Ok(snapshot) = repository.admission(session) else { return };
    let Some(head) = snapshot.items.iter().find(|item| item.kind == "owner" && item.id != queue_id) else { return };
    let ours = snapshot.items.iter().position(|item| item.kind == "owner" && item.id == queue_id);
    let theirs = snapshot.items.iter().position(|item| item.kind == "owner" && item.id == head.id);
    if ours.is_some_and(|ours| theirs.is_some_and(|theirs| ours < theirs)) {
        return;
    }
    let before = cutex::management::v2::admission::AdmissionRef::owner(head.id.clone());
    if let Err(error) = repository.move_admission_item(session, queue_id, snapshot.order_revision, Some(&before), false) {
        eprintln!("cutex/input/interruptSend: {session}: could not move {queue_id} first: {error:#}");
    }
}

// ---------------------------------------------------------------------------
// Live

struct Live<'a> {
    repository: &'a UserInputRepository,
}

impl Ops for Live<'_> {
    fn interrupt_batch(&self, session:&str, thread:&str, turn:&str, generation:u64)->Result<(),InterruptFailure> {
        // A resumed held group owns the worker fence only through admission.
        // Never keep it across interrupt/history/native IO.
        cutex::asks::pause_admission::release_worker_fence();
        use cutex::app_server::client::AppServerClientError;
        let handle=session_manager(session).handle_for_generation(session,generation)
            .map_err(|e|InterruptFailure::Offline(format!("{e:#}")))?;
        cutex::management::v2::owner_interrupt_ingress::check_sender(session)
            .map_err(|error| InterruptFailure::Refused(error.code))?;
        crate::cli_app::asks_runtime::revoke_internal_interrupt(session,thread)
            .map_err(|e|InterruptFailure::Refused(format!("Stop provenance persistence failed: {e:#}")))?;
        let result=timed_input(TimingPath::InputNative,TimingStage::Dispatch,||handle.request_raw_message(json!({
            "id":format!("owner-batch-interrupt-{}",Uuid::new_v4()),"method":"turn/interrupt",
            "params":{"threadId":thread,"turnId":turn}})));
        match result {
            Ok(response) if response.get("error").is_some()=>Err(InterruptFailure::Refused(response["error"].to_string())),
            Ok(_)=>Ok(()),
            Err(AppServerClientError::Rpc(e))=>Err(InterruptFailure::Refused(format!("{e:?}"))),
            Err(e @ (AppServerClientError::Connect(_)|AppServerClientError::Disconnected(_)|AppServerClientError::Shutdown))=>Err(InterruptFailure::Offline(e.to_string())),
            Err(e)=>Err(InterruptFailure::Timeout(e.to_string()))
        }
    }
    fn turn_has_batch(&self, session:&str, thread:&str, turn:&str, client_ids:&[String], generation:u64)->Vec<TurnCheck> {
        let Ok(handle)=session_manager(session).handle_for_generation(session,generation) else {return vec![TurnCheck::Unavailable;client_ids.len()];};
        many::check_turn_history(client_ids,|cursor| {
            let mut params=json!({"threadId":thread,"turnId":turn,"limit":200,"sortDirection":"asc"});
            if let Some(cursor)=cursor {params["cursor"]=json!(cursor);}
            handle.request_raw_message(json!({"id":format!("owner-batch-history-{}",Uuid::new_v4()),
                "method":"thread/items/list","params":params})).ok()?.get("result").cloned()
        })
    }
    fn interrupt_admission(&self, session: &str, ids: &[String]) -> Result<(), UserInputExecutionError> {
        cutex::management::v2::owner_interrupt_ingress::check_sender(session)?;
        cutex::management::v2::input_disposal::check(session,ids.iter().map(String::as_str))
            .map_err(|e|execution_error("route","input_disposed",e,false,false))?;
        let gate = cutex::asks::pause_admission::owner_gate(&self.repository.ask_store(), session)
            .map_err(queue_persistence_error)?;
        interrupt_gate(gate)
    }
    fn supports_owner_batch(&self, session: &str, generation: u64) -> bool {
        session_manager(session).owner_input_batch_supported(session,generation)
    }

    fn send_batch(&self, command: &UserInputSubmitCommand, prefix: &[Value], generation: u64) -> Result<UserInputSubmitExecution, UserInputExecutionError> {
        cutex::asks::pause_admission::release_worker_fence();
        cutex::management::v2::input_disposal::check(&command.cutex_session_id,
            prefix.iter().filter_map(|v|v["clientUserMessageId"].as_str()).chain(std::iter::once(command.params.client_user_message_id.as_str())))
            .map_err(|e|execution_error("route","input_disposed",e,false,false))?;
        cutex::management::v2::owner_interrupt_ingress::check_sender(&command.cutex_session_id)?;
        remember_native_owner_input(command)?;
        send_user_input_native_request_bound(command,"turn/start",json!({"threadId":command.thread_id,
            "clientUserMessageId":command.params.client_user_message_id,"input":command.params.input,
            "ownerInputs":prefix}),UserInputDisposition::Started,Some(generation),None)
    }
    fn verify_resend(&self, session: &str, id: &str, payload: &Value) -> Result<(), UserInputExecutionError> {
        let events = cutex::management::v2::repository::management_v2_repository()
            .map_err(|error| execution_error("route", "event_persistence_unavailable", error, true, false))?;
        cutex::management::v2::input_ledger_settle::verify_owner_resend_payload(events, session, id, payload)
    }
    fn ledger(&self) -> anyhow::Result<&InputLedger> {
        il::default_ledger()
    }

    fn repository(&self) -> &UserInputRepository {
        self.repository
    }

    fn delivery(&self, session: &str) -> Option<Value> {
        cutex::management::v2::input_ledger_settle::current_delivery(session)
    }

    fn live(&self, session: &str) -> Option<LiveTurn> {
        let status = session_manager(session).status(session).ok().flatten()?;
        status.connected.then(|| LiveTurn {
            thread_id: status.thread_id.clone(),
            generation: status.runtime_generation,
            active_turn: status.active_turn_id.clone(),
        })
    }

    fn claude(&self, session: &str) -> bool {
        is_claude_session(session)
    }

    fn wait_stopped(&self, session: &str, turn: &str) -> Result<(), InterruptFailure> {
        timed_input(TimingPath::InputNative, TimingStage::Dispatch, || wait_for_turn_to_stop(session, turn)).map_err(|error| {
            if self.live(session).is_none() {
                InterruptFailure::Offline(format!("{error:#}"))
            } else {
                InterruptFailure::Timeout(format!("{error:#}"))
            }
        })?;
        // A disconnect also clears the active turn: that is not a stop.
        if self.live(session).is_none() {
            return Err(InterruptFailure::Offline("the runtime disconnected".into()));
        }
        Ok(())
    }

    fn reserve(&self, session: &str, id: &str, expected: Option<&InputDelivery>, sending: InputDelivery) -> anyhow::Result<Reservation> {
        let repository = self.repository;
        let admission = cutex::asks::pause_admission::reserve_owner(&repository.ask_store(), session, || {
            repository.try_reserve_delivery(session, id, expected, sending)
        })?;
        Ok(match admission {
            cutex::asks::pause_admission::Admission::Deferred => Reservation::Busy,
            cutex::asks::pause_admission::Admission::Ready(None) => Reservation::Paused,
            cutex::asks::pause_admission::Admission::Ready(Some(result)) => match result? {
                Some(true) => Reservation::Reserved,
                Some(false) => Reservation::Changed,
                None => Reservation::Busy,
            },
        })
    }

    fn send_start(&self, command: &UserInputSubmitCommand, generation: u64, admission: &BriefAdmission) -> Result<UserInputSubmitExecution, UserInputExecutionError> {
        // Never carry a worker fence into native IO.
        cutex::asks::pause_admission::release_worker_fence();
        cutex::management::v2::owner_interrupt_ingress::check_sender(&command.cutex_session_id)?;
        remember_native_owner_input(command)?;
        let result = send_user_input_native_request_bound(
            command,
            "turn/start",
            json!({
                "threadId": command.thread_id,
                "input": command.params.input,
                "clientUserMessageId": command.params.client_user_message_id,
            }),
            UserInputDisposition::Started,
            Some(generation),
            Some(admission),
        );
        if result.is_ok() {
            // Owner input ends the agent's `agent_wait` at once (asks §5.8).
            cutex::asks::waits::cancel_waits_default(&command.cutex_session_id);
        }
        result
    }

    fn held_find(&self, session: &str, id: &str) -> anyhow::Result<Option<HeldOwnerInput>> {
        owner_held::find(session, id)
    }

    fn held_finish(&self, session: &str, id: &str) -> anyhow::Result<()> {
        owner_held::finish(session, id)
    }

    fn held_park(&self, session: &str, thread: &str, request_id: &str, params: Value) -> anyhow::Result<()> {
        let id = params.get("clientUserMessageId").and_then(Value::as_str).unwrap_or_default().to_string();
        if owner_held::find(session, &id)?.is_some() {
            return owner_held::update_params(session, &id, params);
        }
        owner_held::hold(HeldOwnerInput::new(
            session,
            &id,
            request_id,
            thread,
            params,
            is_claude_session(session),
            Utc::now(),
        ))
        .map(|_| ())
    }

    fn publish(&self, transition: &il::Transition) {
        if let Err(error) = il::publish(transition) {
            eprintln!("cutex/input/interruptSend: publish: {error:#}");
        }
    }

    fn publish_delivery(&self, session: &str, change: &il::DeliveryChange) {
        if let Err(error) = il::publish_delivery(session, change) {
            eprintln!("cutex/input/interruptSend: publish delivery {session}: {error:#}");
        }
    }

    fn append_event(&self, session: &str, correlation: EventCorrelation, method: &str, params: Value) -> anyhow::Result<()> {
        append_input_event(session, correlation, method, params)
    }
}

fn interrupt_gate(gate: cutex::asks::pause_admission::Gate) -> Result<(), UserInputExecutionError> {
    use cutex::asks::pause_admission::Gate;
    match gate {
        Gate::Open => Ok(()),
        Gate::Paused => Err(execution_error_message("route", "agent_paused",
            "the agent is paused; resume it before interrupting and sending", false, false)),
        Gate::Deferred => Err(execution_error_message("route", "admission_busy",
            "owner input admission is busy; nothing interrupted", true, false)),
    }
}

/// The installed handler ([`isend::install`]): under the session input lane.
pub(crate) fn interrupt_send_v2(
    session: &str,
    thread: &str,
    request: &InterruptSendRequest,
) -> Result<Outcome, UserInputExecutionError> {
    let lane = session_input_lock(session)
        .map_err(|error| execution_error("route", "internal_error", error, true, false))?;
    let _lane = lane.lock().map_err(|_| {
        execution_error_message("route", "internal_error", "app-server session input lock was poisoned", true, false)
    })?;
    super::super::management_archive::api::ensure_input_allowed(session)
        .map_err(|error| execution_error("route", "archive_blocks_input", error, false, false))?;
    let repository = user_input_repository()
        .map_err(|error| execution_error("route", "event_persistence_unavailable", error, true, false))?;
    run(&Live { repository }, session, thread, request)
}

#[cfg(test)]
#[path = "app_server_interrupt_send_tests.rs"]
mod tests;
#[cfg(test)]
pub(super) use tests::seed_failed_held_cleanup;

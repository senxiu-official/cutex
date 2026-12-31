//! Returning results to agent requesters (asks design §5.7): wait results,
//! and the one coalesced ANSWER/QUESTION event admitted through the
//! requester's own scheduler (same lease, same exclusive admission) when it
//! is idle and not inside an `delegation_wait` on those asks.
//!
//! r217h2: a busy requester still waits for its turn to end; once its oldest
//! result has been pending `agent_bus.wake_busy_wait_secs` (default 120 s,
//! the wake setting), a Codex runtime that takes native `soon` reads the same
//! event at its next step instead (no turn of its own). The event is
//! acknowledged once the native receipt shows it read, exactly like an
//! exclusive one. Claude adapters advertising durable next-step results use
//! authenticated PostToolUse context; older runtimes keep waiting.
//!
//! The same holds while the requester's running turn holds its admission
//! lease (a turn a results event or a delegation it handles started): the
//! next-step event does not need that slot, so it is tracked beside it in
//! `next_step_leases` (same record shape) and takes the slot once the
//! running turn's lease is released, if it has not been read by then.

use std::collections::{HashMap, HashSet};
use std::sync::{Mutex, OnceLock};

use chrono::{DateTime, Utc};
use serde_json::{json, Value};

use super::answer;
use super::model::*;
use super::render::{self, ReturnItem};
use super::scheduler::{AskRuntime, NativeMessageStatus, SchedulerWorld, Submission, SubmitOutcome, TickReport};
use super::store::{AskState, AskStore};
use super::{new_id, now_rfc3339};

pub use super::owner_carries::{reserve_owner_results, release_owner_results, set_owner_hold, OwnerResultBundle};

const NATIVE_HELD_PREFIX: &str = "nativeHeld:";
/// Held when the runtime generation that received it was replaced.
pub(crate) const REPLACED_GENERATION: &str = "runtimeGenerationChanged";
pub fn native_held(delivery: &DeliveryRecord) -> Option<&str> {
    delivery.settled_by.as_deref().and_then(|by|by.strip_prefix(NATIVE_HELD_PREFIX))
}

fn record_native_held(state: &mut AskState, session: &str, event_id: &str, reason: &str, now: DateTime<Utc>) {
    let generation=state.leases.get(session).into_iter().chain(state.next_step_leases.get(session))
        .find(|lease|matches!(&lease.holder,LeaseHolder::Event{event_id:id} if id==event_id)).map(|lease|lease.runtime_generation);
    if let Some(event)=state.events.get_mut(event_id) {
        if generation.is_some(){event.held_runtime_generation=generation;}
    }
    let ids=state.events.get(event_id).map(|event|event.delivery_ids.clone()).unwrap_or_default();
    for id in ids {
        if let Some(delivery)=state.deliveries.get_mut(&id).filter(|d|d.state==DeliveryState::QueuedAsEvent && d.event_id.as_deref()==Some(event_id)) {
            delivery.settled_by=Some(format!("{NATIVE_HELD_PREFIX}{}",super::truncate_chars(reason,200)));
            delivery.updated_at=now_rfc3339(now);
        }
    }
    remove_event_lease(state,session,event_id);
}

/// A replaced generation's result that its durable receipt settled keeps
/// no lease of that generation.
pub(crate) fn release_settled_replaced_leases(state: &mut AskState, session: &str, events: &[String]) {
    for id in events {
        if state.events.get(id).is_some_and(|event| event.cutex_session_id == session && event.acknowledged) {
            remove_event_lease(state, session, id);
        }
    }
}

pub(crate) fn hold_replaced_automatic_results(
    state: &mut AskState, session: &str, verified_events: &[String], generation: u64, now: DateTime<Utc>,
) {
    for id in verified_events {
        if !state.events.get(id).is_some_and(|event|
            event.cutex_session_id == session && !event.acknowledged && event.turn_id.is_none()
        ) {
            continue;
        }
        record_native_held(state, session, id, REPLACED_GENERATION, now);
        if let Some(event) = state.events.get_mut(id) {
            event.held_runtime_generation = Some(generation);
        }
    }
}

/// Every member of this automatic batch result was held because its runtime
/// generation was replaced (`hold_replaced_automatic_results`).
fn retired_with_generation(state: &AskState, event: &EventOutboxRecord) -> bool {
    event.automatic_batch_id.is_some() && !event.delivery_ids.is_empty()
        && event.delivery_ids.iter().all(|id| state.deliveries.get(id).is_some_and(|delivery|
            delivery.state == DeliveryState::QueuedAsEvent && delivery.event_id.as_deref() == Some(event.event_id.as_str())
                && native_held(delivery) == Some(REPLACED_GENERATION)
                && super::ledger::delivery_session(state, delivery) == event.cutex_session_id))
}

fn reconcile_native_held(runtime:&dyn AskRuntime,store:&AskStore,now:DateTime<Utc>)->anyhow::Result<std::sync::Arc<AskState>> {
    type Key=(std::path::PathBuf,String);
    static QUERIES:OnceLock<Mutex<std::collections::BTreeMap<Key,DateTime<Utc>>>>=OnceLock::new();
    let queries=QUERIES.get_or_init(||Mutex::new(Default::default()));
    let snapshot=store.shared()?;
    let mut due=Vec::new();
    for event in snapshot.events.values().filter(|event|!event.acknowledged && event.held_runtime_generation.is_some()) {
        if snapshot.pauses.contains_key(&event.cutex_session_id)
            || super::agent_pause::is_paused(&snapshot,&event.cutex_session_id)
            || !event.delivery_ids.iter().any(|id|snapshot.deliveries.get(id).is_some_and(|d|
                d.state==DeliveryState::QueuedAsEvent && native_held(d).is_some())) {continue;}
        let key=(store.dir().to_path_buf(),event.event_id.clone());
        let last=queries.lock().map_err(|_|anyhow::anyhow!("held receipt throttle poisoned"))?.get(&key).copied();
        if last.is_none_or(|at|now-at>=chrono::Duration::seconds(30)) {due.push((last,event.event_id.clone()));}
    }
    if due.is_empty() {return Ok(snapshot);}
    due.sort();
    for (_,id) in due.into_iter().take(4) {
        let event=&snapshot.events[&id];let session=&event.cutex_session_id;
        if super::pause_admission::gate(store,session)?!=super::pause_admission::Gate::Open {continue;}
        {
            let mut attempts=queries.lock().map_err(|_|anyhow::anyhow!("held receipt throttle poisoned"))?;
            attempts.retain(|_,at|now-*at<chrono::Duration::minutes(15));
            attempts.insert((store.dir().to_path_buf(),id.clone()),now);
        }
        let generation=event.held_runtime_generation.unwrap();
        let target=runtime.target_status(session);
        if !target.online {continue;}
        // A result retired with its replaced generation: the current runtime
        // cannot attest to the old key, the adapter's durable store can.
        let replaced=target.runtime_generation>generation && retired_with_generation(&snapshot,event);
        if target.runtime_generation!=generation && !replaced {continue;}
        let Some(text)=event.event_artifact.as_deref().and_then(|id|store.read_artifact(id,None).ok().flatten())
            .map(|(_,bytes)|String::from_utf8_lossy(&bytes).into_owned()) else{if replaced {continue;} break;};
        let submission=event_submission(&snapshot,event,text);
        let turn=if replaced {
            match crate::management::v2::automatic_input::durable_receipts::retired_result_turn(event,&submission,target.runtime_generation) {
                Ok(Some(turn))=>turn,
                // No verified receipt: it stays held, never resubmitted.
                _=>continue,
            }
        } else {
            match runtime.message_status(session,generation,&submission) {
                NativeMessageStatus::Persisted{turn_id} | NativeMessageStatus::Held{turn_id:Some(turn_id),..}=>turn_id,
                NativeMessageStatus::Unavailable(_)=>break,
                _=>continue,
            }
        };
        let keys=event_asks(&snapshot,event);let records:Vec<&str>=keys.iter().map(String::as_str).collect();
        store.with_records(&records,|state|{
            if state.pauses.contains_key(session) || super::agent_pause::is_paused(state,session) {return;}
            let Some(current)=state.events.get(&id) else{return;};
            if current.acknowledged || current.native_message_id!=event.native_message_id
                || current.held_runtime_generation!=Some(generation) {return;}
            // The durable evidence was read for this exact frozen event.
            if replaced && (current!=event || !retired_with_generation(state,current)) {return;}
            let members=current.delivery_ids.clone();
            if !members.iter().all(|id|state.deliveries.get(id).is_some_and(|d|
                d.state==DeliveryState::QueuedAsEvent && d.event_id.as_deref()==Some(event.event_id.as_str()) && native_held(d).is_some())) {return;}
            for id in members {state.deliveries.get_mut(&id).unwrap().settled_by=None;}
            super::delivery::acknowledge_event(state,&id,&turn,now);
            state.events.get_mut(&id).unwrap().held_runtime_generation=None;
        })?;
    }
    // Reconciliation can mutate deliveries or leases. Only an empty due
    // set allows reuse of the original snapshot.
    store.shared()
}

fn answer_text(store: &AskStore, answer: &AnswerRecord) -> Option<String> {
    let artifact = answer.artifact_id.as_deref()?;
    store
        .read_artifact(artifact, None)
        .ok()
        .flatten()
        .map(|(_, bytes)| String::from_utf8_lossy(&bytes).into_owned())
}

fn flags(ask: &AskRecord, answer: &AnswerRecord) -> Vec<&'static str> {
    let mut flags = Vec::new();
    if answer.metadata.shared_turn {
        flags.push("sharedTurn");
    }
    if answer.metadata.owner_steered {
        flags.push("ownerSteered");
    }
    if answer.metadata.compacted {
        flags.push("compacted");
    }
    if ask.target_reverted {
        flags.push("targetReverted");
    }
    flags
}

fn target_label(ask: &AskRecord) -> String {
    ask.target_name.clone().unwrap_or_else(|| ask.target_cutex_session_id.clone())
}

/// One delivery as a model-facing return item.
pub fn return_item(store: &AskStore, state: &AskState, delivery: &DeliveryRecord) -> Option<ReturnItem> {
    let ask = state.asks.get(&delivery.ask_id)?;
    Some(match delivery.kind {
        DeliveryKind::Answer => {
            let answer = state.answers.get(&delivery.ref_id)?;
            let full = answer_text(store, answer);
            let answer_bytes = full.as_ref().map_or(0, String::len);
            let inline = full.map(|text| answer::inline_default(&text, &ask.ask_id, &answer.answer_id, answer.revision).0);
            ReturnItem::Answer {
                ask_id: ask.ask_id.clone(),
                title: ask.title.clone(),
                target: target_label(ask),
                status: answer.status,
                answer_id: answer.answer_id.clone(),
                revision: answer.revision,
                inline,
                answer_bytes,
                review: ask.review == Some(ReviewState::AwaitingAcceptance),
                flags: flags(ask, answer),
                error: answer.metadata.last_error.clone(),
            }
        }
        DeliveryKind::Question => {
            let question = state.questions.get(&delivery.ref_id)?;
            ReturnItem::Question {
                ask_id: ask.ask_id.clone(),
                title: ask.title.clone(),
                target: target_label(ask),
                question_id: question.question_id.clone(),
                questions: question.questions.clone(),
            }
        }
        DeliveryKind::State => ReturnItem::State {
            stall: if super::continuation::stall::is_stall(delivery) {
                if !super::continuation::stall::authorized(state, delivery) { return None; }
                Some(super::continuation::stall::prompt(ask, Utc::now())?)
            } else { None },
            decided_by: delivery.decided_by.clone(),
            notice: super::terminal_notices::for_delivery(ask,delivery),
            ask_id: ask.ask_id.clone(),
            title: ask.title.clone(),
            target: target_label(ask),
            // r290 P7: resolve the exact failed attempt, never the newest one.
            failure: delivery.ref_id.strip_prefix(super::handler_failure::PREFIX)
                .and_then(|n| n.parse::<u32>().ok()).and_then(|n|ask.attempts.iter().find(|r|r.n == n))
                .and_then(|r|r.handler_failure.clone()).map(|mut failure|{failure.delegation_open=ask.is_open();failure}),
            state: if delivery.ref_id.starts_with(super::terminal_notices::PREFIX) {
                super::terminal_notices::for_delivery(ask,delivery).and_then(|n|
                    if n.closed==Some(CloseOutcome::Completed) {serde_json::to_value(n.execution).ok()}
                    else {serde_json::to_value(n.closed).ok()})
                    .and_then(|v|v.as_str().map(str::to_owned)).unwrap_or_else(||"closed".into())
            } else if super::delivery::is_gate_notice(delivery) {
                "held: target last turn failed or was interrupted; ask the Director or owner to resume".to_string()
            } else {
                delivery.ref_id.split('@').next().unwrap_or("changed").to_string()
            },
        },
    })
}

/// JSON of a return item for tool results.
pub fn item_json(item: &ReturnItem) -> Value {
    match item {
        ReturnItem::Answer { ask_id, title, target, status, answer_id, revision, inline, review, flags, error, .. } => json!({
            "kind": "answer",
            "ask_id": ask_id,
            "title": title,
            "from": target,
            "status": status,
            "answer_id": answer_id,
            "revision": revision,
            "answer": inline,
            "awaiting_acceptance": review,
            "flags": flags,
            "error": error,
        }),
        ReturnItem::Question { ask_id, title, target, question_id, questions } => json!({
            "kind": "question",
            "ask_id": ask_id,
            "title": title,
            "from": target,
            "question_id": question_id,
            "questions": questions,
        }),
        ReturnItem::State { ask_id, title, target, state, stall, failure,notice,decided_by } => {
            let mut value = json!({"kind":"state","ask_id":ask_id,"title":title,"target":target,"state":state});
            // r290 P7
            if let Some(note) = stall { value["detail"] = json!(note); }
            if let Some(failure) = failure { value["handlerFailure"] = json!(failure); }
            if let Some(notice)=notice {value["notice"]=json!(notice);}
            if let Some(actor)=decided_by {value["decided_by"]=json!(actor);}
            if let Some(detail) = state.strip_prefix("held: ") {
                value["state"] = json!("held");
                value["detail"] = json!(detail);
            }
            if state.starts_with("revisionUnacknowledged:") {
                value["detail"] = json!(super::render::state_note(state, target, ask_id));
            }
            value
        },
    }
}

/// r217h2: native message id prefix of a results event read at a busy
/// requester's next step (native `soon`). The runtime builds the `soon`
/// envelope from it, so submit and status rebuild the same key.
pub const NEXT_STEP_EVENT_PREFIX: &str = "cutex-ask-soon";
/// A frozen passive native result consumed by the owner's next turn.
pub const OWNER_NOTE_PREFIX: &str = "cutex-ask-owner";

pub fn is_owner_note(id: &str) -> bool {
    id.strip_prefix(OWNER_NOTE_PREFIX).is_some_and(|rest| rest.starts_with('-'))
}

pub fn is_next_step_event(native_message_id: &str) -> bool {
    is_owner_note(native_message_id) || native_message_id
        .strip_prefix(NEXT_STEP_EVENT_PREFIX)
        .is_some_and(|rest| rest.starts_with('-'))
}

/// When the requester's oldest actionable result became pending (the busy
/// wait counts from it; the admission snapshot shows the same deadline).
pub(crate) fn oldest_pending(state: &AskState, requester: &str) -> Option<DateTime<Utc>> {
    state
        .deliveries
        .values()
        .filter(|delivery| {
            !delivery.passive && super::delivery::actionable(state, delivery) && super::delivery::is_for(state, delivery, requester)
        })
        .filter_map(|delivery| super::parse_time(&delivery.created_at))
        .min()
}

/// An ordinary, unsubmitted occurrence eligible for the shared automatic
/// inbox. Owner Stop exceptions and review decisions retain their own lanes.
pub(crate) fn ordinary_automatic_result(state: &AskState, session: &str, delivery: &DeliveryRecord) -> bool {
    !state.pauses.contains_key(session)
        && delivery.unsubmitted
        && !delivery.passive
        && delivery.owner_input_id.is_none()
        && delivery.event_id.is_none()
        && !super::delivery::is_gate_notice(delivery)
        && !(delivery.kind == DeliveryKind::State && delivery.ref_id.starts_with(REVIEW_REFUSAL_REF_PREFIX))
        && super::delivery::is_for(state, delivery, session)
        && super::delivery::actionable(state, delivery)
        && delivery_admissible(state, session, delivery)
}

/// Whether `requester` has an actionable "rejected" state item: a delegation
/// the owner refused in review (scheduler `GateVerdict::Rejected`). Such a
/// result skips the busy wait (023 Q3) and is read at the next step.
pub(crate) fn pending_review_refusal(state: &AskState, requester: &str) -> bool {
    state.deliveries.values().any(|delivery| {
        !delivery.passive
            && delivery.kind == DeliveryKind::State
            && delivery.ref_id.starts_with(REVIEW_REFUSAL_REF_PREFIX)
            && super::delivery::actionable(state, delivery)
            && super::delivery::is_for(state, delivery, requester)
    })
}

/// `ref_id` prefix of the state item a review refusal records
/// (`record_state_delivery(.., "rejected", ..)` -> `rejected@<revision>`).
pub(crate) const REVIEW_REFUSAL_REF_PREFIX: &str = "rejected@";

/// In-memory facts for the result read log only (never for decisions).
#[derive(Default)]
struct ReadLog {
    /// Requesters whose pending results waited for a busy turn.
    waited_busy: HashSet<String>,
    /// Next-step event id → the busy turn it was sent into.
    sent_into: HashMap<String, String>,
}

fn read_log() -> &'static Mutex<ReadLog> {
    static LOG: OnceLock<Mutex<ReadLog>> = OnceLock::new();
    LOG.get_or_init(Default::default)
}

fn note_waited_busy(requester: &str) {
    if let Ok(mut log) = read_log().lock() {
        if log.waited_busy.len() > 4096 {
            log.waited_busy.clear();
        }
        log.waited_busy.insert(requester.to_string());
    }
}

/// `turn_end` when the requester's results waited for a busy turn.
fn exclusive_path(requester: &str) -> &'static str {
    let waited = read_log().lock().is_ok_and(|mut log| log.waited_busy.remove(requester));
    if waited {
        "turn_end"
    } else {
        "idle_exclusive"
    }
}

fn note_sent_into(event_id: &str, busy_turn: Option<&str>, requester: &str) {
    if let Ok(mut log) = read_log().lock() {
        log.waited_busy.remove(requester);
        if log.sent_into.len() > 4096 {
            log.sent_into.clear();
        }
        if let Some(turn) = busy_turn {
            log.sent_into.insert(event_id.to_string(), turn.to_string());
        }
    }
}

/// `early_next_step` when read in the busy turn it was sent into (or that
/// turn is unknown); `turn_end` when that turn ended without reading it and
/// the runtime read it in a turn of its own afterwards.
fn next_step_path(event_id: &str, turn_id: &str) -> &'static str {
    match read_log().lock().ok().and_then(|mut log| log.sent_into.remove(event_id)) {
        Some(busy) if busy != turn_id => "turn_end",
        _ => "early_next_step",
    }
}

fn forget_next_step(event_id: &str) {
    if let Ok(mut log) = read_log().lock() {
        log.sent_into.remove(event_id);
    }
    forget_unavailable(event_id);
}

type UnavailableLog = std::collections::HashMap<String, DateTime<Utc>>;

/// When each event lease was first seen unreconcilable (process-local: a
/// restart starts the grace over, which only delays the release).
fn unavailable_log() -> &'static std::sync::Mutex<UnavailableLog> {
    static LOG: std::sync::OnceLock<std::sync::Mutex<UnavailableLog>> = std::sync::OnceLock::new();
    LOG.get_or_init(Default::default)
}

/// Whether `event_id` has now been unreconcilable for the whole grace.
fn unavailable_past_grace(event_id: &str, now: DateTime<Utc>) -> bool {
    let Ok(mut log) = unavailable_log().lock() else {
        return false;
    };
    if log.len() > 4096 {
        log.clear();
    }
    let since = *log.entry(event_id.to_string()).or_insert(now);
    now - since >= chrono::Duration::seconds(super::EVENT_UNAVAILABLE_GRACE_SECS)
}

fn forget_unavailable(event_id: &str) {
    if let Ok(mut log) = unavailable_log().lock() {
        log.remove(event_id);
    }
}

/// `(ask id, kind, pending since ms)` of an event's results, for the log.
fn result_rows(state: &AskState, delivery_ids: &[String], now: DateTime<Utc>) -> Vec<(String, &'static str, i64)> {
    delivery_ids
        .iter()
        .filter_map(|id| state.deliveries.get(id))
        .map(|delivery| {
            let kind = match delivery.kind {
                DeliveryKind::Answer => "answer",
                DeliveryKind::Question => "question",
                DeliveryKind::State => "state",
            };
            let since = super::parse_time(&delivery.created_at).unwrap_or(now);
            (delivery.ask_id.clone(), kind, since.timestamp_millis())
        })
        .collect()
}

/// One `cutex-wake-read` line per delegation result that reached its
/// requester (wake log, r217h1).
#[allow(clippy::too_many_arguments)]
fn log_results(
    rows: &[(String, &'static str, i64)],
    message_id: &str,
    requester: &str,
    wait: Option<std::time::Duration>,
    path: &str,
    turn_id: &str,
    now: DateTime<Utc>,
) {
    for (ask_id, kind, since) in rows {
        crate::agent_bus::wake_log::record_result_read(
            ask_id,
            kind,
            message_id,
            requester,
            wait,
            *since,
            now.timestamp_millis(),
            path,
            turn_id,
        );
    }
}

fn held_by_event(lease: &AdmissionLease, event_id: &str) -> bool {
    matches!(&lease.holder, LeaseHolder::Event { event_id: id } if id == event_id)
}

/// Remove what `event_id` holds for `session`: its admission lease, or its
/// next-step record beside the running turn's lease (never that lease).
pub(super) fn remove_event_lease(state: &mut AskState, session: &str, event_id: &str) {
    if state.leases.get(session).is_some_and(|lease| held_by_event(lease, event_id)) {
        state.leases.remove(session);
    }
    if state.next_step_leases.get(session).is_some_and(|lease| held_by_event(lease, event_id)) {
        state.next_step_leases.remove(session);
    }
}

/// A next-step event in flight beside a running turn's lease takes the
/// requester's admission slot as soon as that lease is gone (turn end,
/// interrupt, yield, any release path), exactly as if it had been sent
/// without one: the slot is then held until the runtime shows it read (or
/// lost). Records of events that no longer wait are dropped. Run on every
/// store write ([`AskStore::with_state`]).
pub fn promote_next_step_leases(state: &mut AskState) {
    if state.next_step_leases.is_empty() {
        return;
    }
    let sessions: Vec<String> = state.next_step_leases.keys().cloned().collect();
    for session in sessions {
        let live = state.next_step_leases.get(&session).is_some_and(|lease| match &lease.holder {
            LeaseHolder::Event { event_id } => state.events.get(event_id).is_some_and(|event| !event.acknowledged),
            _ => false,
        });
        if !live {
            state.next_step_leases.remove(&session);
        } else if state.next_step_leases.get(&session).is_some_and(|lease| is_owner_note(&lease.native_message_id)) {
            // Passive owner context never owns a turn slot, even while its
            // durable context receipt is still pending or indeterminate.
            continue;
        } else if !state.leases.contains_key(&session) {
            if let Some(lease) = state.next_step_leases.remove(&session) {
                state.leases.insert(session, lease);
            }
        }
    }
}

/// Whether new results may be sent to `requester` now as far as the store
/// goes, and the running turn whose lease they would go beside: no pause, no
/// delegation_wait, no next-step event in flight, and either no lease or a
/// lease bound to a turn (the running turn: the runtime status must show it
/// active). A lease without a turn (a submit not yet bound, a next-step event
/// not read yet) still waits.
/// Only the Stop-created hold has this exception; an explicit asks/agent/project
/// pause remains authoritative. Readiness belongs to an observed runtime pin.
pub fn stop_answer_ready(state: &AskState, session: &str) -> bool {
    state.pauses.get(session).is_some_and(|p| p.by==PausedBy::Owner && p.stop_hold && p.stop_answer_authorized
        && p.origin.as_deref() == Some(super::control::ORIGIN_OWNER_STOP))
        && state.presence.get(session).is_some_and(|p| p.stop_answer_generation.is_some()
            && p.stop_answer_generation == p.runtime_generation)
}

pub fn delivery_admissible(state: &AskState, session: &str, delivery: &DeliveryRecord) -> bool {
    !crate::management::v2::incoming_review::hide_delivery_from_automatic_view(state, session, delivery)
        && admissible_after_review(state, session, delivery)
}

fn admissible_after_review(state: &AskState, session: &str, delivery: &DeliveryRecord) -> bool {
    native_held(delivery).is_none() && !super::agent_pause::is_paused(state, session)
        && (!state.pauses.contains_key(session)
            || (delivery.kind == DeliveryKind::Answer && stop_answer_ready(state, session)))
}

/// Runtime adapter rechecks the daemon-owned frozen event under its session
/// input lane. This flag is never accepted from a model or owner input payload.
pub fn stop_answer_submission(state: &AskState, session: &str, generation: u64, submission: &Submission) -> anyhow::Result<bool> {
    let Some(since) = submission.view.as_ref().and_then(|v| v["data"]["stopAnswerSince"].as_str()) else { return Ok(false); };
    anyhow::ensure!(submission.source_agent.is_none() && submission.event_type == render::ANSWER_EVENT
        && submission.attempt.is_none(), "invalid_stop_answer");
    anyhow::ensure!(!super::agent_pause::is_paused(state, session), "agent_paused");
    anyhow::ensure!(state.pauses.get(session).is_none_or(|p|
        p.since == since && stop_answer_ready(state, session)), "stop_answer_superseded");
    let event = state.events.values().find(|e| e.cutex_session_id == session
        && e.native_message_id == submission.message_id && e.view == submission.view)
        .ok_or_else(|| anyhow::anyhow!("stop_answer_event_missing"))?;
    anyhow::ensure!(!event.delivery_ids.is_empty() && event.delivery_ids.iter().all(|id|
        state.deliveries.get(id).is_some_and(|d| d.kind == DeliveryKind::Answer && !d.passive
            && super::delivery::is_for(state,d,session)
            && d.state == DeliveryState::QueuedAsEvent && d.event_id.as_deref() == Some(event.event_id.as_str())
            && {let mut pending=d.clone();pending.state=DeliveryState::Pending;super::delivery::actionable(state,&pending)})), "invalid_stop_answer_deliveries");
    anyhow::ensure!(state.leases.get(session).is_some_and(|l| l.runtime_generation == generation
        && l.native_message_id == submission.message_id
        && l.holder == (LeaseHolder::Event { event_id: event.event_id.clone() })), "stop_answer_lease_changed");
    Ok(true)
}

pub(crate) fn results_admissible(state: &AskState, requester: &str) -> Option<Option<String>> {
    if (state.pauses.contains_key(requester) && !stop_answer_ready(state, requester))
        || super::agent_pause::is_paused(state, requester)
        || waiting(state, requester) || state.next_step_leases.contains_key(requester) {
        return None;
    }
    match state.leases.get(requester) {
        None => Some(None),
        Some(lease) => lease.turn_id.clone().map(Some),
    }
}

/// Whether `session` is inside an `delegation_wait` (the wait claims results).
pub fn waiting(state: &AskState, session: &str) -> bool {
    state.waits.values().any(|wait| wait.cutex_session_id == session)
}

/// The asks an event carries (in delivery order, once each).
pub(super) fn event_asks(state: &AskState, event: &EventOutboxRecord) -> Vec<String> {
    let mut asks = Vec::new();
    for delivery in event.delivery_ids.iter().filter_map(|id| state.deliveries.get(id)) {
        if !asks.contains(&delivery.ask_id) {
            asks.push(delivery.ask_id.clone());
        }
    }
    asks
}


/// Rebuild an event's native identity from its frozen payload. Only new
/// owner carries have an explicit type; legacy events keep their old rule.
pub(crate) fn event_submission(state: &AskState, event: &EventOutboxRecord, text: String) -> Submission {
    let event_type = match event.view.as_ref().and_then(|view| view["data"]["ownerCarryEventType"].as_str()) {
        Some(render::ANSWER_EVENT) => render::ANSWER_EVENT,
        Some(render::QUESTION_EVENT) => render::QUESTION_EVENT,
        _ if text.contains("## Answer") => render::ANSWER_EVENT,
        _ => render::QUESTION_EVENT,
    };
    Submission {
        delegation_source_v1: event.delegation_source_v1,
        message_id: event.native_message_id.clone(), source_agent: None,
        event_type, text, asks: event_asks(state, event), attempt: None, view: event.view.clone(),
    }
}

/// The ask a return item belongs to.
pub(super) fn return_ask_id(item: &ReturnItem) -> &str {
    match item {
        ReturnItem::Answer { ask_id, .. } | ReturnItem::Question { ask_id, .. } | ReturnItem::State { ask_id, .. } => ask_id,
    }
}

/// Which return items go into one event (input overflow §A2).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FittedReturns {
    pub event_type: &'static str,
    pub text: String,
    /// Indexes of the items in this event (each at the first level that fit).
    pub included: Vec<usize>,
    /// Fit alone, not next to the included ones: wait for the next event.
    pub deferred: Vec<usize>,
    /// Too large even alone at the deepest level: never sent as an event.
    pub unfit: Vec<usize>,
    /// Sizes of the event text.
    pub item_bytes: usize,
}

/// Fit return items into one event under `budget`: in order, each at the
/// first render level that still fits next to the ones before it.
pub fn fit_returns(
    items: &[ReturnItem],
    budget: &crate::app_server::external_input::size::Budget,
    message_id: &str,
    preview_bytes: usize,
    delegation_source_v1: bool,
) -> FittedReturns {
    use crate::app_server::external_input::size::canonical_item_bytes;
    let source = super::scheduler::choose_submission_source(None, delegation_source_v1);
    let limit = Some(budget.notice_limit());
    let is_answer = |item: &ReturnItem| matches!(item, ReturnItem::Answer { .. });
    let fits = |has_answer: bool, pieces: &[String], overlength: &[String], later: usize| {
        let (event_type, text) = render::assemble_return(has_answer, pieces, overlength, later);
        let item_bytes = canonical_item_bytes(message_id, &source, event_type, &text);
        (budget.fits(item_bytes, text.len()), event_type, text, item_bytes)
    };
    let mut fitted = FittedReturns::default();
    let mut pieces: Vec<String> = Vec::new();
    let mut overlength: Vec<String> = Vec::new();
    let mut has_answer = false;
    for (index, item) in items.iter().enumerate() {
        // Once one item needs the next turn, later results cannot pass it.
        if !fitted.deferred.is_empty() {
            fitted.deferred.push(index);
            continue;
        }
        let mut placed = false;
        for level in 0..render::RETURN_LEVELS {
            let mut trial = pieces.clone();
            trial.push(render::return_piece(item, level, preview_bytes, limit));
            let mut trial_overlength = overlength.clone();
            trial_overlength.extend(render::return_overlength_label(item, level, preview_bytes));
            // Conservative: the marker for results that may still follow.
            if fits(has_answer || is_answer(item), &trial, &trial_overlength, items.len()).0 {
                pieces = trial;
                overlength = trial_overlength;
                has_answer |= is_answer(item);
                fitted.included.push(index);
                placed = true;
                break;
            }
        }
        if !placed {
            let alone = [render::return_piece(item, render::RETURN_LEVELS - 1, preview_bytes, limit)];
            let alone_overlength = render::return_overlength_label(item, render::RETURN_LEVELS - 1, preview_bytes).into_iter().collect::<Vec<_>>();
            if fits(is_answer(item), &alone, &alone_overlength, items.len()).0 {
                fitted.deferred.push(index);
            } else {
                fitted.unfit.push(index);
            }
        }
    }
    let (_, event_type, text, item_bytes) = fits(has_answer, &pieces, &overlength, fitted.deferred.len());
    fitted.event_type = event_type;
    fitted.text = text;
    fitted.item_bytes = item_bytes;
    fitted
}

pub(crate) fn recipient_packet(session: &str, state: &AskState, deliveries: &[&DeliveryRecord],
    items: &[ReturnItem], budget: &crate::app_server::external_input::size::Budget,
    message_id: &str, preview_bytes: usize, delegation_source_v1: bool) -> FittedReturns {
    let mut fitted = fit_returns(items, budget, message_id, preview_bytes, delegation_source_v1);
    let facts: Vec<_> = fitted.included.iter().filter_map(|i|
        crate::project_agendas::result_notices::fact(state, deliveries[*i])).collect();
    let source = super::scheduler::choose_submission_source(None, delegation_source_v1);
    let size = |text: &str| crate::app_server::external_input::size::canonical_item_bytes(
        message_id, &source, fitted.event_type, text);
    let note = crate::project_agendas::result_notices::result_note(session, &facts, |note| {
        let text = format!("{}\n\n{note}", fitted.text);
        budget.fits(size(&text), text.len())
    });
    if let Ok(Some(note)) = note {
        fitted.text.push_str("\n\n");
        fitted.text.push_str(&note);
        fitted.item_bytes = size(&fitted.text);
    }
    fitted
}

/// Render one occurrence for its own position in a mixed automatic batch.
/// The receiver's ordinary result budget and overlength rendering apply.
pub fn prepare_automatic_result(
    store: &AskStore,
    state: &AskState,
    session: &str,
    delivery_id: &str,
    budget: &crate::app_server::external_input::size::Budget,
    preview_bytes: usize,
    delegation_source_v1: bool,
    now: DateTime<Utc>,
) -> anyhow::Result<Option<(crate::management::v2::automatic_input::PreparedResult, Submission)>> {
    let Some(delivery) = state.deliveries.get(delivery_id)
        .filter(|delivery| ordinary_automatic_result(state, session, delivery))
    else { return Ok(None); };
    let Some(item) = return_item(store, state, delivery) else { return Ok(None); };
    let items = [item];
    let message_id = new_id("cutex-ordered-result");
    let fitted = recipient_packet(session, state, &[delivery], &items, budget, &message_id, preview_bytes, delegation_source_v1);
    if fitted.included.is_empty() {
        if !fitted.unfit.is_empty() {
            super::pause_admission::with_state_or(store, (), |current, _| {
                if current.deliveries.get(delivery_id) == Some(delivery)
                    && ordinary_automatic_result(current, session, delivery)
                {
                    make_passive(current, session, &[delivery_id.to_owned()], vec![delivery.ask_id.clone()],
                        format!("{0}: delegation result exceeds receiver limit {1}; it remains readable with delegation_wait / agent_list",
                            super::EVENT_TOO_LARGE, budget.limit.describe()), now);
                }
            })?;
        }
        return Ok(None);
    }
    let view = super::views::results_view_with_stop_answer(
        &items,
        &|ask_id| state.asks.get(ask_id).map(|ask| &**ask),
        &|answer_id| state.answers.get(answer_id).and_then(|answer| answer.preview.clone()),
        None,
    );
    let artifact_id = store.put_artifact(
        fitted.text.as_bytes(), "text/plain; charset=utf-8", &[], None, now,
    )?;
    let prepared = crate::management::v2::automatic_input::PreparedResult {
        delegation_source_v1,
        source: delivery.clone(),
        native_message_id: message_id.clone(),
        artifact_id,
        view: view.clone(),
    };
    let submission = Submission {
        delegation_source_v1,
        message_id,
        source_agent: None,
        event_type: fitted.event_type,
        text: fitted.text,
        asks: vec![delivery.ask_id.clone()],
        attempt: None,
        view: Some(view),
    };
    Ok(Some((prepared, submission)))
}

/// An event lease whose outcome cannot be reconciled: drop the event and
/// the lease, make its results passive (never re-sent) and tell the owner.
fn settle_unreconcilable_event(
    store: &AskStore,
    session: &str,
    event_id: &str,
    delivery_ids: &[String],
    asks: Vec<String>,
    error: &str,
    now: DateTime<Utc>,
) -> anyhow::Result<()> {
    let detail = format!(
        "{}: the delivery of these results to {session} could not be confirmed ({error}); they are not re-sent and stay readable with delegation_wait / agent_list",
        super::RESULTS_OUTCOME_UNKNOWN
    );
    let settled = store.with_state(|state| {
        if state.events.remove(event_id).is_none() {
            return false;
        }
        remove_event_lease(state, session, event_id);
        make_passive_with(state, session, delivery_ids, asks, super::RESULTS_OUTCOME_UNKNOWN, detail, now);
        true
    })?;
    if settled {
        // 054 decision 3: sent, delivery unprovable → uncertain.
        super::ledger::results_unknown(&*store.shared()?, session, delivery_ids);
    }
    Ok(())
}

/// The owner settled one member while the native batch may still exist.
/// With its lease retired there is no receipt reconciliation path for its
/// siblings. Retire them atomically as passive unknowns, never as unsent work.
pub(super) fn retire_event_after_dismiss(state: &mut AskState, session: &str, event_id: &str, now: DateTime<Utc>) {
    let event = state.events.get(event_id).filter(|event| event.cutex_session_id == session).cloned();
    remove_event_lease(state, session, event_id);
    let Some(event) = event else { return; };
    let siblings: Vec<String> = event.delivery_ids.iter().filter(|id| state.deliveries.get(*id).is_some_and(|d|
        d.state == DeliveryState::QueuedAsEvent && d.event_id.as_deref() == Some(event_id)))
        .cloned().collect();
    let asks = event_asks(state, &event);
    state.events.remove(event_id);
    if siblings.is_empty() { return; }
    make_passive_with(state, session, &siblings, asks, super::RESULTS_OUTCOME_UNKNOWN,
        "native batch retired after owner dismissal; remaining results have unconfirmed delivery".into(), now);
    for id in siblings {
        state.deliveries.get_mut(&id).expect("selected sibling").settled_by = Some(super::RESULTS_OUTCOME_UNKNOWN.into());
    }
}

/// Results that can never be sent as an event: passive (delegation_wait
/// and agent_list still return them), and the owner is told once.
fn make_passive(
    state: &mut AskState,
    requester: &str,
    delivery_ids: &[String],
    asks: Vec<String>,
    detail: String,
    now: DateTime<Utc>,
) {
    make_passive_with(state, requester, delivery_ids, asks, super::EVENT_TOO_LARGE, detail, now);
}

#[allow(clippy::too_many_arguments)]
fn make_passive_with(
    state: &mut AskState,
    requester: &str,
    delivery_ids: &[String],
    asks: Vec<String>,
    code: &str,
    detail: String,
    now: DateTime<Utc>,
) {
    for id in delivery_ids {
        if let Some(delivery) = state.deliveries.get_mut(id) {
            if matches!(delivery.state, DeliveryState::Pending | DeliveryState::QueuedAsEvent) {
                delivery.state = DeliveryState::Pending;
                delivery.event_id = None;
                delivery.passive = true;
                delivery.updated_at = now_rfc3339(now);
            }
        }
    }
    state.notice(
        super::scheduler::DELIVERY_FAILED_EVENT,
        vec![crate::management::v2::services::HOST_EVENT_SESSION_ID.to_string()],
        json!({
            "code": code,
            "kind": "results",
            "askIds": asks,
            "target": requester,
            "targetName": Value::Null,
            "requester": requester,
            "detail": detail,
        }),
    );
}

/// Take deliveries out of an event before it is submitted (they stay
/// pending for the next one).
fn detach_from_event(state: &mut AskState, event_id: &str, delivery_ids: &[String], now: DateTime<Utc>) {
    if let Some(event) = state.events.get_mut(event_id) {
        event.delivery_ids.retain(|id| !delivery_ids.contains(id));
    }
    for id in delivery_ids {
        if let Some(delivery) = state.deliveries.get_mut(id) {
            if delivery.state == DeliveryState::QueuedAsEvent {
                delivery.state = DeliveryState::Pending;
                delivery.event_id = None;
                delivery.updated_at = now_rfc3339(now);
            }
        }
    }
}

/// Legacy path for runtimes lacking `ownerInputCarries: 1`.
/// Stage the idle owner's results as one passive native input. The caller holds
/// the session input lane through staging and owner turn/start. Reserving the
/// original deliveries before sending prevents the scheduler racing a second
/// exclusive result turn. Acceptance is not acknowledgement: the ordinary event
/// reconciler waits for the native consuming-turn receipt.
pub fn stage_owner_results(
    store: &AskStore, session: &str, generation: u64,
    delegation_source_v1: bool,
    settings: crate::config::documents::DocumentSettings,
    now: DateTime<Utc>, submit: impl FnOnce(&Submission) -> anyhow::Result<()>,
) -> anyhow::Result<bool> {
    let state = store.shared()?;
    if state.leases.contains_key(session) || state.next_step_leases.contains_key(session)
        || state.pauses.contains_key(session) || super::agent_pause::is_paused(&state, session)
        || super::control::stop_held(&state, session) || waiting(&state, session) { return Ok(false); }
    let ids = super::delivery::in_creation_order(&state, state.deliveries.values()
        .filter(|d| !d.passive && !super::continuation::stall::is_stall(d) && super::delivery::actionable(&state, d) && super::delivery::is_for(&state, d, session))
        .map(|d| d.delivery_id.clone()).collect());
    let pairs: Vec<_> = ids.iter().filter_map(|id| state.deliveries.get(id))
        .filter_map(|d| return_item(store, &state, d).map(|item| (d.delivery_id.clone(), item))).collect();
    if pairs.is_empty() { return Ok(false); }
    let message_id = new_id(OWNER_NOTE_PREFIX);
    let items: Vec<_> = pairs.iter().map(|(_, item)| item.clone()).collect();
    let budget = crate::app_server::external_input::size::ReceiverLimit::RawText(
        crate::app_server::external_input::size::TRANSPORT_TEXT_MAX as u64).budget(settings.margin_percent);
    let deliveries: Vec<_> = pairs.iter().map(|(id, _)| &state.deliveries[id]).collect();
    let fitted = recipient_packet(session, &state, &deliveries, &items, &budget, &message_id, settings.preview_bytes as usize, delegation_source_v1);
    // Preserve overflow policy and FIFO rather than silently dropping rows.
    if !fitted.deferred.is_empty() || !fitted.unfit.is_empty() { return Ok(false); }
    let view = super::views::results_view(&items,
        &|id| state.asks.get(id).map(|ask| &**ask),
        &|id| state.answers.get(id).and_then(|a| a.preview.clone()));
    let artifact = store.put_artifact(fitted.text.as_bytes(), "text/plain; charset=utf-8", &[], None, now)?;
    let reserved = super::pause_admission::try_result_reservation(store, |state| {
        if state.leases.contains_key(session) || state.next_step_leases.contains_key(session)
            || state.pauses.contains_key(session) || super::agent_pause::is_paused(state, session)
            || super::control::stop_held(state, session) || waiting(state, session) { return None; }
        if !pairs.iter().all(|(id, _)| state.deliveries.get(id).is_some_and(|d|
            !d.passive && super::delivery::actionable(state, d) && super::delivery::is_for(state, d, session))) {
            return None;
        }
        let event_id = super::delivery::coalesce_selected_into_event(state, session, &message_id,
            pairs.iter().map(|(id, _)| id.clone()).collect(), now)?;
        let event = state.events.get_mut(&event_id).expect("reserved event");
        event.delegation_source_v1 = delegation_source_v1;
        event.event_artifact = Some(artifact);
        event.view = Some(view.clone());
        let asks = event_asks(state, &state.events[&event_id]);
        state.next_step_leases.insert(session.into(), AdmissionLease {
              cutex_session_id: session.into(), holder: LeaseHolder::Event { event_id: event_id.clone() },
            native_message_id: message_id.clone(), runtime_generation: generation,
            turn_id: None, since: now_rfc3339(now),
        });
          Some((asks,event_id))
    })?;
      let Some((asks,event_id)) = reserved else { return Ok(false); };
      if !unsent_event_open(store,session,&event_id)? {
          store.with_state(|state|{super::delivery::release_event(state,&event_id,now);remove_event_lease(state,session,&event_id);})?;
          return Ok(false);
      }
    // Even an indeterminate RPC retains this exact identity, never replays.
    let submitted = submit(&Submission { delegation_source_v1, message_id: message_id.clone(), source_agent: None, event_type: fitted.event_type,
        text: fitted.text, asks, attempt: None, view: Some(view) });
    // Native IO was attempted either way: `sending` until the receipt.
    let ids: Vec<String> = pairs.iter().map(|(id, _)| id.clone()).collect();
    super::ledger::results_submitted(&state, session, &ids, &event_id, &message_id, None, false);
    submitted?;
    Ok(true)
}

// Same existing aggregate budget and degradation policy, applied inside the
// final result reservation rather than opening a nested AskStore transaction.
pub(crate) fn reserve_result_turn(state:&mut AskState,key:&str,requester:&str,limit:usize,now:DateTime<Utc>)->bool {
    if super::budget::auto_turns_last_hour(state,key,now)>=limit {
        let degraded=super::delivery::degrade_to_passive(state,requester,now);
        if degraded>0 {state.notice("cutex/ask/budgetExceeded",vec![crate::management::v2::services::HOST_EVENT_SESSION_ID.into(),requester.into()],json!({"budget":"autoTurnsPerHour","key":key,"limit":limit,"requester":requester,"degradedToPassive":degraded}));}
        return false;
    }
    let times=state.auto_turns.entry(key.into()).or_default();
    let since=now-chrono::Duration::hours(1);
    times.retain(|t|super::parse_time(t).is_some_and(|t|t>=since));
    times.push(now_rfc3339(now));true
}

pub(crate) fn refund_result_turn(state:&mut AskState,key:&str,now:DateTime<Utc>) {
    // Aggregate multiset: remove exactly one charge at this reservation's
    // timestamp. Equal timestamps are interchangeable; never clear the key.
    if let Some(times)=state.auto_turns.get_mut(key) {
        if let Some(i)=times.iter().rposition(|t|*t==now_rfc3339(now)){times.remove(i);}
        if times.is_empty(){state.auto_turns.remove(key);}
    }
}

fn unsent_event_open(store:&AskStore,session:&str,event_id:&str)->anyhow::Result<bool> {
    // This is used only before the first native submit, never to release an
    // event whose native outcome is unknown. Receipt recovery remains ungated.
    let (ids, stopped) = store.project_snapshot(|state| (
        state.events.get(event_id).map(|event| event.delivery_ids.clone()).unwrap_or_default(),
        state.pauses.contains_key(session),
    ))?;
    if crate::management::v2::input_disposal::check(session,ids.iter().map(String::as_str)).is_err() {return Ok(false);}
    let held = store.project_snapshot(|state| -> anyhow::Result<bool> {
        for id in &ids {
            let Some(delivery) = state.deliveries.get(id) else { return Ok(true) };
            if delivery.state != DeliveryState::QueuedAsEvent || delivery.event_id.as_deref() != Some(event_id)
                || crate::management::v2::incoming_review::hold_proven_unsent_delivery(state, session, delivery)?
            {
                return Ok(true);
            }
        }
        Ok(false)
    })??;
    if held {
        // The caller retires the unsent carrier and puts untouched members
        // back in order. The source guard retains only matched logical ids.
        return Ok(false);
    }
    let host=super::routing_policy::integration::local_host_id();
    let check = || store.try_authorized_snapshot(|state, roster| {
        let Some(event) = state.events.get(event_id) else { return false };
        // The review probe covers exactly these frozen delivery identities.
        if event.delivery_ids != ids || super::pause_admission::is_paused_in(state, roster, session) {
            return false;
        }
        if let Some(pause) = state.pauses.get(session) {
            if !stopped || !stop_answer_ready(state, session)
                || event.view.as_ref().and_then(|v| v["data"]["stopAnswerSince"].as_str()) != Some(pause.since.as_str())
                || !ids.iter().all(|id| state.deliveries.get(id).is_some_and(|d| admissible_after_review(state, session, d)))
            {
                return false;
            }
        }
        state.leases.get(session).into_iter().chain(state.next_step_leases.get(session))
            .any(|lease| matches!(&lease.holder, LeaseHolder::Event { event_id: id } if id == event_id))
            && ids.iter().all(|id| state.deliveries.get(id).is_some_and(|d| {
                !d.passive && d.state == DeliveryState::QueuedAsEvent && d.delivery_id == *id
                    && d.event_id.as_deref() == Some(event_id)
                    && super::delivery::is_for(state, d, session)
                    && !super::lineage::stopped_parent(state, &host, &d.ask_id)
                    && { let mut pending = d.clone(); pending.state = DeliveryState::Pending; super::delivery::actionable(state, &pending) }
            }))
    }).map(|open| open == Some(true));
    if stopped {
        crate::management::v2::incoming_review::Store::open_default()?.with_visible_event(session, &ids, check)
    } else {
        check()
    }
}

fn same_event_reservation(state: &AskState, snapshot: &AskState, lease: &AdmissionLease, event: &EventOutboxRecord) -> bool {
    state.leases.get(&lease.cutex_session_id).into_iter()
        .chain(state.next_step_leases.get(&lease.cutex_session_id))
        .any(|current| current == lease)
        && state.events.get(&event.event_id) == Some(event)
        && !event.acknowledged
        && event.native_message_id == lease.native_message_id
        && event.cutex_session_id == lease.cutex_session_id
        && event.delivery_ids.iter().all(|id| state.deliveries.get(id).is_some_and(|d|
            Some(d) == snapshot.deliveries.get(id)
                && d.state == DeliveryState::QueuedAsEvent && d.event_id.as_deref() == Some(event.event_id.as_str())))
}

/// Internal status emitted only after proving the original carrier failed.
/// It is not a context receipt, even though its original turn is known.
pub const OWNER_CARRY_CONTEXT_UNCONFIRMED: &str = "owner_carry_context_unconfirmed";

fn abandon_owner_event(store: &AskStore, snapshot: &AskState, lease: &AdmissionLease,
    event: &EventOutboxRecord, now: DateTime<Utc>) -> anyhow::Result<bool> {
    store.with_state(|current| {
        if !same_event_reservation(current, snapshot, lease, event) { return false; }
        current.events.remove(&event.event_id);
        remove_event_lease(current, &lease.cutex_session_id, &event.event_id);
        make_passive_with(current, &lease.cutex_session_id, &event.delivery_ids, event_asks(snapshot,event),
            super::RESULTS_OUTCOME_UNKNOWN, "owner carry ended or runtime lost; context unconfirmed".into(), now);
        true
    })
}

/// Admit coalesced ANSWER/QUESTION events for idle requesters (§5.7).
pub fn admit_events(
    world: &dyn SchedulerWorld,
    runtime: &dyn AskRuntime,
    store: &AskStore,
    report: &mut TickReport,
    now: DateTime<Utc>,
) -> anyhow::Result<()> {
    admit_events_in_scope(world, runtime, store, report, now, None)
}

pub(super) struct MaintenanceScope<'a> {
    pub recipient: &'a str,
    pub delivery_id: &'a str,
    pub generation: u64,
}

pub(super) fn admit_events_in_scope(
    world: &dyn SchedulerWorld,
    runtime: &dyn AskRuntime,
    store: &AskStore,
    report: &mut TickReport,
    now: DateTime<Utc>,
    scope: Option<MaintenanceScope<'_>>,
) -> anyhow::Result<()> {
    let state = if scope.is_none() {
        reconcile_native_held(runtime, store, now)?
    } else { store.shared()? };
    let reconcile = !state.next_step_leases.is_empty()
        || state.leases.values().any(|lease| matches!(lease.holder, LeaseHolder::Event { .. }));
    let pending = (!reconcile).then(||super::delivery::requesters_with_pending(&state));
    if pending.as_ref().is_some_and(Vec::is_empty) {return Ok(());}
    let directory = world.directory().ok();
    let limits = world.limits();
    // The busy wait (a config read) only when needed.
    let busy_wait_cell = std::cell::OnceCell::new();
    let busy_wait = || *busy_wait_cell.get_or_init(|| world.results_busy_wait());
    // Reconcile event leases whose submit outcome is unknown, and next-step
    // events not read yet (holding the slot, or beside a running turn's
    // lease).
    let in_flight = state.leases.values().map(|lease| (lease, true)).chain(state.next_step_leases.values().map(|lease| (lease, false)));
    for (lease, in_slot) in in_flight {
        let LeaseHolder::Event { event_id } = &lease.holder else {
            continue;
        };
        if lease.turn_id.is_some() {
            continue;
        }
        let Some(event) = state.events.get(event_id) else {
            continue;
        };
        if scope.as_ref().is_some_and(|scope| {
            lease.cutex_session_id != scope.recipient
                || !event.delivery_ids.iter().any(|id| id == scope.delivery_id)
        }) {
            continue;
        }
        if event.automatic_batch_id.is_some() {
            continue;
        }
        let next_step = is_next_step_event(&event.native_message_id);
        if !in_slot && !next_step {
            continue; // never written: only next-step events go beside a lease
        }
        let mut reconcile_generation = lease.runtime_generation;
        if next_step {
            // Volatile admission can be released after restart. Durable
            // Claude inboxes reconcile the existing key on the new generation.
            let target = runtime.target_status(&lease.cutex_session_id);
            if target.online && target.runtime_generation != lease.runtime_generation {
                if is_owner_note(&event.native_message_id) {
                    // Owner envelopes are occurrence-bound. Reconcile their
                    // original durable evidence, never a replacement's claim.
                } else if runtime.durable_next_step(&lease.cutex_session_id) {
                    reconcile_generation = target.runtime_generation;
                } else {
                    let (session, event_id) = (lease.cutex_session_id.clone(), event_id.clone());
                    // Taken by the lost runtime: not proven read (054 §2.12).
                    super::ledger::results_returned(&state, &session, &event.delivery_ids);
                    let freed = store.with_state(|state| {
                        // Unknown at native: never resent to a new controller (044).
                        super::delivery::release_event_unknown(state, &event_id, now);
                        remove_event_lease(state, &session, &event_id);
                        !state.leases.contains_key(&session)
                    })?;
                    forget_next_step(&event_id);
                    if freed {
                        report.released.push(session);
                    }
                    continue;
                }
            }
        }
        let owner_carry = event.delivery_ids.iter().any(|id|
            state.deliveries.get(id).is_some_and(|d| d.owner_input_id.is_some()));
        let Some(text) = event
            .event_artifact
            .as_deref()
            .and_then(|artifact| store.read_artifact(artifact, None).ok().flatten())
            .map(|(_, bytes)| String::from_utf8_lossy(&bytes).into_owned())
        else {
            if owner_carry && runtime.target_status(&lease.cutex_session_id).runtime_generation > lease.runtime_generation
                && abandon_owner_event(store,&state,lease,event,now)? {
                forget_next_step(event_id);
                forget_unavailable(event_id);
                report.released.push(lease.cutex_session_id.clone());
            }
            continue;
        };
        let submission = event_submission(&state, event, text);
        let session = lease.cutex_session_id.clone();
        let event_id = event_id.clone();
        let status = runtime.message_status(&session, reconcile_generation, &submission);
        if owner_carry && runtime.target_status(&session).runtime_generation > lease.runtime_generation
            && !matches!(status, NativeMessageStatus::Persisted { .. }) {
            // A lost occurrence cannot finish its owner RPC. Missing evidence
            // is uncertainty, not permission to deliver the text again.
            let settled = abandon_owner_event(store,&state,lease,event,now)?;
            if settled {
                forget_next_step(&event_id);
                forget_unavailable(&event_id);
                report.released.push(session.clone());
            }
            continue;
        }
        if owner_carry && matches!(&status, NativeMessageStatus::Held { reason, turn_id: Some(_) }
            if reason == OWNER_CARRY_CONTEXT_UNCONFIRMED) {
            let lane = runtime.result_admission_lane(&session)?;
            let reservation = lane.as_ref().map(|lane| lane.try_lock());
            if matches!(reservation, Some(Err(_))) { continue; }
            if abandon_owner_event(store, &state, lease, event, now)? {
                forget_next_step(&event_id);
                forget_unavailable(&event_id);
                report.released.push(session.clone());
            }
            continue;
        }
        // 057 §6: its carrier steer proven never read, the runtime gave it
        // back. The owner's lane is free: no send of this owner is under way.
        if owner_carry && !matches!(status, NativeMessageStatus::Persisted { .. } | NativeMessageStatus::Held { turn_id: Some(_), .. }) {
            let lane = runtime.result_admission_lane(&session)?;
            let reservation = lane.as_ref().map(|lane| lane.try_lock());
            let owner = event.delivery_ids.iter().find_map(|id| state.deliveries.get(id).and_then(|d| d.owner_input_id.clone()));
            if let Some(owner) = owner.filter(|_| !matches!(reservation, Some(Err(_)))
                && runtime.return_owner_carry(&session, reconcile_generation, &submission)) {
                if super::owner_carries::release_owner_results(store, &session, &owner, now)? {
                    super::ledger::results_returned_unread(&state, &session, &event.delivery_ids);
                    forget_next_step(&event_id);
                    forget_unavailable(&event_id);
                    if !store.shared()?.leases.contains_key(&session) {
                        report.released.push(session.clone());
                    }
                    continue;
                }
            }
        }
        match status {
            // The atomic request can still be in flight when a status query
            // says absent. Only its submitting lane can prove it unsent.
            NativeMessageStatus::Absent | NativeMessageStatus::Unavailable(_)
                | NativeMessageStatus::Held { turn_id: None, .. } if owner_carry => {},
            NativeMessageStatus::Persisted { turn_id } | NativeMessageStatus::Held { turn_id: Some(turn_id), .. } => {
                let rows = result_rows(&state, &event.delivery_ids, now);
                let freed = store.with_state(|current| {
                    if !same_event_reservation(current, &state, lease, event) { return None; }
                    super::delivery::acknowledge_event(current, &event_id, &turn_id, now);
                    if next_step {
                        // Read inside a turn the event did not start:
                        // nothing to hold the requester's admission for (a
                        // running turn's own lease beside it stays).
                        remove_event_lease(current, &session, &event_id);
                    } else if let Some(lease) = current.leases.get_mut(&session) {
                        lease.turn_id = Some(turn_id.clone());
                    }
                    Some(!current.leases.contains_key(&session))
                })?;
                let Some(freed) = freed else { continue; };
                let path = if next_step { next_step_path(&event_id, &turn_id) } else { exclusive_path(&session) };
                log_results(&rows, &event.native_message_id, &session, busy_wait(), path, &turn_id, now);
                if next_step && freed {
                    report.released.push(session.clone());
                }
            }
            NativeMessageStatus::Absent => {
                // Native IO was made and native says it has nothing:
                // `waiting{returned}`, resent automatically (decision 3).
                super::ledger::results_returned(&state, &session, &event.delivery_ids);
                let freed = store.with_state(|state| {
                    super::delivery::release_event(state, &event_id, now);
                    remove_event_lease(state, &session, &event_id);
                    !state.leases.contains_key(&session)
                })?;
                if next_step {
                    forget_next_step(&event_id);
                }
                forget_unavailable(&event_id);
                if freed {
                    report.released.push(session.clone());
                }
            }
            NativeMessageStatus::Pending => forget_unavailable(&event_id),
            // The outcome cannot be reconciled (status query failing, a
            // lost submit the runtime does not know, a receipt binding
            // mismatch, a terminal receipt without a turn). Re-sending could
            // deliver twice, so once this lasted the whole grace the results
            // become passive (delegation_wait / agent_list still return them),
            // the owner is told once, and the requester's admission is freed.
            NativeMessageStatus::Unavailable(error) => {
                if unavailable_past_grace(&event_id, now) {
                    settle_unreconcilable_event(store, &session, &event_id, &event.delivery_ids, submission.asks.clone(), &error, now)?;
                    forget_next_step(&event_id);
                    if in_slot {
                        report.released.push(session.clone());
                    }
                }
            }
            NativeMessageStatus::Held { reason, turn_id: None } if event.view.as_ref().is_some_and(|v|v["data"]["stopAnswerSince"].is_string()) => {
                let keys=event_asks(&state,event);
                let records:Vec<&str>=keys.iter().map(String::as_str).collect();
                store.with_records(&records,|current| {
                    if !same_event_reservation(current,&state,lease,event) { return; }
                    // Keep the exact outbox/native identity and unread members,
                    // but no executing turn owns the receiver's admission slot.
                    record_native_held(current,&session,&event_id,&reason,now);
                })?;
                forget_next_step(&event_id);
                if in_slot { report.released.push(session.clone()); }
            }
            NativeMessageStatus::Held { reason, turn_id: None } => {
                settle_unreconcilable_event(store, &session, &event_id, &event.delivery_ids, submission.asks.clone(), &reason, now)?;
                forget_next_step(&event_id);
                if in_slot {
                    report.released.push(session.clone());
                }
            }
        }
    }
    let requesters = match pending {
        Some(pending)=>pending,
        None=>super::delivery::requesters_with_pending(&*store.shared()?),
    };
    for requester in requesters {
        if scope.as_ref().is_some_and(|scope| requester != scope.recipient) {
            continue;
        }
        // Reserve before freezing an outbox event, not only at native submit.
        // Owner submit uses this same reentrant lane through staging/start.
        // A queued owner must not see a half-reserved result-only turn.
        let lane = runtime.result_admission_lane(&requester)?;
        let _reservation = match lane.as_ref().map(|lane| lane.try_lock()) {
            Some(Ok(reservation)) => Some(reservation),
            Some(Err(_)) => {
                report.result_waits.insert(requester.clone(), "admissionLaneBusy".into());
                continue;
            }
            None => None,
        };
        let status = runtime.target_status(&requester);
        let ready = (status.online && runtime.supports_stop_answer(&requester, status.runtime_generation)).then_some(status.runtime_generation);
        store.record_stop_answer_capability(&requester,status.runtime_generation,ready)?;
        let state = store.shared()?;
        // `held_turn`: the running turn whose lease the results go beside.
        let Some(held_turn) = results_admissible(&state, &requester) else {
            report.result_waits.insert(requester.clone(), "admissionHeld".into());
            continue;
        };
        let status = runtime.target_status(&requester);
        if scope.as_ref().is_some_and(|scope| status.runtime_generation != scope.generation) {
            continue;
        }
        if !status.online && status.reconnectable && scope.is_none() {
            // A live runtime another cutex process started: reconnect (never
            // launch) and deliver on a later tick.
            if let Err(error) = runtime.reconnect(&requester) {
                eprintln!("delegation: reconnect of {requester} failed: {error:#}");
            }
            continue;
        }
        if !status.online || status.plan_mode || !status.exclusive_admission {
            report.result_waits.insert(requester.clone(), if !status.online { "runtimeDown" }
                else if status.plan_mode { "planMode" } else { "runtimeUnsupported" }.into());
            continue;
        }
        let ordered = scope.is_none() && runtime.ordered_automatic_inputs(&requester, status.runtime_generation);
        // A Stop exception starts a separate result turn. It must never steer
        // into another input or carry QUESTION/STATE items beside that turn.
        if stop_answer_ready(&state,&requester) && status.active_turn_id.is_some() { continue; }
        // A leased requester only beside the very turn its lease holds (a
        // lease of a turn that already ended waits for its release).
        if held_turn.is_some() && status.active_turn_id != held_turn {
            continue;
        }
        // r217h2: a busy requester waits for its turn to end (then its own
        // exclusive turn, as before). Once its oldest result has been
        // pending the busy wait, a runtime that takes `soon` reads them at
        // its next step instead. Owner input queued behind the busy turn does
        // not hold them back (they start no turn of their own).
        let next_step = if status.active_turn_id.is_some() {
            note_waited_busy(&requester);
            // A delegation the owner refused in review is due at once (023
            // Q3): the requester only learns its request will not run.
            let due = state.deliveries.values().any(|delivery|
                super::delivery::is_gate_notice(delivery)
                    && super::delivery::is_for(&state, delivery, &requester)
                    && super::delivery::actionable(&state, delivery))
                || pending_review_refusal(&state, &requester)
                || busy_wait().is_some_and(|wait| {
                    oldest_pending(&state, &requester)
                        .is_some_and(|since| (now - since).to_std().unwrap_or_default() >= wait)
                });
            if !due || !runtime.takes_next_step(&requester, status.runtime_generation) {
                report.result_waits.insert(requester.clone(), if !due { "busyWait" } else { "nextStepUnsupported" }.into());
                continue;
            }
            true
        } else {
            // Owner input must never queue behind a result quiet window.
            // Existing numbered work flushes this batch before its own turn.
            let would_hold = runtime.result_window_context(&requester).is_some_and(|context| {
                super::result_coalescing::hold(&state, &requester, context, world.result_coalescing(), now)
            });
            if super::result_coalescing::hold_unless_numbered_input(would_hold, || {
                let admission = store.queue_repository()?.numbered_admission_with_state(&requester, &state)?;
                Ok(admission.items.iter().any(|item| item.state == "waiting" && item.hold.is_none()))
            })? {
                report.result_waits.insert(requester.clone(), "resultCoalescing".into());
                continue;
            }
            // Owner decision 1 (switch on): an idle agent takes the owner's
            // waiting message before results, like ride-alongs (admission.rs
            // delivery_may_start_first).
            if crate::management::v2::admission::owner_first(&requester)
                && !crate::management::v2::admission::owner_priority(&requester)
            {
                let admission = store.queue_repository()?.numbered_admission_with_state(&requester, &state)?;
                if admission.items.iter().find(|item| item.state == "waiting").is_some_and(|item| item.kind == "owner") {
                    report.result_waits.insert(requester.clone(), "ownerPriority".into());
                    continue;
                }
            }
            if crate::management::v2::admission::owner_priority(&requester) {
                let admission = store.queue_repository()?.numbered_admission_with_state(&requester, &state)?;
                if admission.items.iter().any(|item| item.kind == "owner" && item.state == "waiting") {
                    report.result_waits.insert(requester.clone(), "ownerPriority".into());
                    continue;
                }
                crate::management::v2::admission::owner_started(&requester);
            }
            false
        };
        let key = directory
            .as_ref()
            .map(|directory| super::directory::domain_label(&directory.domain(&requester)))
            .unwrap_or_else(|| format!("agent:{requester}"));
        let message_id = new_id(if next_step { NEXT_STEP_EVENT_PREFIX } else { "cutex-ask-event" });
        // Fit from a read snapshot. Freeze, budget and lease are one final
        // transaction; a Deferred preflight cannot consume any of them.
        let ids=super::delivery::in_creation_order(&state,state.deliveries.values()
            .filter(|d|super::delivery::actionable(&state,d)&&!d.passive&&super::delivery::is_for(&state,d,&requester))
            .map(|d|d.delivery_id.clone()).collect());
        let pairs: Vec<(String, ReturnItem)> = ids
            .iter()
            .filter(|id| scope.as_ref().is_none_or(|scope| id.as_str() == scope.delivery_id))
            .filter_map(|id| state.deliveries.get(id))
            .filter(|delivery| delivery_admissible(&state, &requester, delivery))
            .filter(|delivery| !ordered || !ordinary_automatic_result(&state, &requester, delivery))
            .filter_map(|delivery| return_item(store, &state, delivery).map(|item| (delivery.delivery_id.clone(), item)))
            .collect();
        let all_items: Vec<ReturnItem> = pairs.iter().map(|(_, item)| item.clone()).collect();
        if all_items.is_empty() { continue; }
        let settings = world.documents();
        let budget = status.receiver_limit.budget(settings.margin_percent);
        let delegation_source_v1 = runtime.supports_delegation_source(&requester, status.runtime_generation);
        let deliveries: Vec<_> = pairs.iter().map(|(id, _)| &state.deliveries[id]).collect();
        let fitted = recipient_packet(&requester, &state, &deliveries, &all_items, &budget, &message_id, settings.preview_bytes as usize, delegation_source_v1);
        let ids_of = |indexes: &[usize]| -> Vec<String> { indexes.iter().map(|index| pairs[*index].0.clone()).collect() };
        let unfit=ids_of(&fitted.unfit);
        let items: Vec<ReturnItem> = fitted.included.iter().map(|index| all_items[*index].clone()).collect();
        let (event_type, text) = (fitted.event_type, fitted.text);
        let stop_since = stop_answer_ready(&state,&requester).then(||state.pauses[&requester].since.as_str());
        let results_view = super::views::results_view_with_stop_answer(
            &items,
            &|id| state.asks.get(id).map(|ask| &**ask),
            &|answer_id| state.answers.get(answer_id).and_then(|answer| answer.preview.clone()),
            stop_since,
        );
        let artifact = store.put_artifact(text.as_bytes(), "text/plain; charset=utf-8", &[], None, now)?;
        let selected=ids_of(&fitted.included);
        let expected=&state;
        let mut budget_held=false;
        let mut degraded=false;
        let taken = super::pause_admission::with_state_or(store,None, |state, _| {
            if results_admissible(state,&requester).as_ref()!=Some(&held_turn)
                || !pairs.iter().all(|(id,_)| state.deliveries.get(id)==expected.deliveries.get(id)
                    && state.deliveries.get(id).is_some_and(|d|delivery_admissible(state,&requester,d)&&super::delivery::actionable(state,d)&&!d.passive&&super::delivery::is_for(state,d,&requester)
                        && (!ordered || !ordinary_automatic_result(state,&requester,d))))
            {
                return None;
            }
            if !unfit.is_empty() {
                let unfit_asks=fitted.unfit.iter().map(|i|return_ask_id(&pairs[*i].1).to_string()).collect();
                make_passive(state,&requester,&unfit,unfit_asks,format!("{}: {} delegation results exceed receiver limit {}; they remain readable with delegation_wait / agent_list",super::EVENT_TOO_LARGE,unfit.len(),budget.limit.describe()),now);
                degraded=true;
            }
            if selected.is_empty(){return None;}
            if !reserve_result_turn(state,&key,&requester,limits.auto_turns_per_hour,now){budget_held=true;return None;}
            let Some(event_id)=super::delivery::coalesce_selected_into_event(state,&requester,&message_id,selected.clone(),now) else {refund_result_turn(state,&key,now);return None;};
            let event=state.events.get_mut(&event_id).expect("reserved event");
            event.delegation_source_v1 = delegation_source_v1;
            event.event_artifact=Some(artifact.clone());event.view=Some(results_view.clone());
            let event=event.clone();
            let lease = AdmissionLease {
                cutex_session_id: requester.clone(),
                holder: LeaseHolder::Event { event_id },
                native_message_id: message_id.clone(),
                runtime_generation: status.runtime_generation,
                turn_id: None,
                since: now_rfc3339(now),
            };
            // Beside the running turn's lease, which stays untouched.
            let slot = if held_turn.is_some() { &mut state.next_step_leases } else { &mut state.leases };
            slot.insert(requester.clone(), lease);
            Some(event)
        })?;
        if budget_held {report.result_waits.insert(requester.clone(),"autoTurnBudgetPassive".into());report.degraded.push(requester.clone());}
        if degraded {report.degraded.push(requester.clone());}
        let Some(event)=taken else {continue;};
        let event_id=event.event_id.clone();
        if !unsent_event_open(store,&requester,&event_id)? {
            store.with_state(|state|{super::delivery::release_event(state,&event_id,now);remove_event_lease(state,&requester,&event_id);refund_result_turn(state,&key,now);})?;
            continue;
        }
        let submission = Submission {
            delegation_source_v1,
            message_id,
            source_agent: None,
            event_type,
            text,
            asks: event_asks(&state, &event),
            attempt: None,
            view: Some(results_view),
        };
        let prepared_turn = (!next_step).then(|| crate::management::v2::admission::prepare_turn(&requester, "delivery", None));
        let outcome = if next_step {
            runtime.steer_note(&requester, status.runtime_generation, &submission)
        } else {
            runtime.submit_exclusive(&requester, status.runtime_generation, &submission)
        };
        if matches!(outcome, SubmitOutcome::Started { .. } | SubmitOutcome::Uncertain(_)) {
            if let Some(prepared) = prepared_turn { prepared.submitted(); }
        }
        // 054 §2.9 / invariant 7: `sending` only once native IO was made
        // (started or outcome unknown); a refusal before it (authority busy,
        // paused, gate closed, unsupported) leaves the items `waiting`.
        match &outcome {
            SubmitOutcome::Started { turn_id } => {
                super::ledger::results_submitted(&state, &requester, &event.delivery_ids, &event_id, &submission.message_id, Some(turn_id), !next_step);
            }
            SubmitOutcome::Uncertain(_) => {
                super::ledger::results_submitted(&state, &requester, &event.delivery_ids, &event_id, &submission.message_id, None, !next_step)
            }
            _ => {}
        }
        let text_bytes = submission.text.len();
        let rows = result_rows(&state, &event.delivery_ids, now);
        if next_step && matches!(outcome, SubmitOutcome::Started { .. }) {
            note_sent_into(&event_id, status.active_turn_id.as_deref(), &requester);
        }
        let started = store.with_state(|state| match outcome {
            SubmitOutcome::Held { reason } => {
                record_native_held(state,&requester,&event_id,&reason,now);
                report.released.push(requester.clone());
                None
            },
            // Accepted, not read yet: acknowledged (and the lease, which has
            // no turn, released) once the receipt shows it read (above).
            SubmitOutcome::Started { .. } if next_step => {
                report.events.push(event_id.clone());
                None
            }
            SubmitOutcome::Started { turn_id } => {
                super::delivery::acknowledge_event(state, &event_id, &turn_id, now);
                if let Some(lease) = state.leases.get_mut(&requester) {
                    lease.turn_id = Some(turn_id.clone());
                }
                report.events.push(event_id.clone());
                Some(turn_id)
            }
            SubmitOutcome::Uncertain(_) => None,
            SubmitOutcome::Busy { reason } => {
                if reason=="authority_busy"||reason=="agent_paused" {refund_result_turn(state,&key,now);}
                super::delivery::release_event(state, &event_id, now);
                remove_event_lease(state, &requester, &event_id);
                if reason == super::control::NATIVE_GATE_CLOSED {
                    super::control::runtime_gate_pause(state, &requester, status.runtime_generation, now);
                }
                None
            }
            SubmitOutcome::Unsupported(_) | SubmitOutcome::Refused(_) => {
                super::delivery::release_event(state, &event_id, now);
                remove_event_lease(state, &requester, &event_id);
                None
            }
            SubmitOutcome::TooLarge { item_bytes, limit } => {
                // The same results would be refused again: never re-sent as
                // an event. They stay pending as passive items (delegation_wait
                // and agent_list return them), and the owner is told once.
                let delivery_ids = event.delivery_ids.clone();
                super::delivery::release_event(state, &event_id, now);
                remove_event_lease(state, &requester, &event_id);
                let detail = format!(
                    "{}; the results stay readable with delegation_wait / agent_list",
                    super::scheduler::too_large_detail("delegation results", text_bytes, item_bytes, limit, &requester)
                );
                make_passive(state, &requester, &delivery_ids, submission.asks.clone(), detail, now);
                report.degraded.push(requester.clone());
                None
            }
        })?;
        if let Some(turn_id) = started {
            log_results(&rows, &submission.message_id, &requester, busy_wait(), exclusive_path(&requester), &turn_id, now);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::asks::scheduler::tests::{finish_turn, world, FakeRuntime};
    use crate::asks::store::tests::{new_ask, run_with_private_hot_cache, temp_store, REQUESTER, TARGET};

    #[test]
    fn idle_return_tick_reads_one_snapshot() {
        let (world, wd) = world("idle-snapshot");
        let (store, dir) = temp_store("idle-snapshot");
        let runtime = FakeRuntime::idle(&[TARGET, REQUESTER]);
        let reads = &crate::asks::store::TEST_SHARED_READS;
        let before = reads.get();
        for _ in 0..20 {
            admit_events(
                &world,
                &runtime,
                &store,
                &mut TickReport::default(),
                Utc::now(),
            )
            .unwrap();
        }
        assert_eq!(reads.get() - before, 20);
        println!("20 idle event admission ticks: r339=40 shared reads now=20");
        let _ = std::fs::remove_dir_all(wd);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn stop_answer_starts_new_turn_once_while_owner_queue_and_other_kinds_stay_held() {
        if run_with_private_hot_cache() {
            return;
        }
        let (world,wd)=world("stop-answer");let (store,dir)=temp_store("stop-answer");
        let _instance = crate::asks::store::tests::private_authority(&dir);
        let runtime=FakeRuntime::idle(&[TARGET,REQUESTER]);let now=Utc::now();
        store.with_state(|s|super::super::control::owner_stop(s,REQUESTER,now)).unwrap();
        let queue=store.queue_repository().unwrap();
        let params=crate::management::v2::user_input::parse_user_input_submit_params(&json!({
            "clientUserMessageId":"owner-held", "origin":{"kind":"other","clientId":"test"},
            "strategy":"queue", "input":[{"type":"text","text":"Stay held"}]
        })).unwrap();
        queue.enqueue(REQUESTER,"thread","owner-request",&params).unwrap();
        queue.pause(REQUESTER,"interrupted",None).unwrap();
        let ask=answered(&world,&runtime,&store,now);
        store.with_state(|s|{
            let answer=s.deliveries.values().find(|d|d.ask_id==ask&&d.kind==DeliveryKind::Answer).unwrap().clone();
            for (id,kind) in [("question-held",DeliveryKind::Question),("state-held",DeliveryKind::State)] {
                let mut item=answer.clone();item.delivery_id=id.into();item.kind=kind;item.ref_id="state".into();s.deliveries.insert(id.into(),item);
            }
        }).unwrap();
        let before=runtime.submitted.borrow().len();
        admit_events(&world,&runtime,&store,&mut TickReport::default(),now).unwrap();
        assert_eq!(runtime.submitted.borrow().len(),before+1);
        let state=store.snapshot().unwrap();
        assert!(state.pauses[REQUESTER].stop_hold);assert!(queue.pause_state(REQUESTER).unwrap().is_some());
        assert_eq!(queue.list(REQUESTER).unwrap().1.len(),1);
        assert_eq!(state.deliveries["question-held"].state,DeliveryState::Pending);
        assert_eq!(state.deliveries["state-held"].state,DeliveryState::Pending);
        let sent=runtime.submitted.borrow().last().unwrap().1.clone();
        assert_eq!(sent.event_type,"ANSWER");assert!(sent.view.as_ref().unwrap()["data"]["stopAnswerSince"].is_string());
        let view=crate::management::v2::admission::ask_next_step(&state,REQUESTER);
        assert!(view.iter().filter(|r|r.delivery_kind!="answer").all(|r|!r.eligible&&r.held.as_deref()==Some("ownerStop")));
        for _ in 0..3 { admit_events(&world,&runtime,&store,&mut TickReport::default(),now).unwrap(); }
        assert_eq!(runtime.submitted.borrow().len(),before+1);
        assert!(runtime.resumes.borrow().is_empty(),"no global runtime resume");
        let _=std::fs::remove_dir_all(dir);let _=std::fs::remove_dir_all(wd);
    }

    #[test]
    fn stop_answer_respects_explicit_pauses_owner_hold_and_legacy_runtime_pin() {
        for mode in ["agent","project","asks","owner-held","old-runtime","scoped-stop","internal-interrupt","legacy-stop"] {
            let (world,wd)=world("stop-answer-hold");let (store,dir)=temp_store("stop-answer-hold");
            let _instance = crate::asks::store::tests::private_authority(&dir);
            let runtime=FakeRuntime::idle(&[TARGET,REQUESTER]);let now=Utc::now();
            store.with_state(|s|super::super::control::owner_stop(s,REQUESTER,now)).unwrap();
            answered(&world,&runtime,&store,now);
            store.with_state(|s| {
                match mode {
                    "agent" => {super::super::agent_pause::pause(s,REQUESTER,"owner",None,now);},
                    "project" => {
                        use crate::asks::{project_control as p,routing_policy::{RoutingContext,RoutingActor}};
                        let ctx=RoutingContext{project_id:"paused-result-project".into(),authority_epoch:0,current_director:None,actor:RoutingActor::Owner,operator_may_route:false};
                        p::pause(s,&ctx,&p::PauseRequest{action_id:"pause".into(),expected_epoch:0,mode:p::Mode::AfterTurn,scope:p::Scope::Members, note: None },
                            &p::Membership{revision:0,members:[REQUESTER.into()].into(),excluded:Default::default()},"test-host",now).unwrap();
                    },
                    "asks" => {super::super::control::owner_pause(s,REQUESTER,now);},
                    "scoped-stop" => {super::super::control::turn_stop(s,REQUESTER,false,now);},
                    "legacy-stop" => {s.pauses.get_mut(REQUESTER).unwrap().stop_answer_authorized=false;},
                    "owner-held" => {for d in s.deliveries.values_mut().filter(|d|d.requester_cutex_session_id==REQUESTER){d.owner_hold=true;}},
                    _=>{},
                }
            }).unwrap();
            if mode=="internal-interrupt" {store.revoke_stop_answer(REQUESTER).unwrap();}
            if ["scoped-stop","internal-interrupt","legacy-stop"].contains(&mode) {
                assert!(!AskStore::at(&dir).snapshot().unwrap().pauses[REQUESTER].stop_answer_authorized);
            }
            if mode=="old-runtime" {runtime.stop_answer.set(false);}
            let before=runtime.submitted.borrow().len();
            admit_events(&world,&runtime,&store,&mut TickReport::default(),now).unwrap();
            assert_eq!(runtime.submitted.borrow().len(),before,"{mode}");
            assert!(runtime.resumes.borrow().is_empty());
            let _=std::fs::remove_dir_all(dir);let _=std::fs::remove_dir_all(wd);
        }
    }

    #[test]
    fn stop_answer_native_held_replay_requires_explicit_retry() {
        if run_with_private_hot_cache() {
            return;
        }
        let (world,wd)=world("stop-answer-native-held");let (store,dir)=temp_store("stop-answer-native-held");
        let _instance = crate::asks::store::tests::private_authority(&dir);
        let runtime=FakeRuntime::idle(&[TARGET,REQUESTER]);let now=Utc::now();
        store.with_state(|s|super::super::control::owner_stop(s,REQUESTER,now)).unwrap();
        answered(&world,&runtime,&store,now);
        runtime.outcomes.borrow_mut().push(SubmitOutcome::Held{reason:"input predates Stop".into()});
        let before=runtime.submitted.borrow().len();
        admit_events(&world,&runtime,&store,&mut TickReport::default(),now).unwrap();
        assert_eq!(runtime.submitted.borrow().len(),before+1);
        let state=AskStore::at(&dir).snapshot().unwrap();
        let delivery=state.deliveries.values().find(|d|d.kind==DeliveryKind::Answer).unwrap();
        let id=delivery.delivery_id.clone();let original=delivery.event_id.clone();
        assert_eq!(native_held(delivery),Some("input predates Stop"));
        assert_eq!(delivery.state,DeliveryState::QueuedAsEvent);
        assert!(!state.leases.contains_key(REQUESTER));
        for _ in 0..3 {admit_events(&world,&runtime,&store,&mut TickReport::default(),now).unwrap();}
        store.with_state(|s|super::super::control::release_stop_hold(s,REQUESTER,"resumed",now)).unwrap();
        admit_events(&world,&runtime,&store,&mut TickReport::default(),now).unwrap();
        assert_eq!(runtime.submitted.borrow().len(),before+1,"resume alone cannot silently resend an old held ID");
        store.with_state(|s|super::super::ledger::retry_result(s,REQUESTER,&id,now)).unwrap().unwrap();
        admit_events(&world,&runtime,&store,&mut TickReport::default(),now).unwrap();
        assert_eq!(runtime.submitted.borrow().len(),before+2);
        assert_ne!(store.snapshot().unwrap().deliveries[&id].event_id,original);
        let _=std::fs::remove_dir_all(dir);let _=std::fs::remove_dir_all(wd);
    }

    #[test]
    fn stop_answer_held_receipt_reconciles_only_after_manual_release_on_original_generation() {
        if run_with_private_hot_cache() {
            return;
        }
        for mode in ["consumed","held","changed","unavailable"] {
            let (world,wd)=world("held-receipt");let (store,dir)=temp_store("held-receipt");
            let _instance = crate::asks::store::tests::private_authority(&dir);
            let runtime=FakeRuntime::idle(&[TARGET,REQUESTER]);let now=Utc::now();
            store.with_state(|s|super::super::control::owner_stop(s,REQUESTER,now)).unwrap();
            answered(&world,&runtime,&store,now);
            runtime.outcomes.borrow_mut().push(SubmitOutcome::Held{reason:"interrupted".into()});
            admit_events(&world,&runtime,&store,&mut TickReport::default(),now).unwrap();
            let state=store.snapshot().unwrap();
            let item=state.deliveries.values().find(|d|native_held(d).is_some()).unwrap();
            let id=item.delivery_id.clone();let event=state.events[item.event_id.as_ref().unwrap()].clone();
            assert_eq!(event.held_runtime_generation,Some(1));
            runtime.native.borrow_mut().insert(event.native_message_id.clone(),match mode {
                "consumed"=>NativeMessageStatus::Persisted{turn_id:"original-resumed-turn".into()},
                "unavailable"=>NativeMessageStatus::Unavailable("lost status".into()),
                _=>NativeMessageStatus::Held{reason:"interrupted".into(),turn_id:None},
            });
            let queries=*runtime.status_queries.borrow();let submitted=runtime.submitted.borrow().len();
            admit_events(&world,&runtime,&store,&mut TickReport::default(),now).unwrap();
            assert_eq!(*runtime.status_queries.borrow(),queries,"no receipt query before manual release");
            store.with_state(|s|super::super::control::release_stop_hold(s,REQUESTER,"resumed",now)).unwrap();
            if mode=="changed" {runtime.set(REQUESTER,|status|status.runtime_generation=2);}
            admit_events(&world,&runtime,&store,&mut TickReport::default(),now).unwrap();
            let current=store.snapshot().unwrap();
            assert_eq!(*runtime.status_queries.borrow(),queries+usize::from(mode!="changed"));
            if mode=="consumed" {
                assert_eq!(current.deliveries[&id].state,DeliveryState::Acknowledged);
                assert!(current.deliveries[&id].settled_by.is_none());
                assert_eq!(current.events[&event.event_id].turn_id.as_deref(),Some("original-resumed-turn"));
            } else {
                assert_eq!(current.deliveries[&id].state,DeliveryState::QueuedAsEvent);
                assert!(native_held(&current.deliveries[&id]).is_some());
            }
            let queried=*runtime.status_queries.borrow();
            admit_events(&world,&runtime,&store,&mut TickReport::default(),now+chrono::Duration::seconds(5)).unwrap();
            assert_eq!(*runtime.status_queries.borrow(),queried,"throttled per original key");
            assert_eq!(runtime.submitted.borrow().len(),submitted,"read-only; no native resubmit");
            assert_eq!(current.events[&event.event_id].native_message_id,event.native_message_id);
            assert!(runtime.resumes.borrow().is_empty());
            let _=std::fs::remove_dir_all(dir);let _=std::fs::remove_dir_all(wd);
        }
    }

    #[test]
    fn stop_answer_held_receipt_queries_are_bounded_and_stop_on_first_error() {
        if run_with_private_hot_cache() {
            return;
        }
        let (world,wd)=world("held-receipt-bound");let (store,dir)=temp_store("held-receipt-bound");
        let _instance = crate::asks::store::tests::private_authority(&dir);
        let runtime=FakeRuntime::idle(&[TARGET,REQUESTER]);let now=Utc::now();
        store.with_state(|s|super::super::control::owner_stop(s,REQUESTER,now)).unwrap();
        for n in 0..5 {
            answered_named(&world,&runtime,&store,now,&format!("held-{n}"));
            runtime.outcomes.borrow_mut().push(SubmitOutcome::Held{reason:"interrupted".into()});
            admit_events(&world,&runtime,&store,&mut TickReport::default(),now).unwrap();
        }
        let events=store.snapshot().unwrap().events.values().cloned().collect::<Vec<_>>();
        assert_eq!(events.len(),5);
        for event in &events {runtime.native.borrow_mut().insert(event.native_message_id.clone(),NativeMessageStatus::Held{reason:"interrupted".into(),turn_id:None});}
        store.with_state(|s|super::super::control::release_stop_hold(s,REQUESTER,"resumed",now)).unwrap();
        let before=*runtime.status_queries.borrow();let submitted=runtime.submitted.borrow().len();
        reconcile_native_held(&runtime,&store,now).unwrap();assert_eq!(*runtime.status_queries.borrow(),before+4);
        reconcile_native_held(&runtime,&store,now).unwrap();assert_eq!(*runtime.status_queries.borrow(),before+5);
        reconcile_native_held(&runtime,&store,now).unwrap();assert_eq!(*runtime.status_queries.borrow(),before+5);
        for event in &events {runtime.native.borrow_mut().insert(event.native_message_id.clone(),NativeMessageStatus::Unavailable("unreachable".into()));}
        reconcile_native_held(&runtime,&store,now+chrono::Duration::seconds(31)).unwrap();
        assert_eq!(*runtime.status_queries.borrow(),before+6,"stop at first error");
        assert_eq!(runtime.submitted.borrow().len(),submitted);
        let _=std::fs::remove_dir_all(dir);let _=std::fs::remove_dir_all(wd);
    }

    #[test]
    fn second_stop_at_the_same_timestamp_invalidates_an_unsent_answer_reservation() {
        let (world,wd)=world("stop-answer-fence");let (store,dir)=temp_store("stop-answer-fence");
        let _instance = crate::asks::store::tests::private_authority(&dir);
        let runtime=FakeRuntime::idle(&[TARGET,REQUESTER]);let now=Utc::now();
        store.with_state(|s|super::super::control::owner_stop(s,REQUESTER,now)).unwrap();
        answered(&world,&runtime,&store,now);
        let submission=store.with_state(|s|{
            let p=s.presence.entry(REQUESTER.into()).or_default();p.runtime_generation=Some(1);p.stop_answer_generation=Some(1);
            let view=json!({"schema":super::super::views::RESULTS_VIEW,"data":{"stopAnswerSince":s.pauses[REQUESTER].since}});
            let ids=s.deliveries.values().filter(|d|d.kind==DeliveryKind::Answer&&super::super::delivery::is_for(s,d,REQUESTER))
                .map(|d|d.delivery_id.clone()).collect();
            let message="cutex-ask-event-fenced";
            let id=super::super::delivery::coalesce_selected_into_event(s,REQUESTER,message,ids,now).unwrap();
            s.events.get_mut(&id).unwrap().view=Some(view.clone());
            s.leases.insert(REQUESTER.into(),AdmissionLease{cutex_session_id:REQUESTER.into(),holder:LeaseHolder::Event{event_id:id},
                native_message_id:message.into(),runtime_generation:1,turn_id:None,since:now_rfc3339(now)});
            Submission{delegation_source_v1: false, message_id:message.into(),source_agent:None,event_type:"ANSWER",text:"answer".into(),asks:vec![],attempt:None,view:Some(view)}
        }).unwrap();
        assert!(stop_answer_submission(&store.snapshot().unwrap(),REQUESTER,1,&submission).unwrap());
        store.with_state(|s|super::super::control::owner_stop(s,REQUESTER,now)).unwrap();
        assert!(stop_answer_submission(&store.snapshot().unwrap(),REQUESTER,1,&submission).is_err());
        let event=store.snapshot().unwrap().events.values().next().unwrap().event_id.clone();
        assert!(!unsent_event_open(&store,REQUESTER,&event).unwrap());
        let _=std::fs::remove_dir_all(dir);let _=std::fs::remove_dir_all(wd);
    }

    #[test]
    fn abandoned_owner_carry_source_rebuilds_after_unreconcilable_or_manual_release_crash() {
        use crate::management::v2::input_ledger::{InputLedger, InputState};
        for manual in [false,true] {
            let (world,world_dir)=world("carry-source-crash");
            let (store,dir)=temp_store("carry-source-crash");
            let _instance = crate::asks::store::tests::private_authority(&dir);
            let runtime=FakeRuntime::idle(&[TARGET,REQUESTER]);
            let now=Utc::now();
            answered(&world,&runtime,&store,now);
            let bundle=crate::asks::owner_carries::reserve_owner_results(&store,REQUESTER,"crash-owner",1,
                crate::app_server::external_input::size::ReceiverLimit::Off,world.documents(),now).unwrap().unwrap();
            let before=store.snapshot().unwrap();
            let ledger=InputLedger::open(dir.join("crash-ledger.sqlite3"));
            for job in super::super::ledger::submitted_jobs_in(&before,REQUESTER,&bundle.input_ids,&bundle.event_id,
                Some(&bundle.submission.message_id),Some("owner-turn"),false) {
                super::super::ledger::apply_job(&ledger,&job);
            }
            if manual {
                // Exercise an existing slot-held owner-note record (the
                // manual lease API releases the primary slot only).
                store.with_state(|state| {
                    let lease=state.next_step_leases.remove(REQUESTER).unwrap();
                    state.leases.insert(REQUESTER.into(),lease);
                }).unwrap();
                let lease=store.snapshot().unwrap().leases[REQUESTER].clone();
                super::super::lease_reconcile::force_stale(store.dir(),&lease);
                let expected=super::super::ledger::lease_view(&store,REQUESTER).unwrap().unwrap();
                super::super::ledger::lease_release(&store,REQUESTER,&expected,now).unwrap();
            } else {
                settle_unreconcilable_event(&store,REQUESTER,&bundle.event_id,&bundle.input_ids,
                    bundle.submission.asks.clone(),"missing receipt",now).unwrap();
            }
            drop(store);
            drop(ledger);
            let ledger=InputLedger::open(dir.join("crash-ledger.sqlite3"));
            let store=AskStore::at(&dir); let reopened=store.snapshot().unwrap();
            for record in ledger.get(REQUESTER,&bundle.input_ids).unwrap().records {
                assert_eq!(record.state,InputState::Accepted,"source committed, writer did not run");
                let job=super::super::ledger::drift_job(&reopened,&record).unwrap();
                super::super::ledger::apply_job(&ledger,&job);
                let uncertain=ledger.get(REQUESTER,&[record.input_id.clone()]).unwrap().records.pop().unwrap();
                assert_eq!(uncertain.state,InputState::Uncertain);
                assert_eq!(uncertain.reason.as_deref(),Some("outcomeUnknown"));
                assert_eq!(uncertain.preview,record.preview);
                assert!(super::super::ledger::apply_job(&ledger,&job).is_empty());
                assert!(reopened.deliveries[&record.input_id].passive);
            }
            admit_events(&world,&runtime,&store,&mut TickReport::default(),now).unwrap();
            assert!(runtime.steered.borrow().is_empty());
            assert_eq!(runtime.submitted.borrow().len(),1,"only the original target ask ran");
            drop(ledger); drop(store);
            for path in [dir,world_dir] { let _=std::fs::remove_dir_all(path); }
        }
    }

    #[test]
    fn explicit_result_retry_retires_empty_event_and_unblocks_scheduler() {
        if run_with_private_hot_cache() {
            return;
        }
        for (next_step, sibling) in [(false,false),(true,false),(false,true),(true,true)] {
            let (world, world_dir) = world("result-retry-admission");
            let (store, dir) = temp_store("result-retry-admission");
            let _instance = crate::asks::store::tests::private_authority(&dir);
            let runtime = FakeRuntime::idle(&[TARGET, REQUESTER]);
            let now = Utc::now();
            answered(&world, &runtime, &store, now);
            let (old, id) = store.with_state(|state| {
                let old = super::super::delivery::coalesce_into_event(state, REQUESTER, "old-native", now).unwrap();
                let id = state.events[&old].delivery_ids[0].clone();
                if sibling {
                    let mut other = state.deliveries[&id].clone();
                    other.delivery_id = "dlv-sibling".into();
                    state.deliveries.insert(other.delivery_id.clone(), other);
                    state.events.get_mut(&old).unwrap().delivery_ids.push("dlv-sibling".into());
                }
                let lease = AdmissionLease { cutex_session_id: REQUESTER.into(), holder: LeaseHolder::Event { event_id: old.clone() },
                    native_message_id: "old-native".into(), runtime_generation: 7, turn_id: None, since: now_rfc3339(now) };
                if next_step {
                    state.leases.insert(REQUESTER.into(), AdmissionLease {
                        cutex_session_id: REQUESTER.into(), holder: LeaseHolder::Owner,
                        native_message_id: "owner-input".into(), runtime_generation: 7,
                        turn_id: Some("owner-turn".into()), since: now_rfc3339(now),
                    });
                    state.next_step_leases.insert(REQUESTER.into(), lease);
                } else { state.leases.insert(REQUESTER.into(), lease); }
                (old, id)
            }).unwrap();
            assert_eq!(results_admissible(&store.snapshot().unwrap(), REQUESTER), None);
            store.with_state(|state| super::super::ledger::retry_result(state, REQUESTER, &id, now).unwrap()).unwrap();
            let state = store.snapshot().unwrap();
            assert_eq!(state.events.contains_key(&old), sibling);
            if sibling { assert_eq!(state.deliveries["dlv-sibling"].state, DeliveryState::QueuedAsEvent); }
            if next_step {
                assert!(matches!(state.leases[REQUESTER].holder, LeaseHolder::Owner), "retry never removes the owner's primary lease");
                assert_eq!(results_admissible(&state, REQUESTER), Some(Some("owner-turn".into())));
                // The owner turn ends normally; the old next-step event must
                // not be promoted into its place or block this retry.
                store.with_state(|state| { state.leases.remove(REQUESTER); }).unwrap();
            } else { assert_eq!(results_admissible(&state, REQUESTER), Some(None)); }
            let before = runtime.submitted.borrow().len();
            admit_events(&world, &runtime, &store, &mut TickReport::default(), now).unwrap();
            assert_eq!(runtime.submitted.borrow().len(), before + 1);
            let state = store.snapshot().unwrap();
            assert_eq!(state.deliveries[&id].state, DeliveryState::Acknowledged);
            assert_ne!(state.deliveries[&id].event_id.as_deref(), Some(old.as_str()));
            let _ = std::fs::remove_dir_all(world_dir);
            let _ = std::fs::remove_dir_all(dir);
        }
    }

    #[test]
    fn final_result_reservation_deferred_keeps_budget_deliveries_and_events_unchanged() {
        if run_with_private_hot_cache() {
            return;
        }
        let (world,world_dir)=world("results-deferred-budget");
        let (store,dir)=temp_store("results-deferred-budget");
        let _instance = crate::asks::store::tests::private_authority(&dir);
        let runtime=FakeRuntime::idle(&[TARGET,REQUESTER]);let now=Utc::now();
        answered(&world,&runtime,&store,now);
        let before=store.snapshot().unwrap();let submitted=runtime.submitted.borrow().len();
        let roster=crate::agent_management::AgentManagementStore::open_default().unwrap();
        let fence=roster.lock_mutations().unwrap();
        admit_events(&world,&runtime,&store,&mut TickReport::default(),now).unwrap();
        drop(fence);
        let after=store.snapshot().unwrap();
        assert_eq!(after.auto_turns,before.auto_turns);assert_eq!(after.deliveries,before.deliveries);
        assert_eq!(after.events,before.events);assert_eq!(after.leases,before.leases);
        assert_eq!(runtime.submitted.borrow().len(),submitted);
        admit_events(&world,&runtime,&store,&mut TickReport::default(),now).unwrap();
        assert_eq!(runtime.submitted.borrow().len(),submitted+1);
        assert_eq!(store.snapshot().unwrap().auto_turns.values().map(Vec::len).sum::<usize>(),1);
        let _=std::fs::remove_dir_all(dir);let _=std::fs::remove_dir_all(world_dir);
    }

    #[test]
    fn runtime_deferred_after_result_claim_refunds_only_its_budget_charge() {
        let (world,world_dir)=world("results-late-deferred-budget");let (store,dir)=temp_store("results-late-deferred-budget");
        let _instance = crate::asks::store::tests::private_authority(&dir);
        let runtime=FakeRuntime::idle(&[TARGET,REQUESTER]);let now=Utc::now();answered(&world,&runtime,&store,now);
        let before=store.snapshot().unwrap();
        runtime.outcomes.borrow_mut().push(SubmitOutcome::Busy{reason:"authority_busy".into()});
        admit_events(&world,&runtime,&store,&mut TickReport::default(),now).unwrap();
        let after=store.snapshot().unwrap();assert_eq!(after.auto_turns,before.auto_turns);
        assert!(after.events.is_empty());assert!(!after.leases.contains_key(REQUESTER));
        assert_eq!(after.deliveries.keys().collect::<Vec<_>>(),before.deliveries.keys().collect::<Vec<_>>());
        assert!(after.deliveries.values().all(|d|d.state==DeliveryState::Pending));
        let _=std::fs::remove_dir_all(dir);let _=std::fs::remove_dir_all(world_dir);
    }

    fn fence_parent(store:&AskStore,ask:&str,now:DateTime<Utc>) {
        use crate::asks::lineage::*;
        let host=crate::asks::routing_policy::integration::local_host_id();
        let child=DelegationRef::new(&host,ask).unwrap();
        let parent=DelegationRef::new(&host,"authenticated-parent").unwrap();
        store.with_state(|s|{
            s.lineage.records.insert(reference_key(&child),LineageRecord{reference:child,parent:ParentFact::Verified(ParentOccurrence{
                reference:parent.clone(),attempt_id:"authenticated-parent#1".into(),owner_session_id:REQUESTER.into(),runtime_generation:1,turn_id:"parent-turn".into(),source_event_id:"parent-spawn".into(),
            }),root:Some(parent.clone()),follow_up:None});
            s.lineage.stop_fences.insert(reference_key(&parent),StopFence{root:parent,action_id:"parent-stop".into(),requested_by:"owner".into(),descendants:true,created_at:now});
        }).unwrap();
    }

    #[test]
    fn late_parent_fence_before_final_result_claim_preserves_pending_identity_and_budget() {
        let (world,world_dir)=world("results-final-parent-fence");let (store,dir)=temp_store("results-final-parent-fence");
        let _instance = crate::asks::store::tests::private_authority(&dir);
        let runtime=FakeRuntime::idle(&[TARGET,REQUESTER]);let now=Utc::now();let ask=answered(&world,&runtime,&store,now);
        let before=store.snapshot().unwrap();let count=runtime.submitted.borrow().len();
        let other=store.clone();
        *runtime.status_hook.borrow_mut()=Some(Box::new(move||fence_parent(&other,&ask,now)));
        admit_events(&world,&runtime,&store,&mut TickReport::default(),now).unwrap();
        let after=store.snapshot().unwrap();
        assert_eq!(after.deliveries,before.deliveries);assert_eq!(after.auto_turns,before.auto_turns);
        assert!(after.events.is_empty());assert_eq!(runtime.submitted.borrow().len(),count);
        let _=std::fs::remove_dir_all(dir);let _=std::fs::remove_dir_all(world_dir);
    }

    #[test]
    fn already_frozen_proven_absent_event_after_parent_stop_is_not_resubmitted() {
        let (world,world_dir)=world("results-frozen-parent-fence");let (store,dir)=temp_store("results-frozen-parent-fence");
        let _instance = crate::asks::store::tests::private_authority(&dir);
        let runtime=FakeRuntime::idle(&[TARGET,REQUESTER]);let now=Utc::now();let ask=answered(&world,&runtime,&store,now);
        let artifact=store.put_artifact(b"## Answer\ndone", "text/plain",&[],None,now).unwrap();
        let (event_id,ids)=store.with_state(|s|{
            let event_id=crate::asks::delivery::coalesce_into_event(s,REQUESTER,"original-frozen-id",now).unwrap();
            let event=s.events.get_mut(&event_id).unwrap();event.event_artifact=Some(artifact);let ids=event.delivery_ids.clone();
            s.leases.insert(REQUESTER.into(),AdmissionLease{cutex_session_id:REQUESTER.into(),holder:LeaseHolder::Event{event_id:event_id.clone()},native_message_id:"original-frozen-id".into(),runtime_generation:1,turn_id:None,since:now_rfc3339(now)});
            (event_id,ids)
        }).unwrap();
        let other = store.clone();
        crate::asks::store::tests::after_gate_prepare(false, move || {
            assert_eq!(crate::asks::pause_admission::try_with_authority(|_| Ok(())).unwrap(),
                crate::asks::pause_admission::Admission::Ready(()));
            fence_parent(&other, &ask, now);
        });
        assert!(!unsent_event_open(&store,REQUESTER,&event_id).unwrap());
        let count=runtime.submitted.borrow().len();
        admit_events(&world,&runtime,&store,&mut TickReport::default(),now).unwrap();
        let after=store.snapshot().unwrap();
        assert_eq!(runtime.submitted.borrow().len(),count);
        for id in ids {assert_eq!(after.deliveries[&id].state,DeliveryState::Pending);}
        assert!(!after.leases.contains_key(REQUESTER));assert!(after.auto_turns.is_empty());
        let _=std::fs::remove_dir_all(dir);let _=std::fs::remove_dir_all(world_dir);
    }

    /// Input overflow §A2: results are fitted to the requester's budget in
    /// order, each at the first level that still fits next to the earlier
    /// ones (preview + delegation_read pointer); the rest waits for the next
    /// event; an item too large even alone is never sent as an event.
    #[test]
    fn results_are_fitted_to_the_receiver_budget() {
        use crate::app_server::external_input::size::{canonical_item_bytes, ReceiverLimit};
        let answer = |n: usize, text: String| ReturnItem::Answer {
            ask_id: format!("ask-{n}"),
            title: "t".into(),
            target: "Kimi".into(),
            status: AnswerStatus::Completed,
            answer_id: format!("ans-{n}"),
            revision: 1,
            answer_bytes: text.len(),
            inline: Some(text),
            review: false,
            flags: vec![],
            error: None,
        };
        let long = || "a \"quoted\" line\n".repeat(400);
        let items: Vec<ReturnItem> = (0..20).map(|n| answer(n, long())).collect();
        let budget = ReceiverLimit::Default.budget(10);
        let fitted = fit_returns(&items, &budget, "cutex-ask-event-1", 800, false);
        assert!(!fitted.included.is_empty() && !fitted.deferred.is_empty(), "{fitted:?}");
        assert!(fitted.unfit.is_empty());
        assert_eq!(fitted.included.len() + fitted.deferred.len(), 20);
        assert_eq!(fitted.included, (0..fitted.included.len()).collect::<Vec<_>>());
        assert_eq!(fitted.deferred, (fitted.included.len()..20).collect::<Vec<_>>());
        let source = super::super::scheduler::submission_source(None);
        let measured = canonical_item_bytes("cutex-ask-event-1", &source, fitted.event_type, &fitted.text);
        assert_eq!(measured, fitted.item_bytes);
        assert!(measured <= 9_000, "{measured}");
        assert!(fitted.text.contains("[overlength in this batch:"), "{}", fitted.text);
        assert!(fitted.text.contains("delegation_read (cutex server) with delegation=\"delegation-0\""), "{}", fitted.text);
        assert!(fitted.text.contains("they follow in the next one"));
        // One short result fits whole at level 0.
        let short = fit_returns(&[answer(9, "done: 42".into())], &budget, "m", 800, false);
        assert_eq!(short.included, vec![0]);
        assert!(short.text.contains("done: 42") && !short.text.contains("continues") && !short.text.contains("overlength in this batch"));
        // A receiver too small for even a pointer: never an event.
        let tiny = ReceiverLimit::Item(400).budget(0);
        let none = fit_returns(&items[..1], &tiny, "m", 800, false);
        assert_eq!((none.included.len(), none.unfit), (0, vec![0]));
    }

    /// Acceptance §12.3 item 6/7 (part): an answer to an idle requester that
    /// is not waiting becomes one ANSWER event in its own exclusive turn,
    /// acknowledged by the receipt; a waiting requester gets nothing.
    #[test]
    fn answer_event_goes_to_an_idle_requester_once() {
        if run_with_private_hot_cache() {
            return;
        }
        let (world, dir) = world("returns");
        let (store, store_dir) = temp_store("returns");
        let _instance = crate::asks::store::tests::private_authority(&store_dir);
        let runtime = FakeRuntime::idle(&[TARGET, REQUESTER]);
        let now = Utc::now();
        let ask = store.with_state(|state| state.create_ask(new_ask("a", "x"), now).unwrap().0.ask_id).unwrap();
        crate::asks::scheduler::tick(&world, &runtime, &store, now).unwrap();
        crate::asks::observe::observe(
            &store,
            TARGET,
            "item/completed",
            &json!({"turnId": "turn-1", "item": {"type": "agentMessage", "text": "done: 42"}}),
            now,
        )
        .unwrap();
        // The requester is waiting: no event.
        store
            .with_state(|state| {
                state.waits.insert(
                    "w".into(),
                    crate::asks::store::WaitRecord {
                        wait_id: "w".into(),
                        cutex_session_id: REQUESTER.into(),
                        action_id: "x".into(),
                        asks: vec![ask.clone()],
                        all: false,
                        started_at: now_rfc3339(now),
                        deadline: now_rfc3339(now + chrono::Duration::seconds(30)),
                        cancel_epoch: 0,
                    },
                )
            })
            .unwrap();
        crate::asks::observe::observe(&store, TARGET, "turn/completed", &json!({"turn": {"id": "turn-1", "status": "completed"}}), now).unwrap();
        finish_turn(&runtime, &store, TARGET);
        let report = crate::asks::scheduler::tick(&world, &runtime, &store, now).unwrap();
        assert!(report.events.is_empty());
        store.with_state(|state| state.waits.clear()).unwrap();
        let report = crate::asks::scheduler::tick(&world, &runtime, &store, now).unwrap();
        assert_eq!(report.events.len(), 1);
        let submitted = runtime.submitted.borrow();
        let (session, event) = submitted.last().unwrap();
        assert_eq!(session, REQUESTER);
        assert_eq!(event.event_type, render::ANSWER_EVENT);
        assert!(event.text.contains("done: 42"));
        let state = store.snapshot().unwrap();
        assert!(state.deliveries.values().all(|d| d.state == DeliveryState::Acknowledged));
        assert!(matches!(state.leases[REQUESTER].holder, LeaseHolder::Event { .. }));
        drop(submitted);
        // The event turn ends: lease released, nothing resent.
        let turn = state.leases[REQUESTER].turn_id.clone().unwrap();
        crate::asks::observe::observe(&store, REQUESTER, "turn/completed", &json!({"turn": {"id": turn, "status": "completed"}}), now).unwrap();
        assert!(!store.snapshot().unwrap().leases.contains_key(REQUESTER));
        runtime.set(REQUESTER, |status| status.active_turn_id = None);
        assert!(crate::asks::scheduler::tick(&world, &runtime, &store, now).unwrap().events.is_empty());
        let _ = std::fs::remove_dir_all(dir);
        let _ = std::fs::remove_dir_all(store_dir);
    }

    /// A target answered an ask of REQUESTER at `now` (one pending answer).
    fn answered(world: &crate::asks::scheduler::tests::FakeWorld, runtime: &FakeRuntime, store: &AskStore, now: DateTime<Utc>) -> String {
        answered_named(world, runtime, store, now, "a")
    }

    #[test]
    fn failed_owner_carry_is_uncertain_without_blocking_later_results() {
        if run_with_private_hot_cache() {
            return;
        }
        let (world, world_dir) = world("rover-failed-carry");
        let (store, dir) = temp_store("rover-failed-carry");
        let _instance = crate::asks::store::tests::private_authority(&dir);
        let runtime = FakeRuntime::idle(&[TARGET, REQUESTER]);
        let now = Utc::now();
        answered(&world, &runtime, &store, now);
        let bundle = crate::asks::owner_carries::reserve_owner_results(
            &store, REQUESTER, "rover-owner", 1,
            crate::app_server::external_input::size::ReceiverLimit::Off, world.documents(), now,
        ).unwrap().unwrap();
        runtime.native.borrow_mut().insert(bundle.submission.message_id.clone(), NativeMessageStatus::Held {
            reason:"owner_carry_context_unconfirmed".into(), turn_id:Some("failed-carrier".into()),
        });
        admit_events(&world, &runtime, &store, &mut TickReport::default(), now).unwrap();
        let state = store.snapshot().unwrap();
        assert!(!state.next_step_leases.contains_key(REQUESTER));
        for id in &bundle.input_ids {
            assert!(state.deliveries[id].passive, "unknown is never automatically resent");
            assert_eq!(state.deliveries[id].state, DeliveryState::Pending,
                "a failed carrier is not proof of model context");
        }
        assert_eq!(results_admissible(&state, REQUESTER), Some(None));
        // A crash between source commit and the ledger writer still rebuilds
        // exactly one uncertain item, preserving its original content.
        let ledger = crate::management::v2::input_ledger::InputLedger::open(dir.join("failed-carry-ledger.sqlite3"));
        for job in super::super::ledger::submitted_jobs_in(&state, REQUESTER, &bundle.input_ids,
            &bundle.event_id, Some(&bundle.submission.message_id), None, false) {
            super::super::ledger::apply_job(&ledger,&job);
        }
        for record in ledger.get(REQUESTER,&bundle.input_ids).unwrap().records {
            let job = super::super::ledger::drift_job(&state,&record).unwrap();
            super::super::ledger::apply_job(&ledger,&job);
            let updated = ledger.get(REQUESTER,&[record.input_id.clone()]).unwrap().records.pop().unwrap();
            assert_eq!(updated.state,crate::management::v2::input_ledger::InputState::Uncertain);
            assert_eq!(updated.reason.as_deref(),Some("outcomeUnknown"));
            assert_eq!(updated.preview,record.preview);
            assert!(super::super::ledger::apply_job(&ledger,&job).is_empty());
        }
        for _ in 0..3 { admit_events(&world,&runtime,&store,&mut TickReport::default(),now).unwrap(); }
        assert_eq!(ledger.get(REQUESTER,&bundle.input_ids).unwrap().records.len(),bundle.input_ids.len());
        let before = runtime.submitted.borrow().len();
        answered_named(&world, &runtime, &store, now, "new-result");
        admit_events(&world, &runtime, &store, &mut TickReport::default(), now).unwrap();
        assert_eq!(runtime.submitted.borrow().len(), before + 2, "new ask and new result both run");
        assert!(!runtime.submitted.borrow().iter().any(|(_, s)| s.message_id == bundle.submission.message_id));
        for path in [dir, world_dir] { let _ = std::fs::remove_dir_all(path); }
    }

    #[test]
    fn failed_owner_carry_waits_for_inflight_owner_lane() {
        let (world, world_dir) = world("failed-carry-lane");
        let (store, dir) = temp_store("failed-carry-lane");
        let _instance = crate::asks::store::tests::private_authority(&dir);
        let runtime = FakeRuntime::idle(&[TARGET, REQUESTER]);
        let now = Utc::now();
        answered(&world, &runtime, &store, now);
        let bundle = crate::asks::owner_carries::reserve_owner_results(&store,REQUESTER,"lane-owner",1,
            crate::app_server::external_input::size::ReceiverLimit::Off,world.documents(),now).unwrap().unwrap();
        runtime.native.borrow_mut().insert(bundle.submission.message_id.clone(), NativeMessageStatus::Held {
            reason:OWNER_CARRY_CONTEXT_UNCONFIRMED.into(),turn_id:Some("failed-carrier".into()),
        });
        let lane = std::sync::Arc::new(crate::management::v2::session_coordination::OperationLane::new());
        *runtime.result_lane.borrow_mut() = Some(lane.clone());
        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let holder = std::thread::spawn(move || {
            let _reservation = lane.lock().unwrap();
            ready_tx.send(()).unwrap();
            release_rx.recv_timeout(std::time::Duration::from_secs(30)).unwrap();
        });
        ready_rx.recv_timeout(std::time::Duration::from_secs(30)).unwrap();
        let before = store.snapshot().unwrap();
        admit_events(&world,&runtime,&store,&mut TickReport::default(),now).unwrap();
        let held = store.snapshot().unwrap();
        assert_eq!(held.next_step_leases,before.next_step_leases);
        assert_eq!(held.events,before.events);
        assert_eq!(held.deliveries,before.deliveries);
        release_tx.send(()).unwrap(); holder.join().unwrap();
        admit_events(&world,&runtime,&store,&mut TickReport::default(),now).unwrap();
        assert!(!store.snapshot().unwrap().next_step_leases.contains_key(REQUESTER));
        for path in [dir,world_dir] { let _ = std::fs::remove_dir_all(path); }
    }

    #[test]
    fn queued_dismiss_review_siblings_become_unknown_through_production_reconcile() {
        if run_with_private_hot_cache() {
            return;
        }
        use crate::management::v2::input_ledger::{InputLedger, InputState, Expect, Next};
        for owner in [false, true] {
            let (world, world_dir) = world("dismiss-review-siblings");
            let (store, dir) = temp_store("dismiss-review-siblings");
            let _instance = crate::asks::store::tests::private_authority(&dir);
            let runtime = FakeRuntime::idle(&[TARGET, REQUESTER]);
            let now = Utc::now();
            runtime.set(REQUESTER,|s|s.active_turn_id=Some("hold-while-producing".into()));
            answered_named(&world,&runtime,&store,now,"a");
            answered_named(&world,&runtime,&store,now,"b");
            runtime.set(REQUESTER,|s|s.active_turn_id=None);
            let (event_id, message, ids) = if owner {
                let bundle = crate::asks::owner_carries::reserve_owner_results(&store,REQUESTER,"review-owner",1,
                    crate::app_server::external_input::size::ReceiverLimit::Off,world.documents(),now).unwrap().unwrap();
                (bundle.event_id,bundle.submission.message_id,bundle.input_ids)
            } else {
                let event_id = store.with_state(|state| {
                    let id = super::super::delivery::coalesce_into_event(state,REQUESTER,"cutex-ask-soon-review",now).unwrap();
                    state.next_step_leases.insert(REQUESTER.into(),AdmissionLease {
                        cutex_session_id:REQUESTER.into(),holder:LeaseHolder::Event {event_id:id.clone()},
                        native_message_id:"cutex-ask-soon-review".into(),runtime_generation:1,turn_id:None,since:now_rfc3339(now),
                    }); id
                }).unwrap();
                let ids = store.snapshot().unwrap().events[&event_id].delivery_ids.clone();
                (event_id,"cutex-ask-soon-review".into(),ids)
            };
            assert_eq!(ids.len(),2);
            let before = store.snapshot().unwrap();
            let ledger = InputLedger::open(dir.join("review-ledger.sqlite3"));
            for job in super::super::ledger::submitted_jobs_in(&before,REQUESTER,&ids,&event_id,Some(&message),None,false) {
                super::super::ledger::apply_job(&ledger,&job);
            }
            let selected = ledger.transition(REQUESTER,&ids[0],Expect::ANY,Next::uncertain("outcomeUnknown")).unwrap().record;
            let sibling = ledger.get(REQUESTER,&[ids[1].clone()]).unwrap().records.pop().unwrap();
            assert_eq!(sibling.state,InputState::Sending);
            super::super::ledger::dismiss(&store,&selected,now).unwrap();
            let after = store.snapshot().unwrap();
            assert!(after.deliveries[&ids[1]].passive,"orphan must never be resent");
            assert_eq!(after.deliveries[&ids[1]].state,DeliveryState::Pending);
            let changes = super::super::store::ask_state_changes(&before,&after).unwrap();
            for job in super::super::ledger::store_jobs(&before,&after,&changes) {super::super::ledger::apply_job(&ledger,&job);}
            let unknown = ledger.get(REQUESTER,&[ids[1].clone()]).unwrap().records.pop().unwrap();
            assert_eq!(unknown.state,InputState::Uncertain);
            assert_eq!(unknown.reason.as_deref(),Some("outcomeUnknown"));
            assert_eq!(unknown.preview,sibling.preview);
            assert_ne!(unknown.surface,crate::management::v2::input_ledger::Surface::None);
            assert_eq!(ledger.get(REQUESTER,&[ids[0].clone()]).unwrap().records[0].state,InputState::Discarded);
            // Reopen the durable source. No handwritten ack is used: the
            // scheduler visits the real reconciliation/admission path instead.
            drop(store);
            let store = AskStore::at(&dir);
            runtime.native.borrow_mut().insert(message.clone(),NativeMessageStatus::Persisted {turn_id:"late-old-turn".into()});
            for _ in 0..3 {admit_events(&world,&runtime,&store,&mut TickReport::default(),now).unwrap();}
            assert_eq!(store.snapshot().unwrap().deliveries[&ids[1]],after.deliveries[&ids[1]]);
            let fresh = InputLedger::open(dir.join("rebuilt-ledger.sqlite3"));
            let job = super::super::ledger::delivery_job(&after,&after,None,&after.deliveries[&ids[1]]).unwrap();
            super::super::ledger::apply_job(&fresh,&job);
            assert_eq!(fresh.get(REQUESTER,&[ids[1].clone()]).unwrap().records[0].state,InputState::Uncertain,
                "a crash or complete ledger rebuild must not strand the sibling");
            answered_named(&world,&runtime,&store,now,"later-result");
            admit_events(&world,&runtime,&store,&mut TickReport::default(),now).unwrap();
            assert!(runtime.submitted.borrow().iter().any(|(session,_)|session==REQUESTER));
            assert!(!runtime.submitted.borrow().iter().any(|(_,s)|s.message_id==message));
            assert!(!runtime.steered.borrow().iter().any(|(_,s)|s.message_id==message));
            let current=store.snapshot().unwrap();
            assert_ne!(current.leases[REQUESTER].native_message_id,message);
            // Explicit owner retry authorizes a fresh attempt. It must clear
            // the durable unknown marker; unrelated future passive policies
            // must not inherit an obsolete batch outcome.
            store.with_state(|state| super::super::ledger::retry_result(state,REQUESTER,&ids[1],now).unwrap()).unwrap();
            let retried=store.snapshot().unwrap();
            assert!(!retried.deliveries[&ids[1]].passive);
            assert!(retried.deliveries[&ids[1]].settled_by.is_none());
            assert_eq!(retried.deliveries[&ids[0]].settled_by.as_deref(),Some(super::super::ledger::DISMISSED));
            for path in [dir,world_dir] {let _=std::fs::remove_dir_all(path);}
        }
    }

    #[test]
    fn queued_dismiss_review_refuses_during_exclusive_and_steer_submit() {
        use crate::management::v2::input_ledger::InputLedger;
        // The submission and dismissal must share the real process-wide lane.
        if crate::test_support::test_runs_in_private_home(
            "asks::returns::tests::queued_dismiss_review_refuses_during_exclusive_and_steer_submit",
        ) {
            return;
        }
        for soon in [false,true] {
            let (world,world_dir)=world("dismiss-review-inflight");
            let (store,dir)=temp_store("dismiss-review-inflight");
            let runtime=FakeRuntime::idle(&[TARGET,REQUESTER]);
            let now=Utc::now();
            answered(&world,&runtime,&store,now);
            let initial=store.snapshot().unwrap();
            let delivery=initial.deliveries.values().next().unwrap();
            let ledger=InputLedger::open(dir.join("inflight-ledger.sqlite3"));
            super::super::ledger::apply_job(&ledger,&super::super::ledger::delivery_job(&initial,&initial,None,delivery).unwrap());
            let record=ledger.get(REQUESTER,&[delivery.delivery_id.clone()]).unwrap().records.pop().unwrap();
            let retry_record=record.clone();
            *runtime.result_lane.borrow_mut()=Some(crate::management::v2::session_coordination::session_lane(REQUESTER).unwrap());
            if soon {
                runtime.next_step.set(true);
                runtime.set(REQUESTER,|s|s.active_turn_id=Some("busy-turn".into()));
            }
            let path=dir.clone();
            *runtime.submit_hook.borrow_mut()=Some(Box::new(move || {
                // The submitting scheduler thread owns the lane; the owner
                // action arrives concurrently on a different request thread.
                let result=std::thread::spawn(move || {
                    let store=AskStore::at(&path);
                    let before=store.snapshot().unwrap();
                    assert!(before.leases.contains_key(REQUESTER)||before.next_step_leases.contains_key(REQUESTER));
                    let outcome=super::super::ledger::dismiss(&store,&record,now);
                    let after=store.snapshot().unwrap();
                    assert_eq!(before,after,"busy dismissal must not mutate source or ledger projection");
                    outcome
                }).join().unwrap();
                assert!(result.unwrap_err().contains("busy"));
            }));
            admit_events(&world,&runtime,&store,&mut TickReport::default(),now+chrono::Duration::minutes(10)).unwrap();
            assert!(runtime.submit_hook.borrow().is_none(),"production submit hook must execute");
            let after=store.snapshot().unwrap();
            let lease=after.leases.get(REQUESTER).or_else(||after.next_step_leases.get(REQUESTER)).unwrap();
            let LeaseHolder::Event {event_id}= &lease.holder else {panic!("result event lease")};
            assert!(after.events.contains_key(event_id));
            if soon {
                assert!(lease.turn_id.is_none());
                super::super::ledger::dismiss(&store,&retry_record,now).unwrap();
                let settled=store.snapshot().unwrap();
                assert_eq!(settled.deliveries[&delivery.delivery_id].settled_by.as_deref(),Some(super::super::ledger::DISMISSED));
                assert!(!settled.leases.contains_key(REQUESTER)&&!settled.next_step_leases.contains_key(REQUESTER));
            } else {assert!(lease.turn_id.is_some());}
            for path in [dir,world_dir] {let _=std::fs::remove_dir_all(path);}
        }
    }

    #[test]
    fn failed_owner_carry_settlement_requires_unchanged_reservation() {
        for mutation in 0..4 {
            let (world, world_dir) = world("failed-carry-cas");
            let (store, dir) = temp_store("failed-carry-cas");
            let _instance = crate::asks::store::tests::private_authority(&dir);
            let runtime = FakeRuntime::idle(&[TARGET, REQUESTER]);
            let now = Utc::now();
            answered(&world, &runtime, &store, now);
            let bundle = crate::asks::owner_carries::reserve_owner_results(&store,REQUESTER,"cas-owner",1,
                crate::app_server::external_input::size::ReceiverLimit::Off,world.documents(),now).unwrap().unwrap();
            let old = store.snapshot().unwrap();
            let lease = &old.next_step_leases[REQUESTER];
            let event = &old.events[&bundle.event_id];
            store.with_state(|state| match mutation {
                0 => state.next_step_leases.get_mut(REQUESTER).unwrap().runtime_generation += 1,
                1 => state.events.get_mut(&bundle.event_id).unwrap().acknowledged = true,
                2 => state.deliveries.get_mut(&bundle.input_ids[0]).unwrap().owner_input_id = Some("another-owner".into()),
                _ => { super::super::delivery::acknowledge_event(state,&bundle.event_id,"read-turn",now); },
            }).unwrap();
            let changed = store.snapshot().unwrap();
            assert!(!abandon_owner_event(&store,&old,lease,event,now).unwrap());
            assert_eq!(store.snapshot().unwrap(),changed);
            for path in [dir,world_dir] { let _ = std::fs::remove_dir_all(path); }
        }
    }

    fn answered_named(world: &crate::asks::scheduler::tests::FakeWorld, runtime: &FakeRuntime, store: &AskStore, now: DateTime<Utc>, action: &str) -> String {
        let ask = store.with_state(|state| state.create_ask(new_ask(action, "x"), now).unwrap().0.ask_id).unwrap();
        crate::asks::scheduler::tick(world, runtime, store, now).unwrap();
        let turn = store.snapshot().unwrap().leases[TARGET].turn_id.clone().unwrap();
        crate::asks::observe::observe(
            store,
            TARGET,
            "item/completed",
            &json!({"turnId": turn, "item": {"type": "agentMessage", "text": "done: 42"}}),
            now,
        )
        .unwrap();
        crate::asks::observe::observe(store, TARGET, "turn/completed", &json!({"turn": {"id": turn, "status": "completed"}}), now).unwrap();
        finish_turn(runtime, store, TARGET);
        assert!(store.snapshot().unwrap().deliveries.values().any(|d| d.ask_id == ask));
        ask
    }

    #[test]
    fn owner_results_are_passive_context_not_a_turn_or_an_ack() {
        if run_with_private_hot_cache() {
            return;
        }
        for uncertain in [false, true] {
            let (world, dir) = world("owner-result-note");
            let (store, store_dir) = temp_store("owner-result-note");
            let _instance = crate::asks::store::tests::private_authority(&store_dir);
            let runtime = FakeRuntime::idle(&[TARGET, REQUESTER]);
            let now = Utc::now();
            let ask = answered(&world, &runtime, &store, now);
            let queue = store.queue_repository().unwrap();
            assert!(!queue.owner_may_start(REQUESTER, None).unwrap(), "old result-first route blocks the owner");
            let message = std::cell::RefCell::new(String::new());
            let result = stage_owner_results(&store, REQUESTER, 1, false, world.documents(), now, |submission| {
                assert_eq!(submission.asks, [ask.clone()]);
                assert!(submission.view.is_some());
                let envelope = submission.envelope(&crate::launch::stock::ExternalInputBinding {
                    version: 1, owner_id: REQUESTER.into(), thread_id: "owner-thread".into(),
                    runtime_generation: 1, canonical_byte_limit: Default::default(),
                }, true).unwrap();
                assert_eq!(envelope.message.delivery, crate::app_server::external_input::Delivery::Passive);
                assert_eq!(envelope.message.source.id, "cutex-asks");
                assert!(envelope.view.is_some());
                *message.borrow_mut() = submission.message_id.clone();
                runtime.native.borrow_mut().insert(submission.message_id.clone(), NativeMessageStatus::Pending);
                if uncertain { anyhow::bail!("injected lost acceptance response"); }
                Ok(())
            });
            assert_eq!(result.is_err(), uncertain);
            assert!(queue.owner_may_start(REQUESTER, None).unwrap(), "owner starts directly even after uncertain passive acceptance");
            let state = store.snapshot().unwrap();
            assert!(!state.leases.contains_key(REQUESTER));
            assert!(state.next_step_leases.contains_key(REQUESTER));
            assert!(state.deliveries.values().all(|d| d.state == DeliveryState::QueuedAsEvent));
            assert!(!stage_owner_results(&store, REQUESTER, 1, false, world.documents(), now,
                |_| panic!("same note must not be resent")).unwrap());
            runtime.set(REQUESTER, |status| {
                status.active_turn_id = Some("owner-turn".into());
                status.runtime_generation = 2;
            });
            assert!(crate::asks::scheduler::tick(&world, &runtime, &store, now).unwrap().events.is_empty());
            assert!(runtime.steered.borrow().is_empty(), "staging starts no result turn");
            runtime.native.borrow_mut().insert(message.borrow().clone(), NativeMessageStatus::Persisted { turn_id: "owner-turn".into() });
            crate::asks::scheduler::tick(&world, &runtime, &store, now).unwrap();
            let state = store.snapshot().unwrap();
            assert!(!state.next_step_leases.contains_key(REQUESTER));
            assert!(state.deliveries.values().all(|d| d.state == DeliveryState::Acknowledged));
            assert!(state.events.values().any(|event| event.turn_id.as_deref() == Some("owner-turn")));
            let _ = std::fs::remove_dir_all(dir);
            let _ = std::fs::remove_dir_all(store_dir);
        }
    }

    #[test]
    fn idle_five_second_cap_batches_ids_once_after_reopen() {
        if run_with_private_hot_cache() {
            return;
        }
        use crate::asks::result_coalescing::Context;
        use crate::config::result_coalescing::ResultClass;
        let (world, dir) = world("returns-quiet-batch");
        let (store, store_dir) = temp_store("returns-quiet-batch");
        let _instance = crate::asks::store::tests::private_authority(&store_dir);
        let runtime = FakeRuntime::idle(&[TARGET, REQUESTER]);
        let now = Utc::now();
        runtime.result_context.borrow_mut().insert(REQUESTER.into(), Context { class: ResultClass::ClaudeSubscription, last_activity: Some(now - chrono::Duration::seconds(1)) });
        let first = answered_named(&world, &runtime, &store, now, "first");
        assert!(crate::asks::scheduler::tick(&world, &runtime, &store, now + chrono::Duration::seconds(2)).unwrap().events.is_empty());
        let second = answered_named(&world, &runtime, &store, now + chrono::Duration::seconds(3), "second");
        // Reopening the store must preserve the original delivery clocks.
        drop(store);
        let store = AskStore::at(&store_dir);
        assert!(crate::asks::scheduler::tick(&world, &runtime, &store, now + chrono::Duration::seconds(4)).unwrap().events.is_empty());
        let report = crate::asks::scheduler::tick(&world, &runtime, &store, now + chrono::Duration::seconds(5)).unwrap();
        assert_eq!(report.events.len(), 1);
        let event = runtime.submitted.borrow().last().unwrap().1.clone();
        assert!(event.text.contains(&first.replacen("ask-", "delegation-", 1)) && event.text.contains(&second.replacen("ask-", "delegation-", 1)), "{}", event.text);
        assert_eq!(event.asks, vec![first, second]);
        assert!(store.snapshot().unwrap().deliveries.values().all(|d| d.state == DeliveryState::Acknowledged));
        assert!(crate::asks::scheduler::tick(&world, &runtime, &store, now + chrono::Duration::seconds(6)).unwrap().events.is_empty());
        let _ = std::fs::remove_dir_all(dir);
        let _ = std::fs::remove_dir_all(store_dir);
    }

    #[test]
    fn idle_window_does_not_delay_failed_or_stopped_results_or_busy_completion() {
        if run_with_private_hot_cache() {
            return;
        }
        use crate::asks::result_coalescing::Context;
        use crate::config::result_coalescing::ResultClass;
        for mode in ["failed", "interrupted", "state", "question", "busy-ended", "owner-queued"] {
            let (world, dir) = world(&format!("returns-quiet-bypass-{mode}"));
            let (store, store_dir) = temp_store(&format!("returns-quiet-bypass-{mode}"));
            let _instance = crate::asks::store::tests::private_authority(&store_dir);
            let runtime = FakeRuntime::idle(&[TARGET, REQUESTER]);
            let now = Utc::now();
            runtime.result_context.borrow_mut().insert(REQUESTER.into(), Context { class: ResultClass::ClaudeSubscription, last_activity: Some(now - chrono::Duration::seconds(1)) });
            answered(&world, &runtime, &store, now);
            assert!(crate::asks::scheduler::tick(&world, &runtime, &store, now).unwrap().events.is_empty());
            store.with_state(|state| {
                match mode {
                    "failed" => state.answers.values_mut().for_each(|a| a.status = AnswerStatus::Failed),
                    "interrupted" => state.answers.values_mut().for_each(|a| a.status = AnswerStatus::Interrupted),
                    "state" => state.deliveries.values_mut().for_each(|d| { d.kind = DeliveryKind::State; d.ref_id = "stopped".into(); }),
                    "question" => state.deliveries.values_mut().for_each(|d| d.kind = DeliveryKind::Question),
                    _ => (),
                }
            }).unwrap();
            if mode == "question" {
                let state = store.snapshot().unwrap();
                assert!(!crate::asks::result_coalescing::hold(&state, REQUESTER, runtime.result_context.borrow()[REQUESTER], crate::config::result_coalescing::ResultCoalescing::default(), now));
                let _ = std::fs::remove_dir_all(dir);
                let _ = std::fs::remove_dir_all(store_dir);
                continue;
            }
            if mode == "owner-queued" {
                let params = crate::management::v2::user_input::parse_user_input_submit_params(&json!({
                    "clientUserMessageId":"owner-during-quiet", "origin":{"kind":"other","clientId":"test"},
                    "strategy":"queue", "input":[{"type":"text","text":"owner"}]
                })).unwrap();
                store.queue_repository().unwrap().enqueue(REQUESTER, "thread", "owner-request", &params).unwrap();
            }
            if mode == "busy-ended" {
                runtime.result_context.borrow_mut().get_mut(REQUESTER).unwrap().last_activity = Some(now);
            }
            assert_eq!(crate::asks::scheduler::tick(&world, &runtime, &store, now).unwrap().events.len(), 1, "{mode}");
            let _ = std::fs::remove_dir_all(dir);
            let _ = std::fs::remove_dir_all(store_dir);
        }
    }

    #[test]
    fn wait_claims_a_result_inside_the_idle_quiet_window() {
        use crate::asks::result_coalescing::Context;
        use crate::config::result_coalescing::ResultClass;
        let (world, dir) = world("returns-quiet-wait");
        let (store, store_dir) = temp_store("returns-quiet-wait");
        let _instance = crate::asks::store::tests::private_authority(&store_dir);
        let runtime = FakeRuntime::idle(&[TARGET, REQUESTER]);
        let now = Utc::now();
        runtime.result_context.borrow_mut().insert(REQUESTER.into(), Context { class: ResultClass::Codex, last_activity: Some(now - chrono::Duration::seconds(1)) });
        let ask = answered(&world, &runtime, &store, now);
        assert!(crate::asks::scheduler::tick(&world, &runtime, &store, now).unwrap().events.is_empty());
        let claimed = store.with_state(|state| crate::asks::delivery::claim_for_wait(state, REQUESTER, &[ask], "wait", now)).unwrap();
        assert_eq!(claimed.len(), 1);
        assert!(crate::asks::scheduler::tick(&world, &runtime, &store, now + chrono::Duration::seconds(31)).unwrap().events.is_empty());
        let _ = std::fs::remove_dir_all(dir);
        let _ = std::fs::remove_dir_all(store_dir);
    }

    #[test]
    fn busy_urgent_batch_keeps_old_wait_with_windows_on_or_off() {
        if run_with_private_hot_cache() {
            return;
        }
        use crate::asks::result_coalescing::Context;
        use crate::config::result_coalescing::ResultClass;
        for enabled in [true, false] {
            let (mut world, dir) = world(&format!("busy-urgent-{enabled}"));
            world.result_settings.claude_subscription.enabled = enabled;
            let (store, store_dir) = temp_store("busy-urgent");
            let _instance = crate::asks::store::tests::private_authority(&store_dir);
            let runtime = FakeRuntime::idle(&[TARGET, REQUESTER]);
            runtime.next_step.set(true);
            runtime.set(REQUESTER, |s| s.active_turn_id = Some("busy".into()));
            let now = Utc::now();
            runtime.result_context.borrow_mut().insert(REQUESTER.into(), Context { class: ResultClass::ClaudeSubscription, last_activity: Some(now - chrono::Duration::seconds(1)) });
            let completed = answered_named(&world, &runtime, &store, now, "completed");
            let failed = answered_named(&world, &runtime, &store, now + chrono::Duration::seconds(1), "failed");
            store.with_state(|state| state.answers.values_mut().filter(|a| a.ask_id == failed).for_each(|a| a.status = AnswerStatus::Failed)).unwrap();
            for secs in [2, 119] {
                let mut report = TickReport::default();
                admit_events(&world, &runtime, &store, &mut report, now + chrono::Duration::seconds(secs)).unwrap();
                assert!(report.events.is_empty() && runtime.steered.borrow().is_empty(), "enabled={enabled}");
            }
            let mut report = TickReport::default();
            admit_events(&world, &runtime, &store, &mut report, now + chrono::Duration::seconds(120)).unwrap();
            let steered = runtime.steered.borrow();
            assert_eq!(steered.len(), 1);
            assert_eq!(steered[0].1.asks, vec![completed, failed]);
            drop(steered);
            let _ = std::fs::remove_dir_all(dir);
            let _ = std::fs::remove_dir_all(store_dir);
        }
    }

    #[test]
    fn disabled_idle_window_delivers_success_at_once() {
        if run_with_private_hot_cache() {
            return;
        }
        use crate::asks::result_coalescing::Context;
        use crate::config::result_coalescing::ResultClass;
        let (mut world, dir) = world("disabled-idle-window");
        world.result_settings.codex.enabled = false;
        let (store, store_dir) = temp_store("disabled-idle-window");
        let _instance = crate::asks::store::tests::private_authority(&store_dir);
        let runtime = FakeRuntime::idle(&[TARGET, REQUESTER]);
        let now = Utc::now();
        runtime.result_context.borrow_mut().insert(REQUESTER.into(), Context { class: ResultClass::Codex, last_activity: Some(now - chrono::Duration::seconds(1)) });
        answered(&world, &runtime, &store, now);
        let mut report = TickReport::default();
        admit_events(&world, &runtime, &store, &mut report, now).unwrap();
        assert_eq!(report.events.len(), 1);
        let _ = std::fs::remove_dir_all(dir);
        let _ = std::fs::remove_dir_all(store_dir);
    }

    /// r217h2: results for a busy requester wait for its turn to end; once
    /// pending 120 s they are read at its next step (`soon`, no turn of their
    /// own), acknowledged once the receipt shows them read, and never sent
    /// again (not at the turn end either). A runtime without `soon` (Claude,
    /// old natives) keeps waiting for the turn to end.
    #[test]
    fn busy_requester_reads_results_at_its_next_step_after_the_wait() {
        if run_with_private_hot_cache() {
            return;
        }
        let (world, dir) = world("returns-next-step");
        let (store, store_dir) = temp_store("returns-next-step");
        let _instance = crate::asks::store::tests::private_authority(&store_dir);
        let runtime = FakeRuntime::idle(&[TARGET, REQUESTER]);
        let now = Utc::now();
        runtime.set(REQUESTER, |status| status.active_turn_id = Some("turn-busy".into()));
        let ask = answered(&world, &runtime, &store, now);
        let at = |secs: i64| now + chrono::Duration::seconds(secs);
        // No `soon`: waits, even long after the busy wait.
        for secs in [1, 130, 3600] {
            assert!(crate::asks::scheduler::tick(&world, &runtime, &store, at(secs)).unwrap().events.is_empty());
        }
        assert!(runtime.steered.borrow().is_empty() && runtime.submitted.borrow().len() == 1, "only the ask itself");
        // Takes `soon`: still waits within the busy wait (a fresh result).
        runtime.next_step.set(true);
        let (store2, store2_dir) = temp_store("returns-next-step-fresh");
        answered(&world, &runtime, &store2, now);
        for secs in [1, 60, 119] {
            assert!(crate::asks::scheduler::tick(&world, &runtime, &store2, at(secs)).unwrap().events.is_empty());
        }
        assert!(runtime.steered.borrow().is_empty());
        let state = store2.snapshot().unwrap();
        assert!(state.deliveries.values().all(|d| d.state == DeliveryState::Pending) && state.leases.is_empty());
        // Pending 120 s: read at the next step, as the same ANSWER event.
        let exclusive_before = runtime.submitted.borrow().len();
        let report = crate::asks::scheduler::tick(&world, &runtime, &store2, at(120)).unwrap();
        assert_eq!(report.events.len(), 1);
        assert_eq!(runtime.submitted.borrow().len(), exclusive_before, "no exclusive turn");
        let (session, event) = runtime.steered.borrow().last().cloned().unwrap();
        assert_eq!(session, REQUESTER);
        assert!(is_next_step_event(&event.message_id), "{}", event.message_id);
        assert_eq!(event.event_type, render::ANSWER_EVENT);
        assert!(event.text.contains("done: 42"));
        let state = store2.snapshot().unwrap();
        assert!(state.leases[REQUESTER].turn_id.is_none());
        assert!(state.deliveries.values().all(|d| d.state == DeliveryState::QueuedAsEvent));
        // Not read yet: nothing resent, a wait cannot claim it, lease kept.
        for secs in [121, 125] {
            crate::asks::scheduler::tick(&world, &runtime, &store2, at(secs)).unwrap();
        }
        assert_eq!(runtime.steered.borrow().len(), 1);
        assert!(store2.with_state(|state| super::super::delivery::claim_for_wait(state, REQUESTER, &[], "w", at(125))).unwrap().is_empty());
        assert!(store2.snapshot().unwrap().leases.contains_key(REQUESTER));
        // Read at the busy turn's next step: acknowledged, lease released.
        runtime
            .native
            .borrow_mut()
            .insert(event.message_id.clone(), NativeMessageStatus::Persisted { turn_id: "turn-busy".into() });
        crate::asks::scheduler::tick(&world, &runtime, &store2, at(126)).unwrap();
        let state = store2.snapshot().unwrap();
        assert!(!state.leases.contains_key(REQUESTER));
        assert!(state.deliveries.values().all(|d| d.state == DeliveryState::Acknowledged));
        assert!(state.events.values().all(|e| e.acknowledged && e.turn_id.as_deref() == Some("turn-busy")));
        // The busy turn ends: no event turn, nothing resent, ever.
        crate::asks::observe::observe(&store2, REQUESTER, "turn/completed", &json!({"turn": {"id": "turn-busy", "status": "completed"}}), at(200)).unwrap();
        runtime.set(REQUESTER, |status| status.active_turn_id = None);
        for secs in [200, 4000] {
            assert!(crate::asks::scheduler::tick(&world, &runtime, &store2, at(secs)).unwrap().events.is_empty());
        }
        assert_eq!(runtime.submitted.borrow().len(), exclusive_before);
        assert_eq!(runtime.steered.borrow().len(), 1);
        // The first store (no `soon` then): its turn ends, one exclusive turn.
        runtime.next_step.set(false);
        let report = crate::asks::scheduler::tick(&world, &runtime, &store, at(4000)).unwrap();
        assert_eq!(report.events.len(), 1);
        let state = store.snapshot().unwrap();
        assert!(state.deliveries.values().filter(|d| d.ask_id == ask).all(|d| d.state == DeliveryState::Acknowledged));
        for dir in [dir, store_dir, store2_dir] {
            let _ = std::fs::remove_dir_all(dir);
        }
    }

    /// 023 Q3: a delegation the owner refused in review reaches a busy
    /// requester at its next step at once (no busy wait), once; the admission
    /// snapshot says so too. Without `soon` it still waits for the turn end.
    #[test]
    fn review_refusal_reaches_a_busy_requester_at_its_next_step_at_once() {
        if run_with_private_hot_cache() {
            return;
        }
        let (world, dir) = world("returns-refusal");
        let (store, store_dir) = temp_store("returns-refusal");
        let _instance = crate::asks::store::tests::private_authority(&store_dir);
        let runtime = FakeRuntime::idle(&[TARGET, REQUESTER]);
        let now = Utc::now();
        let at = |secs: i64| now + chrono::Duration::seconds(secs);
        runtime.set(REQUESTER, |status| status.active_turn_id = Some("turn-busy".into()));
        // What the scheduler does on GateVerdict::Rejected.
        let ask_id = store.with_state(|state| {
            let ask = state.create_ask(new_ask("refused", "please"), now).unwrap().0;
            state.update_ask(&ask.ask_id, now, |ask| {
                ask.execution = ExecutionState::Rejected;
                ask.closed = Some(CloseOutcome::Completed);
                ask.closed_at = Some(now_rfc3339(now));
            });
            let ask = (*state.asks[&ask.ask_id]).clone();
            super::super::delivery::record_state_delivery(state, &ask, "rejected", now);
            ask.ask_id
        }).unwrap();
        let state = store.snapshot().unwrap();
        assert!(pending_review_refusal(&state, REQUESTER));
        assert!(!pending_review_refusal(&state, TARGET));
        assert!(snapshot_timing(&store).iter().all(|(timing, _)| timing == "nextStep"), "{:?}", snapshot_timing(&store));
        // No `soon`: waits for the turn to end, as before.
        assert!(crate::asks::scheduler::tick(&world, &runtime, &store, at(1)).unwrap().events.is_empty());
        // Takes `soon`: read at the next step one second later, not after 120 s.
        runtime.next_step.set(true);
        let report = crate::asks::scheduler::tick(&world, &runtime, &store, at(1)).unwrap();
        assert_eq!(report.events.len(), 1);
        let (session, event) = runtime.steered.borrow().last().cloned().unwrap();
        assert_eq!(session, REQUESTER);
        assert!(is_next_step_event(&event.message_id), "{}", event.message_id);
        assert!(event.asks.iter().any(|ask| ask == &ask_id) || event.text.contains(&ask_id), "{event:?}");
        // Once: not resent while unread.
        crate::asks::scheduler::tick(&world, &runtime, &store, at(2)).unwrap();
        assert_eq!(runtime.steered.borrow().len(), 1);
        for dir in [dir, store_dir] {
            let _ = std::fs::remove_dir_all(dir);
        }
    }

    /// Another ask of REQUESTER answered at `at` (TARGET runs it at once).
    fn answer_more(world: &crate::asks::scheduler::tests::FakeWorld, runtime: &FakeRuntime, store: &AskStore, action: &str, at: DateTime<Utc>) -> String {
        let ask = store.with_state(|state| state.create_ask(new_ask(action, action), at).unwrap().0.ask_id).unwrap();
        crate::asks::scheduler::tick(world, runtime, store, at).unwrap();
        let turn = store.snapshot().unwrap().leases[TARGET].turn_id.clone().unwrap();
        crate::asks::observe::observe(
            store,
            TARGET,
            "item/completed",
            &json!({"turnId": turn, "item": {"type": "agentMessage", "text": format!("done: {action}")}}),
            at,
        )
        .unwrap();
        crate::asks::observe::observe(store, TARGET, "turn/completed", &json!({"turn": {"id": turn, "status": "completed"}}), at).unwrap();
        finish_turn(runtime, store, TARGET);
        ask
    }

    /// The admission snapshot rows of REQUESTER's results: `(timing, nextStepAt)`.
    fn snapshot_timing(store: &AskStore) -> Vec<(String, Option<DateTime<Utc>>)> {
        let state = store.snapshot().unwrap();
        crate::management::v2::admission::ask_next_step(&state, REQUESTER)
            .into_iter()
            .map(|row| (row.timing, row.next_step_at.as_deref().and_then(super::super::parse_time)))
            .collect()
    }

    /// An owner requester agent (2026-10-12): results that arrive while the requester's
    /// running turn was started by an earlier results event follow the same
    /// busy wait → next step rule as for any busy requester: not before the
    /// wait, read at the next step after it, as a separate next-step event
    /// beside the running turn's lease, which stays exactly as it was and is
    /// still released at that turn's end. The admission snapshot promises the
    /// instant the loop acts.
    #[test]
    fn event_leased_requester_reads_later_results_at_its_next_step() {
        if run_with_private_hot_cache() {
            return;
        }
        let (world, dir) = world("returns-leased-next-step");
        let (store, store_dir) = temp_store("returns-leased-next-step");
        let _instance = crate::asks::store::tests::private_authority(&store_dir);
        let runtime = FakeRuntime::idle(&[TARGET, REQUESTER]);
        runtime.next_step.set(true);
        let now = Utc::now();
        let at = |secs: i64| now + chrono::Duration::seconds(secs);
        answered(&world, &runtime, &store, now);
        // Idle: the first result starts the requester's own event turn.
        assert_eq!(crate::asks::scheduler::tick(&world, &runtime, &store, now).unwrap().events.len(), 1);
        let lease = store.snapshot().unwrap().leases[REQUESTER].clone();
        let event_turn = lease.turn_id.clone().unwrap();
        assert!(matches!(lease.holder, LeaseHolder::Event { .. }) && !is_next_step_event(&lease.native_message_id));
        assert_eq!(runtime.target_status(REQUESTER).active_turn_id.as_deref(), Some(event_turn.as_str()));
        let exclusive = || runtime.submitted.borrow().iter().filter(|(session, _)| session == REQUESTER).count();
        assert_eq!(exclusive(), 1);
        // Two more results 4 s later, inside that turn.
        answer_more(&world, &runtime, &store, "b", at(4));
        answer_more(&world, &runtime, &store, "c", at(4));
        let wait = world.results_busy_wait().unwrap();
        assert_eq!(crate::agent_bus::delivery::wake_busy_wait(), Some(wait), "snapshot and loop use one wait");
        let created = store.snapshot().unwrap().deliveries.values().filter_map(|d| super::super::parse_time(&d.created_at)).max().unwrap();
        let due = created + chrono::Duration::from_std(wait).unwrap();
        let rows = snapshot_timing(&store);
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(|(_, next_step_at)| *next_step_at == Some(due)), "{rows:?}");
        // Not before the wait.
        for secs in [5, 60, 123] {
            assert!(crate::asks::scheduler::tick(&world, &runtime, &store, at(secs)).unwrap().events.is_empty());
        }
        assert!(runtime.steered.borrow().is_empty());
        assert_eq!(store.snapshot().unwrap().leases[REQUESTER], lease);
        // A lease whose turn is no longer the running one waits for its
        // release (turn/completed not observed yet), even when due.
        runtime.set(REQUESTER, |status| status.active_turn_id = Some("turn-other".into()));
        assert!(crate::asks::scheduler::tick(&world, &runtime, &store, due).unwrap().events.is_empty());
        runtime.set(REQUESTER, |status| status.active_turn_id = Some(event_turn.clone()));
        // At the promised instant: one next-step event with both results.
        let report = crate::asks::scheduler::tick(&world, &runtime, &store, due).unwrap();
        assert_eq!(report.events.len(), 1);
        assert_eq!(exclusive(), 1, "no exclusive turn");
        let (session, event) = runtime.steered.borrow().last().cloned().unwrap();
        assert_eq!(session, REQUESTER);
        assert!(is_next_step_event(&event.message_id));
        assert!(event.text.contains("done: b") && event.text.contains("done: c"), "{}", event.text);
        let state = store.snapshot().unwrap();
        assert_eq!(state.leases[REQUESTER], lease, "the running turn's lease is untouched");
        let beside = state.next_step_leases[REQUESTER].clone();
        assert_eq!(beside.native_message_id, event.message_id);
        assert!(beside.turn_id.is_none());
        assert!(snapshot_timing(&store).iter().all(|(timing, _)| timing == "nextStep"));
        // Not read yet: nothing resent.
        crate::asks::scheduler::tick(&world, &runtime, &store, at(130)).unwrap();
        assert_eq!(runtime.steered.borrow().len(), 1);
        // Read at the event turn's next step: acknowledged, the record goes,
        // the lease stays (and admission is not reported as released).
        runtime.native.borrow_mut().insert(event.message_id.clone(), NativeMessageStatus::Persisted { turn_id: event_turn.clone() });
        let report = crate::asks::scheduler::tick(&world, &runtime, &store, at(131)).unwrap();
        assert!(report.released.is_empty());
        let state = store.snapshot().unwrap();
        assert!(state.next_step_leases.is_empty());
        assert_eq!(state.leases[REQUESTER], lease);
        assert!(state.deliveries.values().all(|d| d.state == DeliveryState::Acknowledged));
        // The event turn ends: its lease is released as before, nothing resent.
        crate::asks::observe::observe(&store, REQUESTER, "turn/completed", &json!({"turn": {"id": event_turn, "status": "completed"}}), at(200)).unwrap();
        runtime.set(REQUESTER, |status| status.active_turn_id = None);
        assert!(store.snapshot().unwrap().leases.is_empty());
        for secs in [200, 4000] {
            assert!(crate::asks::scheduler::tick(&world, &runtime, &store, at(secs)).unwrap().events.is_empty());
        }
        assert_eq!((runtime.steered.borrow().len(), exclusive()), (1, 1));
        for dir in [dir, store_dir] {
            let _ = std::fs::remove_dir_all(dir);
        }
    }

    /// The event turn ends before the next-step results were read: the
    /// in-flight record takes the freed admission slot at once (no owner or
    /// other admission slips in before the runtime reads it), and is
    /// released when the runtime shows it read in a turn of its own.
    #[test]
    fn unread_next_step_beside_a_lease_takes_the_slot_at_turn_end() {
        if run_with_private_hot_cache() {
            return;
        }
        let (world, dir) = world("returns-leased-promote");
        let (store, store_dir) = temp_store("returns-leased-promote");
        let _instance = crate::asks::store::tests::private_authority(&store_dir);
        let runtime = FakeRuntime::idle(&[TARGET, REQUESTER]);
        runtime.next_step.set(true);
        let now = Utc::now();
        let at = |secs: i64| now + chrono::Duration::seconds(secs);
        answered(&world, &runtime, &store, now);
        crate::asks::scheduler::tick(&world, &runtime, &store, now).unwrap();
        let event_turn = store.snapshot().unwrap().leases[REQUESTER].turn_id.clone().unwrap();
        answer_more(&world, &runtime, &store, "b", at(1));
        crate::asks::scheduler::tick(&world, &runtime, &store, at(121)).unwrap();
        let message_id = runtime.steered.borrow().last().unwrap().1.message_id.clone();
        crate::asks::observe::observe(&store, REQUESTER, "turn/completed", &json!({"turn": {"id": event_turn, "status": "completed"}}), at(130)).unwrap();
        runtime.set(REQUESTER, |status| status.active_turn_id = None);
        let state = store.snapshot().unwrap();
        assert!(state.next_step_leases.is_empty());
        let promoted = &state.leases[REQUESTER];
        assert_eq!(promoted.native_message_id, message_id);
        assert!(promoted.turn_id.is_none());
        assert!(is_next_step_event(&promoted.native_message_id) && matches!(promoted.holder, LeaseHolder::Event { .. }));
        // Pending: held; read in a turn of its own: acknowledged, released.
        let report = crate::asks::scheduler::tick(&world, &runtime, &store, at(131)).unwrap();
        assert!(report.released.is_empty() && report.events.is_empty());
        runtime.native.borrow_mut().insert(message_id, NativeMessageStatus::Persisted { turn_id: "turn-own".into() });
        let report = crate::asks::scheduler::tick(&world, &runtime, &store, at(132)).unwrap();
        assert_eq!(report.released, vec![REQUESTER.to_string()]);
        let state = store.snapshot().unwrap();
        assert!(state.leases.is_empty() && state.next_step_leases.is_empty());
        assert!(state.deliveries.values().all(|d| d.state == DeliveryState::Acknowledged));
        assert_eq!(runtime.steered.borrow().len(), 1);
        for dir in [dir, store_dir] {
            let _ = std::fs::remove_dir_all(dir);
        }
    }

    /// Decision: an ask-leased turn (the requester handles a delegation it
    /// received) is a busy turn like any other; its own delegations' results
    /// follow the same rule, beside the ask's lease, which stays untouched.
    /// A lease not bound to a turn (a submit in flight) still waits, and a
    /// lease of a turn that is no longer the running one waits for its
    /// release (covered with an event lease above).
    #[test]
    fn ask_leased_requester_reads_results_at_its_next_step_too() {
        if run_with_private_hot_cache() {
            return;
        }
        let (world, dir) = world("returns-ask-leased");
        let (store, store_dir) = temp_store("returns-ask-leased");
        let _instance = crate::asks::store::tests::private_authority(&store_dir);
        let runtime = FakeRuntime::idle(&[TARGET, REQUESTER]);
        runtime.next_step.set(true);
        let now = Utc::now();
        let at = |secs: i64| now + chrono::Duration::seconds(secs);
        answered(&world, &runtime, &store, now);
        // REQUESTER handles a delegation from TARGET in turn-ask; its lease
        // is not bound to a turn yet.
        let lease = store
            .with_state(|state| {
                let mut handled = new_ask("handled", "handle this");
                handled.requester = Requester::Agent { cutex_session_id: TARGET.into(), name: None };
                handled.target_cutex_session_id = REQUESTER.into();
                let handled = state.create_ask(handled, now).unwrap().0.ask_id;
                state.update_ask(&handled, now, |ask| {
                    let mut record = AttemptRecord::submitting(1, "m-handled".into(), 1, now_rfc3339(now));
                    record.state = AttemptState::Running;
                    record.turn_id = Some("turn-ask".into());
                    ask.attempts.push(record);
                    ask.execution = ExecutionState::Running;
                });
                let lease = AdmissionLease {
                    cutex_session_id: REQUESTER.into(),
                    holder: LeaseHolder::Ask { ask_id: handled, attempt: 1 },
                    native_message_id: "m-handled".into(),
                    runtime_generation: 1,
                    turn_id: None,
                    since: now_rfc3339(now),
                };
                state.leases.insert(REQUESTER.into(), lease.clone());
                lease
            })
            .unwrap();
        runtime.set(REQUESTER, |status| status.active_turn_id = Some("turn-ask".into()));
        crate::asks::scheduler::tick(&world, &runtime, &store, at(300)).unwrap();
        assert!(runtime.steered.borrow().is_empty(), "a lease without a turn waits");
        let bound = AdmissionLease { turn_id: Some("turn-ask".into()), ..lease };
        store.with_state(|state| state.leases.insert(REQUESTER.into(), bound.clone())).unwrap();
        // Bound to the running turn: read at the next step, beside it.
        assert_eq!(crate::asks::scheduler::tick(&world, &runtime, &store, at(302)).unwrap().events.len(), 1);
        let message_id = runtime.steered.borrow().last().unwrap().1.message_id.clone();
        let state = store.snapshot().unwrap();
        assert_eq!(state.leases[REQUESTER], bound);
        assert!(state.next_step_leases.contains_key(REQUESTER));
        runtime.native.borrow_mut().insert(message_id, NativeMessageStatus::Persisted { turn_id: "turn-ask".into() });
        crate::asks::scheduler::tick(&world, &runtime, &store, at(303)).unwrap();
        let state = store.snapshot().unwrap();
        assert_eq!(state.leases[REQUESTER], bound);
        assert!(state.next_step_leases.is_empty());
        assert!(state.deliveries.values().filter(|d| d.requester_cutex_session_id == REQUESTER).all(|d| d.state == DeliveryState::Acknowledged));
        for dir in [dir, store_dir] {
            let _ = std::fs::remove_dir_all(dir);
        }
    }

    /// The in-flight record beside a lease is reconciled like a next-step
    /// lease, and only ever removes itself: lost (absent) → sent again once;
    /// a volatile runtime restarted → back to pending; a durable one keeps the
    /// key across the restart; unreconcilable past the grace → passive. The
    /// running turn's lease is never touched by any of these.
    #[test]
    fn next_step_record_beside_a_lease_is_reconciled_without_touching_it() {
        if run_with_private_hot_cache() {
            return;
        }
        let (world, dir) = world("returns-leased-reconcile");
        let runtime = FakeRuntime::idle(&[TARGET, REQUESTER]);
        runtime.next_step.set(true);
        let now = Utc::now();
        let at = |secs: i64| now + chrono::Duration::seconds(secs);
        // An event turn with one more result sent beside its lease.
        let setup = |label: &str| {
            let (store, store_dir) = temp_store(label);
            let _instance = crate::asks::store::tests::private_authority(&store_dir);
            runtime.set(REQUESTER, |status| {
                status.active_turn_id = None;
                status.runtime_generation = 1;
            });
            answered(&world, &runtime, &store, now);
            crate::asks::scheduler::tick(&world, &runtime, &store, now).unwrap();
            let lease = store.snapshot().unwrap().leases[REQUESTER].clone();
            answer_more(&world, &runtime, &store, "b", at(1));
            crate::asks::scheduler::tick(&world, &runtime, &store, at(121)).unwrap();
            let message_id = runtime.steered.borrow().last().unwrap().1.message_id.clone();
            assert!(store.snapshot().unwrap().next_step_leases.contains_key(REQUESTER));
            (store, store_dir, lease, message_id)
        };
        // Lost: released and sent again under a new id beside the same lease.
        let (store, store_dir, lease, first) = setup("returns-leased-absent");
        runtime.native.borrow_mut().insert(first.clone(), NativeMessageStatus::Absent);
        let report = crate::asks::scheduler::tick(&world, &runtime, &store, at(122)).unwrap();
        assert!(report.released.is_empty());
        let state = store.snapshot().unwrap();
        assert_eq!(state.leases[REQUESTER], lease);
        let second = state.next_step_leases[REQUESTER].native_message_id.clone();
        assert_ne!(first, second);
        assert_eq!(runtime.steered.borrow().last().unwrap().1.message_id, second);
        let _ = std::fs::remove_dir_all(store_dir);
        // A volatile runtime restarted (the store, read back from disk, still
        // has the record): next-step input goes back to pending, while the
        // scheduler also settles the old bound event lease (r271.2). The
        // pending input can then start a fresh event; the old event is not resent.
        let (store, store_dir, lease, _) = setup("returns-leased-restart");
        let reread = AskStore::at(&store_dir).snapshot().unwrap();
        assert!(reread.next_step_leases.contains_key(REQUESTER));
        runtime.set(REQUESTER, |status| {
            status.runtime_generation = 2;
            status.active_turn_id = None;
        });
        let steered = runtime.steered.borrow().len();
        let report = crate::asks::scheduler::tick(&world, &runtime, &store, at(122)).unwrap();
        let state = store.snapshot().unwrap();
        assert_ne!(state.leases.get(REQUESTER), Some(&lease));
        let LeaseHolder::Event { event_id } = &lease.holder else { panic!("event lease") };
        assert!(state.events[event_id].acknowledged);
        assert_eq!(report.events.len(), 1, "only the previously unread next-step input starts a new event");
        assert!(state.next_step_leases.is_empty());
        assert!(state.deliveries.values().all(|d| d.state == DeliveryState::Acknowledged));
        assert_eq!(runtime.steered.borrow().len(), steered, "not beside a turn the new runtime does not run");
        let _ = std::fs::remove_dir_all(store_dir);
        // A durable inbox keeps the key across the restart and reads it.
        runtime.durable_next_step.set(true);
        let (store, store_dir, lease, message_id) = setup("returns-leased-durable");
        runtime.set(REQUESTER, |status| status.runtime_generation = 2);
        // This bound turn is restored and still running in the new runtime;
        // its history protects the lease independently of the next-step key.
        runtime.turns.borrow_mut().insert(lease.turn_id.clone().unwrap(),
            json!({"id":lease.turn_id,"status":"inProgress"}));
        runtime.native.borrow_mut().insert(message_id.clone(), NativeMessageStatus::Persisted { turn_id: "turn-later".into() });
        crate::asks::scheduler::tick(&world, &runtime, &store, at(122)).unwrap();
        let state = store.snapshot().unwrap();
        assert_eq!(state.leases[REQUESTER], lease);
        assert!(state.next_step_leases.is_empty());
        assert!(state.deliveries.values().all(|d| d.state == DeliveryState::Acknowledged));
        let _ = std::fs::remove_dir_all(store_dir);
        // Unreconcilable past the grace: passive, owner told, lease kept.
        let (store, store_dir, lease, message_id) = setup("returns-leased-unavailable");
        runtime.native.borrow_mut().insert(message_id, NativeMessageStatus::Unavailable("lost".into()));
        let grace = crate::asks::EVENT_UNAVAILABLE_GRACE_SECS;
        crate::asks::scheduler::tick(&world, &runtime, &store, at(122)).unwrap();
        let report = crate::asks::scheduler::tick(&world, &runtime, &store, at(122 + grace)).unwrap();
        assert!(report.released.is_empty());
        let state = store.snapshot().unwrap();
        assert_eq!(state.leases[REQUESTER], lease);
        assert!(state.next_step_leases.is_empty());
        assert!(state.deliveries.values().any(|d| d.passive && d.state == DeliveryState::Pending));
        assert!(state.notices.iter().any(|notice| notice.params["code"] == crate::asks::RESULTS_OUTCOME_UNKNOWN));
        for dir in [dir, store_dir] {
            let _ = std::fs::remove_dir_all(dir);
        }
    }

    /// Store format: `nextStepLeases` is additive (absent when empty, so a
    /// store without one is byte-identical; an older store reads with none).
    /// A result ride-along names its delegation (`askId`), so a client can
    /// show and open it; `label` stays the title or the English fallback.
    #[test]
    fn result_ridealong_names_its_ask() {
        let (world, dir) = world("returns-ridealong-ask-id");
        let (store, store_dir) = temp_store("returns-ridealong-ask-id");
        let _instance = crate::asks::store::tests::private_authority(&store_dir);
        let runtime = FakeRuntime::idle(&[TARGET, REQUESTER]);
        runtime.set(REQUESTER, |status| status.active_turn_id = Some("turn-busy".into()));
        let ask = answered(&world, &runtime, &store, Utc::now());
        let rows = crate::management::v2::admission::ask_next_step(&store.snapshot().unwrap(), REQUESTER);
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0].delivery_kind, "answer");
        assert_eq!(rows[0].ask_id.as_deref(), Some(ask.as_str()));
        let value = serde_json::to_value(&rows[0]).unwrap();
        assert_eq!(value["askId"], json!(ask));
        assert!(value["label"].is_string());
        // admission-ridealong-detail: the delegate and the answer's first line.
        assert_eq!(value["from"], "Kimi");
        assert_eq!(value["preview"], "done: 42");
        assert!(value.get("fromHost").is_none());
        // A local delegate: its session (the desktop shows its avatar).
        assert_eq!(value["fromCutexSessionId"], TARGET);
        let mut bus = rows[0].clone();
        bus.ask_id = None;
        assert!(serde_json::to_value(&bus).unwrap().get("askId").is_none());
        let _ = std::fs::remove_dir_all(dir);
        let _ = std::fs::remove_dir_all(store_dir);
    }

    #[test]
    fn next_step_leases_are_optional_in_the_store() {
        let empty = serde_json::to_value(AskState::default()).unwrap();
        assert!(empty.get("nextStepLeases").is_none());
        let old: AskState = serde_json::from_value(json!({"leases": {}})).unwrap();
        assert!(old.next_step_leases.is_empty());
        let mut state = AskState::default();
        state.next_step_leases.insert(REQUESTER.into(), AdmissionLease {
            cutex_session_id: REQUESTER.into(),
            holder: LeaseHolder::Event { event_id: "aev-1".into() },
            native_message_id: format!("{NEXT_STEP_EVENT_PREFIX}-1"),
            runtime_generation: 1,
            turn_id: None,
            since: "2026-10-12T00:00:00Z".into(),
        });
        let value = serde_json::to_value(&state).unwrap();
        assert_eq!(value["nextStepLeases"][REQUESTER]["nativeMessageId"], format!("{NEXT_STEP_EVENT_PREFIX}-1"));
        assert_eq!(serde_json::from_value::<AskState>(value).unwrap(), state);
        // Without its event it is dropped on the next write.
        promote_next_step_leases(&mut state);
        assert!(state.next_step_leases.is_empty() && state.leases.is_empty());
    }

    /// r217h2: a next-step event the runtime lost (status absent, or a
    /// runtime restart before it was read) goes back to pending and is sent
    /// once more; one that was read is never sent again.
    #[test]
    fn lost_next_step_results_are_sent_again_once() {
        if run_with_private_hot_cache() {
            return;
        }
        let (world, dir) = world("returns-next-step-lost");
        let (store, store_dir) = temp_store("returns-next-step-lost");
        let _instance = crate::asks::store::tests::private_authority(&store_dir);
        let runtime = FakeRuntime::idle(&[TARGET, REQUESTER]);
        runtime.next_step.set(true);
        let now = Utc::now();
        runtime.set(REQUESTER, |status| status.active_turn_id = Some("turn-busy".into()));
        answered(&world, &runtime, &store, now);
        let at = |secs: i64| now + chrono::Duration::seconds(secs);
        crate::asks::scheduler::tick(&world, &runtime, &store, at(150)).unwrap();
        let first = runtime.steered.borrow().last().cloned().unwrap().1.message_id;
        // Absent: released, and sent again under a new id (same tick).
        runtime.native.borrow_mut().insert(first.clone(), NativeMessageStatus::Absent);
        crate::asks::scheduler::tick(&world, &runtime, &store, at(151)).unwrap();
        assert_eq!(runtime.steered.borrow().len(), 2);
        let second = runtime.steered.borrow().last().cloned().unwrap().1.message_id;
        assert_ne!(first, second);
        let state = store.snapshot().unwrap();
        assert_eq!(state.events.len(), 1, "the lost event is gone");
        assert!(state.deliveries.values().all(|d| d.state == DeliveryState::QueuedAsEvent));
        crate::asks::scheduler::tick(&world, &runtime, &store, at(152)).unwrap();
        assert_eq!(runtime.steered.borrow().len(), 2);
        // The runtime restarts before reading it: back to pending; the new
        // (idle) runtime gets one exclusive event.
        runtime.set(REQUESTER, |status| {
            status.runtime_generation = 2;
            status.active_turn_id = None;
        });
        let exclusive_before = runtime.submitted.borrow().len();
        crate::asks::scheduler::tick(&world, &runtime, &store, at(160)).unwrap();
        crate::asks::scheduler::tick(&world, &runtime, &store, at(161)).unwrap();
        assert_eq!(runtime.submitted.borrow().len(), exclusive_before + 1);
        assert_eq!(runtime.steered.borrow().len(), 2);
        let state = store.snapshot().unwrap();
        assert!(state.deliveries.values().all(|d| d.state == DeliveryState::Acknowledged));
        let _ = std::fs::remove_dir_all(dir);
        let _ = std::fs::remove_dir_all(store_dir);
    }

    #[test]
    fn durable_next_step_results_keep_their_identity_across_restart_and_unknown_status() {
        if run_with_private_hot_cache() {
            return;
        }
        let (world, dir) = world("returns-durable-next-step");
        let (store, store_dir) = temp_store("returns-durable-next-step");
        let _instance = crate::asks::store::tests::private_authority(&store_dir);
        let runtime = FakeRuntime::idle(&[TARGET, REQUESTER]);
        runtime.next_step.set(true);
        runtime.durable_next_step.set(true);
        let now = Utc::now();
        runtime.set(REQUESTER, |status| status.active_turn_id = Some("turn-busy".into()));
        answered(&world, &runtime, &store, now);
        crate::asks::scheduler::tick(&world, &runtime, &store, now + chrono::Duration::seconds(150)).unwrap();
        let message_id = runtime.steered.borrow().last().unwrap().1.message_id.clone();
        let exclusive_before = runtime.submitted.borrow().len();
        runtime.set(REQUESTER, |status| { status.runtime_generation = 2; status.active_turn_id = None; });
        runtime.native.borrow_mut().insert(message_id.clone(), NativeMessageStatus::Unavailable("timeout".into()));
        crate::asks::scheduler::tick(&world, &runtime, &store, now + chrono::Duration::seconds(151)).unwrap();
        assert_eq!(runtime.steered.borrow().len(), 1);
        assert_eq!(runtime.submitted.borrow().len(), exclusive_before);
        assert!(store.snapshot().unwrap().deliveries.values().all(|delivery| delivery.state == DeliveryState::QueuedAsEvent));
        runtime.native.borrow_mut().insert(message_id, NativeMessageStatus::Persisted { turn_id: "turn-busy".into() });
        crate::asks::scheduler::tick(&world, &runtime, &store, now + chrono::Duration::seconds(152)).unwrap();
        assert_eq!(runtime.submitted.borrow().len(), exclusive_before);
        assert!(store.snapshot().unwrap().deliveries.values().all(|delivery| delivery.state == DeliveryState::Acknowledged));
        let _ = std::fs::remove_dir_all(dir);
        let _ = std::fs::remove_dir_all(store_dir);
    }

    /// Integration review (07): a next-step result claimed into a busy turn
    /// that then failed / was interrupted is held, not replayed. The event is
    /// acknowledged by that turn, the requester's lease released and reported
    /// (the management driver flushes owner input queued behind it), and the
    /// same result is never submitted again.
    #[test]
    fn held_next_step_result_releases_the_requester_lease() {
        if run_with_private_hot_cache() {
            return;
        }
        let (world, dir) = world("returns-held-next-step");
        let (store, store_dir) = temp_store("returns-held-next-step");
        let _instance = crate::asks::store::tests::private_authority(&store_dir);
        let runtime = FakeRuntime::idle(&[TARGET, REQUESTER]);
        runtime.next_step.set(true);
        runtime.durable_next_step.set(true);
        let now = Utc::now();
        runtime.set(REQUESTER, |status| status.active_turn_id = Some("turn-busy".into()));
        answered(&world, &runtime, &store, now);
        crate::asks::scheduler::tick(&world, &runtime, &store, now + chrono::Duration::seconds(150)).unwrap();
        let message_id = runtime.steered.borrow().last().unwrap().1.message_id.clone();
        assert!(store.snapshot().unwrap().leases.contains_key(REQUESTER));
        let submitted = runtime.submitted.borrow().len();
        runtime.set(REQUESTER, |status| status.active_turn_id = None);
        runtime.native.borrow_mut().insert(message_id, NativeMessageStatus::Held {
            reason: "request_uncertain".into(), turn_id: Some("turn-busy".into()),
        });
        let report = crate::asks::scheduler::tick(&world, &runtime, &store, now + chrono::Duration::seconds(151)).unwrap();
        assert_eq!(report.released, vec![REQUESTER.to_string()]);
        let state = store.snapshot().unwrap();
        assert!(!state.leases.contains_key(REQUESTER));
        assert!(state.deliveries.values().all(|delivery| delivery.state == DeliveryState::Acknowledged));
        crate::asks::scheduler::tick(&world, &runtime, &store, now + chrono::Duration::seconds(152)).unwrap();
        assert_eq!(runtime.steered.borrow().len(), 1);
        assert_eq!(runtime.submitted.borrow().len(), submitted);
        let _ = std::fs::remove_dir_all(dir);
        let _ = std::fs::remove_dir_all(store_dir);
    }

    /// Integration review (07): a next-step event whose outcome cannot be
    /// reconciled (lost submit: the durable inbox does not know it, status
    /// keeps failing) no longer holds the requester's lease forever. Past
    /// the grace its results become passive (never re-sent), the owner is
    /// told, and the lease is released; a status that recovers in between
    /// starts the grace over.
    #[test]
    fn unreconcilable_next_step_event_is_settled_after_the_grace() {
        if run_with_private_hot_cache() {
            return;
        }
        let (world, dir) = world("returns-unreconcilable");
        let (store, store_dir) = temp_store("returns-unreconcilable");
        let _instance = crate::asks::store::tests::private_authority(&store_dir);
        let runtime = FakeRuntime::idle(&[TARGET, REQUESTER]);
        runtime.next_step.set(true);
        runtime.durable_next_step.set(true);
        let now = Utc::now();
        let at = |secs: i64| now + chrono::Duration::seconds(secs);
        runtime.set(REQUESTER, |status| status.active_turn_id = Some("turn-busy".into()));
        answered(&world, &runtime, &store, now);
        crate::asks::scheduler::tick(&world, &runtime, &store, at(150)).unwrap();
        let message_id = runtime.steered.borrow().last().unwrap().1.message_id.clone();
        let submitted = runtime.submitted.borrow().len();
        let grace = crate::asks::EVENT_UNAVAILABLE_GRACE_SECS;
        let lost = || NativeMessageStatus::Unavailable("next-step receipt binding mismatch".into());
        runtime.native.borrow_mut().insert(message_id.clone(), lost());
        crate::asks::scheduler::tick(&world, &runtime, &store, at(151)).unwrap();
        // Recovers (pending) once: the grace starts over.
        runtime.native.borrow_mut().insert(message_id.clone(), NativeMessageStatus::Pending);
        crate::asks::scheduler::tick(&world, &runtime, &store, at(151 + grace - 10)).unwrap();
        runtime.native.borrow_mut().insert(message_id.clone(), lost());
        let report = crate::asks::scheduler::tick(&world, &runtime, &store, at(151 + grace)).unwrap();
        assert!(report.released.is_empty());
        assert!(store.snapshot().unwrap().leases.contains_key(REQUESTER), "inside the grace the lease holds");
        let report = crate::asks::scheduler::tick(&world, &runtime, &store, at(151 + 2 * grace)).unwrap();
        assert_eq!(report.released, vec![REQUESTER.to_string()]);
        let state = store.snapshot().unwrap();
        assert!(!state.leases.contains_key(REQUESTER));
        assert!(state.events.is_empty());
        assert!(state.deliveries.values().all(|d| d.state == DeliveryState::Pending && d.passive));
        assert!(state.notices.iter().any(|notice| notice.method == crate::asks::scheduler::DELIVERY_FAILED_EVENT
            && notice.params["code"] == crate::asks::RESULTS_OUTCOME_UNKNOWN));
        // Never sent again, as next step or as an exclusive turn.
        runtime.set(REQUESTER, |status| status.active_turn_id = None);
        crate::asks::scheduler::tick(&world, &runtime, &store, at(152 + 2 * grace)).unwrap();
        assert_eq!(runtime.steered.borrow().len(), 1);
        assert_eq!(runtime.submitted.borrow().len(), submitted);
        let _ = std::fs::remove_dir_all(dir);
        let _ = std::fs::remove_dir_all(store_dir);
    }

    /// r217h2: an idle requester still gets its own exclusive turn at once
    /// (no `soon`), and a requester inside delegation_wait still gets the
    /// results from the wait, also when busy past the busy wait.
    #[test]
    fn idle_and_waiting_requesters_are_unchanged() {
        if run_with_private_hot_cache() {
            return;
        }
        let (world, dir) = world("returns-next-step-idle");
        let (store, store_dir) = temp_store("returns-next-step-idle");
        let _instance = crate::asks::store::tests::private_authority(&store_dir);
        let runtime = FakeRuntime::idle(&[TARGET, REQUESTER]);
        runtime.next_step.set(true);
        let now = Utc::now();
        let ask = answered(&world, &runtime, &store, now);
        // Busy past the busy wait, but waiting on it: the wait claims it.
        runtime.set(REQUESTER, |status| status.active_turn_id = Some("turn-busy".into()));
        store
            .with_state(|state| {
                state.waits.insert(
                    "w".into(),
                    crate::asks::store::WaitRecord {
                        wait_id: "w".into(),
                        cutex_session_id: REQUESTER.into(),
                        action_id: "x".into(),
                        asks: vec![ask.clone()],
                        all: false,
                        started_at: now_rfc3339(now),
                        deadline: now_rfc3339(now + chrono::Duration::seconds(600)),
                        cancel_epoch: 0,
                    },
                )
            })
            .unwrap();
        let later = now + chrono::Duration::seconds(300);
        assert!(crate::asks::scheduler::tick(&world, &runtime, &store, later).unwrap().events.is_empty());
        assert!(runtime.steered.borrow().is_empty());
        let wake = store.snapshot().unwrap();
        assert_eq!(crate::asks::waits::wake_reason(&wake, REQUESTER, &wake.waits["w"], later), Some("answered"));
        // Idle and not waiting: one exclusive turn at once, no `soon`.
        store.with_state(|state| state.waits.clear()).unwrap();
        runtime.set(REQUESTER, |status| status.active_turn_id = None);
        let report = crate::asks::scheduler::tick(&world, &runtime, &store, now + chrono::Duration::seconds(1)).unwrap();
        assert_eq!(report.events.len(), 1);
        assert!(runtime.steered.borrow().is_empty());
        let (session, event) = runtime.submitted.borrow().last().cloned().unwrap();
        assert_eq!(session, REQUESTER);
        assert!(!is_next_step_event(&event.message_id));
        let state = store.snapshot().unwrap();
        assert!(matches!(state.leases[REQUESTER].holder, LeaseHolder::Event { .. }));
        assert!(state.leases[REQUESTER].turn_id.is_some());
        let _ = std::fs::remove_dir_all(dir);
        let _ = std::fs::remove_dir_all(store_dir);
    }

    /// An ANSWER event over the requester's receiver byte policy is never
    /// re-sent (it would be refused again on every tick): its items become
    /// passive (delegation_wait / agent_list still return them) and the owner
    /// gets one `cutex/ask/deliveryFailed`.
    #[test]
    fn too_large_results_event_turns_passive_and_tells_the_owner_once() {
        if run_with_private_hot_cache() {
            return;
        }
        let (world, dir) = world("returns-too-large");
        let (store, store_dir) = temp_store("returns-too-large");
        let _instance = crate::asks::store::tests::private_authority(&store_dir);
        let runtime = FakeRuntime::idle(&[TARGET, REQUESTER]);
        let now = Utc::now();
        let ask = store.with_state(|state| state.create_ask(new_ask("a", "x"), now).unwrap().0.ask_id).unwrap();
        crate::asks::scheduler::tick(&world, &runtime, &store, now).unwrap();
        crate::asks::observe::observe(
            &store,
            TARGET,
            "item/completed",
            &json!({"turnId": "turn-1", "item": {"type": "agentMessage", "text": "done: 42"}}),
            now,
        )
        .unwrap();
        crate::asks::observe::observe(&store, TARGET, "turn/completed", &json!({"turn": {"id": "turn-1", "status": "completed"}}), now).unwrap();
        finish_turn(&runtime, &store, TARGET);
        runtime.outcomes.borrow_mut().push(SubmitOutcome::TooLarge { item_bytes: Some(12_000), limit: Some(10_000) });
        let report = crate::asks::scheduler::tick(&world, &runtime, &store, now).unwrap();
        assert!(report.events.is_empty());
        assert_eq!(report.degraded, vec![REQUESTER.to_string()]);
        let submitted = runtime.submitted.borrow().len();
        let state = store.snapshot().unwrap();
        assert!(state.leases.is_empty());
        assert!(state.events.is_empty());
        let items: Vec<&DeliveryRecord> = state.deliveries.values().filter(|d| d.ask_id == ask).collect();
        assert!(!items.is_empty());
        assert!(items.iter().all(|d| d.passive && d.state == DeliveryState::Pending));
        let notices: Vec<_> = state
            .notices
            .iter()
            .filter(|notice| notice.method == crate::asks::scheduler::DELIVERY_FAILED_EVENT)
            .collect();
        assert_eq!(notices.len(), 1);
        assert_eq!(notices[0].params["kind"], "results");
        assert_eq!(notices[0].params["code"], crate::asks::EVENT_TOO_LARGE);
        assert!(notices[0].params["detail"].as_str().unwrap().contains("about 12000 bytes"));
        // Nothing is re-sent later; a wait still gets the results.
        for later in [now + chrono::Duration::seconds(5), now + chrono::Duration::hours(2)] {
            crate::asks::scheduler::tick(&world, &runtime, &store, later).unwrap();
        }
        assert_eq!(runtime.submitted.borrow().len(), submitted);
        let claimed = store
            .with_state(|state| super::super::delivery::claim_for_wait(state, REQUESTER, &[ask.clone()], "w", now))
            .unwrap();
        assert!(!claimed.is_empty());
        let _ = std::fs::remove_dir_all(dir);
        let _ = std::fs::remove_dir_all(store_dir);
    }

    /// r210 backstop: a compaction in the requester's ANSWER event turn
    /// (natives before r50 drop the event item) steers one reminder listing
    /// the delivered delegations and those awaiting acceptance.
    #[test]
    fn compaction_in_an_event_turn_reminds_the_requester_once() {
        if run_with_private_hot_cache() {
            return;
        }
        let (world, dir) = world("returns-compaction");
        let (store, store_dir) = temp_store("returns-compaction");
        let _instance = crate::asks::store::tests::private_authority(&store_dir);
        let runtime = FakeRuntime::idle(&[TARGET, REQUESTER]);
        let now = Utc::now();
        let mut reviewed = new_ask("a", "Check the counts");
        reviewed.options.review = true;
        let ask = store.with_state(|state| state.create_ask(reviewed, now).unwrap().0.ask_id).unwrap();
        crate::asks::scheduler::tick(&world, &runtime, &store, now).unwrap();
        let target = |method: &str, params: Value| crate::asks::observe::observe(&store, TARGET, method, &params, now).unwrap();
        target("item/completed", json!({"turnId": "turn-1", "item": {"type": "agentMessage", "text": "counts ok"}}));
        target("turn/completed", json!({"turn": {"id": "turn-1", "status": "completed"}}));
        finish_turn(&runtime, &store, TARGET);
        assert_eq!(crate::asks::scheduler::tick(&world, &runtime, &store, now).unwrap().events.len(), 1);
        let state = store.snapshot().unwrap();
        assert_eq!(state.asks[&ask].review, Some(ReviewState::AwaitingAcceptance));
        let turn = state.leases[REQUESTER].turn_id.clone().unwrap();
        let requester = |method: &str, params: Value| crate::asks::observe::observe(&store, REQUESTER, method, &params, now).unwrap();
        // Not a compaction yet; then one compaction seen twice.
        requester("item/started", json!({"turnId": turn, "item": {"type": "contextCompaction", "id": "c1"}}));
        assert!(store.snapshot().unwrap().events.values().all(|event| !event.compaction_reminder_pending));
        requester("item/completed", json!({"turnId": turn, "item": {"type": "contextCompaction", "id": "c1"}}));
        requester("thread/compacted", json!({"threadId": "t", "turnId": turn}));
        crate::asks::scheduler::tick(&world, &runtime, &store, now).unwrap();
        crate::asks::scheduler::tick(&world, &runtime, &store, now).unwrap();
        let steered = runtime.steered.borrow();
        assert_eq!(steered.len(), 1, "reminded once");
        assert_eq!(steered[0].0, REQUESTER);
        assert_eq!(steered[0].1.event_type, render::REMINDER_EVENT);
        assert_eq!(steered[0].1.asks, vec![ask.clone()]);
        let text = &steered[0].1.text;
        assert!(text.contains("Delivered in this turn") && text.contains(&crate::short_ids::agent_id(&ask)) && text.contains("Check the counts"), "{text}");
        assert!(text.contains("delegation_read(") && text.contains("awaiting your acceptance"), "{text}");
        drop(steered);
        assert!(store.snapshot().unwrap().events.values().all(|event| !event.compaction_reminder_pending));
        // The event turn ends as before: lease released.
        requester("turn/completed", json!({"turn": {"id": turn, "status": "completed"}}));
        assert!(!store.snapshot().unwrap().leases.contains_key(REQUESTER));
        let _ = std::fs::remove_dir_all(dir);
        let _ = std::fs::remove_dir_all(store_dir);
    }

    /// r209 reads an event record written with the r210 fields.
    #[test]
    fn event_record_compaction_fields_are_optional() {
        let old = json!({"eventId": "aev-1", "cutexSessionId": REQUESTER, "deliveryIds": [], "nativeMessageId": "m", "acknowledged": true, "createdAt": "2026-10-08T00:00:00Z"});
        let record: EventOutboxRecord = serde_json::from_value(old.clone()).unwrap();
        assert!(!record.compaction_reminder_pending && record.compacted_at.is_none());
        assert_eq!(serde_json::to_value(&record).unwrap(), old, "unset fields are not written");
    }
}

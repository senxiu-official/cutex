//! Runtime events → ask attempts (asks design §5.5, §5.6). Called by the
//! management process for every notification of a bound thread; only
//! sessions holding an admission lease do any work.
//!
//! - `turn/started` of the leased turn: the attempt is `running`.
//! - `item/*` in the leased turn: activity (tool calls, an activity line),
//!   the last final agent message (kept as an artifact), owner steering
//!   (`userMessage` → `ownerSteered`), other external input
//!   (`includedNotes`).
//! - `turn/diff/updated`, `thread/tokenUsage/updated`: answer metadata.
//! - `turn/completed`: the answer — the turn's last non-commentary agent
//!   message (`null` when none) with status, a new answer revision in the
//!   artifact store, one delivery per requester, and the lease released.

use chrono::{DateTime, Utc};
use serde_json::{json, Value};

use super::answer;
use super::model::*;
use super::store::{AskState, AskStore};
use super::{new_id, now_rfc3339, truncate_chars};

/// Methods this observer reads (everything else is skipped cheaply).
pub fn is_relevant(method: &str) -> bool {
    matches!(
        method,
        "turn/started"
            | "error" // r290 P7: retain structured runtime errors until terminal completion.
            | "turn/completed"
            | "item/started"
            | "item/completed"
            | "turn/diff/updated"
            | "thread/tokenUsage/updated"
            | "thread/compacted"
    )
}

/// One compaction shows up as a `contextCompaction` item and (older
/// servers) `thread/compacted`; notifications this close are the same one.
const COMPACTION_DEBOUNCE_SECS: i64 = 30;

/// The native context was compacted during an attempt (r208 backstop for a
/// remote compaction that drops the turn's ASK item): flag the attempt and
/// ask the scheduler to steer a brief reminder into the turn.
fn note_compaction(state: &mut AskState, ask_id: &str, attempt: u32, now: DateTime<Utc>) {
    if !attempt_open(state, ask_id, attempt) {
        return;
    }
    state.update_ask(ask_id, now, |ask| {
        let Some(record) = ask.attempts.iter_mut().find(|record| record.n == attempt) else {
            return;
        };
        let recent = record
            .compacted_at
            .as_deref()
            .and_then(super::parse_time)
            .is_some_and(|at| now - at < chrono::Duration::seconds(COMPACTION_DEBOUNCE_SECS));
        record.compacted_mid_attempt = true;
        if !recent && record.last_message_artifact.is_none() {
            record.compaction_reminder_pending = true;
        }
        record.compacted_at = Some(now_rfc3339(now));
    });
}

/// The requester's context was compacted in the turn carrying an
/// ANSWER/QUESTION event (r210 backstop: natives before r50 drop the turn's
/// event item, so the results are acknowledged but never seen): ask the
/// scheduler to steer a reminder of the delivered delegations.
fn note_event_compaction(state: &mut AskState, event_id: &str, now: DateTime<Utc>) {
    let Some(event) = state.events.get_mut(event_id) else {
        return;
    };
    let recent = event
        .compacted_at
        .as_deref()
        .and_then(super::parse_time)
        .is_some_and(|at| now - at < chrono::Duration::seconds(COMPACTION_DEBOUNCE_SECS));
    if !recent {
        event.compaction_reminder_pending = true;
    }
    event.compacted_at = Some(now_rfc3339(now));
}

fn turn_id_of(method: &str, params: &Value) -> Option<String> {
    match method {
        "turn/started" | "turn/completed" => params.pointer("/turn/id"),
        _ => params.get("turnId"),
    }
    .and_then(Value::as_str)
    .map(str::to_string)
}

/// Whether an item notification is a finished context compaction.
fn is_compaction_item(method: &str, params: &Value) -> bool {
    method == "item/completed" && params.pointer("/item/type").and_then(Value::as_str) == Some("contextCompaction")
}

/// Item types counted as tool calls in the activity summary.
fn is_tool_item(kind: &str) -> bool {
    matches!(
        kind,
        "commandExecution" | "fileChange" | "mcpToolCall" | "dynamicToolCall" | "webSearch" | "collabAgentToolCall" | "imageView"
    )
}

fn activity_line(item: &Value) -> Option<String> {
    let kind = item.get("type")?.as_str()?;
    let line = match kind {
        "commandExecution" => format!("running {}", item.get("command").and_then(Value::as_str).unwrap_or("a command")),
        "fileChange" => "editing files".to_string(),
        "mcpToolCall" => format!(
            "calling {}",
            item.get("tool").and_then(Value::as_str).unwrap_or("a tool")
        ),
        "dynamicToolCall" => format!("calling {}", item.get("tool").and_then(Value::as_str).unwrap_or("a tool")),
        "webSearch" => "searching the web".to_string(),
        "reasoning" => "thinking".to_string(),
        "agentMessage" => "writing".to_string(),
        _ => return None,
    };
    Some(truncate_chars(&line, 160))
}

/// Observe one runtime notification of `session`.
pub fn observe(store: &AskStore, session: &str, method: &str, params: &Value, now: DateTime<Utc>) -> anyhow::Result<()> {
    observe_with(store, session, method, params, now, &|| false)
}

/// [`observe`], where `requeue_on_quota` says whether an ask attempt that
/// failed on the target's exhausted usage limit goes back to the queue
/// (held `blocked(quota)` until the limit resets) instead of failing the
/// delegation. Asked only for such a failure. The management process
/// answers it for Claude targets whose quota auto-continue is on (that
/// tracks the reset and holds the target until then).
pub fn observe_with(
    store: &AskStore,
    session: &str,
    method: &str,
    params: &Value,
    now: DateTime<Utc>,
    requeue_on_quota: &dyn Fn() -> bool,
) -> anyhow::Result<()> {
    observe_inner(store, session, method, params, now, requeue_on_quota, None)
}

/// Replay a terminal history fact missed while the observer was disconnected.
/// The lease captured before the native read must still be current.
pub fn observe_bound_completion(
    store: &AskStore, lease: &AdmissionLease, turn: &Value, now: DateTime<Utc>,
    requeue_on_quota: &dyn Fn() -> bool,
) -> anyhow::Result<()> {
    if turn.get("id").and_then(Value::as_str) != lease.turn_id.as_deref()
        || !matches!(turn.get("status").and_then(Value::as_str), Some("completed" | "failed" | "interrupted")) {
        return Ok(());
    }
    observe_inner(store, &lease.cutex_session_id, "turn/completed", &json!({"turn":turn}), now, requeue_on_quota, Some(lease))
}

/// Compare-and-remove for non-Ask bound leases. Preserve the accepted event
/// and its receipts even when its observer missed the terminal notification.
pub(crate) fn release_bound_input(store: &AskStore, lease: &AdmissionLease, now: DateTime<Utc>) -> anyhow::Result<()> {
    let Some(turn_id) = lease.turn_id.as_deref() else { return Ok(()); };
    if matches!(lease.holder, LeaseHolder::Ask { .. }) { return Ok(()); }
    store.with_state(|state| {
        if state.leases.get(&lease.cutex_session_id) != Some(lease) { return; }
        if let LeaseHolder::Event { event_id } = &lease.holder {
            super::delivery::acknowledge_event(state, event_id, turn_id, now);
            if let Some(event) = state.events.get_mut(event_id) {
                event.compaction_reminder_pending = false;
            }
        }
        state.leases.remove(&lease.cutex_session_id);
    })
}

fn observe_inner(
    store: &AskStore, session: &str, method: &str, params: &Value,
    now: DateTime<Utc>, requeue_on_quota: &dyn Fn() -> bool, expected: Option<&AdmissionLease>,
) -> anyhow::Result<()> {
    if !is_relevant(method) {
        return Ok(());
    }
    let Some(turn_id) = turn_id_of(method, params) else {
        return Ok(());
    };
    if method == "turn/completed" {
        // 054 §2.10: results this turn accepted but did not prove read.
        if let Some(status @ ("interrupted" | "failed")) = params.pointer("/turn/status").and_then(Value::as_str) {
            super::ledger::results_turn_ended(store, session, &turn_id, status);
        }
    }
    // Keep only identity and artifact readers, never an owned AskState (or
    // an old shared generation) while waiting for the subsequent write.
    let projection = store.project_snapshot(|state| {
        let lease = state.leases.get(session)?;
        if expected.is_some_and(|expected| expected != lease) { return None; }
        if lease.turn_id.as_deref() != Some(turn_id.as_str()) { return None; }
        let mut readers = Vec::new();
        let mut own_message = None;
        if let LeaseHolder::Ask { ask_id, attempt } = &lease.holder {
            if let Some(ask) = state.asks.get(ask_id) {
                if method == "item/completed" && answer::is_final_agent_message(&params["item"]) {
                    readers = AskState::ask_sessions(ask);
                }
                if matches!(method, "item/started" | "item/completed") {
                    own_message = ask.attempts.iter().find(|record| record.n == *attempt)
                        .map(|record| record.native_message_id.clone());
                }
            }
        }
        Some((lease.clone(), readers, own_message))
    })?;
    let Some((lease, readers, own_message)) = projection else {
        return Ok(());
    };
    let holder = lease.holder.clone();
    if let LeaseHolder::Event { event_id } = &holder {
        if method == "thread/compacted" || is_compaction_item(method, params) {
            let event_id = event_id.clone();
            store.with_state(|state| note_event_compaction(state, &event_id, now))?;
            return Ok(());
        }
        if method == "turn/completed" {
            if crate::management::v2::model_overload_retry::holds_default(session, Some(&turn_id)) { return Ok(()); }
            release_bound_input(store, &lease, now)?;
        }
        return Ok(());
    }
    if matches!(holder, LeaseHolder::Owner) && method == "turn/completed" {
        if !crate::management::v2::model_overload_retry::holds_default(session, Some(&turn_id)) {
            release_bound_input(store, &lease, now)?;
        }
        return Ok(());
    }
    let LeaseHolder::Ask { ask_id, attempt } = holder else {
        return Ok(());
    };
    if method == "thread/compacted" || is_compaction_item(method, params) {
        store.with_state(|state| note_compaction(state, &ask_id, attempt, now))?;
        if method == "thread/compacted" {
            return Ok(());
        }
    }
    match method {
        // r290 P7: retryable diagnostics alone do not end or notify a delegation.
        "error" if params.get("willRetry").and_then(Value::as_bool) != Some(true) => {
            store.with_records(&[&ask_id], |state| {
                // r290 P7: a delayed diagnostic cannot alter a replacement lease.
                if state.leases.get(session) != Some(&lease) || !attempt_open(state, &ask_id, attempt) { return; }
                state.update_ask(&ask_id, now, |ask| {
                    if let Some(record) = ask.attempts.iter_mut().find(|r| r.n == attempt) {
                        record.handler_failure = Some(super::handler_failure::diagnostic(
                            &params["error"], record.turn_id.as_deref(), &record.activity, now));
                    }
                });
            })?;
        }
        "turn/started" => {
            store.with_state(|state| {
                if state.leases.get(session) != Some(&lease) || !attempt_open(state, &ask_id, attempt) { return; }
                if !state.asks.get(&ask_id).is_some_and(|ask| !ask.execution.is_terminal()
                    && ask.current_attempt().is_some_and(|record| record.n == attempt && !record.stop_requested
                        && record.native_message_id == lease.native_message_id && record.runtime_generation == lease.runtime_generation
                        && record.turn_id == lease.turn_id)) { return; }
                state.update_ask(&ask_id, now, |ask| {
                    if let Some(record) = ask.attempts.iter_mut().find(|record| record.n == attempt) {
                        if matches!(record.state, AttemptState::Submitting | AttemptState::Admitted) {
                            record.state = AttemptState::Running;
                        }
                        record.started_at.get_or_insert_with(|| now_rfc3339(now));
                        record.activity.last_activity_at=Some(now_rfc3339(now));
                    }
                    if !ask.execution.is_terminal() {
                        ask.execution = ExecutionState::Running;
                    }
                });
            })?;
        }
        "item/started" | "item/completed" => {
            let item = params.get("item").cloned().unwrap_or(Value::Null);
            let kind = item.get("type").and_then(Value::as_str).unwrap_or("").to_string();
            let mut message_artifact = None;
            if method == "item/completed" && answer::is_final_agent_message(&item) {
                if let Some(text) = answer::agent_message_text(&item) {
                    message_artifact = Some(store.prepare_artifact(text.as_bytes(), "text/markdown; charset=utf-8", &readers, Some(&ask_id), now)?);
                }
            }
            let job_result = method == "item/completed" && super::awaits::submitted_job(&item).is_some();
            let mut tool_progress = super::model::Activity::default();
            if method == "item/completed" {
                super::continuation::runtime::observe_tool_progress(&mut tool_progress, &item);
            }
            let update = |state: &mut AskState| {
                state.update_ask(&ask_id, now, |ask| {
                    let track_progress = method == "item/completed"
                        && ask.bounded_continuation.current.is_some();
                    let Some(record) = ask.attempts.iter_mut().find(|record| record.n == attempt) else {
                        return;
                    };
                    // r290 P6: a tool can stay active longer than the quiet threshold.
                    if is_tool_item(&kind) {
                        if let Some(id) = item.get("id").and_then(Value::as_str) {
                            if method == "item/started" {
                                record.activity.in_flight_tools.entry(id.to_string()).or_insert_with(|| now_rfc3339(now));
                            } else {
                                record.activity.in_flight_tools.remove(id);
                            }
                        }
                        record.activity.last_activity_at = Some(now_rfc3339(now));
                    }
                    if track_progress {
                        super::continuation::runtime::merge_tool_progress(&mut record.activity, tool_progress.clone());
                    }
                    if method == "item/started" {
                        if is_tool_item(&kind) || kind == "agentMessage" {
                            record.activity.last_activity_at=Some(now_rfc3339(now));
                        }
                        if is_tool_item(&kind) {
                            record.activity.tool_calls += 1;
                        }
                        if let Some(line) = activity_line(&item) {
                            record.activity.line = Some(line);
                        }
                        if kind == "userMessage" {
                            record.owner_steered = true;
                        }
                    }
                    if kind == "functionCallOutput"
                        && item.get("externalInputView").is_some_and(|view| !view.is_null() && !super::views::is_delegation_view(view))
                    {
                        if let Some(id) = item.get("id").and_then(Value::as_str) {
                            if Some(id) != own_message.as_deref() && !record.included_notes.iter().any(|note| note == id) {
                                record.included_notes.push(id.to_string());
                            }
                        }
                    }
                    if let Some(artifact) = &message_artifact {
                        record.activity.last_activity_at=Some(now_rfc3339(now));
                        record.last_message_artifact = Some(artifact.artifact_id.clone());
                        // A final answer is already visible. A reminder now
                        // only invites a second summary while completion is
                        // still in flight to the observer.
                        record.compaction_reminder_pending = false;
                    }
                });
                if job_result {
                    super::awaits::observe_item(state, &ask_id, attempt, &item, now);
                }
            };
            if job_result {
                store.with_state(update)?;
            } else {
                store.edit_attempt_metadata(&lease, message_artifact.as_ref(), update)?;
            }
        }
        "turn/diff/updated" => {
            if let Some(diff) = params.get("diff").and_then(Value::as_str) {
                let artifact = store.prepare_artifact(diff.as_bytes(), "text/x-diff; charset=utf-8", &[], Some(&ask_id), now)?;
                store.edit_attempt_metadata(&lease, Some(&artifact), |state| {
                    state.update_ask(&ask_id, now, |ask| {
                        if let Some(record) = ask.attempts.iter_mut().find(|record| record.n == attempt) {
                            record.native_diff_artifact = Some(artifact.artifact_id.clone());
                        }
                    });
                })?;
            }
        }
        "thread/tokenUsage/updated" => {
            let usage = params.get("tokenUsage").cloned();
            store.edit_attempt_metadata(&lease, None, |state| {
                state.update_ask(&ask_id, now, |ask| {
                    if let Some(record) = ask.attempts.iter_mut().find(|record| record.n == attempt) {
                        record.token_usage = usage.clone();
                    }
                });
            })?;
        }
        "turn/completed" => {
            let turn = params.get("turn").cloned().unwrap_or(Value::Null);
            // r290 P7: quota requeue is still permitted, but its requester also
            // receives the bounded failure diagnostic rather than only a hold.
            if crate::management::v2::quota_continue::quota_failure(&turn)
                && !store.inspect(|state| state.asks.get(&ask_id)
                    .is_some_and(|ask| super::continuation::runtime::has_active_plan(ask, attempt)))?
                && requeue_quota_failure(store, session, &ask_id, attempt, &turn, requeue_on_quota, now, expected)?
            {
                return Ok(());
            }
            if let Some(expected) = expected {
                finalize_fenced(store, session, &ask_id, attempt, &turn, None, now, expected)?;
            } else {
                finalize(store, session, &ask_id, attempt, &turn, None, now)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// An ask attempt whose turn failed because the target's usage limit is
/// exhausted (owner report 2026-10-14: a Claude Director's delegation
/// failed on `rate_limit` and was closed as failed; nothing ran it again
/// after the reset). The attempt ends `failed` (its error kept), but the
/// delegation stays open: back to `queued` (a continuation stays a pending
/// continuation), held `blocked(quota)`, no answer and no requester
/// delivery. The scheduler redelivers it as the next attempt once the
/// target is no longer quota-blocked. Not for a stopped attempt, an
/// `ifBusy: fail` ask, or past [`super::QUOTA_REQUEUE_LIMIT`]. Returns
/// whether the ask was requeued (else the caller finalizes as usual).
/// Appended to the error of an attempt [`requeue_quota_failure`] put back.
pub const QUOTA_REQUEUED_NOTE: &str =
    "[cutex: the delegation went back to the queue and is delivered again automatically once the usage limit resets.]";

fn requeue_quota_failure(
    store: &AskStore,
    session: &str,
    ask_id: &str,
    attempt: u32,
    turn: &Value,
    requeue_on_quota: &dyn Fn() -> bool,
    now: DateTime<Utc>,
    expected: Option<&AdmissionLease>,
) -> anyhow::Result<bool> {
    let Some(ask) = store.snapshot()?.asks.get(ask_id).cloned() else {
        return Ok(false);
    };
    let stop_requested = ask.attempts.iter().find(|record| record.n == attempt).is_none_or(|record| record.stop_requested);
    // r290 P7: owner Stop must not turn into a quota-failure wake either.
    let owner_stopped = store.inspect(|state| ask.attempts.iter().find(|r|r.n == attempt)
        .is_some_and(|record|super::handler_failure::owner_stopped(state, session, record)))?;
    if !ask.is_open()
        || ask.remote.is_some()
        || stop_requested
        || owner_stopped
        || ask.options.if_busy == IfBusy::Fail
        || ask.quota_requeues >= super::QUOTA_REQUEUE_LIMIT
        || !requeue_on_quota()
    {
        return Ok(false);
    }
    // r290 P7
    let record = ask.attempts.iter().find(|r|r.n == attempt).unwrap();
    let schedule = super::handler_failure::quota_schedule(session, record.runtime_generation, record.turn_id.as_deref());
    let workflow_step = crate::workflows::asks_bridge::is_workflow_step(&ask);
    if workflow_step && crate::workflows::asks_bridge::step_may_have_effects(&ask, record) {
        return Ok(false);
    }
    let requeued_note = if workflow_step {
        "[cutex: the workflow step can continue automatically after a verified quota reset.]"
    } else {
        QUOTA_REQUEUED_NOTE
    };
    let error = turn_outcome(turn).1.map(|error| format!("{error} {requeued_note}"));
    let mut failure = super::handler_failure::diagnostic(&turn["error"], record.turn_id.as_deref(), &record.activity, now);
    failure.auto_requeued = true;
    failure.resumes_at = schedule.resumes_at;
    if failure.resets_at.is_none() { failure.resets_at = schedule.resets_at; }
    failure.hold = Some(Hold::Blocked { by: BlockedReason::Quota });
    failure.message = format!("{} {}", super::truncate_chars(&failure.message,
        1200usize.saturating_sub(requeued_note.chars().count()+1)), requeued_note);
    store.with_state(|state| {
        // Another end-of-turn path already ended this attempt: nothing to
        // requeue (and not a second `quota_requeues` count).
        if expected.is_some_and(|lease| state.leases.get(session) != Some(lease))
            || !attempt_open(state, ask_id, attempt)
            || state.asks.get(ask_id).and_then(|a|a.attempts.iter().find(|r|r.n == attempt)).is_some_and(|r| turn.get("id").and_then(Value::as_str).is_some_and(|id|r.turn_id.as_deref()!=Some(id))) {
            return true;
        }
        // r290 P7: Stop can win while the quota callback runs outside this lock.
        if state.asks.get(ask_id).and_then(|a|a.attempts.iter().find(|r|r.n == attempt))
            .is_some_and(|r|r.stop_requested || super::handler_failure::owner_stopped(state, session, r)) {
            return false;
        }
        // A continuation can commit while the quota callback runs. Settle it
        // through the continuation path instead of requeuing its source turn.
        if state.asks.get(ask_id).is_some_and(|ask| super::continuation::runtime::has_active_plan(ask, attempt)) {
            return false;
        }
        if workflow_step && state.asks.get(ask_id).is_some_and(|ask| {
            ask.current_attempt().is_some_and(|record| crate::workflows::asks_bridge::step_may_have_effects(ask, record))
        }) {
            return false;
        }
        let mut requeued = false;
        failure.gate_closed = state.pauses.contains_key(session);
        state.update_ask(ask_id, now, |ask| {
            let Some(record) = ask.attempts.iter_mut().find(|item| item.n == attempt) else {
                return;
            };
            record.ended_at = Some(now_rfc3339(now));
            record.last_error = error.clone();
            record.state = AttemptState::Failed;
            // r290 P7
            record.handler_failure = Some(failure.clone());
            ask.quota_requeues += 1;
            ask.hold = Some(Hold::Blocked { by: BlockedReason::Quota });
            // An await registered in the failed turn is void; a pending
            // continuation (`resume`) is kept and admitted again.
            ask.awaiting = None;
            if ask.resume.is_none() {
                ask.execution = ExecutionState::Queued;
            }
            requeued = true;
        });
        if !requeued {
            return false;
        }
        for question in state.questions.values_mut() {
            if question.ask_id == ask_id && question.attempt == attempt && question.state == QuestionState::Open {
                question.state = QuestionState::Stale;
            }
        }
        if let Some(lease) = state.leases.get(session) {
            if matches!(&lease.holder, LeaseHolder::Ask { ask_id: id, attempt: n } if id == ask_id && *n == attempt) {
                state.leases.remove(session);
            }
        }
        if let Some(updated) = state.asks.get(ask_id).cloned() {
            // r290 P7: one actionable notice includes both failure and hold;
            // a separate held notice invites a duplicate delegation.
            super::delivery::record_handler_failure(state, &updated, attempt, now);
        }
        true
    })
}

/// The terminal status of a native turn.
fn turn_outcome(turn: &Value) -> (AnswerStatus, Option<String>) {
    let error = turn
        .get("error")
        .filter(|error| !error.is_null())
        .map(|error| {
            truncate_chars(
                error.get("message").and_then(Value::as_str).map(str::to_string).unwrap_or_else(|| error.to_string()).as_str(),
                300,
            )
        });
    match turn.get("status").and_then(Value::as_str) {
        Some("interrupted") => (AnswerStatus::Interrupted, error),
        Some("failed") => (AnswerStatus::Failed, error),
        _ => (AnswerStatus::Completed, error),
    }
}

/// Whether `attempt` of `ask_id` may still end (checked under the store
/// lock by every end-of-turn writer): it exists, is not terminal (answered,
/// failed, interrupted, refused or yielded) and has no answer yet. A
/// continuation runs as a new attempt, so its turn is not affected.
pub(crate) fn attempt_open(state: &AskState, ask_id: &str, attempt: u32) -> bool {
    state
        .asks
        .get(ask_id)
        .filter(|ask|ask.is_open())
        .and_then(|ask| ask.attempts.iter().find(|record| record.n == attempt))
        .is_some_and(|record| !record.state.is_terminal())
        && !state.answers.values().any(|answer| answer.ask_id == ask_id && answer.attempt == attempt)
}

/// Capture the answer of an attempt's terminal turn. Idempotent per
/// attempt: a second call for an attempt that already ended writes nothing.
pub fn finalize(
    store: &AskStore,
    session: &str,
    ask_id: &str,
    attempt: u32,
    turn: &Value,
    interrupt_reason: Option<InterruptReason>,
    now: DateTime<Utc>,
) -> anyhow::Result<()> {
    finalize_inner(store, session, ask_id, attempt, turn, interrupt_reason, now, None, &|| {})
}

pub fn finalize_fenced(
    store: &AskStore, session: &str, ask_id: &str, attempt: u32, turn: &Value,
    interrupt_reason: Option<InterruptReason>, now: DateTime<Utc>, expected: &AdmissionLease,
) -> anyhow::Result<()> {
    finalize_inner(store, session, ask_id, attempt, turn, interrupt_reason, now, Some(expected), &|| {})
}

#[cfg(test)]
pub(crate) fn finalize_fenced_test(
    store: &AskStore, session: &str, ask_id: &str, attempt: u32, turn: &Value,
    interrupt_reason: Option<InterruptReason>, now: DateTime<Utc>, expected: &AdmissionLease,
    before_commit: &dyn Fn(),
) -> anyhow::Result<()> {
    finalize_inner(store, session, ask_id, attempt, turn, interrupt_reason, now, Some(expected), before_commit)
}

fn finalize_inner(
    store: &AskStore, session: &str, ask_id: &str, attempt: u32, turn: &Value,
    interrupt_reason: Option<InterruptReason>, now: DateTime<Utc>, expected: Option<&AdmissionLease>,
    before_commit: &dyn Fn(),
) -> anyhow::Result<()> {
    if crate::management::v2::model_overload_retry::holds_default(session, turn.get("id").and_then(Value::as_str)) && interrupt_reason.is_none() { return Ok(()); }
    let state = store.snapshot()?;
    let Some(ask) = state.asks.get(ask_id).cloned() else {
        return Ok(());
    };
    let Some(record) = ask.attempts.iter().find(|record| record.n == attempt).cloned() else {
        return Ok(());
    };
    if expected.is_some_and(|lease| state.leases.get(session) != Some(lease)
        || record.runtime_generation != lease.runtime_generation
        || record.turn_id != lease.turn_id
        || !matches!(&lease.holder, LeaseHolder::Ask { ask_id: id, attempt: n } if id == ask_id && *n == attempt)) { return Ok(()); }
    if turn.get("id").and_then(Value::as_str).is_some_and(|id| record.turn_id.as_deref().is_some_and(|current| current != id)) { return Ok(()); }
    let administrative_close = ask.follow_up_ended || (!ask.is_open()
        && matches!(ask.closed,Some(CloseOutcome::Stopped | CloseOutcome::Abandoned | CloseOutcome::Cancelled))
        && ask.bounded_continuation.current.as_ref().is_some_and(|c|c.state==super::continuation::Phase::Cancelled));
    if administrative_close {
        store.with_records(&[ask_id],|state| {
            if record.turn_id.as_deref().is_some_and(|id| turn.get("id").and_then(Value::as_str) == Some(id))
                && state.asks.get(ask_id).is_some_and(|a| a.closed==ask.closed && a.follow_up_ended==ask.follow_up_ended)
                && state.leases.get(session).is_some_and(|lease|
                    lease.holder == (LeaseHolder::Ask { ask_id: ask_id.into(), attempt })
                    && lease.runtime_generation == record.runtime_generation
                    && lease.native_message_id == record.native_message_id
                    && lease.turn_id == record.turn_id) {
                state.leases.remove(session);
            }
        })?;
        return Ok(());
    }
    let (status, error) = turn_outcome(turn);
    // Items in `turn/completed` (Claude adapter) win over observed items.
    let items: Vec<Value> = turn.get("items").and_then(Value::as_array).cloned().unwrap_or_default();
    // Job submits only reported with the completed turn bind as well.
    if items.iter().any(|item| super::awaits::submitted_job(item).is_some()) {
        store.with_state(|state| {
            for item in &items {
                super::awaits::observe_item(state, ask_id, attempt, item, now);
            }
        })?;
    }
    // A completed turn that registered delegation_await is a stage, not the
    // answer (delegation await §2.2).
    let stop_requested = record.stop_requested;
    if status == AnswerStatus::Completed
        && !stop_requested
        && ask.is_open()
        && ask.awaiting.as_ref().is_some_and(|wait| wait.attempt == attempt)
    {
        return super::awaits::yield_attempt(store, session, ask_id, attempt, turn, now);
    }
    let readers = AskState::ask_sessions(&ask);
    let message_artifact = match answer::final_message(&items) {
        Some(text) => Some(store.put_artifact(text.as_bytes(), "text/markdown; charset=utf-8", &readers, Some(ask_id), now)?),
        None => record.last_message_artifact.clone(),
    };
    let bytes = message_artifact
        .as_deref()
        .and_then(|artifact| state.artifacts.get(artifact).map(|record| record.bytes))
        .or_else(|| {
            message_artifact
                .as_deref()
                .and_then(|artifact| store.read_artifact(artifact, None).ok().flatten())
                .map(|(record, _)| record.bytes)
        })
        .unwrap_or(0);
    let native_diff = record
        .native_diff_artifact
        .as_deref()
        .and_then(|artifact| store.read_artifact(artifact, None).ok().flatten())
        .map(|(_, bytes)| truncate_chars(&String::from_utf8_lossy(&bytes), 20_000));
    let preview = message_artifact
        .as_deref()
        .and_then(|artifact| store.read_artifact(artifact, None).ok().flatten())
        .and_then(|(_, bytes)| super::views::preview(&String::from_utf8_lossy(&bytes)));
    let started = record.started_at.as_deref().and_then(super::parse_time);
    let bounded_context = super::continuation::runtime::attempt_identity(&ask, attempt);
    // r290 P7: quota-store IO is outside the ask-store transaction.
    let failure_schedule = if status == AnswerStatus::Failed {
        super::handler_failure::quota_schedule(session, record.runtime_generation, record.turn_id.as_deref())
    } else { Default::default() };
    let bounded_director = ask.bounded_continuation.current.as_ref()
        .and_then(|_| super::continuation::runtime::current_director(&ask));
    let quota_failure = interrupt_reason.is_none()
        && crate::management::v2::quota_continue::quota_failure(turn);
    before_commit();
    store.with_state(|state| {
        // Decided under the store lock: the observer's `turn/completed` and
        // the scheduler's reconciliation (or a re-delivered notification)
        // may both reach here for one attempt; only the first records the
        // answer and its requester delivery.
        if expected.is_some_and(|lease| state.leases.get(session) != Some(lease))
            || !attempt_open(state, ask_id, attempt)
            || state.asks.get(ask_id).and_then(|a|a.attempts.iter().find(|r|r.n==attempt))
                .is_some_and(|r| r.turn_id != record.turn_id || r.runtime_generation != record.runtime_generation) {
            return;
        }
        if quota_failure {
            if let Some(context) = &bounded_context {
                if super::continuation::runtime::finish_turn(state, context,
                    super::continuation::EndKind::Quota, message_artifact.clone(), preview.clone(),
                    now, bounded_director.as_deref(), &items) {
                    return;
                }
            }
        }
        // r290 P7: settle errors before bounded continuation can retain Running.
        if interrupt_reason != Some(InterruptReason::OwnerStopped)
            && interrupt_reason != Some(InterruptReason::Stopped)
            && super::handler_failure::settle(state, session, ask_id, attempt, turn,
                matches!(interrupt_reason, Some(InterruptReason::RuntimeRestart))
                    && status == AnswerStatus::Interrupted, &failure_schedule, now) { return; }
        if let Some(context) = &bounded_context {
            let end = match status {
                AnswerStatus::Completed if interrupt_reason.is_none() => super::continuation::EndKind::Normal,
                AnswerStatus::Completed | AnswerStatus::Interrupted => super::continuation::EndKind::Interrupted,
                AnswerStatus::Failed => super::continuation::EndKind::Failed,
            };
            if super::continuation::runtime::finish_turn(state, context, end,
                message_artifact.clone(), preview.clone(), now, bounded_director.as_deref(), &items) {
                return;
            }
        }
        let revision = state.answers.values().filter(|answer| answer.ask_id == ask_id).count() as u32 + 1;
        let answer_id = new_id("ans");
        let metadata = AnswerMetadata {
            delivered_from: None, // r290 P14
            turn_id: record.turn_id.clone(),
            duration_ms: started.map(|started| (now - started).num_milliseconds().max(0) as u64),
            token_usage: record.token_usage.clone(),
            last_error: error.clone(),
            owner_steered: record.owner_steered,
            shared_turn: record.shared_turn,
            included_notes: record.included_notes.clone(),
            profile: record.profile.clone(),
            model: record.model.clone(),
            native_diff: native_diff.clone(),
            compacted: record.compacted_mid_attempt
                || state
                    .asks
                    .get(ask_id)
                    .and_then(|ask| ask.attempts.iter().find(|item| item.n == attempt))
                    .is_some_and(|item| item.compacted_mid_attempt),
        };
        state.answers.insert(
            answer_id.clone(),
            AnswerRecord {
                answer_id: answer_id.clone(),
                ask_id: ask_id.to_string(),
                attempt,
                revision,
                status,
                artifact_id: message_artifact.clone(),
                bytes,
                metadata: metadata.clone(),
                created_at: now_rfc3339(now),
                preview: preview.clone(),
            },
        );
        let owner_paused = state.pauses.contains_key(session);
        state.update_ask(ask_id, now, |ask| {
            if let Some(attempt_record) = ask.attempts.iter_mut().find(|item| item.n == attempt) {
                attempt_record.ended_at = Some(now_rfc3339(now));
                attempt_record.compaction_reminder_pending = false;
                attempt_record.last_error = error.clone();
                // r290 P7: a cached diagnostic is not a failure notice when
                // completion/owner Stop took the ordinary finalization path.
                attempt_record.handler_failure = None;
                attempt_record.state = match status {
                    AnswerStatus::Completed => AttemptState::Answered,
                    AnswerStatus::Failed => AttemptState::Failed,
                    AnswerStatus::Interrupted => AttemptState::Interrupted,
                };
                if status == AnswerStatus::Interrupted {
                    attempt_record.interrupt_reason = Some(if attempt_record.stop_requested {
                        InterruptReason::Stopped
                    } else if let Some(reason) = interrupt_reason {
                        reason
                    } else {
                        let _ = owner_paused;
                        InterruptReason::OwnerStopped
                    });
                }
            }
            ask.answer_id = Some(answer_id.clone());
            ask.hold = None;
            // An await registered in a failed / interrupted turn is void.
            ask.awaiting = None;
            ask.resume = None;
            ask.bounded_continuation.cancel("attempt_finalized");
            let stopped = ask.current_attempt().is_some_and(|attempt| attempt.stop_requested);
            match status {
                AnswerStatus::Completed => {
                    ask.execution = ExecutionState::Answered;
                    if ask.options.review {
                        ask.review = Some(ReviewState::AwaitingAcceptance);
                    } else {
                        ask.closed = Some(CloseOutcome::Completed);
                        ask.closed_at = Some(now_rfc3339(now));
                    }
                }
                AnswerStatus::Failed => {
                    ask.execution = ExecutionState::Failed;
                    ask.closed = Some(CloseOutcome::Completed);
                    ask.closed_at = Some(now_rfc3339(now));
                }
                AnswerStatus::Interrupted => {
                    ask.execution = ExecutionState::Interrupted;
                    if stopped {
                        ask.closed = Some(CloseOutcome::Stopped);
                        ask.closed_at = Some(now_rfc3339(now));
                    }
                }
            }
        });
        // Open questions of this attempt can no longer be answered.
        for question in state.questions.values_mut() {
            if question.ask_id == ask_id && question.attempt == attempt && question.state == QuestionState::Open {
                question.state = QuestionState::Stale;
            }
        }
        if let Some(lease) = state.leases.get(session) {
            if matches!(&lease.holder, LeaseHolder::Ask { ask_id: id, attempt: n } if id == ask_id && *n == attempt) {
                state.leases.remove(session);
            }
        }
        if let Some(updated) = state.asks.get(ask_id).cloned() {
            super::delivery::record_answer_delivery(state, &updated, &answer_id, now);
            // Owner decision 2026-10-08: the ask's turn was stopped through
            // the owner route (including a host upgrade, stop, or
            // interrupt-and-send): the requester is woken when idle
            // to decide (retry, reassign, close), even for passive asks.
            let owner_stopped = updated
                .attempts
                .iter()
                .find(|item| item.n == attempt)
                .is_some_and(|item| item.interrupt_reason == Some(InterruptReason::OwnerStopped));
            if owner_stopped {
                super::delivery::record_owner_stopped_delivery(state, &updated, now);
            }
            state.notice(
                "cutex/ask/answered",
                AskState::ask_sessions(&updated),
                json!({
                    "askId": ask_id,
                    "answerId": answer_id,
                    "revision": revision,
                    "status": status,
                    "bytes": bytes,
                    "metadata": metadata,
                    "preview": preview,
                }),
            );
        }
    })?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::asks::scheduler::tests::{world, FakeRuntime};
    use crate::asks::store::tests::{new_ask, temp_store, REQUESTER, TARGET};

    fn completed(turn: &str, status: &str) -> Value {
        json!({"threadId": "t", "turn": {"id": turn, "status": status, "items": [], "error": null}})
    }

    fn item(turn: &str, item: Value) -> Value {
        json!({"threadId": "t", "turnId": turn, "item": item})
    }

    #[test]
    fn board_in_flight_tools_are_attempt_bound_durable_and_completed() {
        let (world, dir) = world("board-tools");
        let (store, store_dir) = temp_store("board-tools");
        let _instance = crate::asks::store::tests::private_authority(&store_dir);
        let runtime = FakeRuntime::idle(&[TARGET]);
        let now = Utc::now();
        let started = now - chrono::Duration::minutes(20);
        let id = store.with_state(|s|s.create_ask(new_ask("board-tools", "work"), started).unwrap().0.ask_id).unwrap();
        crate::asks::scheduler::tick(&world, &runtime, &store, started).unwrap();
        observe(&store, TARGET, "turn/started", &json!({"turn":{"id":"turn-1"}}), started).unwrap();
        let tool = json!({"type":"mcpToolCall","id":"tool-a","tool":"delegation_wait"});
        observe(&store, TARGET, "item/started", &item("other-turn",tool.clone()), started).unwrap();
        assert!(store.snapshot().unwrap().asks[&id].attempts[0].activity.in_flight_tools.is_empty());
        observe(&store, TARGET, "item/started", &item("turn-1",tool.clone()), started).unwrap();
        observe(&store, TARGET, "item/started", &item("turn-1",tool.clone()), started+chrono::Duration::seconds(1)).unwrap();
        let state=store.snapshot().unwrap();let ask=&state.asks[&id];
        assert_eq!(ask.attempts[0].activity.in_flight_tools["tool-a"],now_rfc3339(started));
        let session=json!({"native":{"threadId":"t"},"runtime":{"status":"online","runtimeGeneration":ask.attempts[0].runtime_generation,"activeTurnId":"turn-1"}});
        let view=super::super::board_progress::delegation(ask,Some(&session),None,now);
        assert_eq!(view["stalled"],false);assert_eq!(view["stallReason"],"longToolCall");assert!(view["toolCallStartedAt"].is_string());
        drop(state);
        observe(&store, TARGET, "item/completed", &item("other-turn",tool.clone()), now).unwrap();
        assert_eq!(store.snapshot().unwrap().asks[&id].attempts[0].activity.in_flight_tools.len(),1);
        observe(&store, TARGET, "item/completed", &item("turn-1",tool), now).unwrap();
        let state=store.snapshot().unwrap();let ask=&state.asks[&id];
        assert!(ask.attempts[0].activity.in_flight_tools.is_empty());
        assert_eq!(super::super::board_progress::delegation(ask,Some(&session),None,now+chrono::Duration::seconds(901))["stalled"],true);
        drop(state);drop(store);std::fs::remove_dir_all(store_dir).unwrap();let _=std::fs::remove_dir_all(dir);
    }

    #[test]
    fn caller_projection_keeps_own_message_and_unknown_view_identity() {
        let (world, dir) = world("caller-identity");
        let (store, store_dir) = temp_store("caller-identity");
        let _instance = crate::asks::store::tests::private_authority(&store_dir);
        let runtime = FakeRuntime::idle(&[TARGET]);
        let now = Utc::now();
        let ask = store.with_state(|state| state.create_ask(new_ask("identity", "x"), now).unwrap().0.ask_id).unwrap();
        crate::asks::scheduler::tick(&world, &runtime, &store, now).unwrap();
        let own = store.inspect(|state| state.asks[&ask].attempts[0].native_message_id.clone()).unwrap();
        for (turn, id, view) in [
            ("turn-1", own.as_str(), json!({"schema":"future.unknown"})),
            ("wrong-turn", "wrong", json!({"schema":"future.unknown"})),
            ("turn-1", "no-view", Value::Null),
            ("turn-1", "foreign-note", json!({"schema":"future.unknown"})),
            ("turn-1", "foreign-note", json!({"schema":"future.unknown"})),
        ] {
            observe(&store, TARGET, "item/completed", &item(turn,
                json!({"type":"functionCallOutput", "id":id,"externalInputView":view})), now).unwrap();
        }
        store.inspect(|state| {
            assert_eq!(state.asks[&ask].attempts[0].included_notes, vec!["foreign-note".to_string()]);
            assert!(!state.asks[&ask].attempts[0].owner_steered);
        }).unwrap();
        std::fs::remove_dir_all(store_dir).unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Acceptance §12.3 item 7 (answers, part): the final non-commentary
    /// message is the answer; a turn without one answers `null`; owner
    /// steering is flagged; the lease is released; one delivery per answer.
    #[test]
    fn answers_are_captured_from_the_leased_turn_only() {
        let (world, dir) = world("observe");
        let (store, store_dir) = temp_store("observe");
        let _instance = crate::asks::store::tests::private_authority(&store_dir);
        let runtime = FakeRuntime::idle(&[TARGET]);
        let now = Utc::now();
        let ask = store.with_state(|state| state.create_ask(new_ask("a", "x"), now).unwrap().0.ask_id).unwrap();
        crate::asks::scheduler::tick(&world, &runtime, &store, now).unwrap();
        // Another turn's events are ignored.
        observe(&store, TARGET, "item/completed", &item("other", json!({"type": "agentMessage", "text": "nope"})), now).unwrap();
        observe(&store, TARGET, "turn/started", &json!({"turn": {"id": "turn-1"}}), now).unwrap();
        assert_eq!(store.snapshot().unwrap().asks[&ask].execution, ExecutionState::Running);
        observe(&store, TARGET, "item/started", &item("turn-1", json!({"type": "commandExecution", "command": "cargo test"})), now).unwrap();
        observe(&store, TARGET, "item/started", &item("turn-1", json!({"type": "userMessage", "id": "u"})), now).unwrap();
        let before = store.snapshot().unwrap().revision;
        for _ in 0..2 {
            observe(&store, TARGET, "thread/tokenUsage/updated", &json!({"turnId": "turn-1", "tokenUsage": {"total": 20}}), now).unwrap();
            observe(&store, TARGET, "turn/diff/updated", &json!({"turnId": "turn-1", "diff": "+test"}), now).unwrap();
            assert_eq!(store.snapshot().unwrap().revision, before + 2);
        }
        observe(&store, TARGET, "item/completed", &item("turn-1", json!({"type": "agentMessage", "phase": "final_answer", "text": "All tests pass."})), now).unwrap();
        observe(&store, TARGET, "item/completed", &item("turn-1", json!({"type": "agentMessage", "phase": "commentary", "text": "checking"})), now).unwrap();
        let state = store.snapshot().unwrap();
        assert_eq!(state.revision, before + 3);
        let attempt = &state.asks[&ask].attempts[0];
        assert_eq!(attempt.token_usage, Some(json!({"total": 20})));
        let diff = attempt.native_diff_artifact.as_ref().unwrap();
        // Diffs grant no direct readers. The linked ask still authorizes its participants.
        let (metadata, bytes) = store.read_artifact(diff, Some(REQUESTER)).unwrap().unwrap();
        assert_eq!(bytes, b"+test");
        assert!(metadata.readers.is_empty());
        assert_eq!(metadata.asks, vec![ask.clone()]);
        assert!(store.read_artifact(diff, Some("unrelated-session")).unwrap().is_none());
        assert_eq!(state.asks[&ask].attempts[0].activity.tool_calls, 1);
        assert_eq!(state.asks[&ask].attempts[0].activity.line.as_deref(), Some("running cargo test"));
        observe(&store, TARGET, "turn/completed", &completed("turn-1", "completed"), now).unwrap();
        let state = store.snapshot().unwrap();
        let record = &state.asks[&ask];
        assert_eq!(record.execution, ExecutionState::Answered);
        assert_eq!(record.closed, Some(CloseOutcome::Completed));
        assert!(state.leases.is_empty());
        let answer = &state.answers[record.answer_id.as_ref().unwrap()];
        assert!(answer.metadata.owner_steered);
        let (_, text) = store.read_artifact(answer.artifact_id.as_ref().unwrap(), Some(REQUESTER)).unwrap().unwrap();
        assert_eq!(text, b"All tests pass.");
        assert!(store.read_artifact(answer.artifact_id.as_ref().unwrap(), Some(TARGET)).unwrap().is_some());
        assert!(store.read_artifact(answer.artifact_id.as_ref().unwrap(), Some("unrelated-session")).unwrap().is_none());
        assert_eq!(state.deliveries.values().filter(|d| d.kind == DeliveryKind::Answer).count(), 1);
        assert!(state.notices.iter().any(|n| n.method == "cutex/ask/answered"));

        // A review ask whose turn has no final message answers null and
        // awaits acceptance.
        let mut review = new_ask("r", "y");
        review.options.review = true;
        let review = store.with_state(|state| state.create_ask(review, now).unwrap().0.ask_id).unwrap();
        runtime.set(TARGET, |status| status.active_turn_id = None);
        crate::asks::scheduler::tick(&world, &runtime, &store, now).unwrap();
        observe(&store, TARGET, "turn/completed", &completed("turn-2", "completed"), now).unwrap();
        let state = store.snapshot().unwrap();
        assert_eq!(state.asks[&review].review, Some(ReviewState::AwaitingAcceptance));
        assert!(state.asks[&review].closed.is_none());
        assert!(state.answers[state.asks[&review].answer_id.as_ref().unwrap()].artifact_id.is_none());
        let _ = std::fs::remove_dir_all(dir);
        let _ = std::fs::remove_dir_all(store_dir);
    }

    /// Two end-of-turn paths for one attempt (the observer's
    /// `turn/completed` and the scheduler's bound-lease reconciliation, or a
    /// re-delivered notification) record one answer and one requester
    /// delivery (owner report 2026-10-16: two identical rows for #78).
    #[test]
    fn an_attempt_ends_once_whoever_reports_it() {
        let (world, dir) = world("finalize-once");
        let (store, store_dir) = temp_store("finalize-once");
        let _instance = crate::asks::store::tests::private_authority(&store_dir);
        let runtime = FakeRuntime::idle(&[TARGET]);
        let now = Utc::now();
        let mut review = new_ask("a", "x");
        review.options.review = true;
        let ask = store.with_state(|state| state.create_ask(review, now).unwrap().0.ask_id).unwrap();
        let report = crate::asks::scheduler::tick(&world, &runtime, &store, now).unwrap();
        assert_eq!(report.admitted, [ask.clone()]);
        observe(&store, TARGET, "turn/started", &json!({"turn": {"id": "turn-1"}}), now).unwrap();
        let turn = json!({"id": "turn-1", "status": "completed", "items": [{"type": "agentMessage", "text": "done"}]});
        // Both read the attempt as running before either wrote.
        finalize(&store, TARGET, &ask, 1, &turn, None, now).unwrap();
        finalize(&store, TARGET, &ask, 1, &turn, Some(InterruptReason::RuntimeRestart), now + chrono::Duration::milliseconds(219)).unwrap();
        // A late re-delivered notification is a no-op as well.
        observe(&store, TARGET, "turn/completed", &json!({"threadId": "t", "turn": turn}), now).unwrap();
        let state = store.snapshot().unwrap();
        assert_eq!(state.answers.len(), 1, "{:?}", state.answers);
        let answer = state.answers.values().next().unwrap();
        assert_eq!((answer.attempt, answer.revision), (1, 1));
        assert_eq!(state.asks[&ask].answer_id.as_deref(), Some(answer.answer_id.as_str()));
        assert_eq!(state.deliveries.values().filter(|d| d.kind == DeliveryKind::Answer).count(), 1);
        assert_eq!(state.notices.iter().filter(|n| n.method == "cutex/ask/answered").count(), 1);
        let _ = std::fs::remove_dir_all(dir);
        let _ = std::fs::remove_dir_all(store_dir);
    }

    /// Copies stored by releases before the guard: of two answers of one
    /// attempt only the latest is actionable, shown as an admission row,
    /// claimed by a wait or coalesced into an event; accepting the ask
    /// settles both.
    #[test]
    fn stored_duplicate_answers_show_once() {
        let (world, dir) = world("dup-answers");
        let (store, store_dir) = temp_store("dup-answers");
        let _instance = crate::asks::store::tests::private_authority(&store_dir);
        let runtime = FakeRuntime::idle(&[TARGET]);
        let now = Utc::now();
        let mut review = new_ask("a", "x");
        review.options.review = true;
        let ask = store.with_state(|state| state.create_ask(review, now).unwrap().0.ask_id).unwrap();
        crate::asks::scheduler::tick(&world, &runtime, &store, now).unwrap();
        observe(&store, TARGET, "turn/started", &json!({"turn": {"id": "turn-1"}}), now).unwrap();
        observe(&store, TARGET, "turn/completed", &completed("turn-1", "completed"), now).unwrap();
        // Recreate the old race's copy: a second answer of attempt 1 with
        // its own delivery.
        let (first, copy) = store
            .with_state(|state| {
                let first = state.asks[&ask].answer_id.clone().unwrap();
                let mut copy = state.answers[&first].clone();
                copy.answer_id = "ans-copy".into();
                copy.revision = 2;
                state.answers.insert(copy.answer_id.clone(), copy);
                let updated = state.asks[&ask].clone();
                let delivery = crate::asks::delivery::record_answer_delivery(state, &updated, "ans-copy", now).unwrap();
                state.update_ask(&ask, now, |ask| ask.answer_id = Some("ans-copy".into()));
                let first_delivery = state.deliveries.values().find(|d| d.ref_id == first).unwrap().delivery_id.clone();
                (first_delivery, delivery)
            })
            .unwrap();
        let state = store.snapshot().unwrap();
        assert!(crate::asks::delivery::duplicate_answer(&state, &state.deliveries[&first]));
        assert!(!crate::asks::delivery::actionable(&state, &state.deliveries[&first]));
        assert!(crate::asks::delivery::actionable(&state, &state.deliveries[&copy]));
        let rows = crate::management::v2::admission::ask_next_step(&state, REQUESTER);
        assert_eq!(rows.iter().map(|row| row.id.clone()).collect::<Vec<_>>(), vec![copy.clone()]);
        // An event queued before the guard carrying both: still one row.
        store
            .with_state(|state| {
                for id in [&first, &copy] {
                    let delivery = state.deliveries.get_mut(id).unwrap();
                    delivery.state = DeliveryState::QueuedAsEvent;
                    delivery.event_id = Some("aev-old".into());
                }
            })
            .unwrap();
        let state = store.snapshot().unwrap();
        assert_eq!(crate::management::v2::admission::ask_next_step(&state, REQUESTER).len(), 1);
        // Back to pending: a wait and an event take the latest only.
        store
            .with_state(|state| {
                for id in [&first, &copy] {
                    let delivery = state.deliveries.get_mut(id).unwrap();
                    delivery.state = DeliveryState::Pending;
                    delivery.event_id = None;
                }
            })
            .unwrap();
        let claimed = store.with_state(|state| crate::asks::delivery::claim_for_wait(state, REQUESTER, &[], "w", now)).unwrap();
        assert_eq!(claimed.iter().map(|d| d.delivery_id.clone()).collect::<Vec<_>>(), vec![copy.clone()]);
        store
            .with_state(|state| {
                let delivery = state.deliveries.get_mut(&copy).unwrap();
                delivery.state = DeliveryState::Pending;
                delivery.claimed_by = None;
            })
            .unwrap();
        let event = store.with_state(|state| crate::asks::delivery::coalesce_into_event(state, REQUESTER, "m", now)).unwrap().unwrap();
        assert_eq!(store.snapshot().unwrap().events[&event].delivery_ids, vec![copy.clone()]);
        // Closing the ask settles the copy too.
        store.with_state(|state| crate::asks::delivery::settle_for_ask(state, REQUESTER, &ask, None, "accepted", now)).unwrap();
        assert_eq!(store.snapshot().unwrap().deliveries[&first].state, DeliveryState::Acknowledged);
        let _ = std::fs::remove_dir_all(dir);
        let _ = std::fs::remove_dir_all(store_dir);
    }

    #[test]
    fn interrupted_and_failed_turns() {
        let (world, dir) = world("interrupt");
        let (store, store_dir) = temp_store("interrupt");
        let _instance = crate::asks::store::tests::private_authority(&store_dir);
        let runtime = FakeRuntime::idle(&[TARGET]);
        let now = Utc::now();
        let ask = store.with_state(|state| state.create_ask(new_ask("a", "x"), now).unwrap().0.ask_id).unwrap();
        crate::asks::scheduler::tick(&world, &runtime, &store, now).unwrap();
        observe(&store, TARGET, "item/completed", &item("turn-1", json!({"type": "agentMessage", "text": "partial"})), now).unwrap();
        let lease = store.snapshot().unwrap().leases[TARGET].clone();
        let late = store.prepare_artifact(b"too late", "text/plain", &[REQUESTER.into()], Some(&ask), now).unwrap();
        // Stop wins after the observer took its lease snapshot but before
        // the observer can commit the final message and its reader grants.
        store.edit_attempt_metadata(&lease, Some(&late), |draft| {
            assert!(!crate::platform::lock_accounting::thread_holds_file_lock());
            observe(&store, TARGET, "turn/completed", &completed("turn-1", "interrupted"), now).unwrap();
            draft.asks.get_mut(&ask).unwrap().attempts[0].last_message_artifact = Some(late.artifact_id.clone());
        }).unwrap();
        let stopped = store.snapshot().unwrap().revision;
        observe(&store, TARGET, "item/completed", &item("turn-1", json!({"type":"agentMessage","text":"too late"})), now).unwrap();
        store.clear_test_snapshot();
        let state = store.snapshot().unwrap();
        assert_eq!(state.revision, stopped);
        assert!(state.leases.is_empty());
        assert_eq!(state.answers.len(), 1);
        assert!(!state.artifacts.contains_key(&late.artifact_id));
        assert!(store.read_artifact(&late.artifact_id, Some(REQUESTER)).unwrap().is_none());
        assert_eq!(state.asks[&ask].execution, ExecutionState::Interrupted);
        assert_eq!(state.asks[&ask].attempts[0].interrupt_reason, Some(InterruptReason::OwnerStopped));
        assert!(state.asks[&ask].is_open(), "an interrupted ask stays open for a retry");
        let answer = &state.answers[state.asks[&ask].answer_id.as_ref().unwrap()];
        assert_eq!(answer.status, AnswerStatus::Interrupted);
        assert!(answer.artifact_id.is_some(), "partial message kept");
        assert_eq!(state.asks[&ask].attempts[0].last_message_artifact, answer.artifact_id);
        assert_eq!(store.read_artifact(answer.artifact_id.as_ref().unwrap(), Some(REQUESTER)).unwrap().unwrap().1, b"partial");
        let _ = std::fs::remove_dir_all(dir);
        let _ = std::fs::remove_dir_all(store_dir);
    }
    fn quota_failed(turn: &str) -> Value {
        // claude-r5 wording (`codexErrorInfo: other`), owner report 2026-10-14.
        json!({"threadId": "t", "turn": {"id": turn, "status": "failed", "items": [], "error": {
            "codexErrorInfo": "other", "additionalDetails": null,
            "message": "Official Claude returned an error (rate_limit). You may submit a fresh instruction; the failed input is not automatically retried."}}})
    }

    /// A delegation whose attempt failed on the target's exhausted Claude
    /// usage limit stays open, waits `blocked(quota)` while the target is
    /// held and is redelivered as the next attempt afterwards.
    #[test]
    fn quota_failed_attempts_go_back_to_the_queue() {
        let (world, dir) = world("quota-requeue");
        let (store, store_dir) = temp_store("quota-requeue");
        let _instance = crate::asks::store::tests::private_authority(&store_dir);
        let runtime = FakeRuntime::idle(&[TARGET]);
        let now = Utc::now();
        let ask = store.with_state(|state| state.create_ask(new_ask("a", "x"), now).unwrap().0.ask_id).unwrap();
        crate::asks::scheduler::tick(&world, &runtime, &store, now).unwrap();
        let turn = store.snapshot().unwrap().asks[&ask].attempts[0].turn_id.clone().unwrap();
        observe_with(&store, TARGET, "turn/completed", &quota_failed(&turn), now, &|| true).unwrap();
        let state = store.snapshot().unwrap();
        let record = &state.asks[&ask];
        assert!(record.is_open(), "not failed");
        assert_eq!(record.execution, ExecutionState::Queued);
        assert_eq!(record.hold, Some(Hold::Blocked { by: BlockedReason::Quota }));
        assert_eq!(record.quota_requeues, 1);
        assert_eq!(record.attempts[0].state, AttemptState::Failed);
        assert!(record.attempts[0].last_error.as_deref().unwrap().contains("rate_limit"));
        assert!(record.attempts[0].last_error.as_deref().unwrap().ends_with(QUOTA_REQUEUED_NOTE), "says cutex redelivers it");
        assert!(record.answer_id.is_none() && state.answers.is_empty(), "no answer");
        assert!(state.leases.is_empty());
        assert!(!state.deliveries.values().any(|d| d.kind == DeliveryKind::Answer));
        // Held while the target is quota-blocked.
        runtime.set(TARGET, |status| {
            status.active_turn_id = None;
            status.blocked = Some(BlockedReason::Quota);
        });
        crate::asks::scheduler::tick(&world, &runtime, &store, now).unwrap();
        let state = store.snapshot().unwrap();
        assert_eq!(state.asks[&ask].attempts.len(), 1);
        assert_eq!(state.asks[&ask].hold, Some(Hold::Blocked { by: BlockedReason::Quota }));
        // The limit reset: redelivered as attempt 2, which answers.
        runtime.set(TARGET, |status| status.blocked = None);
        crate::asks::scheduler::tick(&world, &runtime, &store, now).unwrap();
        let state = store.snapshot().unwrap();
        assert_eq!(state.asks[&ask].attempts.len(), 2);
        assert_eq!(state.asks[&ask].attempts[1].n, 2);
        let turn = state.asks[&ask].attempts[1].turn_id.clone().unwrap();
        observe(&store, TARGET, "item/completed", &item(&turn, json!({"type": "agentMessage", "phase": "final_answer", "text": "done"})), now).unwrap();
        observe(&store, TARGET, "turn/completed", &completed(&turn, "completed"), now).unwrap();
        let state = store.snapshot().unwrap();
        assert_eq!(state.asks[&ask].execution, ExecutionState::Answered);
        assert_eq!(state.asks[&ask].closed, Some(CloseOutcome::Completed));

        // r290 P7: without automatic requeue (or past its limit), the failed
        // attempt leaves the delegation open for the controller to continue.
        for (requeue, used) in [(false, 0), (true, crate::asks::QUOTA_REQUEUE_LIMIT)] {
            let other = store.with_state(|state| state.create_ask(new_ask(&format!("b{used}{requeue}"), "y"), now).unwrap().0.ask_id).unwrap();
            store.with_state(|state| state.asks.get_mut(&other).unwrap().quota_requeues = used).unwrap();
            runtime.set(TARGET, |status| status.active_turn_id = None);
            crate::asks::scheduler::tick(&world, &runtime, &store, now).unwrap();
            let turn = store.snapshot().unwrap().asks[&other].attempts[0].turn_id.clone().unwrap();
            observe_with(&store, TARGET, "turn/completed", &quota_failed(&turn), now, &|| requeue).unwrap();
            let state = store.snapshot().unwrap();
            assert_eq!(state.asks[&other].execution, ExecutionState::Failed);
            assert!(state.asks[&other].is_open());
            assert!(state.deliveries.values().any(|d|d.ask_id == other
                && d.ref_id.starts_with(super::super::handler_failure::PREFIX)));
        }
        let _ = std::fs::remove_dir_all(dir);
        let _ = std::fs::remove_dir_all(store_dir);
    }

    #[test]
    fn workflow_gate_and_capacity_wait_follow_the_exact_attempt() {
        use crate::workflows::asks_bridge::{capacity_deadline, workflow_gate};
        let (world, dir) = world("wf-capacity");
        let (store, store_dir) = temp_store("wf-capacity");
        let _instance = crate::asks::store::tests::private_authority(&store_dir);
        let runtime = FakeRuntime::idle(&[TARGET]);
        let mut now = Utc::now();
        let mut request = new_ask("wr-0123456789abcdef:0123456789abcdef#1", "x");
        request.requester = Requester::Owner;
        let id = store.with_state(|state| state.create_ask(request, now).unwrap().0.ask_id).unwrap();
        for (i, seconds) in [15, 45, 120, 0].into_iter().enumerate() {
            crate::asks::scheduler::tick(&world, &runtime, &store, now).unwrap();
            let state = store.snapshot().unwrap();
            let lease = &state.leases[TARGET];
            assert_eq!(state.asks[&id].attempts.len(), i + 1);
            assert_eq!(workflow_gate(&state, TARGET, lease), Some(false));
            let mut old = lease.clone();
            old.runtime_generation += 1;
            assert_eq!(workflow_gate(&state, TARGET, &old), None);
            let turn = json!({"threadId":"t", "turn":{"id":lease.turn_id, "status":"failed",
                "items":[], "error":{"codexErrorInfo":"serverOverloaded","message":"at capacity"}}});
            for _ in 0..2 {
                observe_with(&store, TARGET, "turn/completed", &turn, now, &|| true).unwrap();
            }
            let state = store.snapshot().unwrap();
            assert!(!state.leases.contains_key(TARGET));
            // Mirror the runtime's terminal transition independently of the
            // Ask observer, so a busy turn cannot mask the backoff fence.
            runtime.set(TARGET, |status| status.active_turn_id = None);
            let ask = &state.asks[&id];
            if seconds == 0 {
                assert_eq!(ask.execution, ExecutionState::Failed);
                assert_eq!(capacity_deadline(ask), None);
                break;
            }
            assert_eq!(ask.execution, ExecutionState::Queued);
            assert_eq!(ask.quota_requeues, 0);
            now += chrono::Duration::seconds(seconds);
            assert_eq!(capacity_deadline(ask), Some(now_rfc3339(now).as_str()));
            let polled = crate::workflows::asks_bridge::poll(&store, &[id.clone()]);
            assert!(matches!(&polled[&id], crate::workflows::asks_bridge::AskPoll::Pending {
                activity: Some(line), blocked: false, .. } if line.contains("capacity")));
            crate::asks::scheduler::tick(&world, &runtime, &store, now - chrono::Duration::seconds(1)).unwrap();
            assert_eq!(runtime.submitted.borrow().len(), i + 1);
        }
        assert_eq!(runtime.submitted.borrow().len(), 4);
        let _ = std::fs::remove_dir_all(dir);
        let _ = std::fs::remove_dir_all(store_dir);
    }

    #[test]
    fn workflow_overload_does_not_replay_effects_or_owner_stop() {
        use crate::workflows::asks_bridge::{capacity_delay, workflow_gate};
        let (world, dir) = world("wf-effects");
        let (store, store_dir) = temp_store("wf-effects");
        let _instance = crate::asks::store::tests::private_authority(&store_dir);
        let runtime = FakeRuntime::idle(&[TARGET]);
        let now = Utc::now();
        let mut request = new_ask("wr-0123456789abcdef:0123456789abcdef#1:repair", "x");
        request.requester = Requester::Owner;
        let id = store.with_state(|state| state.create_ask(request, now).unwrap().0.ask_id).unwrap();
        crate::asks::scheduler::tick(&world, &runtime, &store, now).unwrap();
        store.with_state(|state| {
            let lease = state.leases[TARGET].clone();
            let mut turn = json!({"id":lease.turn_id,"status":"failed","items":[],
                "error":{"codexErrorInfo":"other","message":"Selected model is at capacity"}});
            let delay = |s: &AskState, t: &Value| capacity_delay(s, &s.asks[&id], s.asks[&id].current_attempt().unwrap(), t);
            assert_eq!(delay(state, &turn), None);
            turn["error"]["codexErrorInfo"] = json!("serverOverloaded");
            assert_eq!(delay(state, &turn), Some(15));
            turn["items"] = json!([{"type":"fileChange"}]);
            assert_eq!(delay(state, &turn), None);
            turn["items"] = json!([]);
            state.update_ask(&id, now, |ask| ask.current_attempt_mut().unwrap().activity.tool_calls = 1);
            assert_eq!(delay(state, &turn), None);
            state.update_ask(&id, now, |ask| {
                let r = ask.current_attempt_mut().unwrap();
                r.activity.tool_calls = 0;
                r.stop_requested = true;
            });
            assert_eq!(workflow_gate(state, TARGET, &lease), Some(true));
            assert_eq!(delay(state, &turn), None);
        }).unwrap();
        let _ = std::fs::remove_dir_all(dir);
        let _ = std::fs::remove_dir_all(store_dir);
    }

    #[test]
    fn workflow_quota_failure_after_a_tool_does_not_redeliver_the_step() {
        let (world, dir) = world("workflow-quota-tool");
        let (store, store_dir) = temp_store("workflow-quota-tool");
        let _instance = crate::asks::store::tests::private_authority(&store_dir);
        let runtime = FakeRuntime::idle(&[TARGET]);
        let now = Utc::now();
        let mut request = new_ask("wr-0123456789abcdef:0123456789abcdef#1", "x");
        request.requester = Requester::Owner;
        let ask_id = store.with_state(|state| state.create_ask(request, now).unwrap().0.ask_id).unwrap();
        crate::asks::scheduler::tick(&world, &runtime, &store, now).unwrap();
        let state = store.snapshot().unwrap();
        let ask = &state.asks[&ask_id];
        assert!(crate::workflows::asks_bridge::is_workflow_step(ask));
        let attempt = ask.current_attempt().unwrap();
        let mut pending = crate::management::v2::quota_continue::Pending {
            at: now.to_rfc3339(),
            reset_at: now.timestamp(),
            account_id: Some("fixture-account".into()),
            turn_id: attempt.turn_id.clone(),
            runtime_generation: attempt.runtime_generation,
            scheduled_at: now.to_rfc3339(),
            estimated: false,
        };
        assert!(crate::workflows::asks_bridge::quota_reset_matches(ask, &pending));
        pending.estimated = true;
        assert!(!crate::workflows::asks_bridge::quota_reset_matches(ask, &pending));
        pending.estimated = false;
        pending.runtime_generation += 1;
        assert!(!crate::workflows::asks_bridge::quota_reset_matches(ask, &pending));
        let turn = attempt.turn_id.clone().unwrap();

        store.with_state(|state| {
            state.update_ask(&ask_id, now, |ask| {
                ask.current_attempt_mut().unwrap().activity.tool_calls = 1;
            });
        }).unwrap();
        observe_with(&store, TARGET, "turn/completed", &quota_failed(&turn), now, &|| true).unwrap();
        let state = store.snapshot().unwrap();
        assert_eq!(state.asks[&ask_id].execution, ExecutionState::Failed);
        assert_eq!(state.asks[&ask_id].quota_requeues, 0);
        let polled = crate::workflows::asks_bridge::poll(&store, &[ask_id.clone()]);
        assert!(matches!(&polled[&ask_id], crate::workflows::asks_bridge::AskPoll::Failed { code, .. } if code == "outcome_unknown"));
        let _ = std::fs::remove_dir_all(dir);
        let _ = std::fs::remove_dir_all(store_dir);
    }
}

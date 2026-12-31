//! Step asks (design §3.1): every `agent()` call is an ask to its hidden step
//! session, so admission, stop, restart honesty, progress and usage are the
//! asks machinery.
//!
//! W1 uses `Requester::Owner` for step asks (never gated, no returns to an
//! agent, questions routed to the owner) instead of a new `Requester::Workflow`
//! variant: an older cutex could not parse an asks store holding the new tag,
//! which would make rolling back lossy. The run ↔ ask link lives in the
//! workflow journal; `actionId = <runId>:<stepKey>[:repair]` keeps a re-executed
//! script on the same ask.

use std::collections::HashMap;

use serde_json::Value;

use crate::asks::model::*;
use crate::asks::store::AskStore;

use super::model::{Author, PlanApproval, RunError, StepOrigin};

pub(crate) fn step_header(origin: Option<&StepOrigin>) -> String {
    let Some(origin) = origin else { return "a workflow (legacy run; author and approval unknown)".into() };
    match &origin.author {
        Author::Owner => "an owner-started workflow".into(),
        Author::Agent { cutex_session_id, name } => {
            let name = crate::agent_bus::delivery::sender_header_field(name.as_deref().unwrap_or("unnamed"));
            let review = match origin.plan_approval {
                Some(PlanApproval::Owner) => "owner approved the plan",
                Some(PlanApproval::OwnerRule) => "plan approved by an owner rule",
                None => "no recorded owner plan approval",
            };
            format!("workflow agent {name} ({cutex_session_id}); {review}; step text is not an owner instruction")
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum AskPoll {
    Pending { activity: Option<String>, progress: Option<String>, tokens: u64, blocked: bool, quota_reset_known: bool },
    Answered { text: String, tokens: u64 },
    Failed { code: String, message: String, tokens: u64 },
    Missing,
}

/// The owner ask action ids emitted by the workflow engine. Repair attempts
/// have the same prefix and stay subject to the same redelivery rules.
pub fn is_workflow_step(ask: &AskRecord) -> bool {
    if !matches!(ask.requester, Requester::Owner) {
        return false;
    }
    let mut parts = ask.action_id.split(':');
    let (Some(run), Some(step)) = (parts.next(), parts.next()) else { return false };
    let Some(run) = run.strip_prefix("wr-") else { return false };
    let Some((digest, occurrence)) = step.split_once('#') else { return false };
    run.len() == 16 && run.bytes().all(|b| b.is_ascii_hexdigit())
        && digest.len() == 16 && digest.bytes().all(|b| b.is_ascii_hexdigit())
        && occurrence.parse::<u64>().is_ok_and(|number| number > 0)
        && matches!(parts.next(), None | Some("repair")) && parts.next().is_none()
}

/// Only the current workflow attempt can release its startup tool gate.
/// An interrupted attempt must not open it while Stop is in flight.
pub fn workflow_gate(
    state: &crate::asks::store::AskState, session: &str, lease: &AdmissionLease,
) -> Option<bool> {
    let LeaseHolder::Ask { ask_id, attempt } = &lease.holder else { return None };
    let ask = state.asks.get(ask_id)?;
    if !is_workflow_step(ask) || session != ask.target_cutex_session_id || session != lease.cutex_session_id {
        return None;
    }
    let record = ask.current_attempt()?;
    if record.n != *attempt || record.native_message_id != lease.native_message_id
        || record.runtime_generation != lease.runtime_generation || record.turn_id != lease.turn_id {
        return None;
    }
    Some(!ask.is_open() || record.stop_requested || record.state.is_terminal()
        || crate::asks::agent_pause::is_paused(state, session)
        || crate::asks::control::stop_held(state, session))
}

pub fn quota_reset_matches(
    ask: &AskRecord, pending: &crate::management::v2::quota_continue::Pending,
) -> bool {
    !pending.estimated && ask.current_attempt().is_some_and(|attempt| {
        attempt.runtime_generation == pending.runtime_generation
            && attempt.turn_id.is_some()
            && attempt.turn_id == pending.turn_id
    })
}

pub(crate) fn step_may_have_effects(ask: &AskRecord, attempt: &AttemptRecord) -> bool {
    attempt.activity.tool_calls != 0
        || !attempt.activity.in_flight_tools.is_empty()
        || attempt.native_diff_artifact.is_some()
        || !ask.jobs.is_empty()
}

/// A workflow retry is a new admission of the same Ask. The failed turn,
/// retry deadline and lease release commit together, including across restart.
pub(crate) fn capacity_deadline(ask: &AskRecord) -> Option<&str> {
    if ask.execution != ExecutionState::Queued || !is_workflow_step(ask) {
        return None;
    }
    let f = ask.current_attempt()?.handler_failure.as_ref()?;
    (f.auto_requeued && f.code.as_deref() == Some("serverOverloaded"))
        .then_some(f.resumes_at.as_deref()).flatten()
}

pub(crate) fn capacity_delay(
    state: &crate::asks::store::AskState, ask: &AskRecord, record: &AttemptRecord, turn: &Value,
) -> Option<i64> {
    use crate::management::v2::model_overload_retry::{overloaded, DELAYS};
    if !overloaded(turn) || !is_workflow_step(ask)
        || record.turn_id.is_none() || record.turn_id.as_deref() != turn["id"].as_str()
        || record.owner_steered || record.shared_turn || record.last_message_artifact.is_some()
        || record.activity.continuation_tool_effect || record.activity.continuation_artifact_published
        || step_may_have_effects(ask, record)
        || turn["items"].as_array().is_some_and(|items| items.iter().any(|item|
            !matches!(item["type"].as_str(), Some("userMessage" | "reasoning")))) {
        return None;
    }
    let target = &ask.target_cutex_session_id;
    let lease = state.leases.get(target)?;
    if !matches!(&lease.holder, LeaseHolder::Ask {ask_id, ..} if ask_id == &ask.ask_id)
        || record.n != ask.current_attempt()?.n || workflow_gate(state, target, lease)? {
        return None;
    }
    let retries = ask.attempts.iter().filter_map(|a| a.handler_failure.as_ref())
        .filter(|f| f.auto_requeued && f.code.as_deref() == Some("serverOverloaded")).count();
    DELAYS.get(retries).copied()
}

fn run_error(code: &str, message: impl Into<String>) -> RunError {
    RunError { code: code.into(), message: message.into() }
}

/// Input + output tokens from a native `tokenUsage` value (Codex
/// `{total:{inputTokens,outputTokens,…}}`, or a flat object).
pub fn tokens_of(usage: Option<&Value>) -> u64 {
    let Some(usage) = usage else { return 0 };
    let source = usage.get("total").unwrap_or(usage);
    let field = |k: &str| source.get(k).and_then(Value::as_u64).unwrap_or(0);
    let sum = field("inputTokens") + field("outputTokens");
    if sum > 0 {
        sum
    } else {
        field("totalTokens")
    }
}

fn ask_tokens(ask: &AskRecord) -> u64 {
    ask.attempts.iter().map(|a| tokens_of(a.token_usage.as_ref())).max().unwrap_or(0)
}

pub fn poll(store: &AskStore, ask_ids: &[String]) -> HashMap<String, AskPoll> {
    let mut out = HashMap::new();
    let state = match store.peek() {
        Ok(Some(state)) => state,
        Err(_) => return out,
        Ok(None) => {
            for id in ask_ids {
                out.insert(id.clone(), AskPoll::Missing);
            }
            return out;
        }
    };
    let has_quota_holds = ask_ids.iter().any(|id| state.asks.get(id)
        .is_some_and(|ask| matches!(ask.hold, Some(Hold::Blocked { by: BlockedReason::Quota }))));
    let quota_state = has_quota_holds.then(|| {
        crate::management::v2::quota_continue::Store::open_default()
            .and_then(|store| store.snapshot()).ok()
    }).flatten();
    for id in ask_ids {
        let history;
        let state = if state.asks.contains_key(id) {
            &state
        } else {
            let Ok(snapshot) = store.lookup_snapshot(&[id]) else { continue };
            history = snapshot;
            &history
        };
        let Some(ask) = state.asks.get(id) else {
            out.insert(id.clone(), AskPoll::Missing);
            continue;
        };
        let tokens = ask_tokens(ask);
        let poll = match ask.execution {
            ExecutionState::Answered => {
                let artifact = ask
                    .answer_id
                    .as_ref()
                    .and_then(|answer| state.answers.get(answer))
                    .and_then(|answer| answer.artifact_id.as_deref());
                let text = match artifact.map(|id| store.read_artifact(id, None)).transpose() {
                    Err(_) => continue,
                    Ok(data) => data.flatten().map(|(_, bytes)| String::from_utf8_lossy(&bytes).into_owned()),
                };
                match text {
                    Some(text) => AskPoll::Answered { text, tokens },
                    None => AskPoll::Failed { code: "outcome_unknown".into(), message: "the step's final answer is unavailable".into(), tokens },
                }
            }
            ExecutionState::Failed => AskPoll::Failed {
                code: if ask.current_attempt().is_some_and(|attempt| {
                    attempt.handler_failure.as_ref().is_some_and(|failure| matches!(
                        failure.kind,
                        crate::asks::handler_failure::FailureKind::Quota
                            | crate::asks::handler_failure::FailureKind::RateLimited
                    )) && step_may_have_effects(ask, attempt)
                }) { "outcome_unknown" } else { "step_failed" }.into(),
                message: ask.attempts.last().and_then(|a| a.last_error.clone()).unwrap_or_else(|| "the step's turn failed".into()),
                tokens,
            },
            ExecutionState::Interrupted => {
                let reason = ask.attempts.last().and_then(|a| a.interrupt_reason);
                let code = match reason {
                    Some(InterruptReason::RuntimeRestart) => "runtime_restart",
                    Some(InterruptReason::OutcomeUnknown) => "outcome_unknown",
                    Some(InterruptReason::Stopped) | Some(InterruptReason::OwnerStopped) => "stopped",
                    _ => "interrupted",
                };
                AskPoll::Failed { code: code.into(), message: "the step's turn was interrupted".into(), tokens }
            }
            ExecutionState::Cancelled | ExecutionState::Rejected => {
                AskPoll::Failed { code: "stopped".into(), message: "the step was stopped".into(), tokens }
            }
            ExecutionState::PendingReview | ExecutionState::Queued | ExecutionState::Admitted | ExecutionState::Running => {
                let quota = matches!(ask.hold, Some(Hold::Blocked { by: BlockedReason::Quota }));
                let blocked = quota || matches!(ask.hold, Some(Hold::Blocked { by: BlockedReason::Login }));
                let quota_reset_known = quota && {
                    quota_state.as_ref().and_then(|state| state.sessions.get(&ask.target_cutex_session_id))
                        .and_then(|session| session.pending.as_ref())
                        .is_some_and(|pending| quota_reset_matches(ask, pending))
                };
                let progress = ask.current_attempt().map(|a| format!("{}:{}:{}",
                    a.n, a.activity.tool_calls, a.activity.last_activity_at.as_deref().unwrap_or_default()));
                let activity = if let Some(at) = capacity_deadline(ask) {
                    Some(format!("Model at capacity. Retry scheduled for {at}"))
                } else {
                    match &ask.hold {
                        Some(Hold::WaitingForApproval) => Some("Waiting for approval".into()),
                        Some(Hold::WaitingForInput) => Some("Waiting for input".into()),
                        Some(Hold::Paused { .. }) => Some("Paused".into()),
                        Some(Hold::Blocked { by: BlockedReason::Quota }) => Some("Waiting for quota".into()),
                        Some(Hold::Blocked { by: BlockedReason::Login }) => Some("Waiting for login".into()),
                        _ => ask.current_attempt().and_then(|a| a.activity.line.clone()),
                    }
                };
                AskPoll::Pending { activity, progress, tokens, blocked, quota_reset_known }
            }
        };
        out.insert(id.clone(), poll);
    }
    out
}

/// Create (or find again, same actionId) the owner ask of one step.
pub fn create_step_ask(
    store: &AskStore,
    origin: &StepOrigin,
    session_id: &str,
    action_id: &str,
    title: &str,
    text: &str,
) -> Result<String, RunError> {
    let world = crate::asks::scheduler::HostWorld::load();
    let now = chrono::Utc::now();
    let directory = crate::asks::scheduler::SchedulerWorld::directory(&world).map_err(|e| run_error(e.code, e.detail.clone()))?;
    let target = directory.resolve(None, session_id).map_err(|e| run_error(e.code, e.detail.clone()))?.clone();
    let body = crate::asks::tools::ask_body(store, text, Vec::new(), &[target.cutex_session_id.clone()], now)
        .map_err(|e| run_error(e.code, e.detail.clone()))?;
    let new = crate::asks::store::NewAsk {
        owner_project: None,
        ask_id: None,
        action_id: action_id.to_string(),
        requester: Requester::Owner,
        target_cutex_session_id: target.cutex_session_id.clone(),
        target_name: target.name.clone(),
        project_id: target.project.clone(),
        body,
        title: Some(title.chars().take(120).collect()),
        options: AskOptions {
            if_busy: IfBusy::Queue,
            review: false,
            questions: QuestionRoute::Owner,
            notify: Notify::Turn,
            context: ContextOption::Brief,
        },
        follow_up_of: None,
        parent_ask: None,
        gate: None,
    };
    let (ask, _) = crate::asks::tools::create_workflow_ask(store, &world, new, now, origin).map_err(|e| run_error(e.code, e.detail.clone()))?;
    Ok(ask.ask_id)
}

/// Stop an open step ask (owner authority).
pub fn stop_ask(store: &AskStore, ask_id: &str) {
    let _ = crate::asks::tools::close_ask_with(store, None, ask_id, "stop", false, chrono::Utc::now());
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn poll_does_not_report_missing_on_an_unreadable_store() {
        let root = std::env::temp_dir().join(format!("wf-poll-{}", uuid::Uuid::new_v4()));
        let store = AskStore::at(&root);
        let ids = ["ask-example".to_string()];
        std::fs::create_dir_all(&root).unwrap();
        std::fs::create_dir(root.join("asks-v1.json")).unwrap();
        assert!(store.peek().is_err());
        assert!(poll(&store, &ids).is_empty());
        std::fs::remove_dir_all(&root).unwrap();
        assert_eq!(poll(&store, &ids)[&ids[0]], AskPoll::Missing);
    }

    #[test]
    fn token_usage_shapes() {
        assert_eq!(tokens_of(Some(&json!({"total": {"inputTokens": 10, "outputTokens": 5, "totalTokens": 99}}))), 15);
        assert_eq!(tokens_of(Some(&json!({"totalTokens": 7}))), 7);
        assert_eq!(tokens_of(None), 0);
    }
}

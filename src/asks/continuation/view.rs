//! Public continuation facts. Readiness and approval authority are separate
//! checks. Only the delegation tree has the roster and admission snapshot.
use super::{stall, ContinuationRecord, Phase, WakeCondition, STALL_WAKES};
use crate::asks::{
    model::{AskRecord, Requester},
    store::AskState,
};
use serde_json::{json, Value};

pub(crate) fn wait_kind(record: &ContinuationRecord) -> &'static str {
    if record.lost_external() {
        return "interrupted";
    }
    match &record.declaration.wake {
        None | Some(WakeCondition::After { .. }) => "after",
        Some(WakeCondition::Children { .. }) => "children",
        Some(WakeCondition::Command { .. }) => "command",
        Some(WakeCondition::File { .. }) => "file",
        Some(WakeCondition::ProcessExit { .. }) => "processExit",
        Some(WakeCondition::Http { .. }) => "http",
    }
}

pub(crate) fn deadline(record: &ContinuationRecord) -> Option<chrono::DateTime<chrono::Utc>> {
    (!matches!(wait_kind(record), "after" | "children")).then_some(record.deadline_at)
}

// Never serialize a declaration's raw condition. The caller must check
// visibility of the entire group before including any child identifiers.
pub(crate) fn waiting_for(record: &ContinuationRecord, visible: bool) -> Value {
    match &record.declaration.wake {
        Some(WakeCondition::After { delay_seconds }) => {
            json!({"kind":"after","delaySeconds":delay_seconds})
        }
        Some(WakeCondition::Children { children, until }) if visible && !record.lost_external() => {
            json!({"kind":"children","children":children,"until":until})
        }
        _ if deadline(record).is_some() => json!({"kind":wait_kind(record),"deadlineAt":deadline(record)}),
        _ => Value::Null,
    }
}

pub(crate) fn facts(record: &ContinuationRecord) -> Value {
    let paused = record.state == Phase::Paused;
    json!({
        "state":record.state,"revision":record.revision,"budgetEpoch":record.budget_epoch,
        "waitKind":wait_kind(record),"deadlineAt":deadline(record),
        "lastProgressAt":record.last_progress_at,
        "pausedAt":paused.then_some(record.paused_at).flatten(),
        "pauseReason":paused.then_some(record.limit_reason).flatten(),
        "emptyWakes":record.empty_wakes,"stallThreshold":STALL_WAKES,
        "nextWakeAt":(!paused).then_some(record.next_wake_at).flatten(),
        "limitReason":record.limit_reason,
    })
}

pub(crate) fn summary(state: &AskState, ask: &AskRecord) -> Option<Value> {
    let mut value = if ask.remote.is_some() {
        let notice = stall::current(ask)?;
        json!({
            "state":"paused","revision":notice.revision,"budgetEpoch":notice.budget_epoch,
            "waitKind":null,"deadlineAt":null,"lastProgressAt":notice.last_progress_at,
            "pausedAt":notice.paused_at,"pauseReason":"stall","limitReason":"stall",
            "emptyWakes":notice.empty_wakes,"stallThreshold":STALL_WAKES,"nextWakeAt":null,
        })
    } else {
        facts(ask.bounded_continuation.current.as_ref()?)
    };
    value["notification"] = stall::notification(state, ask).map_or(Value::Null, |n| {
        // Match the tree's redaction of unauthenticated cross-host identities.
        let label = (!matches!(ask.requester, Requester::Peer { .. }))
            .then(|| n["recipientLabel"].as_str())
            .flatten();
        json!({"recipientLabel":label,"state":n["state"],"at":n["at"]})
    });
    Some(value)
}

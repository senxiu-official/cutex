//! A stall is one occurrence on one delegation. Peer transport authenticates
//! the mirror and orders updates before entering this AskStore transaction.
use super::{LimitReason, Phase};
use crate::asks::{
    delivery,
    model::{AskRecord, DeliveryKind, DeliveryRecord, DeliveryState},
    store::AskState,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StallNotice {
    pub budget_epoch: u64,
    pub revision: u64,
    pub paused_at: DateTime<Utc>,
    pub last_progress_at: Option<DateTime<Utc>>,
    pub empty_wakes: u32,
}

/// One observed fact from the most recent productive turn. No free text,
/// artifact identifiers, command output, paths, job IDs or tool arguments.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase", deny_unknown_fields)]
pub enum ProgressEvidence {
    Steps { done: u32, total: u32 },
    ToolEffect,
    ArtifactPublished,
    NativeDiff,
    JobFinished,
    QuestionResolved,
    AnswerRecorded,
    ChildAnswered,
}

impl ProgressEvidence {
    pub fn valid(self) -> bool {
        match self {
            Self::Steps { done, total } => done > 0 && done <= total && total <= 10_000,
            _ => true,
        }
    }

    fn summary(self) -> String {
        match self {
            Self::Steps { done, total } => {
                format!("the completed step count advanced to {done} of {total}")
            }
            Self::ToolEffect => "a file change completed".into(),
            Self::ArtifactPublished => "a new artifact version was published".into(),
            Self::NativeDiff => "a new native change set was recorded".into(),
            Self::JobFinished => "a linked job reached a terminal state".into(),
            Self::QuestionResolved => "a delegation question was resolved".into(),
            Self::AnswerRecorded => "an answer was recorded".into(),
            Self::ChildAnswered => "a verified child delegation returned an answer".into(),
        }
    }
}

pub fn progress(ask: &AskRecord) -> Option<ProgressEvidence> {
    let notice = current(ask)?;
    if notice.last_progress_at? > notice.paused_at {
        return None;
    }
    ask.bounded_continuation
        .last_progress
        .filter(|value| value.valid())
}

impl StallNotice {
    fn reference(&self) -> String {
        format!(
            "continuationPaused@stall:{}:{}",
            self.budget_epoch, self.revision
        )
    }
}

pub fn current(ask: &AskRecord) -> Option<StallNotice> {
    if !ask.is_open()
        || ask.execution.is_terminal()
        || ask.follow_up_ended
        || ask.current_attempt().is_some_and(|a| a.stop_requested)
    {
        return None;
    }
    let data = &ask.bounded_continuation;
    if let Some(remote) = &ask.remote {
        if data.remote_stall_revoked
            || remote.sync.local_terminal
            || remote
                .sync
                .pending_ops
                .iter()
                .any(|op| matches!(op.op.as_str(), "stop" | "close"))
        {
            return None;
        }
        return data.remote_stall.clone();
    }
    let r = data.current.as_ref()?;
    if r.state != Phase::Paused || r.limit_reason != Some(LimitReason::Stall) {
        return None;
    }
    Some(StallNotice {
        budget_epoch: r.budget_epoch,
        revision: r.revision,
        paused_at: r.paused_at?,
        last_progress_at: r.last_progress_at,
        empty_wakes: r.empty_wakes,
    })
}

/// True also on a replay of an accepted frame. A tombstone clears only the
/// authenticated shadow, never an executing local continuation.
pub fn receive(
    state: &mut AskState,
    ask_id: &str,
    notice: Option<StallNotice>,
    now: DateTime<Utc>,
) -> bool {
    receive_until(state, ask_id, notice, now, None)
}

/// Keep the signed-in peer transport's original deadline when a busy or
/// offline requester cannot receive the prompt immediately.
pub fn receive_until(
    state: &mut AskState,
    ask_id: &str,
    notice: Option<StallNotice>,
    now: DateTime<Utc>,
    expires_at: Option<DateTime<Utc>>,
) -> bool {
    receive_with_progress(state, ask_id, notice, now, expires_at, None)
}

/// Accept only transport-authenticated mirrors and bounded structured facts.
/// The first accepted occurrence freezes the summary and the expiry.
pub fn receive_with_progress(
    state: &mut AskState,
    ask_id: &str,
    notice: Option<StallNotice>,
    now: DateTime<Utc>,
    expires_at: Option<DateTime<Utc>>,
    evidence: Option<ProgressEvidence>,
) -> bool {
    let Some(ask) = state.asks.get(ask_id).filter(|a| a.remote.is_some()) else {
        return false;
    };
    if let Some(next) = &notice {
        let remote = ask.remote.as_ref().unwrap();
        if !ask.is_open()
            || ask.execution.is_terminal()
            || ask.follow_up_ended
            || remote.sync.local_terminal
            || remote
                .sync
                .pending_ops
                .iter()
                .any(|op| matches!(op.op.as_str(), "stop" | "close"))
            || ask.current_attempt().is_some_and(|a| a.stop_requested)
            || ask.requester.session() != Some(remote.request.requester.cutex_session_id.as_str())
            || !ask
                .controlled_by(&remote.request.requester.cutex_session_id)
                .unwrap_or(false)
            || expires_at.is_some_and(|at| at <= now)
            || next.revision == 0
            || next.budget_epoch == 0
            || next.empty_wakes < super::STALL_WAKES
            || next.last_progress_at.is_some_and(|at| at > next.paused_at)
        {
            return false;
        }
        if let Some(old) = &ask.bounded_continuation.remote_stall {
            if (next.budget_epoch, next.revision) <= (old.budget_epoch, old.revision) {
                return old == next && current(ask).as_ref() == Some(next);
            }
        }
    }
    if notice.is_none()
        && (ask.bounded_continuation.remote_stall.is_none()
            || ask.bounded_continuation.remote_stall_revoked)
    {
        return true;
    }
    let active = notice.is_some();
    state.update_ask(ask_id, now, |ask| {
        let data = &mut ask.bounded_continuation;
        // Retain the high-water mark after a withdrawal. A later transport
        // revision may still contain an old occurrence.
        data.remote_stall_revoked = !active;
        data.last_progress = evidence.filter(|fact| {
            fact.valid()
                && notice
                    .as_ref()
                    .is_some_and(|n| n.last_progress_at.is_some())
        });
        if active {
            data.remote_stall = notice;
            data.remote_stall_expires_at = expires_at;
        }
    });
    if active {
        enqueue(state, ask_id, now);
    }
    !active || current(&state.asks[ask_id]).is_some()
}

/// The peer acknowledged durable receipt. This says nothing about the
/// recipient's runtime or native admission.
pub fn peer_accepted(
    state: &mut AskState,
    ask_id: &str,
    notice: &StallNotice,
    now: DateTime<Utc>,
) -> bool {
    let Some(ask) = state.asks.get(ask_id) else {
        return false;
    };
    if ask.peer_inbound.is_none()
        || current(ask).as_ref() != Some(notice)
        || ask
            .bounded_continuation
            .current
            .as_ref()
            .is_none_or(|r| r.peer_accepted_at.is_some())
    {
        return false;
    }
    state.update_ask(ask_id, now, |ask| {
        if let Some(record) = &mut ask.bounded_continuation.current {
            record.peer_accepted_at = Some(now);
        }
    });
    true
}

pub(crate) fn is_stall(d: &DeliveryRecord) -> bool {
    d.kind == DeliveryKind::State && d.ref_id.starts_with("continuationPaused@stall:")
}

fn expired(ask: &AskRecord) -> bool {
    ask.remote.is_some()
        && ask
            .bounded_continuation
            .remote_stall_expires_at
            .is_some_and(|at| at <= Utc::now())
}

fn matches(ask: &AskRecord, d: &DeliveryRecord) -> bool {
    d.ask_id == ask.ask_id
        && ask.requester.session() == Some(&d.requester_cutex_session_id)
        && current(ask).is_some_and(|notice| notice.reference() == d.ref_id)
}

/// A stall prompt belongs exclusively to the original requester. Do not
/// follow handovers or route through an unresolved controller.
pub(crate) fn authorized(state: &AskState, d: &DeliveryRecord) -> bool {
    state.asks.get(&d.ask_id).is_some_and(|ask| {
        matches(ask, d)
            && !expired(ask)
            && ask
                .controlled_by(&d.requester_cutex_session_id)
                .unwrap_or(false)
    })
}

pub(super) fn enqueue(state: &mut AskState, id: &str, now: DateTime<Utc>) {
    let Some(ask) = state.asks.get(id).cloned() else {
        return;
    };
    let Some(notice) = current(&ask) else { return };
    // A result notification preference applies to answers. This decision
    // request uses the ordinary active inbox and all its admission gates.
    if let Some(key) = delivery::push(
        state,
        &ask,
        DeliveryKind::State,
        notice.reference(),
        false,
        now,
    ) {
        state.update_ask(id, now, |ask| {
            ask.bounded_continuation.stall_delivery_id = Some(key)
        });
    }
}

/// Only discard positively unsubmitted items. In-flight batches retain
/// their identity until the normal receipt reconciliation completes.
pub(in crate::asks) fn retire_obsolete(state: &mut AskState, ask: &AskRecord, now: DateTime<Utc>) {
    let Some(id) = &ask.bounded_continuation.stall_delivery_id else {
        return;
    };
    let Some(d) = state.deliveries.get_mut(id) else {
        return;
    };
    if is_stall(d)
        && d.ask_id == ask.ask_id
        && !matches(ask, d)
        && d.state == DeliveryState::Pending
        && d.unsubmitted
        && d.owner_input_id.is_none()
        && d.event_id.is_none()
    {
        d.state = DeliveryState::Acknowledged;
        d.settled_by = Some(delivery::SUPERSEDED.into());
        d.updated_at = crate::asks::now_rfc3339(now);
    }
}

pub fn notification(state: &AskState, ask: &AskRecord) -> Option<Value> {
    let notice = current(ask)?;
    if ask.requester.is_owner() {
        return None;
    }
    let data = &ask.bounded_continuation;
    let item = data
        .stall_delivery_id
        .as_ref()
        .and_then(|id| state.deliveries.get(id))
        .filter(|d| matches(ask, d));
    let (status, at) = if let Some(at) = data.current.as_ref().and_then(|r| r.peer_accepted_at) {
        ("peerAccepted", at.to_rfc3339())
    } else if let Some(item) = item {
        let session = &item.requester_cutex_session_id;
        let status = match item.state {
            DeliveryState::ClaimedByWait => "delivered",
            DeliveryState::Acknowledged if item.settled_by.is_none() && item.event_id.is_some() => {
                "delivered"
            }
            DeliveryState::Acknowledged => "blocked",
            _ if item.settled_by.is_some() => "failed",
            _ if expired(ask)
                || item.owner_hold
                || item.passive
                || !ask.controlled_by(session).unwrap_or(false)
                || state.pauses.contains_key(session)
                || state.owner_offline.contains(session)
                || crate::asks::agent_pause::is_paused(state, session)
                || state
                    .presence
                    .get(session)
                    .is_some_and(|p| !p.online || p.paused || p.asks_unsupported) =>
            {
                "blocked"
            }
            DeliveryState::QueuedAsEvent => "queued",
            DeliveryState::Pending
                if state.presence.get(session).is_some_and(|p| p.busy)
                    || state.leases.contains_key(session) =>
            {
                "queued"
            }
            DeliveryState::Pending => "pending",
        };
        (status, item.updated_at.clone())
    } else {
        let status = match &ask.peer_inbound {
            Some(i) if i.delivery_stopped || i.result_undeliverable => "failed",
            // A legacy peer may acknowledge transport without accepting
            // the stall. No further retry is scheduled on an empty outbox.
            Some(i) if i.peer_deliveries.is_empty() => "blocked",
            _ => "pending",
        };
        (status, notice.paused_at.to_rfc3339())
    };
    Some(json!({"recipientLabel":ask.requester.label(),"state":status,"at":at}))
}

/// Include only local identifiers, timing and bounded progress facts. No handler text,
/// credentials, wake arguments or peer-supplied instructions cross this path.
pub(in crate::asks) fn prompt(ask: &AskRecord, at: DateTime<Utc>) -> Option<String> {
    let notice = current(ask)?;
    let id = json!(ask.ask_id);
    let progress = match notice
        .last_progress_at
        .filter(|last| *last <= notice.paused_at)
    {
        Some(last) => {
            let seconds = (notice.paused_at - last).num_seconds();
            let fact = progress(ask)
                .map(ProgressEvidence::summary)
                .unwrap_or_else(|| "the progress type is unknown".into());
            format!("Last verified progress at {last} — {fact}. No progress for {seconds}s before the pause.")
        }
        None => "Last verified progress and its time are unknown.".into(),
    };
    let elapsed = (at - notice.paused_at).num_seconds().max(0);
    let mut message = format!(
        "Paused at {} after {} consecutive wakes without progress. Paused for {elapsed}s when prepared. {progress} Check current status with delegation_read(delegation={id}, view=\"details\"). ",
        notice.paused_at, notice.empty_wakes
    );
    let route = if ask.remote.is_some() {
        message.push_str("This host cannot authorize remote continuation. Ask the owner on the handler host to approve its pause card. For a project delegation, have the handler project's Director run both delegation_routing calls on the handler host using its project ID and local host name. ");
        Some(("<handler project ID>", "<handler host name>".to_owned()))
    } else {
        message.push_str("Ask the owner to approve continuation on the pause card. ");
        ask.project_id.as_deref().map(|project| {
            (
                project,
                crate::asks::routing_policy::integration::local_host_id(),
            )
        })
    };
    if let Some((project, host)) = route {
        let project = json!(project);
        let reference = json!({"hostId":host,"id":ask.ask_id});
        message.push_str(&format!(
            "The current authorized Director can read delegation_routing(operation=\"read\", project_id={project}). Select the continuationApprovals card with delegationId={id} and allowedActions.approve=true. To approve, call delegation_routing(operation=\"resume_continuation\", project_id={project}, delegation_ref={reference}, expected_revision=card.revision, expected_digest=card.digest, expected_epoch=card.authorityEpoch, decision=\"approve\"). "
        ));
    }
    message.push_str(&format!(
        "delegation_resume cannot approve a stall. To end it as controller on the requester host, call delegation_stop(delegation={id}). Once closure is confirmed, reassign with agent_delegate(target=\"<new agent>\", text=\"<remaining work>\")."
    ));
    Some(message)
}

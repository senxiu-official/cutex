use super::*;
use crate::asks::{delivery, model::*, store::AskState};

/// Caller holds the recipient lane when this check guards a claim. No AskStore
/// artifact lookup or replay dispatch is done in that lane.
pub fn hold_delivery(state: &AskState, session: &str, delivery: &DeliveryRecord) -> anyhow::Result<bool> {
    hold_delivery_with_evidence(state, session, delivery, None)
}

fn hold_delivery_with_evidence(
    state: &AskState, session: &str, delivery: &DeliveryRecord, evidence: Option<ReadEvidence>,
) -> anyhow::Result<bool> {
    if !delivery::is_for(state, delivery, session) {
        return Ok(false);
    }
    let store = Store::open_default()?;
    if !store.path.try_exists()? {
        return Ok(false);
    }
    let Some(mut source) = ask_source(state, delivery) else {
        return store.is_blocked(session, &delivery.delivery_id);
    };
    if let Some(evidence) = evidence {
        source.read_evidence = evidence;
    }
    store.capture(session, source)
}

pub fn hold_proven_unsent_delivery(state: &AskState, session: &str, delivery: &DeliveryRecord) -> anyhow::Result<bool> {
    hold_delivery_with_evidence(state, session, delivery, Some(ReadEvidence::Unclaimed))
}

pub fn ask_source(state: &AskState, delivery: &DeliveryRecord) -> Option<Source> {
    let ask = state.asks.get(&delivery.ask_id)?;
    let subject_id = ask.target_cutex_session_id.clone();
    let host_id = ask.remote.as_ref().map(|remote| remote.peer_id.clone())
        .unwrap_or_else(crate::asks::routing_policy::integration::local_host_id);
    let sender = Some(SourceSender {
        display_name: ask.target_name.clone().unwrap_or_else(|| subject_id.clone()),
        identity: Sender { host_id, subject_id },
    });
    let mut source = json!({"deliveryId": delivery.delivery_id, "delegationId": ask.ask_id,
        "title": ask.title, "brief": ask.body.text});
    let (kind, summary, content, answer_artifact) = match delivery.kind {
        DeliveryKind::Answer => {
            let answer = state.answers.get(&delivery.ref_id)?;
            source["answerId"] = json!(answer.answer_id);
            ("delegationResult", answer.preview.clone().unwrap_or_else(|| ask.title.clone()),
                None, answer.artifact_id.clone())
        }
        DeliveryKind::Question => {
            let question = state.questions.get(&delivery.ref_id)?;
            source["questionId"] = json!(question.question_id);
            ("delegationQuestion", ask.title.clone(), serde_json::to_string(&question.questions).ok(), None)
        }
        DeliveryKind::State => ("notification", ask.title.clone(), Some(delivery.ref_id.clone()), None),
    };
    let read_evidence = match delivery.state {
        DeliveryState::Pending if delivery.unsubmitted => ReadEvidence::Unclaimed,
        DeliveryState::ClaimedByWait | DeliveryState::Acknowledged => ReadEvidence::EnteredContext,
        _ => ReadEvidence::Uncertain,
    };
    Some(Source { input_id: delivery.delivery_id.clone(), sender, kind: kind.into(),
        received_at: delivery.created_at.clone(), summary, source, read_evidence, content, answer_artifact })
}

pub fn block_automatic_delivery(state: &AskState, session: &str, delivery: &DeliveryRecord) -> bool {
    match hold_delivery(state, session, delivery) {
        Ok(blocked) => blocked,
        Err(error) => {
            eprintln!("cutex incoming review: holding {}: {error:#}", delivery.delivery_id);
            true
        }
    }
}

/// A read projection does not prove that the native side has not claimed the
/// message. Use it for summaries/ranking, then recheck in the source lane.
pub fn hide_delivery_from_automatic_view(state: &AskState, session: &str, delivery: &DeliveryRecord) -> bool {
    let check = || -> anyhow::Result<bool> {
        let store = Store::open_default()?;
        if !store.path.try_exists()? {
            return Ok(false);
        }
        match ask_source(state, delivery) {
            Some(source) => store.would_hold(session, &source),
            None => store.is_blocked(session, &delivery.delivery_id),
        }
    };
    check().unwrap_or(true)
}

pub fn bus_source(
    message: &crate::agent_bus::model::AgentBusMessage,
    meta: Option<&crate::management::v2::agent_bus_state::AgentBusMessageMeta>,
    evidence: ReadEvidence,
) -> Option<Source> {
    use crate::agent_bus::{model::{AgentBusEnvelopeKind, AgentMessageKind}, peer_tell};
    if message.kind != AgentBusEnvelopeKind::Message || message.is_removed_task_service_message()
        || super::is_replay(message)
    {
        return None;
    }
    let kind = match message.sender_kind {
        AgentMessageKind::Agent => "message",
        AgentMessageKind::AlarmSystem => "alarm",
        AgentMessageKind::JobServiceSystem => "notification",
        AgentMessageKind::User | AgentMessageKind::Owner | AgentMessageKind::TaskServiceSystem => return None,
    };
    let sender = if peer_tell::is_peer_tell(message) {
        let facts: peer_tell::PeerTellFacts = serde_json::from_value(message.control_payload.clone()?).ok()?;
        Some(SourceSender {
            display_name: facts.sender_name.unwrap_or_else(|| facts.sender_id.clone()),
            identity: Sender { host_id: facts.peer_id, subject_id: facts.sender_id },
        })
    } else {
        message.from_cutex_session_id.as_ref().map(|id| SourceSender {
            identity: Sender { host_id: crate::asks::routing_policy::integration::local_host_id(), subject_id: id.clone() },
            display_name: meta.and_then(|meta| meta.sender.as_ref()).and_then(|sender| sender.name.clone())
                .unwrap_or_else(|| id.clone()),
        })
    };
    let received_at = i64::try_from(message.created_at_epoch_secs).ok()
        .and_then(|epoch| chrono::DateTime::from_timestamp(epoch, 0))
        .unwrap_or(chrono::DateTime::UNIX_EPOCH).to_rfc3339();
    Some(Source {
        input_id: message.id.clone(),
        sender,
        kind: kind.into(),
        received_at,
        summary: crate::agent_bus::audit::content_preview(&message.content, 200),
        source: json!({"messageId": message.id}),
        read_evidence: evidence,
        content: Some(message.content.clone()),
        answer_artifact: None,
    })
}

pub fn capture_bus(
    session: &str, message: &crate::agent_bus::model::AgentBusMessage,
    meta: Option<&crate::management::v2::agent_bus_state::AgentBusMessageMeta>,
    unsubmitted: bool,
) -> anyhow::Result<bool> {
    let store = Store::open_default()?;
    if !store.path.try_exists()? {
        return Ok(false);
    }
    let evidence = if unsubmitted { ReadEvidence::Unclaimed } else { ReadEvidence::Uncertain };
    let Some(source) = bus_source(message, meta, evidence) else { return Ok(false) };
    store.capture(session, source)
}

/// One turn lookup. No review transaction survives a Bus lock boundary.
#[derive(Default)]
pub(in crate::management::v2) struct TurnNoteReview {
    db: Option<Connection>,
    deadline: Option<std::time::Instant>,
}

impl TurnNoteReview {
    /// None means drop the entire selection and all Bus fences before
    /// preparing the database or waiting for a writer. Never retry a
    /// transaction body or commit error as a failed writer acquisition.
    pub(in crate::management::v2) fn try_capture(
        &mut self, session: &str, message: &crate::agent_bus::model::AgentBusMessage,
        meta: Option<&crate::management::v2::agent_bus_state::AgentBusMessageMeta>,
        unsubmitted: bool,
    ) -> anyhow::Result<Option<bool>> {
        if self.db.is_none() && !Store::open_default()?.path.try_exists()? {
            return Ok(Some(false));
        }
        let evidence = if unsubmitted { ReadEvidence::Unclaimed } else { ReadEvidence::Uncertain };
        let Some(source) = bus_source(message, meta, evidence) else { return Ok(Some(false)) };
        let Some(db) = self.db.as_mut() else { return Ok(None) };
        Store::try_capture_turn_note(db, session, source)
    }

    /// Called outside Bus. A probe never confers permission to deliver:
    /// reselect the messages and check the rule inside a fresh transaction.
    pub(in crate::management::v2) fn prepare_or_wait(&mut self) -> anyhow::Result<()> {
        if let Some(db) = self.db.as_mut() {
            let deadline = self.deadline.get_or_insert_with(|| std::time::Instant::now() + REVIEW_TIMEOUT);
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            anyhow::ensure!(!remaining.is_zero(), "incoming review writer remained busy");
            Store::wait_for_turn_note_writer(db, remaining)?;
        } else {
            let db = Store::open_default()?.connect(false)?
                .ok_or_else(|| anyhow::anyhow!("incoming review database disappeared"))?;
            db.busy_timeout(Duration::ZERO)?;
            self.db = Some(db);
        }
        Ok(())
    }
}

pub fn claim_bus_poll(message: &crate::agent_bus::model::AgentBusMessage) -> anyhow::Result<bool> {
    let Some(session) = message.to_cutex_session_id.as_deref() else { return Ok(false) };
    let store = Store::open_default()?;
    if !store.path.try_exists()? {
        return Ok(false);
    }
    let Some(source) = crate::management::v2::agent_bus_state::agent_bus_message_repository()?
        .incoming_poll_source(session, &message.id)?
    else { return store.is_blocked(session, &message.id) };
    store.capture_with_claim(session, source, true)
}

/// Final check for an immutable carrier the caller can prove has never been
/// submitted. Results and notes keep their logical IDs if the caller retires
/// the carrier and builds a fresh one.
pub fn hold_unsent_batch<'a>(session: &str, ids: impl IntoIterator<Item = &'a str>) -> anyhow::Result<bool> {
    let review = Store::open_default()?;
    if !review.path.try_exists()? {
        return Ok(false);
    }
    let ids: Vec<_> = ids.into_iter().collect();
    if ids.is_empty() {
        return Ok(false);
    }
    let asks = crate::asks::store::AskStore::open_default()?;
    let state = &asks.hot_deliveries(&ids)?;
    let deliveries = {
        ids.iter().filter_map(|id| state.deliveries.get(*id).filter(|delivery|
            delivery::is_for(state, delivery, session)).and_then(|delivery| ask_source(state, delivery)))
            .map(|source| (source.input_id.clone(), source)).collect::<std::collections::BTreeMap<_, _>>()
    };
    let bus = crate::management::v2::agent_bus_state::agent_bus_message_repository()?;
    let mut held = false;
    for id in ids {
        let source = if let Some(source) = deliveries.get(id) {
            Some(source.clone())
        } else {
            bus.incoming_poll_source(session, id)?
        };
        if let Some(mut source) = source {
            source.read_evidence = ReadEvidence::Unclaimed;
            held |= review.capture(session, source)?;
        } else {
            held |= review.is_blocked(session, id)?;
        }
    }
    Ok(held)
}

pub(super) fn refresh_source_inbox(store: &Store, session: &str) -> anyhow::Result<()> {
    if store.read_review(session, None)?.is_none() && store.hold(session)?.mode == Mode::Off {
        return Ok(());
    }
    let asks = crate::asks::store::AskStore::open_default()?;
    asks.inspect_live_deliveries(|state| -> anyhow::Result<()> {
        for delivery in state.deliveries.values().filter(|delivery| {
            matches!(delivery.state, DeliveryState::Pending | DeliveryState::QueuedAsEvent)
                && delivery::is_for(state, delivery, session)
        }) {
            hold_delivery(state, session, delivery)?;
        }
        Ok(())
    })??;
    crate::management::v2::agent_bus_state::agent_bus_message_repository()?.refresh_incoming_review(session)
}

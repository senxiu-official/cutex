use super::*;
use crate::agent_bus::{
    delivery::AgentDeliveryMode,
    model::{AgentBusEnvelopeKind, AgentBusMessage, AgentMessageKind},
};
use crate::app_server::external_input::view::StructuredView;
use crate::management::v2::agent_bus_state::{AgentBusMessageRepository, AgentBusQueuedMessage, PendingAgentBusMessage};

const CONTROL: &str = "cutex.incoming-review.replay.v1";
pub const REPLAY_SOURCE: &str = "Cutex incoming review";
pub const REPLAY_EVENT: &str = "incoming_review_replay";
pub const REPLAY_VIEW: &str = "cutex.incoming-review-replay.v1";

pub fn is_replay(message: &AgentBusMessage) -> bool {
    message.control_type.as_deref() == Some(CONTROL)
}

fn payload(replay: &Replay) -> Value {
    let origin = match replay.origin {
        Origin::RevertPause => "Received while the agent was paused for revert",
        Origin::RevertedHistory => "Received in history before revert",
        Origin::IncomingHold => "Received while incoming delivery was held",
    };
    let note = replay.note.as_ref().map(|note| {
        let label = if note.author.kind == "owner" { "Owner note" } else { "Director note" };
        json!({"label": label, "author": note.author.display_name, "text": note.text})
    });
    json!({
        "provenance": origin,
        "originalInputId": replay.source_input_id,
        "originalSender": replay.sender,
        "originalSource": replay.source,
        "originalContent": replay.content,
        "note": note
    })
}

fn render(replay: &Replay) -> anyhow::Result<String> {
    Ok(format!("Message Type: INCOMING_REVIEW_REPLAY\n{}", serde_json::to_string_pretty(&payload(replay))?))
}

pub fn replay_model_text(message: &AgentBusMessage) -> anyhow::Result<String> {
    authenticated_replay(message).map(|(_, text)| text)
}

pub fn replay_projection(message: &AgentBusMessage) -> anyhow::Result<(String, StructuredView)> {
    let (replay, text) = authenticated_replay(message)?;
    Ok((text, structured(&replay)?))
}

fn structured(replay: &Replay) -> anyhow::Result<StructuredView> {
    let mut view = StructuredView {
        schema: REPLAY_VIEW.into(),
        data: payload(replay),
    };
    if view.canonical_json().is_err() {
        view.data["originalContent"] = Value::Null;
        view.data["originalContentInPayload"] = json!(true);
        if let Some(source) = view.data["originalSource"].as_object_mut() {
            source.remove("brief");
        }
        if view.canonical_json().is_err() && view.data["note"].is_object() {
            view.data["note"]["text"] = Value::Null;
            view.data["noteTextInPayload"] = json!(true);
        }
    }
    view.canonical_json()?;
    Ok(view)
}

#[cfg(test)]
#[test]
fn long_original_text_stays_in_the_tagged_payload_and_keeps_the_signed_view() {
    let content = "first line\n".repeat(4000);
    let replay = Replay {
        input_id: "released-1".into(), source_input_id: "delivery-1".into(),
        origin: Origin::RevertedHistory, released_at: 1, source: json!({"answerId": "answer-1"}),
        sender: None, content: content.clone(),
        note: Some(ReplayNote { author: NoteAuthor { kind: "owner".into(), display_name: "Owner".into() },
            text: "owner note".into() }),
    };
    let view = structured(&replay).unwrap();
    assert_eq!(view.schema, REPLAY_VIEW);
    assert_eq!(view.data["originalContentInPayload"], true);
    assert_eq!(view.data["note"]["label"], "Owner note");
    assert_eq!(view.data["originalSource"]["answerId"], "answer-1");
    let text = render(&replay).unwrap();
    let model: Value = serde_json::from_str(text.split_once('\n').unwrap().1).unwrap();
    assert_eq!(model["originalContent"], content);
}

fn authenticated_replay(message: &AgentBusMessage) -> anyhow::Result<(Replay, String)> {
    anyhow::ensure!(is_replay(message) && message.from == REPLAY_SOURCE
        && message.from_cutex_session_id.is_none() && message.sender_kind == AgentMessageKind::Agent
        && message.external_message_id.as_deref() == Some(&message.id)
        && message.delivery_mode == AgentDeliveryMode::Soon, "invalid incoming review replay");
    let recipient = message.to_cutex_session_id.as_deref()
        .ok_or_else(|| anyhow::anyhow!("incoming review replay has no recipient"))?;
    let store = Store::open_default()?;
    let db = store.connect(false)?.ok_or_else(|| anyhow::anyhow!("incoming review store absent"))?;
    let body: String = db.query_row("SELECT body FROM incoming_replay WHERE session=?1 AND input_id=?2",
        params![recipient, message.id], |row| row.get(0))?;
    let replay: Replay = serde_json::from_str(&body)?;
    let text = render(&replay)?;
    anyhow::ensure!(text == message.content, "incoming review replay differs from durable receipt");
    Ok((replay, text))
}

/// The Bus repository walks message IDs, which are random for replays.
/// Restore release order before enqueueing into the runtime-facing Bus.
/// Other traffic keeps its existing slots in the redrive batch.
pub fn order_redriven_replays(pending: Vec<PendingAgentBusMessage>) -> anyhow::Result<Vec<PendingAgentBusMessage>> {
    if pending.iter().filter(|row| is_replay(&row.canonical_envelope)).take(2).count() < 2 {
        return Ok(pending);
    }
    Store::open_default()?.order_redriven_replays(pending)
}

impl Store {
    fn order_redriven_replays(&self, pending: Vec<PendingAgentBusMessage>) -> anyhow::Result<Vec<PendingAgentBusMessage>> {
        let Some(db) = self.connect(false)? else { return Ok(pending) };
        let mut lookup = db.prepare_cached("SELECT seq FROM incoming_replay WHERE session=?1 AND input_id=?2")?;
        let mut slots = Vec::new();
        let mut replays = Vec::new();
        for (index, record) in pending.iter().enumerate().filter(|(_, row)| is_replay(&row.canonical_envelope)) {
            let id = &record.canonical_envelope.id;
            if let Some(seq) = lookup.query_row(params![record.target_cutex_session_id, id], |row| row.get::<_, i64>(0)).optional()? {
                slots.push(index);
                replays.push((seq, id.as_str()));
            }
        }
        replays.sort_unstable_by_key(|(seq, _)| *seq);
        let positions = replays.into_iter().map(|(_, id)| id.to_owned()).zip(slots)
            .collect::<std::collections::HashMap<_, _>>();
        let mut ranked = pending.into_iter().enumerate().collect::<Vec<_>>();
        ranked.sort_unstable_by_key(|(index, record)| positions.get(&record.canonical_envelope.id).copied().unwrap_or(*index));
        Ok(ranked.into_iter().map(|(_, record)| record).collect())
    }
}

pub fn drain_replays(repo: &AgentBusMessageRepository) -> anyhow::Result<usize> {
    let store = Store::open_default()?;
    let Some(db) = store.connect(false)? else { return Ok(0) };
    let rows = {
        let mut query = db.prepare_cached("SELECT session,body FROM incoming_replay WHERE accepted=0 ORDER BY seq LIMIT 64")?;
        let mapped = query.query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))?;
        mapped.collect::<Result<Vec<_>, _>>()?
    };
    drop(db);
    let mut count = 0;
    for (session, row) in rows {
        let replay: Replay = serde_json::from_str(&row)?;
        let text = render(&replay)?;
        let message = AgentBusMessage {
            id: replay.input_id.clone(), kind: AgentBusEnvelopeKind::Message,
            from: REPLAY_SOURCE.into(), to: session.clone(), from_cutex_session_id: None,
            to_cutex_session_id: Some(session.clone()), content: text.clone(),
            delivery_mode: AgentDeliveryMode::Soon, trigger_turn: true,
            created_at_epoch_secs: replay.released_at.max(0) as u64, sender_kind: AgentMessageKind::Agent,
            display_source: Some(REPLAY_SOURCE.into()), submit_mode: None,
            control_type: Some(CONTROL.into()), control_payload: None,
            external_action_id: None, external_message_id: Some(replay.input_id.clone()),
        };
        let params = crate::app_server::bus_bridge::inter_agent_params("", &session, &session, &message)?;
        let digest = crate::app_server::bus_bridge::inter_agent_semantic_sha256(&params);
        repo.record_queued(AgentBusQueuedMessage {
            owner_cutex_session_id: session.clone(), message_id: replay.input_id.clone(),
            from_cutex_session_id: None, to_cutex_session_id: session.clone(),
            from_runtime_agent_id: None, to_runtime_agent_id: None,
            delivery_mode: "soon".into(), content: text, queued_at: chrono::Utc::now(),
            canonical_envelope: message, semantic_sha256: digest,
        })?;
        store.ack_replay(&session, &replay.input_id)?;
        count += 1;
    }
    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn review_redrive_uses_release_sequence_after_reopening_bus() {
        if crate::test_support::test_runs_in_private_home(
            "management::v2::incoming_review::replay::tests::review_redrive_uses_release_sequence_after_reopening_bus",
        ) {
            return;
        }
        let store = Store::open_default().unwrap();
        let db = store.connect(true).unwrap().unwrap();
        let session = "cutex.replay-order";
        let first = "incoming-review-z-first";
        let second = "incoming-review-a-second";
        for (id, content, note) in [(first, "first release", Some("Owner annotation")), (second, "second release", None)] {
            let replay = Replay {
                input_id: id.into(), source_input_id: format!("source-{id}"), origin: Origin::RevertPause,
                released_at: 42, content: content.into(), source: json!({}), sender: None,
                note: note.map(|text| ReplayNote {
                    author: NoteAuthor { kind: "owner".into(), display_name: "Owner".into() },
                    text: text.into(),
                }),
            };
            db.execute("INSERT INTO incoming_replay(session,input_id,body) VALUES(?1,?2,?3)",
                params![session, id, serde_json::to_string(&replay).unwrap()]).unwrap();
        }
        drop(db);
        let repo_path = crate::config::paths::runtime_dir().unwrap().join("management-v2");
        assert_eq!(drain_replays(&AgentBusMessageRepository::open(&repo_path).unwrap()).unwrap(), 2);
        let repo = AgentBusMessageRepository::open(&repo_path).unwrap();
        let pending = repo.pending_v2().unwrap();
        let ids = |records: &[PendingAgentBusMessage]| records.iter()
            .map(|row| row.canonical_envelope.id.clone()).collect::<Vec<_>>();
        assert_eq!(ids(&pending), [second, first]);
        let mut ordinary = pending[0].clone();
        ordinary.canonical_envelope.id = "ordinary".into();
        ordinary.canonical_envelope.control_type = None;
        let mut pending = pending;
        pending.insert(1, ordinary);
        let redriven = order_redriven_replays(pending).unwrap();
        assert_eq!(ids(&redriven), [first, "ordinary", second]);
        assert!(redriven[0].canonical_envelope.content.contains("Owner annotation"));
        assert_eq!(drain_replays(&repo).unwrap(), 0);
    }
}

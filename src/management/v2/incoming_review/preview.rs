use super::*;
use crate::management::server::ManagementRequestContext;
use crate::management::v2::{agent_bus_state::agent_bus_message_repository, history, input_ledger as il, input_ledger_revert};

const MAX_PREVIEW_TURNS: usize = 10_000;

pub fn build(context: ManagementRequestContext, session_id: &str, session: &Value, before: &str) -> anyhow::Result<Preview> {
    let mut cursor = None;
    let mut seen = std::collections::HashSet::new();
    let mut thread_id = None;
    let mut removed = Vec::new();
    let mut outbound = Vec::new();
    loop {
        let page = history::respond(session_id, session, &history::HistoryQuery { limit: 100, cursor },
            context.forward_native_request, context.open_offline_history);
        if !page.is_success() {
            return Err(refusal("revert_review_history_unavailable", page.body));
        }
        let thread = &page.body["native"]["result"]["thread"];
        let current = thread["id"].as_str().ok_or_else(|| refusal("revert_review_history_unavailable", json!({})))?;
        if thread_id.as_deref().is_some_and(|prior| prior != current) {
            return Err(refusal("revert_review_candidate_changed", json!({})));
        }
        thread_id = Some(current.to_owned());
        let turns = thread["turns"].as_array().ok_or_else(|| refusal("revert_review_history_unavailable", json!({})))?;
        for turn in turns.iter().rev() {
            let id = turn["id"].as_str().ok_or_else(|| refusal("revert_review_history_unavailable", json!({})))?;
            if removed.len() == MAX_PREVIEW_TURNS {
                return Err(refusal("revert_review_history_unavailable", json!({"reason": "previewTurnLimit"})));
            }
            removed.push(id.to_owned());
            outbound.extend(turn["items"].as_array().into_iter().flatten().filter_map(|item| outbound_item(id, item)));
            if id == before {
                return Ok(Preview {
                    thread_id: current.to_owned(),
                    historical_inputs: historical_inputs(session_id, &removed)?,
                    removed_turn_ids: removed,
                    outbound_history: outbound,
                });
            }
        }
        let Some(next) = page.body["page"]["nextCursor"].as_str() else {
            return Err(refusal("turn_not_found", json!({"beforeTurnId": before})));
        };
        if !seen.insert(next.to_owned()) {
            return Err(refusal("revert_review_history_unavailable", json!({"reason": "repeatedCursor"})));
        }
        cursor = Some(next.to_owned());
    }
}

fn outbound_item(turn_id: &str, item: &Value) -> Option<Value> {
    if item["type"] != "mcpToolCall" || item["server"].as_str()? != "cutex" {
        return None;
    }
    let tool = item["tool"].as_str()?;
    let kind = match tool {
        "agent_delegate" => "delegation",
        "agent_tell" => "message",
        "artifact_publish" => "artifact",
        "agenda_create" | "agenda_update" => "agenda",
        _ => return None,
    };
    let args = &item["arguments"];
    let target = args["target"].as_str().or_else(|| args["to"].as_str());
    let summary = ["title", "text", "name", "path"].iter().find_map(|key| args[*key].as_str())
        .map(|value| crate::agent_bus::audit::content_preview(value, 200)).unwrap_or_default();
    Some(json!({"turnId": turn_id, "kind": kind, "targetLabel": target, "summary": summary}))
}

fn historical_inputs(session: &str, removed: &[String]) -> anyhow::Result<Vec<Source>> {
    if !il::enabled() {
        return Ok(Vec::new());
    }
    let records = il::default_ledger()?.turn_records(session, removed)?;
    let mut ask_snapshot = None;
    let mut result = Vec::new();
    for row in records.iter().filter(|row| input_ledger_revert::candidate(row, removed)) {
        let kind = match row.kind.as_str() {
            "agentMessage" | "peerMessage" => "message",
            "alarm" => "alarm",
            "delegationResult" | "delegationQuestion" => row.kind.as_str(),
            "systemNotice" | "delegationStatus" => "notification",
            _ => continue,
        };
        let evidence = if row.state == il::InputState::InContext { ReadEvidence::EnteredContext } else { ReadEvidence::Uncertain };
        let mut restored = if row.ask_id.is_some() {
            let state = match &ask_snapshot {
                Some(state) => state,
                None => ask_snapshot.insert(crate::asks::store::AskStore::open_default()?.history_snapshot()?),
            };
            state.deliveries.get(&row.input_id).filter(|delivery| {
                crate::asks::delivery::is_for(state, delivery, session)
            }).and_then(|delivery| ask_source(state, delivery))
        } else {
            let bus = agent_bus_message_repository()?;
            bus.canonical_message(&row.input_id).ok()
                .filter(|message| message.to_cutex_session_id.as_deref() == Some(session))
                .and_then(|message| {
                    let meta = bus.message_meta(&row.input_id).ok().flatten();
                    bus_source(&message, meta.as_ref(), evidence)
                })
        }.unwrap_or_else(|| Source {
            input_id: row.input_id.clone(), sender: Some(SourceSender {
                identity: Sender {
                    host_id: row.sender.host.clone().unwrap_or_else(crate::asks::routing_policy::integration::local_host_id),
                    subject_id: row.sender.cutex_session_id.clone().unwrap_or_else(|| row.sender.id.clone()),
                },
                display_name: row.sender.name.clone(),
            }), kind: kind.into(), received_at: row.created_at.clone(), summary: row.preview.clone(),
            source: json!({}), read_evidence: evidence, content: None, answer_artifact: None,
        });
        restored.source["turnId"] = json!(row.turn_id);
        restored.read_evidence = evidence;
        result.push(restored);
    }
    result.sort_by(|a, b| (&a.received_at, &a.input_id).cmp(&(&b.received_at, &b.input_id)));
    Ok(result)
}

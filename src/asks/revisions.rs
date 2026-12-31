//! Revisions bound to a delegation (cutex-desktop
//! `docs/research/delegation-await.md` §3): `agent_tell {delegation,
//! supersedes?}` records `v<k>` (v1 is the original brief) and tracks how
//! far the note got: sent → delivered (native accepted it) → inContext (A4,
//! written into a turn) → acknowledged (`delegation_progress {ack}`).
//! Levels only rise.

use chrono::{DateTime, Utc};
use serde_json::{json, Value};

use super::model::*;
use super::scheduler::SchedulerWorld;
use super::store::{AskError, AskState, AskStore};
use super::{now_rfc3339, truncate_chars};

/// The id of the original brief.
pub const BRIEF_REVISION: &str = "v1";

/// The id the next revision of `ask` gets.
pub fn next_id(ask: &AskRecord) -> String {
    format!("v{}", ask.revisions.len() + 2)
}

/// Check a revision of `ask` by its controller (before sending it; the
/// original requester only while it still controls the ask, design 044).
pub fn check(ask: &AskRecord, requester: &str, supersedes: Option<&str>) -> Result<String, AskError> {
    if ask.remote.is_some() { return Err(AskError::new("remote_unsupported","remote brief revisions are unavailable in P0")); }
    ask.require_controller(requester, "ask_not_found", "no such delegation of yours")?;
    if !ask.is_open() {
        return Err(AskError::new("ask_closed", "it is already closed; send a follow-up with agent_delegate instead").with(json!({"closed": ask.closed,"execution":ask.execution,"open":false})));
    }
    if ask.revisions.len() >= MAX_REVISIONS {
        return Err(AskError::new("too_many_revisions", format!("a delegation takes at most {MAX_REVISIONS} revisions; send a follow-up delegation instead")));
    }
    if let Some(previous) = supersedes {
        if previous != BRIEF_REVISION && !ask.revisions.iter().any(|revision| revision.id == previous) {
            return Err(AskError::new("revision_not_found", format!("supersedes: no revision {} on this delegation (v1 is the brief)", truncate_chars(previous, 40))));
        }
    }
    Ok(next_id(ask))
}

/// The header line put before the revision text.
pub fn header(ask_id: &str, id: &str, supersedes: Option<&str>, requester: &str) -> String {
    let ask_id = crate::short_ids::display(ask_id);
    let requester = crate::agent_bus::delivery::sender_header_field(requester);
    match supersedes {
        Some(previous) => format!("[delegation {ask_id} · revision {id} (supersedes {previous})] from agent {requester}"),
        None => format!("[delegation {ask_id} · revision {id}] from agent {requester}"),
    }
}

/// The confirmation hint at the end of the revision text (only for
/// handlers whose facade has the `ack` parameter).
pub fn footer(ask_id: &str, id: &str, facade: u32) -> String {
    let ask_id = crate::short_ids::display(ask_id);
    if facade >= super::tools::FACADE_DELEGATIONS {
        format!("(Confirm you applied it: delegation_progress(delegation=\"{ask_id}\", ack=\"{id}\", text=\"…\").)")
    } else {
        "(This revises the delegation you are handling.)".into()
    }
}

/// Record a sent revision.
pub fn record(
    state: &mut AskState,
    ask_id: &str,
    id: &str,
    text: &str,
    supersedes: Option<&str>,
    message_id: Option<String>,
    wake: bool,
    now: DateTime<Utc>,
) -> Option<RevisionRecord> {
    let record = RevisionRecord {
        id: id.to_string(),
        text: truncate_chars(text, 16 * 1024),
        supersedes: supersedes.map(str::to_string),
        message_id,
        wake,
        sent_at: now_rfc3339(now),
        level: RevisionLevel::Sent,
        report_closed: true,
        delivered_at: None,
        in_context_at: None,
        turn_id: None,
        acknowledged_at: None,
        ack_text: None,
    };
    state.update_ask(ask_id, now, |ask| {
        if !ask.revisions.iter().any(|revision| revision.id == record.id) {
            ask.revisions.push(record.clone());
        }
    })?;
    Some(record)
}

/// Raise one revision's level (never lowers it).
pub fn raise(revision: &mut RevisionRecord, level: RevisionLevel, turn_id: Option<String>, now: DateTime<Utc>) -> bool {
    if level <= revision.level {
        return false;
    }
    let at = now_rfc3339(now);
    if level >= RevisionLevel::Delivered && revision.delivered_at.is_none() {
        revision.delivered_at = Some(at.clone());
    }
    if level >= RevisionLevel::InContext && revision.in_context_at.is_none() {
        revision.in_context_at = Some(at.clone());
        if revision.turn_id.is_none() {
            revision.turn_id = turn_id;
        }
    }
    if level == RevisionLevel::Acknowledged && revision.acknowledged_at.is_none() {
        revision.acknowledged_at = Some(at);
    }
    revision.level = level;
    true
}

/// Canonical bus snapshot read used by SchedulerWorld::message_level.
/// Preserve actual receipt evidence; diagnostic delivery/terminal labels alone
/// cannot establish positive progress. Uncertainty is a separate read view.
pub fn level_of_snapshot(snapshot: &Value) -> (RevisionLevel, Option<String>) {
    super::receipt_uncertainty::integration::snapshot_level(snapshot)
}

/// Read-only revision view for management/bus responses. Callers supply their
/// request-scoped canonical snapshot and exact trusted evidence; no store or
/// runtime is opened here. Missing occurrence proof stays unknown.
pub fn read_summary(
    revision: &RevisionRecord,
    snapshot: Option<&crate::management::v2::agent_bus_state::AgentBusMessageSnapshot>,
    evidence: super::receipt_uncertainty::integration::ReadEvidence<'_>,
) -> Value {
    super::receipt_uncertainty::integration::revision_summary(revision, snapshot, evidence)
}

/// Production response projection over a request-scoped, already loaded map.
/// No repository/runtime reads and no durable revision-level changes.
pub fn read_summary_with_context(
    revision: &RevisionRecord,
    context: &super::receipt_uncertainty::read_views::ReceiptReadContext,
) -> Value {
    let mut value = read_summary(revision, None, Default::default());
    value["receiptProjection"] = super::receipt_uncertainty::read_views::revision_projection(revision, context);
    value
}

/// Scheduler pass: raise revisions below `inContext` from the bus records.
pub fn reconcile(world: &dyn SchedulerWorld, store: &AskStore, now: DateTime<Utc>) -> anyhow::Result<()> {
    let Some(state) = store.peek_shared()? else {
        return Ok(());
    };
    let pending: Vec<(String, String, String)> = state
        .asks
        .values()
        .filter(|ask| ask.is_open())
        .flat_map(|ask| {
            ask.revisions
                .iter()
                .filter(|revision| revision.level < RevisionLevel::InContext)
                .filter_map(|revision| Some((ask.ask_id.clone(), revision.id.clone(), revision.message_id.clone()?)))
        })
        .collect();
    if pending.is_empty() {
        return Ok(());
    }
    let mut raised = Vec::new();
    for (ask_id, id, message_id) in pending {
        if let Some((level, turn)) = world.message_level(&message_id) {
            raised.push((ask_id, id, level, turn));
        }
    }
    let current = |ask: &AskRecord, id: &str| ask.revisions.iter().find(|revision| revision.id == id).map(|revision| revision.level);
    if raised.iter().all(|(ask_id, id, level, _)| state.asks.get(ask_id).and_then(|ask| current(ask, id)).is_none_or(|known| *level <= known)) {
        return Ok(());
    }
    store.with_state(|state| {
        for (ask_id, id, level, turn) in &raised {
            state.update_ask(ask_id, now, |ask| {
                if let Some(revision) = ask.revisions.iter_mut().find(|revision| &revision.id == id) {
                    raise(revision, *level, turn.clone(), now);
                }
            });
        }
    })?;
    Ok(())
}

/// The handler acknowledges a revision (`delegation_progress {ack}`); any
/// turn of the handler may, no lease needed.
pub fn acknowledge(state: &mut AskState, handler: &str, ask_id: &str, id: &str, text: &str, now: DateTime<Utc>) -> Result<Value, AskError> {
    let ask = state
        .asks
        .get(ask_id)
        .filter(|ask| (ask.remote.is_none() && ask.target_cutex_session_id == handler))
        .cloned()
        .ok_or_else(|| AskError::new("ask_not_found", "no such delegation to you"))?;
    if !ask.is_open() {
        return Err(AskError::new("ask_closed", "it is already closed").with(json!({"closed": ask.closed})));
    }
    if !ask.revisions.iter().any(|revision| revision.id == id) {
        return Err(AskError::new("revision_not_found", format!("no revision {} on this delegation", truncate_chars(id, 40))));
    }
    // Kept whole (the tool refuses texts over `PROGRESS_MAX_CHARS`).
    let line = text.trim().to_string();
    state.update_ask(ask_id, now, |ask| {
        if let Some(revision) = ask.revisions.iter_mut().find(|revision| revision.id == id) {
            raise(revision, RevisionLevel::Acknowledged, None, now);
            revision.ack_text = Some(line.clone());
        }
    });
    state.notice(
        "cutex/ask/progress",
        AskState::ask_sessions(&ask),
        json!({"askId": ask_id, "text": line, "at": now_rfc3339(now), "ack": id}),
    );
    Ok(json!({"ok": true, "ask_id": ask_id, "ack": id, "detail": "Acknowledged; the requester sees that you applied this revision."}))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::asks::store::tests::{new_ask, REQUESTER, TARGET};

    #[test]
    fn closed_revision_has_one_explicit_requester_outcome() {
        let now = Utc::now();
        let (store, dir) = crate::asks::store::tests::temp_store("revision-closed-outcome");
        let (world, world_dir) = crate::asks::scheduler::tests::world("revision-closed-outcome");
        let ask_id = store.with_state(|state| {
            let id = state.create_ask(new_ask("revision-close", "brief"), now).unwrap().0.ask_id;
            record(state, &id, "v2", "late change", None, Some("msg-late".into()), false, now).unwrap();
            record(state, &id, "v3", "applied change", None, Some("msg-applied".into()), false, now).unwrap();
            acknowledge(state, TARGET, &id, "v3", "applied", now).unwrap();
            record(state, &id, "v4", "historical revision", None, Some("msg-historical".into()), false, now).unwrap();
            state.update_ask(&id, now, |ask| {
                ask.revisions.last_mut().unwrap().report_closed = false;
                ask.closed = Some(CloseOutcome::Completed);
                ask.execution = ExecutionState::Answered;
            });
            assert_eq!(state.deliveries.values().filter(|d|d.ref_id.starts_with("revisionUnacknowledged:")).count(),1,
                "closure records its revision outcome atomically");
            id
        }).unwrap();
        reconcile(&world, &store, now).unwrap();
        reconcile(&world, &store, now).unwrap();
        let state = store.shared().unwrap();
        assert_eq!(state.deliveries.len(), 2,"revision outcome plus terminal state");
        let delivery = state.deliveries.values().find(|d|d.ref_id.starts_with("revisionUnacknowledged:")).unwrap();
        assert_eq!(delivery.ref_id, "revisionUnacknowledged:v2");
        assert_eq!(delivery.requester_cutex_session_id, REQUESTER);
        assert!(!delivery.passive);
        let item = super::super::returns::return_item(&store, &state, delivery).unwrap();
        let value = super::super::returns::item_json(&item);
        assert_eq!(value["state"], "revisionUnacknowledged:v2");
        assert!(value["detail"].as_str().unwrap().contains("Revision v2 was not acknowledged"));
        assert_eq!(acknowledge(&mut state.as_ref().clone(), TARGET, &ask_id, "v2", "late", now).unwrap_err().code, "ask_closed");
        drop(state);
        drop(store);
        let reopened = AskStore::at(&dir);
        reconcile(&world, &reopened, now).unwrap();
        assert_eq!(reopened.shared().unwrap().deliveries.len(), 2, "outcome deduplication survives a store reopen");
        drop(reopened);
        std::fs::remove_dir_all(dir).unwrap();
        if world_dir.exists() { std::fs::remove_dir_all(world_dir).unwrap(); }
    }

    #[test]
    fn levels_rise_and_acks_need_the_handler() {
        let now = Utc::now();
        let mut state = AskState::default();
        let ask_id = state.create_ask(new_ask("a", "brief"), now).unwrap().0.ask_id;
        let ask = state.asks[&ask_id].clone();
        assert_eq!(check(&ask, TARGET, None).unwrap_err().code, "ask_not_found");
        assert_eq!(check(&ask, REQUESTER, Some("v7")).unwrap_err().code, "revision_not_found");
        let id = check(&ask, REQUESTER, Some("v1")).unwrap();
        assert_eq!(id, "v2");
        record(&mut state, &ask_id, &id, "use the new API", Some("v1"), Some("msg-1".into()), false, now).unwrap();
        assert_eq!(check(&state.asks[&ask_id], REQUESTER, Some("v2")).unwrap(), "v3");
        assert!(state.notices.iter().any(|notice| notice.method == "cutex/ask/updated"));
        // Snapshot levels.
        assert_eq!(level_of_snapshot(&json!({"state": "pending"})).0, RevisionLevel::Sent);
        assert_eq!(level_of_snapshot(&json!({"state": "pending", "externalInputLastObserved": {"deliveryState": "pending"}})).0, RevisionLevel::Sent);
        assert_eq!(
            level_of_snapshot(&json!({"messageId":"msg-1", "toCutexSessionId":TARGET,
                "deliveryMode":"passive", "content":"note", "state": "delivered",
                "a4Receipt": {"turnId": "turn-9", "receiptId":"a4-original",
                    "responseItemId":"msg-1", "rolloutOrdinal":1}})),
            (RevisionLevel::InContext, Some("turn-9".into()))
        );
        // Rise only.
        let mut revision = state.asks[&ask_id].revisions[0].clone();
        assert!(raise(&mut revision, RevisionLevel::InContext, Some("turn-9".into()), now));
        assert!(revision.delivered_at.is_some() && revision.in_context_at.is_some());
        assert!(!raise(&mut revision, RevisionLevel::Delivered, None, now));
        assert_eq!(revision.level, RevisionLevel::InContext);
        // Ack.
        assert_eq!(acknowledge(&mut state, REQUESTER, &ask_id, "v2", "ok", now).unwrap_err().code, "ask_not_found");
        assert_eq!(acknowledge(&mut state, TARGET, &ask_id, "v9", "ok", now).unwrap_err().code, "revision_not_found");
        acknowledge(&mut state, TARGET, &ask_id, "v2", "switched to the new API", now).unwrap();
        let revision = &state.asks[&ask_id].revisions[0];
        assert_eq!(revision.level, RevisionLevel::Acknowledged);
        assert_eq!(revision.ack_text.as_deref(), Some("switched to the new API"));
        assert!(state.notices.iter().any(|notice| notice.method == "cutex/ask/progress" && notice.params["ack"] == "v2"));
    }
}

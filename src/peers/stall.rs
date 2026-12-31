//! A stall travels with the authenticated, revisioned snapshot. The mirror's
//! immutable create, never a session or text supplied by the peer, selects the
//! recipient. Only an explicit receipt can acknowledge the notification.
use super::{
    model::Snapshot,
    store::Peer,
    wire::{WireEventV1, WireSnapshotV1, WireStallV1},
    Error, Result,
};
use crate::asks::{
    continuation::{
        stall::{self, StallNotice},
        STALL_WAKES,
    },
    model::{AskRecord, ExecutionState, Requester},
    store::{AskState, AskStore},
};
use chrono::{DateTime, Duration, Utc};
use serde_json::{json, Value};

pub(super) const FEATURE: &str = "asks.stall.v1";

fn enabled(peer: &Peer) -> bool {
    peer.enabled
        && peer.pending_until.is_none()
        && !matches!(
            peer.status.as_str(),
            "removedByPeer" | "identityChanged" | "versionMismatch"
        )
        && peer.protocol == 1
        && peer.negotiated_features.iter().any(|f| f == FEATURE)
}

fn notice(w: &WireStallV1) -> StallNotice {
    StallNotice {
        budget_epoch: w.budget_epoch,
        revision: w.revision,
        paused_at: w.paused_at,
        last_progress_at: w.last_progress_at,
        empty_wakes: w.empty_wakes,
    }
}

fn fresh(n: &StallNotice, now: DateTime<Utc>, ttl: Duration) -> bool {
    n.budget_epoch > 0
        && n.revision > 0
        && n.empty_wakes >= STALL_WAKES
        && n.last_progress_at.is_none_or(|t| t <= n.paused_at)
        && n.paused_at <= now + Duration::minutes(5)
        && now - n.paused_at < ttl
}

fn project(peer: &Peer, a: &AskRecord, revision: u64, ttl: Duration) -> Option<WireStallV1> {
    let i = a.peer_inbound.as_ref()?;
    let Requester::Peer {
        peer_id,
        cutex_session_id,
        ..
    } = &a.requester
    else {
        return None;
    };
    if !enabled(peer)
        || peer_id != &peer.peer_id
        || i.delivery_stopped
        || a.remote.is_some()
        || a.revision != revision
        || a.execution != ExecutionState::Running
        || i.request.target != a.target_cutex_session_id
        || &i.request.requester.cutex_session_id != cutex_session_id
    {
        return None;
    }
    let n = stall::current(a)?;
    Some(WireStallV1 {
        request_sha256: i.request.request_sha256.clone(),
        budget_epoch: n.budget_epoch,
        revision: n.revision,
        paused_at: n.paused_at,
        expires_at: n.paused_at.checked_add_signed(ttl)?,
        last_progress_at: n.last_progress_at,
        progress: stall::progress(a),
        empty_wakes: n.empty_wakes,
    })
}

pub(super) fn response(
    store: &AskStore,
    peer: &Peer,
    state: &AskState,
    a: &AskRecord,
) -> Result<Value> {
    let snapshot = super::asks::wire_snapshot(
        store,
        super::asks::snapshot(state, a),
        &super::pair::label(),
    )?;
    let mut w = WireSnapshotV1::from(snapshot);
    if enabled(peer) && stall::current(a).is_some() {
        let settings = super::store::Store::open()?.snapshot()?.settings;
        let ttl = super::worker::max_age(settings.outbox_max_age_hours);
        w.stall = project(peer, a, w.revision, ttl).filter(|v| fresh(&notice(v), Utc::now(), ttl));
    }
    Ok(serde_json::to_value(w)?)
}

/// Read again after selecting pending work. A resume or replacement may have
/// superseded it while this worker was talking to a different delegation.
pub(super) fn attach(
    store: &AskStore,
    peer: &Peer,
    a: &AskRecord,
    events: &mut [WireEventV1],
    ttl: Duration,
) -> Result<bool> {
    if stall::current(a).is_none() || !enabled(peer) {
        return Ok(true);
    }
    let view = store.lookup_snapshot(&[&a.ask_id])?;
    let Some(current) = view.asks.get(&a.ask_id) else {
        return Ok(false);
    };
    let Some(i) = current.peer_inbound.as_ref() else {
        return Ok(false);
    };
    for e in events {
        if !i
            .peer_deliveries
            .iter()
            .any(|p| p.event_id == e.event_id && p.revision == e.revision)
            || current.revision != e.revision
            || i.delivery_stopped
        {
            return Ok(false);
        }
        e.snapshot.stall =
            project(peer, current, e.revision, ttl).filter(|w| fresh(&notice(w), Utc::now(), ttl));
    }
    Ok(true)
}

fn eligible(
    a: &AskRecord,
    peer: &Peer,
    snap: &Snapshot,
    w: &WireStallV1,
    now: DateTime<Utc>,
    ttl: Duration,
) -> bool {
    let Some(remote) = &a.remote else {
        return false;
    };
    let Some(session) = a.requester_session() else {
        return false;
    };
    enabled(peer)
        && remote.peer_id == peer.peer_id
        && !remote.sync.local_terminal
        && a.is_open()
        && !a.follow_up_ended
        && a.controlled_by(session).unwrap_or(false)
        && !remote
            .sync
            .pending_ops
            .iter()
            .any(|o| matches!(o.op.as_str(), "stop" | "close"))
        && remote.request.requester.cutex_session_id == session
        && remote.request.target == a.target_cutex_session_id
        && w.request_sha256.len() == 64
        && w.request_sha256 == remote.request.request_sha256
        && snap.revision == remote.sync.last_remote_revision
        && snap.revision > 0
        && snap.execution == ExecutionState::Running
        && snap.closed.is_none()
        && snap.answer.is_none()
        && snap.hold.is_none()
        && snap.remote_state.is_none()
        && w.expires_at > now
        && fresh(&notice(w), now, ttl)
}

pub(super) fn accept(
    state: &mut AskState,
    peer: &Peer,
    snap: &Snapshot,
    w: Option<&WireStallV1>,
    ttl: Duration,
    replay: bool,
    now: DateTime<Utc>,
) -> bool {
    let Some(a) = state.asks.get(&snap.ask_id) else {
        return false;
    };
    let candidate = w
        .filter(|v| eligible(a, peer, snap, v, now, ttl))
        .map(notice);
    let evidence = w
        .filter(|v| v.last_progress_at.is_some())
        .and_then(|v| v.progress);
    if replay || (candidate.is_some() && candidate == stall::current(a)) {
        // An equal revision can confirm an already persisted receipt. It must
        // never introduce a new notice or undo a newer tombstone.
        return candidate.is_some()
            && candidate == stall::current(a)
            && evidence == stall::progress(a);
    }
    let expires_at = candidate
        .as_ref()
        .zip(w)
        .map(|(n, v)| v.expires_at.min(n.paused_at + ttl));
    stall::receive_with_progress(state, &snap.ask_id, candidate, now, expires_at, evidence)
        && expires_at.is_some()
}

fn receipt(event_id: &str, ask_id: &str, revision: u64, w: &WireStallV1) -> Value {
    json!({"eventId":event_id,"askId":ask_id,"revision":revision,
        "budgetEpoch":w.budget_epoch,"pauseRevision":w.revision})
}

pub(super) fn receive_events(
    store: &AskStore,
    peer: &Peer,
    data: &Value,
    ttl: Duration,
) -> Result<Value> {
    if data["fromInstanceId"].as_str() != Some(&peer.peer_id)
        || !peer.enabled
        || peer.pending_until.is_some()
        || peer.status == "removedByPeer"
    {
        return Err(Error::new("peer_credential_required", 401));
    }
    let events: Vec<WireEventV1> = serde_json::from_value(data["events"].clone())
        .map_err(|_| Error::new("peer_protocol_error", 400))?;
    if events.len() > 100 {
        return Err(Error::new("invalid_request", 400));
    }
    let mut acked = vec![];
    let mut accepted = vec![];
    for event in events {
        if event.snapshot.schema_version != 1 {
            return Err(Error::new("peer_protocol_error", 400));
        }
        if event.ask_id != event.snapshot.ask_id
            || event.revision != event.snapshot.revision
            || event.event_id.is_empty()
            || event.event_id.len() > 128
        {
            return Err(Error::new("invalid_request", 400));
        }
        let reply = event
            .snapshot
            .stall
            .as_ref()
            .map(|w| receipt(&event.event_id, &event.ask_id, event.revision, w));
        if super::asks::apply_wire(store, peer, event.snapshot, ttl)? {
            if let Some(v) = reply {
                accepted.push(v);
            }
        }
        acked.push(event.event_id);
    }
    let mut response = json!({"acked":acked});
    if !accepted.is_empty() {
        response["stallAccepted"] = json!(accepted);
    }
    Ok(response)
}

/// A plain v1 ack from an older host confirms transport only. Never infer
/// acceptance from that ack, a stale response, or a peer-supplied delivery ID.
pub(super) fn confirm(
    s: &mut AskState,
    peer: &Peer,
    id: &str,
    events: &[WireEventV1],
    body: &Value,
    ttl: Duration,
) {
    let Some(items) = body["stallAccepted"].as_array() else {
        return;
    };
    let Some(a) = s.asks.get(id) else { return };
    let Some(i) = a.peer_inbound.as_ref() else {
        return;
    };
    let now = Utc::now();
    for e in events {
        let Some(w) = &e.snapshot.stall else { continue };
        if e.ask_id == id
            && i.peer_deliveries
                .iter()
                .any(|p| p.event_id == e.event_id && p.revision == e.revision)
            && project(peer, a, e.revision, ttl).as_ref() == Some(w)
            && w.expires_at > now
            && fresh(&notice(w), now, ttl)
            && body["acked"]
                .as_array()
                .is_some_and(|ids| ids.iter().any(|v| v == &e.event_id))
            && items.contains(&receipt(&e.event_id, id, e.revision, w))
        {
            stall::peer_accepted(s, id, &notice(w), now);
            break;
        }
    }
}

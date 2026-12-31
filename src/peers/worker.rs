//! Independent per-peer transport; expiry and diagnostics never wait for network I/O.
use super::{
    model::{DeadLetter, Op},
    store::{Peer, Store},
    Error, Result,
};
use crate::asks::{
    model::*,
    store::{AskState, AskStore},
};
use chrono::Utc;
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Condvar, Mutex, OnceLock},
    time::Duration,
};

fn signal() -> &'static (Mutex<bool>, Condvar) {
    static SIGNAL: OnceLock<(Mutex<bool>, Condvar)> = OnceLock::new();
    SIGNAL.get_or_init(|| (Mutex::new(false), Condvar::new()))
}
pub fn wake() {
    let (lock, cv) = signal();
    if let Ok(mut pending) = lock.lock() {
        *pending = true;
        cv.notify_one();
    }
}
pub fn spawn() -> anyhow::Result<()> {
    static STARTED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    if STARTED.swap(true, std::sync::atomic::Ordering::SeqCst) {
        return Ok(());
    }
    let result = std::thread::Builder::new()
        .name("cutex-peers".into())
        .spawn(|| {
            let running = Arc::new(Mutex::new(BTreeSet::<String>::new()));
            let mut views = BTreeMap::new();
            loop {
                if let Ok(store) = Store::open() {
                    // Merely starting a daemon with peers disabled does not create a peer store.
                    if store.dir.exists() {
                        let asks = AskStore::open_default().ok();
                        if let Some(asks) = &asks {
                            let _ = maintain(&store, asks);
                        }
                        if let Ok(state) = store.snapshot() {
                            crate::browser_identities::peer::schedule(&store, &state);
                            if let Some(asks) = asks {
                                let projected =
                                    super::routes::peer_views(&state, &asks).unwrap_or_default();
                                for peer in state.peers.values() {
                                    if let Some(view) = projected.get(&peer.peer_id) {
                                        let key = super::routes::peer_change_key(view);
                                        if views.get(&peer.peer_id) != Some(&key) {
                                            super::routes::changed(&peer.peer_id, "state");
                                            views.insert(peer.peer_id.clone(), key);
                                        }
                                    }
                                    if !state.settings.enabled
                                        || !peer.enabled
                                        || peer.pending_until.is_some()
                                        || peer.status == "removedByPeer"
                                    {
                                        continue;
                                    }
                                    let id = peer.peer_id.clone();
                                    if !running.lock().unwrap().insert(id.clone()) {
                                        continue;
                                    }
                                    let task_running = Arc::clone(&running);
                                    let store = store.clone();
                                    let asks = asks.clone();
                                    let thread_id = id.clone();
                                    let result = std::thread::Builder::new()
                                        .name("cutex-peer-transport".into())
                                        .spawn(move || {
                                            // Remove the running marker even if one peer task panics.
                                            let _ = std::panic::catch_unwind(|| {
                                                let result = send_peer(&store, &asks, &thread_id);
                                                let _ = crate::mention_grants::peer_revoke::flush(&store, &thread_id);
                                                result
                                            });
                                            task_running
                                                .lock()
                                                .unwrap_or_else(std::sync::PoisonError::into_inner)
                                                .remove(&thread_id);
                                        });
                                    if result.is_err() {
                                        running.lock().unwrap().remove(&id);
                                    }
                                }
                                views.retain(|id, _| state.peers.contains_key(id));
                            }
                        }
                    }
                }
                let (lock, cv) = signal();
                let guard = lock
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let (mut guard, _) = cv
                    .wait_timeout_while(guard, Duration::from_secs(1), |p| !*p)
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                *guard = false;
            }
        });
    if result.is_err() {
        STARTED.store(false, std::sync::atomic::Ordering::SeqCst);
    }
    result?;
    Ok(())
}
fn due(at: &Option<String>) -> bool {
    at.as_deref()
        .and_then(crate::asks::parse_time)
        .is_none_or(|t| t <= Utc::now())
}
pub fn retry_at(failures: u32) -> String {
    let base = (2u64.saturating_pow(failures.min(9))).clamp(2, 300);
    let jitter = 0.8 + f64::from(uuid::Uuid::new_v4().as_bytes()[0]) / 255.0 * 0.4;
    (Utc::now() + chrono::Duration::milliseconds((base as f64 * jitter * 1000.0) as i64))
        .to_rfc3339()
}
pub(super) fn max_age(hours: u32) -> chrono::Duration {
    #[cfg(debug_assertions)]
    if crate::config::instance::is_isolated()
        && crate::config::env::var_os("CUTEX_TEST_FORBID_REAL_HOME").is_some()
    {
        if let Some(s) = crate::config::env::var("CUTEX_PEER_TEST_MAX_AGE_SECS")
            .ok()
            .and_then(|v| v.parse::<i64>().ok())
            .filter(|v| (1..=3600).contains(v))
        {
            return chrono::Duration::seconds(s);
        }
    }
    chrono::Duration::hours(hours as i64)
}
fn interrupt(code: &str) -> InterruptReason {
    match code {
        "peerRemoved" => InterruptReason::PeerRemoved,
        "peerDisabled" => InterruptReason::PeerDisabled,
        "peersDisabled" => InterruptReason::PeersDisabled,
        "removedByPeer" => InterruptReason::RemovedByPeer,
        _ => InterruptReason::OutcomeUnknown,
    }
}
fn fail_in_state(s: &mut AskState, id: &str, code: &str, unknown: bool) {
    if s.asks.get(id).is_none_or(|a| {
        a.closed.is_some() || a.remote.as_ref().is_none_or(|r| r.sync.local_terminal)
    }) {
        return;
    }
    crate::asks::terminal_notices::set_cause(s,id,crate::asks::terminal_notices::Actor::System{component:"peerDelivery".into()},code);
    s.update_ask(id, Utc::now(), |a| {
        a.execution = if unknown {
            ExecutionState::Interrupted
        } else {
            ExecutionState::Failed
        };
        a.hold = None;
        a.closed = Some(if unknown {
            CloseOutcome::Stopped
        } else {
            CloseOutcome::Completed
        });
        a.closed_at = Some(super::now());
        let r = a.remote.as_mut().unwrap();
        r.sync.local_terminal = true;
        r.sync.last_error = Some(code.into());
        r.sync.rate_limit = None;
        r.sync.interrupt_reason = unknown.then(|| interrupt(code));
        r.sync.state = code.into();
        r.sync.pending_ops.clear();
        // Even an unacknowledged PUT may already execute remotely. Expiry and
        // disable retain cancellation until the peer can receive it again.
        if matches!(
            code,
            "peer_unreachable" | "outcomeUnknown" | "peerDisabled" | "peersDisabled"
        ) {
            r.sync.pending_ops.push(Op {
                op_id: crate::asks::new_id("pop"),
                op: "close".into(),
                outcome: Some("abandoned".into()),
                reason: Some(
                    if matches!(code, "peerDisabled" | "peersDisabled") {
                        code
                    } else {
                        "expired"
                    }
                    .into(),
                ),
            });
            r.sync.next_attempt_at = None;
        }
    });
    crate::asks::continuation::stall::receive(s, id, None, Utc::now());
    if let Some(a) = s.asks.get(id).cloned() {
        crate::asks::delivery::record_state_delivery(s, &a, code, Utc::now());
    }
}

pub fn fail(asks: &AskStore, id: &str, code: &str, unknown: bool) -> Result<()> {
    asks.with_state(|s| fail_in_state(s, id, code, unknown))?;
    Ok(())
}

fn has_peer_work(ask: &AskRecord) -> bool {
    if let Some(remote) = &ask.remote {
        if ask.follow_up_ended { return false; }
        (ask.is_open() && !remote.sync.local_terminal) || !remote.sync.pending_ops.is_empty()
    } else if let Some(inbound) = &ask.peer_inbound {
        ask.is_open() || !inbound.peer_deliveries.is_empty()
    } else {
        false
    }
}

fn remove_ask_in_state(s: &mut AskState, id: &str, code: &str) -> Result<()> {
    let Some(ask) = s.asks.get(id).filter(|ask| has_peer_work(ask)) else {
        return Ok(());
    };
    if ask.remote.is_some() {
        fail_in_state(s, id, code, true);
        if let Some(remote) = s.asks.get_mut(id).and_then(|ask| ask.remote.as_mut()) {
            remote.sync.pending_ops.clear();
        }
    } else if matches!(ask.requester, Requester::Peer { .. }) {
        if ask.is_open() {
            crate::asks::tools::close_in_state(s, None, id, "abandoned", false, Utc::now())
                .map_err(|_| Error::new("persistence_unavailable", 503))?;
        }
        if let Some(a) = s.asks.get_mut(id) {
            if let Some(attempt) = a.attempts.last_mut() {
                attempt.interrupt_reason = Some(interrupt(code));
            }
            if let Some(i) = &mut a.peer_inbound {
                i.peer_deliveries.clear();
                i.queued_at = None;
                i.delivery_stopped = true;
                i.last_error = Some(code.into());
            }
        }
    }
    Ok(())
}

#[cfg(test)]
thread_local! {
    static MAINTENANCE_TRANSACTIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(super) fn take_maintenance_transactions() -> usize {
    MAINTENANCE_TRANSACTIONS.with(|count| count.replace(0))
}

pub fn removed(asks: &AskStore, peer_id: &str) -> Result<()> {
    removed_with_reason(asks, peer_id, "peerRemoved")
}
pub fn removed_with_reason(asks: &AskStore, peer_id: &str, code: &str) -> Result<()> {
    let (ids, has_receipts) = asks.inspect(|state| {
        let ids: Vec<_> = state.asks.values().filter(|ask| has_peer_work(ask))
        .filter(|ask| ask.remote.as_ref().is_some_and(|r| r.peer_id == peer_id)
            || matches!(&ask.requester, Requester::Peer { peer_id: id, .. } if id == peer_id))
        .map(|ask| ask.ask_id.clone()).collect();
        let has_receipts = state
            .peer_cancellations
            .values()
            .any(|(owner, _)| owner == peer_id);
        (ids, has_receipts)
    })?;
    if ids.is_empty() && !has_receipts {
        return Ok(());
    }
    #[cfg(test)]
    MAINTENANCE_TRANSACTIONS.with(|count| count.set(count.get() + 1));
    asks.with_state(|s| -> Result<()> {
        s.peer_cancellations
            .retain(|_, (owner, _)| owner != peer_id);
        for id in &ids {
            remove_ask_in_state(s, id, code)?;
        }
        Ok(())
    })??;
    Ok(())
}
pub fn note_error(store: &Store, peer: &Peer, error: &Error) -> Result<()> {
    if !error.is_protocol()
        && !error.is_transport()
        && !error.is_address_rejected()
        && error.code != "identity_changed"
        && error.status != 401
    {
        return Ok(());
    }
    let code = error.request_failure_code();
    store.with(|s| {
        if let Some(p) = s.peers.get_mut(&peer.peer_id) {
            p.last_error = Some(
                if let Some(missing) = error.details.get("missingFeatures") {
                    format!("{code}: {missing}")
                } else {
                    code.into()
                },
            );
            p.probe_failures = p.probe_failures.saturating_add(1);
            p.next_probe_at = Some(retry_at(p.probe_failures));
            p.status = if error.code == "identity_changed" {
                "identityChanged"
            } else if error.status == 401 {
                "credentialRejected"
            } else if error.is_protocol() {
                "versionMismatch"
            } else {
                "unreachable"
            }
            .into();
        }
        Ok(())
    })
}
fn hold_in_state(s: &mut AskState, id: &str, value: Hold) {
    if s.asks
        .get(id)
        .is_none_or(|a| a.closed.is_some() || a.hold.as_ref() == Some(&value))
    {
        return;
    }
    s.update_ask(id, Utc::now(), |a| a.hold = Some(value));
    let a = s.asks[id].clone();
    crate::asks::delivery::record_state_delivery(s, &a, "peerHold", Utc::now());
}

fn dead_letter_in_state(s: &mut AskState, id: &str, code: &str) {
    if let Some(i) = s.asks.get_mut(id).and_then(|a| a.peer_inbound.as_mut()) {
        for event in i.peer_deliveries.drain(..) {
            i.dead_letters.push(DeadLetter {
                event,
                failed_at: super::now(),
                code: code.into(),
            });
        }
        i.result_undeliverable = true;
        i.delivery_stopped = true;
        i.queued_at = None;
        i.last_error = Some(code.into());
    }
}

fn prune_dead_letters(s: &mut AskState, peers: &BTreeSet<String>) {
    // One scan for every affected peer, rather than rescanning all ask history
    // for each expired outbox. Retention remains newest 100 events per peer.
    let mut entries = BTreeMap::<String, Vec<(String, String, String)>>::new();
    for a in s.asks.values() {
        let Requester::Peer { peer_id, .. } = &a.requester else {
            continue;
        };
        if !peers.contains(peer_id) {
            continue;
        }
        if let Some(inbound) = &a.peer_inbound {
            entries
                .entry(peer_id.clone())
                .or_default()
                .extend(inbound.dead_letters.iter().map(|d| {
                    (
                        d.failed_at.clone(),
                        a.ask_id.clone(),
                        d.event.event_id.clone(),
                    )
                }));
        }
    }
    let mut removals = BTreeMap::<String, BTreeSet<String>>::new();
    for events in entries.values_mut() {
        events.sort();
        for (_, ask, event) in events.iter().take(events.len().saturating_sub(100)) {
            removals
                .entry(ask.clone())
                .or_default()
                .insert(event.clone());
        }
    }
    for (ask, events) in removals {
        if let Some(i) = s.asks.get_mut(&ask).and_then(|a| a.peer_inbound.as_mut()) {
            i.dead_letters
                .retain(|d| !events.contains(&d.event.event_id));
        }
    }
}

pub(super) fn dead_letter(
    store: &Store,
    asks: &AskStore,
    peer: &Peer,
    id: &str,
    code: &str,
    sent: &[super::model::Event],
) -> Result<()> {
    let rejected = asks.with_state(|s| {
        // An old rejection cannot cancel a resume queued during the POST.
        if !s.asks.get(id).and_then(|a| a.peer_inbound.as_ref())
            .is_some_and(|i| i.peer_deliveries == sent)
        {
            return false;
        }
        dead_letter_in_state(s, id, code);
        prune_dead_letters(s, &BTreeSet::from([peer.peer_id.clone()]));
        true
    })?;
    if rejected {
        audit_dead_letter(store, peer, id, code);
    }
    Ok(())
}

fn audit_dead_letter(store: &Store, peer: &Peer, id: &str, code: &str) {
    super::audit::record(
        store,
        "deadLetter",
        Some(peer),
        &format!("/peer/v1/asks/{id}"),
        &Err(Error::new(code, 410)),
        0,
        None,
    );
}

enum Maintenance {
    Remove {
        id: String,
        code: &'static str,
    },
    Fail {
        id: String,
        code: &'static str,
        unknown: bool,
    },
    Hold {
        id: String,
        hold: Hold,
    },
    DeadLetter {
        id: String,
        peer_id: String,
    },
}

/// Local lifecycle sweep: inspect history once, mutate only active work/outboxes,
/// and commit all changes together. Inert historical asks never cause a write.
pub fn maintain(store: &Store, asks: &AskStore) -> Result<()> {
    maintain_inner(store, asks, || {})
}

#[cfg(test)]
pub(super) fn maintain_after_inspect(
    store: &Store,
    asks: &AskStore,
    before_commit: impl FnOnce(),
) -> Result<()> {
    maintain_inner(store, asks, before_commit)
}

fn maintain_inner(store: &Store, asks: &AskStore, before_commit: impl FnOnce()) -> Result<()> {
    let mut peers = store.snapshot()?;
    let now = Utc::now();
    let ttl = max_age(peers.settings.outbox_max_age_hours);
    let expired: Vec<_> = peers
        .peers
        .values()
        .filter(|p| {
            p.pending_until
                .as_deref()
                .and_then(crate::asks::parse_time)
                .is_some_and(|t| t < now)
        })
        .map(|p| p.peer_id.clone())
        .collect();
    for id in expired {
        store.remove(&id)?;
        peers.peers.remove(&id);
    }
    let (actions, removed_peers) = asks.inspect(|state| {
        let mut actions = Vec::new();
        let mut removed_peers = BTreeSet::new();
        let removed_reason = |id: &str| match peers.peers.get(id) {
            None => Some("peerRemoved"),
            Some(p) if p.status == "removedByPeer" => Some("removedByPeer"),
            _ => None,
        };
        for (owner, _) in state.peer_cancellations.values() {
            if removed_reason(owner).is_some() {
                removed_peers.insert(owner.clone());
            }
        }
        for a in state.asks.values().filter(|a| has_peer_work(a)) {
            if let Some(r) = &a.remote {
                if let Some(code) = removed_reason(&r.peer_id) {
                    removed_peers.insert(r.peer_id.clone());
                    actions.push(Maintenance::Remove {
                        id: a.ask_id.clone(),
                        code,
                    });
                    continue;
                }
                if !a.is_open() || r.sync.local_terminal {
                    continue;
                }
                let p = &peers.peers[&r.peer_id];
                if !peers.settings.enabled || !p.enabled {
                    actions.push(Maintenance::Fail {
                        id: a.ask_id.clone(),
                        code: if !peers.settings.enabled {
                            "peersDisabled"
                        } else {
                            "peerDisabled"
                        },
                        unknown: true,
                    });
                    continue;
                }
                let age = now
                    - crate::asks::parse_time(if r.sync.accepted {
                        &r.sync.last_received_at
                    } else {
                        &a.created_at
                    })
                    .unwrap_or(now);
                if age > ttl {
                    let unknown = create_may_have_run(&r.sync)
                        || matches!(p.status.as_str(), "identityChanged" | "versionMismatch");
                    actions.push(Maintenance::Fail {
                        id: a.ask_id.clone(),
                        code: if unknown {
                            "outcomeUnknown"
                        } else {
                            "peer_unreachable"
                        },
                        unknown,
                    });
                } else {
                    let hold = match p.status.as_str() {
                        "identityChanged" => Some(Hold::PeerIdentityChanged),
                        "versionMismatch" => Some(Hold::PeerVersionMismatch),
                        "credentialRejected" => Some(Hold::PeerUnreachable),
                        _ => None,
                    };
                    if let Some(hold) = hold.filter(|hold| a.hold.as_ref() != Some(hold)) {
                        actions.push(Maintenance::Hold {
                            id: a.ask_id.clone(),
                            hold,
                        });
                    }
                }
            } else if let (Requester::Peer { peer_id, .. }, Some(i)) =
                (&a.requester, &a.peer_inbound)
            {
                if let Some(code) = removed_reason(peer_id) {
                    removed_peers.insert(peer_id.clone());
                    actions.push(Maintenance::Remove {
                        id: a.ask_id.clone(),
                        code,
                    });
                } else if !i.peer_deliveries.is_empty()
                    && now
                        - crate::asks::parse_time(i.queued_at.as_deref().unwrap_or(&a.created_at))
                            .unwrap_or(now)
                        > ttl
                {
                    actions.push(Maintenance::DeadLetter {
                        id: a.ask_id.clone(),
                        peer_id: peer_id.clone(),
                    });
                }
            }
        }
        (actions, removed_peers)
    })?;
    if actions.is_empty() && removed_peers.is_empty() {
        return Ok(());
    }
    let mut dead = Vec::new();
    before_commit();
    #[cfg(test)]
    MAINTENANCE_TRANSACTIONS.with(|count| count.set(count.get() + 1));
    asks.with_state(|s| -> Result<()> {
        s.peer_cancellations
            .retain(|_, (owner, _)| !removed_peers.contains(owner));
        let mut expired_peers = BTreeSet::new();
        for action in actions {
            match action {
                Maintenance::Remove { id, code } => remove_ask_in_state(s, &id, code)?,
                Maintenance::Fail {
                    id,
                    mut code,
                    mut unknown,
                } => {
                    if matches!(code, "peer_unreachable" | "outcomeUnknown") {
                        let Some(a) = s.asks.get(&id) else {
                            continue;
                        };
                        let Some(r) = &a.remote else {
                            continue;
                        };
                        let received = if r.sync.accepted {
                            &r.sync.last_received_at
                        } else {
                            &a.created_at
                        };
                        if now - crate::asks::parse_time(received).unwrap_or(now) <= ttl {
                            continue;
                        }
                        if super::receipt::source_routing_held(&r.sync) {
                            unknown = false;
                            code = super::receipt::RoutingRefusal::Source.code();
                        } else {
                            unknown = create_may_have_run(&r.sync)
                                || peers.peers.get(&r.peer_id).is_some_and(|p| {
                                    matches!(p.status.as_str(), "identityChanged" | "versionMismatch")
                                });
                            code = if unknown { "outcomeUnknown" } else { "peer_unreachable" };
                        }
                    }
                    fail_in_state(s, &id, code, unknown);
                }
                Maintenance::Hold { id, hold } => hold_in_state(s, &id, hold),
                Maintenance::DeadLetter { id, peer_id } => {
                    // An acknowledgement may replace the old outbox with a new,
                    // non-expired event between inspection and the transaction.
                    if s.asks.get(&id).is_some_and(|a| {
                        a.peer_inbound.as_ref().is_some_and(|i| {
                            !i.peer_deliveries.is_empty()
                                && now
                                    - crate::asks::parse_time(
                                        i.queued_at.as_deref().unwrap_or(&a.created_at),
                                    )
                                    .unwrap_or(now)
                                    > ttl
                        })
                    }) {
                        dead_letter_in_state(s, &id, "peer_event_expired");
                        expired_peers.insert(peer_id.clone());
                        dead.push((id, peer_id));
                    }
                }
            }
        }
        if !expired_peers.is_empty() {
            prune_dead_letters(s, &expired_peers);
        }
        Ok(())
    })??;
    for (id, peer_id) in dead {
        if let Some(peer) = peers.peers.get(&peer_id) {
            audit_dead_letter(store, peer, &id, "peer_event_expired");
        }
    }
    Ok(())
}
pub fn tick(store: &Store, asks: &AskStore) -> Result<()> {
    maintain(store, asks)?;
    if let Err(error)=crate::personal_assistants::communications::maintain_image_transfers() {
        eprintln!("peer image staging cleanup: {error:#}");
    }
    for id in store.snapshot()?.peers.keys() {
        send_peer(store, asks, id)?;
    }
    Ok(())
}
#[cfg(test)]
thread_local! {
    static SEND_STORE_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(super) fn take_send_store_reads() -> usize {
    SEND_STORE_READS.with(|reads| reads.replace(0))
}

fn send_state(store: &Store) -> Result<super::store::State> {
    #[cfg(test)]
    SEND_STORE_READS.with(|reads| reads.set(reads.get() + 1));
    store.snapshot()
}

fn current_sender(store: &Store, id: &str) -> Result<Option<Peer>> {
    let state = send_state(store)?;
    Ok(state
        .peers
        .get(id)
        .filter(|p| {
            state.settings.enabled
                && p.enabled
                && p.pending_until.is_none()
                && p.status == "online"
                && due(&p.next_probe_at)
        })
        .cloned())
}

fn has_due_send(ask: &AskRecord, id: &str) -> bool {
    if let Some(r) = ask.remote.as_ref().filter(|r| r.peer_id == id) {
        if ask.follow_up_ended { return false; }
        due(&r.sync.next_attempt_at)
            && (!r.sync.pending_ops.is_empty()
                || (r.sync.accepted
                    && ask.is_open()
                    && !r.sync.local_terminal
                    && due(&r.sync.reconcile_at)))
    } else if let (Requester::Peer { peer_id, .. }, Some(i)) = (&ask.requester, &ask.peer_inbound) {
        peer_id == id && !i.peer_deliveries.is_empty() && due(&i.next_attempt_at)
    } else {
        false
    }
}

/// Write-ahead transport intent in the existing outbox projection. A crash
/// after this commit may have sent the original PUT; never invent another ID.
const CREATE_OUTCOME_UNKNOWN: &str = "createOutcomeUnknown";
const ROUTING_PENDING: &str = "routingPending";

#[derive(Debug, PartialEq, Eq)]
enum CreateDispatch {
    Send(super::model::Create),
    Reconcile,
    Defer,
}

fn create_may_have_run(sync: &super::model::Sync) -> bool {
    sync.accepted
        || sync.state == CREATE_OUTCOME_UNKNOWN
        || sync.failures > 0
        || (sync.last_error.is_some() && sync.state != ROUTING_PENDING)
}

/// A locally closed delegation never sends its create again, so a create at the
/// head would block the operations behind it. The close is still sent when no
/// copy is known: the peer stops its copy or records the cancellation, which
/// also refuses a delayed create. Returns whether the outbox changed.
fn drop_blocked_create(ask: &mut AskRecord) -> bool {
    if ask.is_open() || ask.follow_up_ended {
        return false;
    }
    let Some(sync) = ask.remote.as_mut().map(|r| &mut r.sync).filter(|s| s.local_terminal) else {
        return false;
    };
    if sync.pending_ops.first().is_none_or(|o| o.op != "create") {
        return false;
    }
    if let Some(close) = sync.pending_ops.iter().position(|o| o.op == "close") {
        // Close also stops the work, and an unknown copy refuses a bare stop.
        sync.pending_ops.drain(..close);
    } else if sync.accepted {
        // A peer event already proved delivery and reported the final state.
        sync.pending_ops.remove(0);
    } else {
        return false;
    }
    true
}

/// `before` is the row from before this attempt. Preflight has since marked the
/// stored row as uncertain, so that row cannot show what earlier attempts proved.
pub(super) fn refused_limit(
    before: &super::model::Remote,
    op: &Op,
    error: &Error,
) -> Option<super::model::RateLimit> {
    if op.op != "create" {
        return None;
    }
    let sync = &before.sync;
    let not_created = !create_may_have_run(sync)
        || sync.rate_limit.as_ref().is_some_and(|limit| limit.not_created);
    super::model::RateLimit::from_refusal(
        error,
        &before.request.requester.cutex_session_id,
        not_created,
    )
}

/// Under authority -> AskStore lock, recheck the current outbox head and exact
/// persisted request. No native/network work is performed in this transaction.
fn prepare_create(
    state: &mut AskState,
    snapshot: &crate::agent_management::AgentManagementSnapshot,
    expected: &AskRecord,
    peer_id: &str,
    op_id: &str,
    controllers: &crate::asks::routing_policy::integration::ControllerView<'_>,
    host: &str,
    now: chrono::DateTime<Utc>,
) -> CreateDispatch {
    let Some(ask) = state.asks.get(&expected.ask_id).cloned() else {
        return CreateDispatch::Defer;
    };
    let Some(remote) = ask
        .remote
        .as_ref()
        .filter(|r| r.peer_id == peer_id && !r.sync.local_terminal)
    else {
        return CreateDispatch::Defer;
    };
    if !ask.is_open()
        || remote
            .sync
            .pending_ops
            .first()
            .is_none_or(|o| o.op != "create" || o.op_id != op_id)
        || expected
            .remote
            .as_ref()
            .is_none_or(|r| r.request != remote.request)
    {
        return CreateDispatch::Defer;
    }
    let attempted = create_may_have_run(&remote.sync);
    let checked =
        if ask.requester.session() != Some(remote.request.requester.cutex_session_id.as_str()) {
            Err(crate::asks::store::AskError::new(
                "routing_scope_mismatch",
                "Peer requester does not match persisted delegation source",
            ))
        } else {
            crate::asks::routing_policy::integration::check_outbound_source(
                snapshot,
                state,
                &ask,
                host,
                controllers,
            )
        };
    if let Err(error) = checked {
        state.update_ask(&ask.ask_id, now, |a| {
            let sync = &mut a.remote.as_mut().unwrap().sync;
            if !attempted {
                sync.state = ROUTING_PENDING.into();
            }
            sync.last_error = Some(format!("routing_source:{}", error.code));
            sync.rate_limit = None;
            sync.next_attempt_at = Some((now + chrono::Duration::seconds(30)).to_rfc3339());
        });
        // An original uncertain outcome is reconciled by GET of the original
        // ask ID. Policy revocation cannot turn it into a fresh PUT or failure.
        return if attempted {
            CreateDispatch::Reconcile
        } else {
            CreateDispatch::Defer
        };
    }
    let request = remote.request.clone();
    state.update_ask(&ask.ask_id, now, |a| {
        let sync = &mut a.remote.as_mut().unwrap().sync;
        sync.state = CREATE_OUTCOME_UNKNOWN.into();
        sync.last_error = None;
        sync.rate_limit = None;
    });
    CreateDispatch::Send(request)
}

fn preflight_create(
    asks: &AskStore,
    expected: &AskRecord,
    peer_id: &str,
    op_id: &str,
) -> Result<CreateDispatch> {
    let world = crate::asks::scheduler::HostWorld::load();
    let host = crate::asks::routing_policy::integration::local_host_id();
    let now = Utc::now();
    crate::asks::routing_policy::integration::try_with_authority_for_world(&world, |snapshot| {
        let controllers = crate::asks::routing_policy::integration::ControllerView::load(snapshot)?;
        asks.with_state(|state| {
            prepare_create(
                state,
                snapshot,
                expected,
                peer_id,
                op_id,
                &controllers,
                &host,
                now,
            )
        })
        .map_err(|e| {
            crate::asks::store::AskError::new(
                "persistence_unavailable",
                format!("peer source preflight: {e:#}"),
            )
        })
    })
    .map(|value| value.unwrap_or(CreateDispatch::Defer))
    .map_err(|e| Error::new(&e.code, 503))
}

pub fn send_peer(store: &Store, asks: &AskStore, id: &str) -> Result<()> {
    let state = send_state(store)?;
    let Some(peer) = state.peers.get(id) else {
        return Ok(());
    };
    if !state.settings.enabled
        || !peer.enabled
        || peer.pending_until.is_some()
        || peer.status == "removedByPeer"
    {
        return Ok(());
    }
    if !due(&peer.next_probe_at) {
        return Ok(());
    }
    if peer.owner_pair_confirmed && peer.status == "online" {
        // Failed PA synchronization is retried on this destination's next tick.
        // Ordinary peer asks have independent authorization and delivery state.
        let _ = crate::personal_assistants::owner_rule_edits::deliver_one(store, peer);
        if super::pa_catalog::refresh(store, peer).is_ok() {
            let _ = super::pa_scope::reconcile(store, peer);
        }
        let _ = super::pa_scope::flush(store, peer);
        let _ = crate::personal_assistants::crosshost_requests::dispatch_one(store, peer);
        let _ = crate::personal_assistants::crosshost_outbox::deliver_one(store, peer);
        let _ = crate::personal_assistants::communications::peer::tick(store, peer);
    }
    let refresh = peer.status != "online"
        || peer
            .last_seen_at
            .as_deref()
            .and_then(crate::asks::parse_time)
            .is_none_or(|t| {
                (Utc::now() - t).num_seconds() >= state.settings.refresh_agents_secs as i64
            });
    if refresh {
        if super::routes::refresh(store, peer).is_err() {
            return Ok(());
        }
        let _ = super::owner_pair_upgrade::reconcile(store, peer);
        if peer.status != "online" {
            asks.with_state(|s| {
                s.asks.for_each_value_mut(|_, a| {
                    if let Some(r) = a.remote.as_mut().filter(|r| r.peer_id == id) {
                        r.sync.next_attempt_at = None;
                        r.sync.reconcile_at = None;
                    }
                    if matches!(&a.requester, Requester::Peer {peer_id,..} if peer_id==id) {
                        if let Some(i) = a.peer_inbound.as_mut() {
                            i.next_attempt_at = None;
                        }
                    }
                });
            })?;
        }
    }
    // Owner profiles (peer-owner-profile): first round, heartbeat or resync.
    super::profiles::maybe_sync(store, id, refresh);
    let mut pending = asks.inspect(|s| {
        s.asks
            .values()
            .filter(|a| has_due_send(a, id))
            .cloned()
            .collect::<Vec<_>>()
    })?;
    // Older versions can also have stored such rows. Only this worker sends
    // the peer's outbox, so no create is in flight here.
    let blocked: Vec<_> = pending
        .iter()
        .filter(|a| !a.is_open() && a.remote.as_ref().is_some_and(|r| r.sync.local_terminal) && drop_blocked_create(&mut (*a).clone()))
        .map(|a| a.ask_id.clone())
        .collect();
    if !blocked.is_empty() {
        let keys: Vec<_> = blocked.iter().map(String::as_str).collect();
        let current = asks.with_records(&keys, |s| {
            blocked
                .iter()
                .filter_map(|id| {
                    let ask = s.asks.get_mut(id)?;
                    drop_blocked_create(ask);
                    Some(ask.clone())
                })
                .collect::<Vec<_>>()
        })?;
        for ask in current {
            if let Some(row) = pending.iter_mut().find(|a| a.ask_id == ask.ask_id) {
                *row = ask;
            }
        }
    }
    for a in &pending {
        if let Some(r) = a.remote.as_ref().filter(|r| r.peer_id == id) {
            if !due(&r.sync.next_attempt_at) {
                continue;
            }
            let op = r.sync.pending_ops.first();
            let reconcile = op.is_none()
                && r.sync.accepted
                && a.is_open()
                && !r.sync.local_terminal
                && due(&r.sync.reconcile_at);
            if op.is_none() && !reconcile {
                continue;
            }
            let route = format!("/peer/v1/asks/{}", a.ask_id);
            // Only selected, due work incurs the fresh policy read.
            let Some(peer) = current_sender(store, id)? else {
                break;
            };
            let create_dispatch = if let Some(op) = op.filter(|o| o.op == "create") {
                Some(preflight_create(asks, a, id, &op.op_id)?)
            } else {
                None
            };
            if matches!(create_dispatch.as_ref(), Some(CreateDispatch::Defer)) {
                continue;
            }
            let reconcile_create =
                matches!(create_dispatch.as_ref(), Some(CreateDispatch::Reconcile));
            // A locally ended follow-up retains old operations as evidence;
            // neither maintenance nor an earlier send inventory may redrive them.
            if asks.inspect(|s|s.asks.get(&a.ask_id).is_none_or(|current|current.follow_up_ended))? { continue; }
            let result = match op {
                Some(o) if o.op == "create" && reconcile_create => {
                    super::client::call(store, &peer, "GET", &route, None)
                }
                Some(o) if o.op == "create" => (|| -> Result<_> {
                    let request=match create_dispatch.as_ref() {
                        Some(CreateDispatch::Send(request))=>request,
                        _=>unreachable!("create preflight must commit before PUT"),
                    };
                    let scoped;
                    let request = if request.mention_grant_id.is_none() && request.assistant_member.is_none() {
                        let legacy=crate::name_target_pins::pinned_delegate_grant(&request.requester.cutex_session_id,&a.action_id,&peer.peer_id,&request.target)
                            .map_err(|error|Error::new(error.code(),503))?;
                        if legacy.is_some() {
                            scoped=super::model::Create { mention_grant_id:legacy,..request.clone() };
                            &scoped
                        } else {request}
                    } else {request};
                    let attest = |body| super::asks::quota::outbound(
                        store, &peer, &a.ask_id, a.requester.session(), request, body,
                    );
                    if let Some(member) = &request.assistant_member {
                        if request.request_sha256 != request.digest() || request.mention_grant_id.is_some()
                            || request.requester.cutex_session_id != member.sender || request.target != member.target {
                            return Err(Error::new("scope_changed", 409));
                        }
                        member.check_source_project(a.project_id.as_deref())?;
                        member.outbound(store, &peer)?;
                        super::client::call(store, &peer, "PUT", &format!("{route}/member-create"),
                            Some(&attest(serde_json::json!({"proof":member,"request":super::wire::WireCreateV1::from(request)}))))
                    } else if let Some(proof)=request.contact_proof(&a.ask_id) {
                        crate::mention_grants::peer_contact::outbound(&peer,&proof)
                            .map_err(crate::mention_grants::peer_contact::error)
                            .and_then(|()|super::client::call(store,&peer,"PUT",&format!("{route}/grant-create"),
                                Some(&attest(serde_json::json!({"grantId":proof.grant_id,"request":super::wire::WireCreateV1::from(request)})))))
                    }else{
                        super::client::call(store,&peer,"PUT",&route,Some(&attest(serde_json::to_value(request)?)))
                    }
                })(),
                Some(o) => super::client::call(
                    store,
                    &peer,
                    "POST",
                    &format!("{route}/ops"),
                    Some(&serde_json::to_value(o)?),
                ),
                None => super::client::call(store, &peer, "GET", &route, None),
            }
            .and_then(|v| {
                let snap: super::wire::WireSnapshotV1 = serde_json::from_value(v)
                    .map_err(|_| Error::new("peer_protocol_error", 502))?;
                if snap.schema_version != 1 {
                    return Err(Error::new("peer_protocol_error", 502));
                }
                if snap.ask_id != a.ask_id {
                    return Err(Error::new("peer_protocol_error", 502));
                }
                super::asks::apply_wire(asks, &peer, snap, max_age(state.settings.outbox_max_age_hours))
            });
            match result {
                Ok(_) => {
                    asks.with_state(|s| {
                        if let Some(r) = s.asks.get_mut(&a.ask_id).and_then(|a| a.remote.as_mut()) {
                            if let Some(op) = op {
                                r.sync.pending_ops.retain(|o| o.op_id != op.op_id);
                            }
                            r.sync.failures = 0;
                            r.sync.rate_limit = None;
                            r.sync.next_attempt_at = None;
                            r.sync.reconcile_at =
                                Some((Utc::now() + chrono::Duration::minutes(10)).to_rfc3339());
                        }
                    })?;
                }
                Err(e) => {
                    if reconcile_create {
                        // A miss/error never proves an uncertain create did not
                        // run. Retain its exact action/request/op IDs and only
                        // retry observation; never terminalize or mint new work.
                        asks.with_state(|state| {
                            if let Some(remote) = state
                                .asks
                                .get_mut(&a.ask_id)
                                .and_then(|a| a.remote.as_mut())
                            {
                                remote.sync.state = CREATE_OUTCOME_UNKNOWN.into();
                                remote.sync.next_attempt_at =
                                    Some(retry_at(remote.sync.failures.max(1)));
                            }
                        })?;
                        if e.is_transport()
                            || e.is_protocol()
                            || e.is_address_rejected()
                            || e.status == 401
                        {
                            break;
                        }
                        continue;
                    }
                    note_error(store, &peer, &e)?;
                    let code = e.request_failure_code();
                    // A close for an unknown id is acknowledged: no remote execution remains.
                    if matches!(e.status, 404 | 410) && op.is_some_and(|o| o.op == "close") {
                        asks.with_state(|s| {
                            if let Some(r) =
                                s.asks.get_mut(&a.ask_id).and_then(|a| a.remote.as_mut())
                            {
                                r.sync.pending_ops.retain(|o| {
                                    Some(o.op_id.as_str()) != op.map(|o| o.op_id.as_str())
                                });
                            }
                        })?;
                    } else if !r.sync.local_terminal
                        && r.sync.accepted
                        && op.is_some_and(|op| op.op == "stop")
                        && code == "peer_request_incompatible"
                    {
                        // An unsupported stop says nothing about remote execution.
                        // End the mirror once, but durably try ordinary close next.
                        asks.with_state(|s| {
                            if s.asks.get(&a.ask_id).is_none_or(|a| {
                                a.closed.is_some()
                                    || a.remote.as_ref().is_none_or(|r| r.sync.local_terminal)
                            }) {
                                return;
                            }
                            fail_in_state(s, &a.ask_id, "outcomeUnknown", true);
                            if let Some(r) =
                                s.asks.get_mut(&a.ask_id).and_then(|a| a.remote.as_mut())
                            {
                                r.sync.last_error = Some(code.into());
                                if let Some(close) = r.sync.pending_ops.first_mut() {
                                    close.reason = Some(code.into());
                                }
                            }
                        })?;
                    } else if r.sync.local_terminal && code == "peer_request_incompatible" {
                        // This operation cannot succeed on this endpoint. Keep
                        // the existing local outcome, remove only this receipt
                        // from the queue, and continue unrelated work.
                        asks.with_state(|s| {
                            if let Some(r) =
                                s.asks.get_mut(&a.ask_id).and_then(|a| a.remote.as_mut())
                            {
                                if let Some(op) = op {
                                    r.sync.pending_ops.retain(|o| o.op_id != op.op_id);
                                }
                                r.sync.last_error = Some(code.into());
                                r.sync.failures = 0;
                                r.sync.next_attempt_at = None;
                            }
                        })?;
                    } else if !r.sync.local_terminal
                        && !e.retryable
                        && !e.is_protocol()
                        && !e.is_address_rejected()
                        && e.code != "identity_changed"
                        && e.status != 401
                    {
                        fail(asks, &a.ask_id, code, false)?;
                    } else {
                        let rate_limit = op.and_then(|op| refused_limit(r, op, &e));
                        asks.with_state(|s| {
                            if let Some(r) =
                                s.asks.get_mut(&a.ask_id).and_then(|a| a.remote.as_mut())
                            {
                                r.sync.rate_limit = rate_limit;
                                r.sync.failures = r.sync.failures.saturating_add(1);
                                r.sync.next_attempt_at = Some(retry_at(r.sync.failures));
                                r.sync.last_error = Some(code.into());
                            }
                        })?;
                    }
                    if e.is_transport()
                        || e.is_protocol()
                        || e.is_address_rejected()
                        || e.code == "identity_changed"
                        || e.status == 401
                    {
                        break;
                    }
                }
            }
        } else if let (Requester::Peer { peer_id, .. }, Some(i)) = (&a.requester, &a.peer_inbound) {
            if peer_id != id || i.peer_deliveries.is_empty() || !due(&i.next_attempt_at) {
                continue;
            }
            let mut events = i.peer_deliveries.clone();
            for e in &mut events {
                e.snapshot =
                    super::asks::wire_snapshot(asks, e.snapshot.clone(), &super::pair::label())?;
            }
            let Some(peer) = current_sender(store, id)? else {
                break;
            };
            let ttl = max_age(state.settings.outbox_max_age_hours);
            let mut frames = events.iter().map(super::wire::WireEventV1::from).collect::<Vec<_>>();
            if !super::stall::attach(asks, &peer, a, &mut frames, ttl)? {
                continue;
            }
            let result=super::client::call(store,&peer,"POST","/peer/v1/events",Some(&json!({"fromInstanceId":super::instance_id(),"events":frames}))).and_then(|v|{
                let acked=v["acked"].as_array().ok_or_else(||Error::new("peer_protocol_error",502))?;
                if events.iter().any(|e| !acked.iter().any(|id| id==&e.event_id)) { return Err(Error::new("peer_protocol_error",502)); }
                Ok(v)
            });
            match result {
                Ok(v) => {
                    asks.with_state(|s| {
                        super::stall::confirm(s, &peer, &a.ask_id, &frames, &v, ttl);
                        if let Some(i) = s
                            .asks
                            .get_mut(&a.ask_id)
                            .and_then(|a| a.peer_inbound.as_mut())
                        {
                            // Only this POST's validated event IDs can leave the outbox.
                            // A replacement (e.g. a resume) may already be queued.
                            i.peer_deliveries.retain(|e| !events.iter().any(|sent|
                                e.event_id == sent.event_id && e.revision == sent.revision));
                            if i.peer_deliveries.is_empty() {
                                i.queued_at = None;
                            }
                            i.failures = 0;
                            i.next_attempt_at = None;
                        }
                    })?;
                }
                Err(e) => {
                    note_error(store, &peer, &e)?;
                    let code = e.request_failure_code();
                    if !e.retryable
                        && !e.is_protocol()
                        && !e.is_address_rejected()
                        && e.code != "identity_changed"
                        && e.status != 401
                    {
                        dead_letter(store, asks, &peer, &a.ask_id, code, &i.peer_deliveries)?;
                    } else {
                        asks.with_state(|s| {
                            if let Some(i) = s
                                .asks
                                .get_mut(&a.ask_id)
                                .and_then(|a| a.peer_inbound.as_mut())
                                .filter(|current| current.peer_deliveries == i.peer_deliveries)
                            {
                                i.failures = i.failures.saturating_add(1);
                                i.next_attempt_at = Some(retry_at(i.failures));
                                i.last_error = Some(code.into());
                            }
                        })?;
                    }
                    if e.is_transport()
                        || e.is_protocol()
                        || e.is_address_rejected()
                        || e.code == "identity_changed"
                        || e.status == 401
                    {
                        break;
                    }
                }
            }
        }
    }
    Ok(())
}

/// The old transport suites seed durable outboxes directly. Give those
/// fixtures real, isolated source authority and an explicit owner-selected
/// open policy; send_peer still traverses the unchanged production preflight.
#[cfg(test)]
pub(super) struct TransportRoutingFixture {
    home: std::path::PathBuf,
    previous: [Option<std::ffi::OsString>; 3],
    _guard: std::sync::MutexGuard<'static, ()>,
    routing: crate::asks::routing_policy::RoutingState,
}
#[cfg(test)]
impl TransportRoutingFixture {
    pub(super) fn new(template: &mut AskRecord) -> Self {
        use crate::asks::routing_policy::{self as routing, integration};
        let guard = crate::config::paths::test_home_env_lock();
        let home = crate::config::paths::home_dir().unwrap()
            .join(format!(".cutex-test-peer-routing-{}",uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&home).unwrap();
        std::fs::write(home.join(crate::config::paths::PRIVATE_HOME_MARKER),b"test").unwrap();
        let previous=[std::env::var_os("HOME"),std::env::var_os("CUTEX_TEST_PRIVATE_HOME"), std::env::var_os("TETHYS_UNE_TEST_PRIVATE_HOME")];
        unsafe {std::env::set_var("HOME",&home);std::env::remove_var("TETHYS_UNE_TEST_PRIVATE_HOME"); std::env::set_var("CUTEX_TEST_PRIVATE_HOME",&home);}
        // Build the restore guard before any fallible fixture setup, so even
        // an assertion unwind cannot strand another test on this HOME.
        let mut fixture=Self{home,previous,_guard:guard,routing:Default::default()};
        let project=template.project_id.as_ref().expect("transport fixture project");
        let source=template.requester.session().expect("local source");
        let roster=crate::agent_management::AgentManagementStore::open_default().unwrap();
        let _fence=roster.lock_mutations().unwrap();
        roster.with_state(true,|mut snapshot| {
            snapshot.project_states.insert(crate::agent_management::ProjectId::new(project.clone()).unwrap(),
                serde_json::from_value(json!({"project_id":project,"lifecycle":"active","revision":1,
                    "created_at":"2026-10-27T00:00:00Z","updated_at":"2026-10-27T00:00:00Z",
                    "archived_at":null,"workspace_root":null,"last_director_epoch":null})).unwrap());
            snapshot.current_project_memberships.insert(crate::role_revision::CutexSessionId::new(source).unwrap(),
                serde_json::from_value(json!({"cutex_session_id":source,"project_id":project,"revision":1,
                    "updated_at":"2026-10-27T00:00:00Z"})).unwrap());
            Ok((snapshot,(),true))
        }).unwrap();
        let snapshot=roster.snapshot().unwrap();
        let context=integration::trusted_context(&snapshot,project,routing::RoutingActor::Owner,&integration::local_host_id()).unwrap();
        fixture.routing.update_policy(&context,&routing::UpdatePolicyRequest{
            action_id:"transport-fixture-open".into(),expected_revision:0,member_mode:routing::MemberMode::Open},Utc::now()).unwrap();
        let remote=template.remote.as_mut().unwrap();
        remote.request.requester.cutex_session_id=source.to_owned();
        remote.request.request_sha256=remote.request.digest();
        fixture
    }

    pub(super) fn seed_policy(&self,state:&mut AskState) {
        state.routing=self.routing.clone();
    }
}
#[cfg(test)]
impl Drop for TransportRoutingFixture {
    fn drop(&mut self) {
        for (name,previous) in ["HOME","CUTEX_TEST_PRIVATE_HOME","TETHYS_UNE_TEST_PRIVATE_HOME"].into_iter().zip(self.previous.iter()) {
            unsafe {match previous {Some(value)=>std::env::set_var(name,value),None=>std::env::remove_var(name)}}
        }
        let _=std::fs::remove_dir_all(&self.home);
    }
}

#[cfg(test)]
mod source_routing_tests {
    use super::*;
    use crate::asks::routing_policy::test_support;

    #[test]
    fn queued_legacy_first_send_checks_fresh_membership_and_accepted_controller_pause() {
        use crate::asks::{project_control as control, routing_policy::{integration as routing, RoutingActor}};
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let (world, root) = crate::asks::scheduler::tests::world("peer-source-fresh-pause");
        let fixture = test_support::for_directory(&world.directory);
        let controllers = routing::ControllerView::load(&fixture.snapshot).unwrap();
        let host = routing::local_host_id();
        let now = Utc::now();
        let (mut state, mut ask, peer) = crate::peers::tests::remote_record();
        let source = ask.requester.session().unwrap().to_owned();
        let controller = ask.target_cutex_session_id.clone();
        let remote = ask.remote.as_mut().unwrap();
        remote.request.requester.cutex_session_id = source.clone();
        remote.request.request_sha256 = remote.request.digest();
        remote.sync.pending_ops = vec![Op { op_id:"pop-fresh-pause".into(),op:"create".into(),outcome:None,reason:None }];
        let original_request = remote.request.clone();
        state.asks.insert(ask.ask_id.clone(),ask.clone().into());
        assert!(ask.routing_request.is_none(), "exercise a legacy queued create");
        test_support::configure(&mut state,&fixture,now).unwrap();
        let ctx = routing::trusted_context(&fixture.snapshot,"alpha",RoutingActor::Owner,&host).unwrap();
        control::pause(&mut state,&ctx,&control::PauseRequest {action_id:"peer-fresh-pause".into(),expected_epoch:0,
            mode:control::Mode::AfterTurn,scope:control::Scope::Members, note: None },&control::Membership{
                revision:0,members:Default::default(),excluded:Default::default()},&host,now).unwrap();
        assert!(!crate::asks::agent_pause::is_paused(&state,&source),"cached members omit the source");
        assert!(crate::asks::pause_admission::is_paused_in(&state,&fixture.snapshot,&source));
        assert_eq!(prepare_create(&mut state,&fixture.snapshot,&ask,&peer.peer_id,"pop-fresh-pause",&controllers,&host,now),CreateDispatch::Defer);
        assert_eq!(state.asks[&ask.ask_id].remote.as_ref().unwrap().sync.last_error.as_deref(),Some("routing_source:routing_source_paused"));
        assert!(!create_may_have_run(&state.asks[&ask.ask_id].remote.as_ref().unwrap().sync));

        // Original source remains unpaused. An accepted controller still held
        // by another project's independent pause must not send in its place.
        state.project_control.projects.clear();
        let other = crate::asks::routing_policy::RoutingContext {project_id:"other".into(),..ctx};
        control::pause(&mut state,&other,&control::PauseRequest {action_id:"peer-controller-pause".into(),expected_epoch:0,
            mode:control::Mode::AfterTurn,scope:control::Scope::Members, note: None },&control::Membership{
                revision:1,members:[controller.clone()].into(),excluded:Default::default()},&host,now).unwrap();
        crate::asks::model::route::pin(&ask.ask_id,crate::asks::model::route::Pin {
            controller:Ok(Some(controller)),history:vec![source.clone()],questions:None});
        assert!(!crate::asks::pause_admission::is_paused_in(&state,&fixture.snapshot,&source));
        assert_eq!(prepare_create(&mut state,&fixture.snapshot,&ask,&peer.peer_id,"pop-fresh-pause",&controllers,&host,now),CreateDispatch::Defer);
        let current = &state.asks[&ask.ask_id];
        assert_eq!(current.remote.as_ref().unwrap().sync.last_error.as_deref(),Some("routing_source:routing_source_paused"));
        assert_eq!(current.remote.as_ref().unwrap().request,original_request);
        assert_eq!(current.action_id,ask.action_id);
        assert_eq!(current.remote.as_ref().unwrap().sync.pending_ops[0].op_id,"pop-fresh-pause");
        assert!(!create_may_have_run(&current.remote.as_ref().unwrap().sync));
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn queued_create_is_gated_and_uncertain_original_reconciles_after_policy_change() {
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let (world, root) = crate::asks::scheduler::tests::world("peer-source-routing");
        let fixture = test_support::for_directory(&world.directory);
        let controllers =
            crate::asks::routing_policy::integration::ControllerView::load(&fixture.snapshot)
                .unwrap();
        let host = crate::asks::routing_policy::integration::local_host_id();
        let now = Utc::now();
        let (mut state, mut ask, peer) = crate::peers::tests::remote_record();
        let remote = ask.remote.as_mut().unwrap();
        remote.request.requester.cutex_session_id = ask.requester.session().unwrap().into();
        remote.request.request_sha256 = remote.request.digest();
        remote.sync.pending_ops = vec![Op {
            op_id: "pop-original-create".into(),
            op: "create".into(),
            outcome: None,
            reason: None,
        }];
        let original_request = remote.request.clone();
        state.asks.insert(ask.ask_id.clone(), ask.clone().into());
        let original_action = ask.action_id.clone();
        let denied = prepare_create(
            &mut state,
            &fixture.snapshot,
            &ask,
            &peer.peer_id,
            "pop-original-create",
            &controllers,
            &host,
            now,
        );
        assert_eq!(
            denied,
            CreateDispatch::Defer,
            "default restricted policy cannot send a legacy queued peer create"
        );
        assert_eq!(
            state.asks[&ask.ask_id].remote.as_ref().unwrap().sync.state,
            ROUTING_PENDING
        );
        assert!(!create_may_have_run(
            &state.asks[&ask.ask_id].remote.as_ref().unwrap().sync
        ));
        test_support::configure(&mut state, &fixture, Utc::now()).unwrap();
        let sent = prepare_create(
            &mut state,
            &fixture.snapshot,
            &ask,
            &peer.peer_id,
            "pop-original-create",
            &controllers,
            &host,
            now,
        );
        assert_eq!(sent, CreateDispatch::Send(original_request.clone()));
        assert_eq!(
            state.asks[&ask.ask_id].remote.as_ref().unwrap().sync.state,
            CREATE_OUTCOME_UNKNOWN,
            "intent is durable before transport starts"
        );
        // Crash/restart after intent, before any transport response. Revoke
        // the old open policy; the original outcome is still uncertain.
        let mut state: AskState =
            serde_json::from_slice(&serde_json::to_vec(&state).unwrap()).unwrap();
        state.routing.policies.clear();
        assert_eq!(
            prepare_create(
                &mut state,
                &fixture.snapshot,
                &ask,
                &peer.peer_id,
                "pop-original-create",
                &controllers,
                &host,
                now
            ),
            CreateDispatch::Reconcile
        );
        let current = &state.asks[&ask.ask_id];
        assert_eq!(current.action_id, original_action);
        assert_eq!(current.remote.as_ref().unwrap().request, original_request);
        assert_eq!(
            current.remote.as_ref().unwrap().sync.pending_ops[0].op_id,
            "pop-original-create"
        );
        assert!(current.is_open() && create_may_have_run(&current.remote.as_ref().unwrap().sync));
        assert!(state.routing.grants.values().all(|g| g.used_count == 0));
        // A stale in-memory transport snapshot cannot change the request that
        // is claimed, and a stop after queue enumeration prevents any PUT.
        let before = state.clone();
        let mut stale = ask.clone();
        stale.remote.as_mut().unwrap().request.text = "changed stale request".into();
        assert_eq!(
            prepare_create(
                &mut state,
                &fixture.snapshot,
                &stale,
                &peer.peer_id,
                "pop-original-create",
                &controllers,
                &host,
                now
            ),
            CreateDispatch::Defer
        );
        assert_eq!(state, before);
        state.asks.get_mut(&ask.ask_id).unwrap().closed = Some(CloseOutcome::Stopped);
        assert_eq!(
            prepare_create(
                &mut state,
                &fixture.snapshot,
                &ask,
                &peer.peer_id,
                "pop-original-create",
                &controllers,
                &host,
                now
            ),
            CreateDispatch::Defer
        );
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn mismatched_wire_source_never_becomes_an_authorized_first_send() {
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let (world, root) = crate::asks::scheduler::tests::world("peer-source-mismatch");
        let fixture = test_support::for_directory(&world.directory);
        let controllers =
            crate::asks::routing_policy::integration::ControllerView::load(&fixture.snapshot)
                .unwrap();
        let host = crate::asks::routing_policy::integration::local_host_id();
        let now = Utc::now();
        let (mut state, mut ask, peer) = crate::peers::tests::remote_record();
        ask.remote.as_mut().unwrap().sync.pending_ops = vec![Op {
            op_id: "pop-mismatch".into(),
            op: "create".into(),
            outcome: None,
            reason: None,
        }];
        state.asks.insert(ask.ask_id.clone(), ask.clone().into());
        test_support::configure(&mut state, &fixture, Utc::now()).unwrap();
        assert_eq!(
            prepare_create(
                &mut state,
                &fixture.snapshot,
                &ask,
                &peer.peer_id,
                "pop-mismatch",
                &controllers,
                &host,
                now
            ),
            CreateDispatch::Defer
        );
        assert!(state.asks[&ask.ask_id]
            .remote
            .as_ref()
            .unwrap()
            .sync
            .last_error
            .as_ref()
            .unwrap()
            .contains("routing_scope_mismatch"));
        assert!(!create_may_have_run(
            &state.asks[&ask.ask_id].remote.as_ref().unwrap().sync
        ));
        let _ = std::fs::remove_dir_all(root);
    }
}

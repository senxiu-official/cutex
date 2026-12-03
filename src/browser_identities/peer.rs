//! The authenticated peer lane pulls the compact directory and acknowledges only durable merges.
use super::{
    capable,
    model::{SyncReply, SyncRequest},
    Fault, Store,
};
use crate::peers::{
    self,
    store::{Peer, State, Store as PeerStore, OWNER_USER_ID},
    Error, Result,
};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    sync::{Mutex, OnceLock},
    time::{Duration, Instant},
};

pub(crate) const PATH: &str = "/peer/v1/browser-identities";

fn owner_bound(peer: &Peer) -> bool {
    peer.user_id == OWNER_USER_ID
}

pub(crate) fn visible_peers() -> anyhow::Result<Vec<(Peer, bool)>> {
    let store = peers::store::Store::open()?;
    if !store.dir.exists() {
        return Ok(Vec::new());
    }
    let state = store.snapshot()?;
    Ok(state
        .peers
        .into_values()
        .filter(owner_bound)
        .map(|mut peer| {
            peer.enabled &= state.settings.enabled;
            let pairing_hint = peers::policy::own_host_verified(&peer.peer_id);
            (peer, pairing_hint)
        })
        .collect())
}

fn request_error(error: anyhow::Error) -> Error {
    if let Some(Fault(status, code)) = error.downcast_ref() {
        Error::new(code, *status)
    } else {
        Error::new("persistence_unavailable", 503)
    }
}

pub(crate) fn receive(peer: &Peer, data: Value) -> Result<Value> {
    if !capable(peer) {
        return Err(Error::new("peer_unsupported", 409));
    }
    if !owner_bound(peer) {
        return Err(Error::new("browser_identity_peer_not_owner", 403));
    }
    let request: SyncRequest = serde_json::from_value(data)?;
    let keys = crate::management::persons::local_owner_keys();
    if !request.owner.verify(&peer.peer_id, &keys) {
        return Err(Error::new("browser_identity_peer_not_owner", 403));
    }
    if request.known.as_ref().is_some_and(|cursor| !cursor.valid())
        || request.page.as_ref().is_some_and(|page| !page.valid())
    {
        return Err(Error::new("peer_protocol_error", 400));
    }
    let home = crate::config::paths::config_dir().map_err(request_error)?;
    let reply = match Store::existing(&home).map_err(request_error)? {
        Some(store) => store.serve(peer, request, &keys).map_err(request_error)?,
        None => SyncReply::NeedsDesktop,
    };
    Ok(serde_json::to_value(reply)?)
}

pub(super) fn log_fault(peer: &Peer, code: &str) {
    eprintln!(
        "cutex browser directory sync: peer {}: {code}",
        peer.peer_id
    );
}

fn available(peer: &Peer) -> bool {
    capable(peer)
        && owner_bound(peer)
        && peer.enabled
        && peer.pending_until.is_none()
        && !matches!(
            peer.status.as_str(),
            "removedByPeer" | "identityChanged" | "versionMismatch"
        )
}

fn lanes() -> &'static Mutex<BTreeMap<String, Option<Instant>>> {
    static LANES: OnceLock<Mutex<BTreeMap<String, Option<Instant>>>> = OnceLock::new();
    LANES.get_or_init(Default::default)
}

pub(crate) fn schedule(transport: &PeerStore, state: &State) {
    if !state.settings.enabled {
        return;
    }
    let mut pending = lanes()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let now = Instant::now();
    pending.retain(|_, due| due.is_none_or(|due| due > now));
    for peer in state.peers.values().filter(|peer| available(peer)) {
        let id = peer.peer_id.clone();
        if pending.contains_key(&id) {
            continue;
        }
        pending.insert(id.clone(), None);
        let transport = transport.clone();
        let peer = peer.clone();
        let result = std::thread::Builder::new()
            .name("cutex-browser-directory".into())
            .spawn(move || {
                let result = std::panic::catch_unwind(|| poll(&transport, &peer));
                if !matches!(result, Ok(Ok(()))) {
                    log_fault(&peer, "store_unavailable");
                }
                lanes()
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .insert(peer.peer_id, Some(Instant::now() + Duration::from_secs(5)));
            });
        if result.is_err() {
            pending.remove(&id);
        }
    }
}

fn poll(transport: &PeerStore, peer: &Peer) -> anyhow::Result<()> {
    let home = crate::config::paths::config_dir()?;
    let Some(store) = Store::existing(&home)? else {
        return Ok(());
    };
    if poll_pages(transport, peer, &store).is_err() && store.note_fault(peer)? {
        log_fault(peer, "apply_failed");
    }
    Ok(())
}

fn poll_pages(transport: &PeerStore, peer: &Peer, store: &Store) -> anyhow::Result<()> {
    let local_id = peers::instance_id();
    // Persist progress between steps so a large directory cannot monopolize
    // the per-peer transport lane or lose its place on a daemon restart.
    for _ in 0..8 {
        let Some(request) = store.poll_request(peer)? else {
            break;
        };
        if !request
            .owner
            .verify(&local_id, &crate::management::persons::local_owner_keys())
        {
            break;
        }
        let data = serde_json::to_value(&request)?;
        let Ok(response) = peers::client::call(transport, peer, "POST", PATH, Some(&data)) else {
            // The peer HTTP client audits transport failures.
            break;
        };
        // A removal or re-pair can finish while this request was in flight.
        let state = transport
            .snapshot()
            .map_err(|_| anyhow::anyhow!("browser identity peer unavailable"))?;
        let Some(current) = state.peers.get(&peer.peer_id).filter(|current| {
            state.settings.enabled
                && available(current)
                && current.inbound_token_sha256 == peer.inbound_token_sha256
        }) else {
            break;
        };
        let keys = crate::management::persons::local_owner_keys();
        let reply = serde_json::from_value(response)?;
        if !request.owner.verify(&local_id, &keys)
            || matches!(&reply, SyncReply::Active { owner, .. } if !owner.verify(&current.peer_id, &keys))
            || !store.accept(current, &request.owner, reply)?
        {
            break;
        }
    }
    Ok(())
}

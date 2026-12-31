//! An in-place upgrade of an existing owner-bound peer. Only Management can
//! issue consent. The peer route redeems that consent for the exact pair.
use super::{
    store::{Peer, State, Store, OWNER_USER_ID},
    Error, Result,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use ring::hmac;
use serde::Deserialize;
use serde_json::{json, Value};
use std::sync::{Mutex, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};
use uuid::Uuid;

pub(crate) const FEATURE: &str = "peer.owner-pair-upgrade.v1";
pub(super) const ROUTE: &str = "/peer/v1/owner-pair/upgrade";
const TOKEN_LIFETIME_SECS: u64 = 600;

#[derive(Deserialize)]
#[serde(tag = "phase", rename_all = "camelCase", deny_unknown_fields)]
enum ManagementRequest {
    Prepare {
        epoch: Uuid,
    },
    Commit {
        epoch: Uuid,
        #[serde(rename = "upgradeToken")]
        upgrade_token: String,
    },
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PeerRequest {
    epoch: Uuid,
    #[serde(default)]
    upgrade_token: Option<String>,
}

fn mismatch() -> Error {
    Error::new("owner_pair_mismatch", 409)
}

fn token_invalid() -> Error {
    Error::new("owner_pair_upgrade_token_invalid", 403)
}

fn invalid() -> Error {
    Error::new("invalid_request", 400)
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

fn signing_key() -> &'static hmac::Key {
    static KEY: OnceLock<hmac::Key> = OnceLock::new();
    KEY.get_or_init(|| {
        // The peer knows its pair credential, never this process-local key.
        let mut seed = [0; 32];
        seed[..16].copy_from_slice(Uuid::new_v4().as_bytes());
        seed[16..].copy_from_slice(Uuid::new_v4().as_bytes());
        hmac::Key::new(hmac::HMAC_SHA256, &seed)
    })
}

fn transcript(peer: &Peer, epoch: &str, expiry: u64) -> Vec<u8> {
    json!([
        FEATURE,
        peer.peer_id,
        peer.inbound_token_sha256,
        peer.created_at,
        peer.grant_revision(),
        epoch,
        expiry
    ])
    .to_string()
    .into_bytes()
}

fn consent(peer: &Peer, epoch: &str) -> String {
    let expiry = now() + TOKEN_LIFETIME_SECS;
    let tag = hmac::sign(signing_key(), &transcript(peer, epoch, expiry));
    format!("{expiry}.{}", URL_SAFE_NO_PAD.encode(tag.as_ref()))
}

fn verify_consent(peer: &Peer, epoch: &str, token: &str) -> Result<()> {
    let (expiry, tag) = token.split_once('.').ok_or_else(token_invalid)?;
    let expiry = expiry.parse::<u64>().map_err(|_| token_invalid())?;
    let now = now();
    if expiry <= now || expiry - now > TOKEN_LIFETIME_SECS || tag.len() != 43 {
        return Err(token_invalid());
    }
    let tag = URL_SAFE_NO_PAD.decode(tag).map_err(|_| token_invalid())?;
    hmac::verify(signing_key(), &transcript(peer, epoch, expiry), &tag).map_err(|_| token_invalid())
}

fn peer_for_upgrade<'a>(state: &'a mut State, id: &str, epoch: &str) -> Result<&'a mut Peer> {
    if !state.settings.enabled {
        return Err(Error::new("peer_unavailable", 409));
    }
    let peer = state
        .peers
        .get_mut(id)
        .ok_or_else(|| Error::new("peer_not_found", 404))?;
    if !peer.enabled
        || peer.pending_until.is_some()
        || matches!(
            peer.status.as_str(),
            "removedByPeer" | "identityChanged" | "versionMismatch"
        )
        || peer.user_id != OWNER_USER_ID
    {
        return Err(mismatch());
    }
    if !peer
        .negotiated_features
        .iter()
        .any(|feature| feature == FEATURE)
    {
        let mut error = Error::new("peer_feature_unsupported", 409);
        error.details = json!({"missingFeatures":[FEATURE]});
        return Err(error);
    }
    for existing in [
        &peer.owner_pair_epoch,
        &peer.owner_pair_upgrade_pending_epoch,
    ] {
        if let Some(existing) = existing.as_deref().filter(|existing| *existing != epoch) {
            let mut error = mismatch();
            error.details = json!({"epoch":existing});
            return Err(error);
        }
    }
    Ok(peer)
}

fn same_pair(peer: &Peer, snapshot: &Peer) -> Result<()> {
    if peer.inbound_token_sha256 != snapshot.inbound_token_sha256
        || peer.created_at != snapshot.created_at
    {
        return Err(mismatch());
    }
    Ok(())
}

fn complete(peer: &mut Peer, epoch: &str) -> bool {
    let changed = !peer.owner_pair_confirmed;
    peer.owner_pair_epoch = Some(epoch.to_owned());
    peer.owner_pair_confirmed = true;
    peer.owner_pair_upgrade_pending_epoch = None;
    changed
}

fn announce(id: &str, changed: bool) {
    if changed {
        super::routes::changed(id, "updated");
        super::worker::wake();
    }
}

fn pending(epoch: &str, cause: Error) -> Error {
    let mut error = Error::new("owner_pair_upgrade_pending", 503);
    error.details = cause.details;
    error.details["epoch"] = json!(epoch);
    error.details["cause"] = json!(cause.code);
    error
}

pub(super) fn manage(store: &Store, id: &str, body: Value) -> Result<Value> {
    let request = serde_json::from_value(body).map_err(|_| invalid())?;
    match request {
        ManagementRequest::Prepare { epoch } if !epoch.is_nil() => {
            let epoch = epoch.to_string();
            let token =
                store.with(|state| Ok(consent(peer_for_upgrade(state, id, &epoch)?, &epoch)))?;
            Ok(json!({"epoch":epoch,"upgradeToken":token}))
        }
        ManagementRequest::Commit {
            epoch,
            upgrade_token,
        } if !epoch.is_nil() && upgrade_token.len() <= 96 => {
            commit(store, id, &epoch.to_string(), &upgrade_token)
        }
        _ => Err(invalid()),
    }
}

fn commit(store: &Store, id: &str, epoch: &str, token: &str) -> Result<Value> {
    commit_with(store, id, epoch, token, |peer, body| {
        super::client::call(store, peer, "POST", ROUTE, Some(body))
    })
}

fn commit_with(
    store: &Store,
    id: &str,
    epoch: &str,
    token: &str,
    send: impl FnOnce(&Peer, &Value) -> Result<Value>,
) -> Result<Value> {
    // Serialise local submissions so a refusal cannot clear the recovery
    // record of a concurrent commit. Peer callbacks never acquire this lock.
    static COMMITS: Mutex<()> = Mutex::new(());
    let _commit = COMMITS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let peer = store.with(|state| {
        let peer = peer_for_upgrade(state, id, epoch)?;
        if !peer.owner_pair_confirmed {
            peer.owner_pair_upgrade_pending_epoch = Some(epoch.to_owned());
        }
        Ok(peer.clone())
    })?;
    let confirmed = json!({"epoch":epoch,"confirmed":true});
    let body = json!({"epoch":epoch,"upgradeToken":token});
    // A local confirmation may outlive a disable/enable on the opposite
    // side. Always obtain its current confirmation for this exact epoch.
    match send(&peer, &body) {
        Ok(reply) if confirms(&reply, epoch) => {
            finish(store, &peer, epoch).map_err(|cause| pending(epoch, cause))?;
            Ok(confirmed)
        }
        Ok(_) => Err(pending(epoch, Error::new("peer_protocol_error", 502))),
        Err(error) if (400..500).contains(&error.status) => {
            store.with(|state| {
                if let Some(live) = state.peers.get_mut(id) {
                    if same_pair(live, &peer).is_ok()
                        && live.owner_pair_upgrade_pending_epoch.as_deref() == Some(epoch)
                    {
                        live.owner_pair_upgrade_pending_epoch = None;
                    }
                }
                Ok(())
            })?;
            Err(error)
        }
        Err(cause) => Err(pending(epoch, cause)),
    }
}

fn confirms(reply: &Value, epoch: &str) -> bool {
    reply["epoch"].as_str() == Some(epoch) && reply["confirmed"] == true
}

fn finish(store: &Store, snapshot: &Peer, epoch: &str) -> Result<()> {
    let changed = store.with(|state| {
        let peer = peer_for_upgrade(state, &snapshot.peer_id, epoch)?;
        same_pair(peer, snapshot)?;
        if peer.owner_pair_upgrade_pending_epoch.as_deref() != Some(epoch)
            && !(peer.owner_pair_confirmed && peer.owner_pair_epoch.as_deref() == Some(epoch))
        {
            return Err(mismatch());
        }
        Ok(complete(peer, epoch))
    })?;
    announce(&snapshot.peer_id, changed);
    Ok(())
}

/// An interrupted commit may be recovered after verifying the other daemon
/// already applied it. Recovery performs no new remote mutation.
pub(super) fn reconcile(store: &Store, peer: &Peer) -> Result<()> {
    reconcile_with(store, peer, |body| {
        super::client::call(store, peer, "POST", ROUTE, Some(body))
    })
}

fn reconcile_with(
    store: &Store,
    peer: &Peer,
    read: impl FnOnce(&Value) -> Result<Value>,
) -> Result<()> {
    let Some(epoch) = peer.owner_pair_upgrade_pending_epoch.as_deref() else {
        return Ok(());
    };
    let reply = read(&json!({"epoch":epoch}))?;
    if confirms(&reply, epoch) {
        finish(store, peer, epoch)?;
    }
    Ok(())
}

pub(super) fn receive(store: &Store, authenticated: &Peer, body: Value) -> Result<Value> {
    let input: PeerRequest = serde_json::from_value(body).map_err(|_| invalid())?;
    if input.epoch.is_nil() {
        return Err(invalid());
    }
    let epoch = input.epoch.to_string();
    let (confirmed, changed) = store.with(|state| {
        let peer = peer_for_upgrade(state, &authenticated.peer_id, &epoch)?;
        same_pair(peer, authenticated)?;
        if peer.owner_pair_confirmed {
            return Ok((true, false));
        }
        let Some(token) = input.upgrade_token.as_deref() else {
            return Ok((false, false));
        };
        verify_consent(peer, &epoch, token)?;
        Ok((true, complete(peer, &epoch)))
    })?;
    announce(&authenticated.peer_id, changed);
    Ok(json!({"epoch":epoch,"confirmed":confirmed}))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn owner_pair_recovers_when_the_other_host_commits_but_the_response_is_lost() -> Result<()> {
        struct RemoveFixture(std::path::PathBuf);
        impl Drop for RemoveFixture {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let root =
            RemoveFixture(std::env::temp_dir().join(format!("pair-recovery-{}", Uuid::new_v4())));
        let a = Store::at(root.0.join("a"));
        let b = Store::at(root.0.join("b"));
        let mut at_a = crate::peers::tests::peer();
        let mut at_b = crate::peers::tests::peer();
        for (store, peer) in [(&a, &mut at_a), (&b, &mut at_b)] {
            peer.negotiated_features.push(FEATURE.to_owned());
            store.with(|state| {
                state.settings.enabled = true;
                state.peers.insert(peer.peer_id.clone(), peer.clone());
                Ok(())
            })?;
        }
        let epoch = Uuid::new_v4().to_string();
        let cancelled = commit_with(&a, &at_a.peer_id, &epoch, "unused", |_, _| {
            Err(Error::new("peer_unreachable", 503))
        })
        .unwrap_err();
        assert_eq!(cancelled.code, "owner_pair_upgrade_pending");
        let recorded = a.get(&at_a.peer_id)?;
        reconcile_with(&a, &recorded, |body| receive(&b, &at_b, body.clone()))?;
        assert_eq!(
            a.get(&at_a.peer_id)?
                .owner_pair_upgrade_pending_epoch
                .as_deref(),
            Some(epoch.as_str())
        );
        assert!(!a.get(&at_a.peer_id)?.owner_pair_confirmed);

        let token = consent(&at_b, &epoch);
        let lost = commit_with(&a, &at_a.peer_id, &epoch, &token, |_, body| {
            assert!(confirms(&receive(&b, &at_b, body.clone())?, &epoch));
            Err(Error::new("peer_unreachable", 503))
        })
        .unwrap_err();
        assert_eq!(lost.code, "owner_pair_upgrade_pending");
        assert!(!a.get(&at_a.peer_id)?.owner_pair_confirmed);
        assert!(b.get(&at_b.peer_id)?.owner_pair_confirmed);
        let reopened = Store::at(root.0.join("a"));
        let recorded = reopened.get(&at_a.peer_id)?;
        assert_eq!(recorded.view()["ownerPairUpgradePendingEpoch"], epoch);
        reconcile_with(&reopened, &recorded, |body| {
            receive(&b, &at_b, body.clone())
        })?;
        let done = reopened.get(&at_a.peer_id)?;
        assert!(done.owner_pair_confirmed);
        assert!(done.owner_pair_upgrade_pending_epoch.is_none());
        assert_eq!(done.owner_pair_epoch.as_deref(), Some(epoch.as_str()));
        Ok(())
    }
}

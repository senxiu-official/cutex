use super::{
    policy::{Caps, Export, Policy, Review, Visibility},
    store::{Peer, Store, OWNER_USER_ID},
    Error, Result,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use uuid::Uuid;

pub(super) const ACTION: &str = "peerOwnHostRevert";

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Delta<T> {
    before: T,
    applied: T,
    #[serde(default)]
    keep: bool,
}

impl<T: Clone + PartialEq> Delta<T> {
    fn record(entry: &mut Option<Self>, before: &T, applied: &T) {
        if entry.is_none() && before != applied {
            *entry = Some(Self {
                before: before.clone(),
                applied: applied.clone(),
                keep: false,
            });
        }
    }

    fn restore(self, current: &mut T) -> &'static str {
        if *current == self.before {
            "already"
        } else if self.keep || *current != self.applied {
            "kept"
        } else {
            *current = self.before;
            "restored"
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Fields {
    exports: Option<Delta<Vec<Export>>>,
    accept: Option<Delta<bool>>,
    review: Option<Delta<Review>>,
    assumed_caps: Option<Delta<Caps>>,
    tell_wake: Option<Delta<bool>>,
    visibility: Option<Delta<Visibility>>,
}

macro_rules! preset_fields {
    ($op:ident) => {
        $op!(exports, inbound.exports, "exports");
        $op!(accept, inbound.asks, "accept");
        $op!(review, inbound.review, "review");
        $op!(assumed_caps, inbound.assumed_caps, "assumedCaps");
        $op!(tell_wake, inbound.tell_wake, "tellWake");
        $op!(visibility, outbound.visibility, "visibility");
    };
}

impl Fields {
    fn names(&self) -> Vec<&'static str> {
        let mut names = Vec::new();
        macro_rules! push {
            ($field:ident, $($path:ident).+, $name:literal) => {
                if self.$field.is_some() {
                    names.push($name);
                }
            };
        }
        preset_fields!(push);
        names
    }

    fn record(&mut self, before: &Policy, applied: &Policy) {
        macro_rules! record {
            ($field:ident, $($path:ident).+, $name:literal) => {
                Delta::record(&mut self.$field, &before.$($path).+, &applied.$($path).+);
            };
        }
        preset_fields!(record);
    }

    fn mark_edited(&mut self, before: &Policy, after: &Policy) {
        macro_rules! mark {
            ($field:ident, $($path:ident).+, $name:literal) => {
                if let Some(delta) = &mut self.$field {
                    delta.keep |= before.$($path).+ != after.$($path).+;
                }
            };
        }
        preset_fields!(mark);
    }

    fn restore(self, policy: &mut Policy) -> BTreeMap<&'static str, &'static str> {
        let mut results = BTreeMap::new();
        macro_rules! restore {
            ($field:ident, $($path:ident).+, $name:literal) => {
                if let Some(delta) = self.$field {
                    results.insert($name, delta.restore(&mut policy.$($path).+));
                }
            };
        }
        preset_fields!(restore);
        results
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Undo {
    epoch: String,
    undo_id: Uuid,
    applied_at: String,
    fields: Fields,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Request {
    epoch: String,
    undo_id: Uuid,
    action_id: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(super) struct Receipt {
    request: Request,
    complete: bool,
    restored_at: String,
    response: Value,
}

impl Receipt {
    fn summary(&self) -> Value {
        json!({
            "epoch": self.request.epoch, "undoId": self.request.undo_id,
            "complete": self.complete, "restoredAt": self.restored_at,
        })
    }
}

fn epoch(peer: &Peer) -> &str {
    peer.owner_pair_epoch.as_deref().unwrap_or("")
}

fn eligible(peer: &Peer) -> bool {
    peer.enabled && peer.user_id == OWNER_USER_ID && peer.status != "removedByPeer"
}

pub(super) fn clear_stale(peer: &mut Peer) {
    if !eligible(peer)
        || peer
            .own_host_undo
            .as_ref()
            .is_some_and(|undo| undo.epoch != epoch(peer))
    {
        peer.own_host_undo = None;
    }
    if !eligible(peer)
        || peer
            .own_host_revert_receipt
            .as_ref()
            .is_some_and(|receipt| receipt.request.epoch != epoch(peer))
    {
        peer.own_host_revert_receipt = None;
    }
}

pub(super) fn summary(peer: &Peer) -> Option<Value> {
    let undo = peer
        .own_host_undo
        .as_ref()
        .filter(|undo| eligible(peer) && undo.epoch == epoch(peer))?;
    Some(json!({
        "epoch": undo.epoch, "undoId": undo.undo_id,
        "fields": undo.fields.names(), "appliedAt": undo.applied_at,
    }))
}

pub(super) fn last_revert(peer: &Peer) -> Option<Value> {
    peer.own_host_revert_receipt
        .as_ref()
        .filter(|receipt| eligible(peer) && receipt.request.epoch == epoch(peer))
        .map(Receipt::summary)
}

pub(super) fn apply(peer: &mut Peer) -> Result<()> {
    if !eligible(peer) {
        return Err(Error::new("owner_pair_mismatch", 409));
    }
    clear_stale(peer);
    let applied = peer.policy.own_host();
    if applied == peer.policy {
        return Ok(());
    }
    let current_epoch = epoch(peer).to_owned();
    let undo = peer.own_host_undo.get_or_insert_with(|| Undo {
        epoch: current_epoch,
        undo_id: Uuid::new_v4(),
        applied_at: chrono::Utc::now().to_rfc3339(),
        fields: Fields::default(),
    });
    undo.fields.record(&peer.policy, &applied);
    advance_revision(peer)?;
    peer.policy = applied;
    Ok(())
}

pub(super) fn edit_policy(peer: &mut Peer, next: Policy) {
    if let Some(undo) = &mut peer.own_host_undo {
        undo.fields.mark_edited(&peer.policy, &next);
    }
    peer.policy = next;
}

pub(super) fn forget_project_export(peer: &mut Peer, project: &str) {
    if let Some(exports) = peer
        .own_host_undo
        .as_mut()
        .and_then(|undo| undo.fields.exports.as_mut())
    {
        exports
            .before
            .retain(|item| !matches!(item, Export::Project { project: id } if id == project));
    }
}

fn advance_revision(peer: &mut Peer) -> Result<()> {
    peer.policy_revision = peer
        .policy_revision
        .checked_add(1)
        .ok_or_else(|| Error::new("revision_exhausted", 409))?;
    Ok(())
}

impl Request {
    pub(super) fn parse(data: Value) -> Result<Self> {
        let request: Self =
            serde_json::from_value(data).map_err(|_| Error::new("invalid_request", 400))?;
        if !(1..=128).contains(&request.action_id.len())
            || !request
                .action_id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
        {
            return Err(Error::new("invalid_request", 400));
        }
        Ok(request)
    }
}

fn replay(peer: &Peer, request: &Request) -> Result<Option<Value>> {
    let receipt = peer.own_host_revert_receipt.as_ref().filter(|receipt| {
        eligible(peer)
            && receipt.request.epoch == epoch(peer)
            && receipt.request.action_id == request.action_id
    });
    match receipt {
        Some(receipt) if &receipt.request == request => Ok(Some(receipt.response.clone())),
        Some(_) => Err(Error::new("idempotency_conflict", 409)),
        None => Ok(None),
    }
}

pub(super) fn replay_from_store(
    store: &Store,
    id: &str,
    request: &Request,
) -> Result<Option<Value>> {
    replay(&store.get(id)?, request)
}

pub(super) fn revert(store: &Store, id: &str, request: Request) -> Result<(Value, bool)> {
    store.with(|state| {
        let peer = state
            .peers
            .get_mut(id)
            .ok_or_else(|| Error::new("peer_not_found", 404))?;
        if let Some(response) = replay(peer, &request)? {
            return Ok((response, false));
        }
        if epoch(peer) != request.epoch {
            let mut error = Error::new("owner_pair_epoch_changed", 409);
            error.details = json!({ "current": peer.owner_pair_epoch });
            return Err(error);
        }
        if peer
            .own_host_undo
            .as_ref()
            .is_some_and(|undo| undo.epoch == request.epoch && undo.undo_id != request.undo_id)
        {
            return Err(Error::new("own_host_undo_changed", 409));
        }
        clear_stale(peer);
        let undo = peer
            .own_host_undo
            .take()
            .ok_or_else(|| Error::new("own_host_undo_missing", 409))?;
        let fields = undo.fields.restore(&mut peer.policy);
        if fields.values().any(|status| *status == "restored") {
            advance_revision(peer)?;
        }
        let complete = fields.values().all(|status| *status != "kept");
        let mut receipt = Receipt {
            request,
            complete,
            restored_at: chrono::Utc::now().to_rfc3339(),
            response: Value::Null,
        };
        let mut view = peer.view();
        view["ownHostLastRevert"] = receipt.summary();
        let response = json!({
            "peer": view,
            "revert": { "epoch": receipt.request.epoch, "fields": fields, "complete": complete },
        });
        receipt.response = response.clone();
        peer.own_host_revert_receipt = Some(receipt);
        Ok((response, true))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::peers::policy;

    fn fixture() -> (Store, Peer) {
        let dir = std::env::temp_dir().join(format!("own-host-undo-{}", Uuid::new_v4()));
        let store = Store::at(dir);
        let mut peer = super::super::tests::peer();
        peer.enabled = true;
        peer.owner_pair_epoch = Some(Uuid::new_v4().to_string());
        peer.owner_pair_confirmed = true;
        peer.policy.inbound.asks = false;
        store
            .with(|state| {
                state.peers.insert(peer.peer_id.clone(), peer.clone());
                Ok(())
            })
            .unwrap();
        (store, peer)
    }

    fn request_for(peer: &Peer, action_id: &str) -> Request {
        let undo = peer.own_host_undo.as_ref().unwrap();
        Request {
            epoch: undo.epoch.clone(),
            undo_id: undo.undo_id,
            action_id: action_id.into(),
        }
    }

    #[test]
    fn owner_host_undo_is_not_created_when_the_preset_changes_nothing() {
        let (store, original) = fixture();
        let id = &original.peer_id;

        // The same policy can predate host-side undo or be set by hand.
        store
            .with(|state| {
                let peer = state.peers.get_mut(id).unwrap();
                peer.policy = peer.policy.own_host();
                Ok(())
            })
            .unwrap();
        let before = store.get(id).unwrap();
        assert_eq!(policy::apply_own_host(&store, id, false).unwrap(), before);
        assert_eq!(store.get(id).unwrap(), before);
        assert!(before.view()["ownHostUndo"].is_null());
        assert!(before.view()["ownHostLastRevert"].is_null());
    }

    #[test]
    fn owner_host_undo_preserves_originals_and_serializes_replays() {
        let (store, original) = fixture();
        let id = &original.peer_id;
        let applied = policy::apply_own_host(&store, id, false).unwrap();
        let input = request_for(&applied, "undo");
        let report = applied.view();
        assert_eq!(report["ownHostUndo"]["fields"].as_array().unwrap().len(), 6);
        assert!(report["ownHostUndo"].get("before").is_none());

        store
            .with(|state| {
                let peer = state.peers.get_mut(id).unwrap();
                let edited = peer.policy.patched(&json!({
                    "inbound": {"review":"never", "asksPerHour":42}
                }))?;
                edit_policy(peer, edited);
                peer.label = "Updated Label".into();
                Ok(())
            })
            .unwrap();
        let reapplied = policy::apply_own_host(&store, id, false).unwrap();
        assert_eq!(request_for(&reapplied, "undo"), input);
        store
            .with(|state| {
                let peer = state.peers.get_mut(id).unwrap();
                let edited = peer
                    .policy
                    .patched(&json!({"outbound":{"visibility":"none"}}))?;
                edit_policy(peer, edited);
                Ok(())
            })
            .unwrap();

        let reopened = Store::at(store.dir.clone());
        let (first, second) = std::thread::scope(|threads| {
            let first = threads.spawn(|| revert(&store, id, input.clone()).unwrap());
            let second = revert(&reopened, id, input.clone()).unwrap();
            (first.join().unwrap(), second)
        });
        assert_ne!(first.1, second.1);
        assert_eq!(first.0, second.0);
        assert_eq!(
            first.0["revert"],
            json!({
                "epoch":input.epoch, "complete":false,
                "fields":{"accept":"restored","assumedCaps":"restored","exports":"restored",
                    "review":"kept","tellWake":"restored","visibility":"already"}
            })
        );
        let restored = reopened.get(id).unwrap();
        assert_eq!(restored.label, "Updated Label");
        assert_eq!(restored.urls, original.urls);
        assert_eq!(restored.policy.inbound.asks_per_hour, 42);
        assert_eq!(restored.policy.inbound.review, Review::IfTargetWider);
        assert!(restored.own_host_undo.is_none());
        assert!(restored.view().get("ownHostRevertReceipt").is_none());
        let summary = &restored.view()["ownHostLastRevert"];
        assert_eq!(*summary, first.0["peer"]["ownHostLastRevert"]);
        assert_eq!(summary["epoch"], input.epoch);
        assert_eq!(summary["undoId"], input.undo_id.to_string());
        assert_eq!(summary["complete"], false);
        chrono::DateTime::parse_from_rfc3339(summary["restoredAt"].as_str().unwrap()).unwrap();
        let mut reused = input;
        reused.undo_id = Uuid::new_v4();
        assert_eq!(
            revert(&store, id, reused.clone()).unwrap_err().code,
            "idempotency_conflict"
        );
        reused.action_id = "new-id".into();
        assert_eq!(
            revert(&store, id, reused).unwrap_err().code,
            "own_host_undo_missing"
        );
    }

    #[test]
    fn owner_host_undo_rejects_an_old_record_and_pair_epoch() {
        let (store, original) = fixture();
        let id = &original.peer_id;
        let applied = policy::apply_own_host(&store, id, false).unwrap();
        let first = request_for(&applied, "first");
        revert(&store, id, first.clone()).unwrap();
        let next = policy::apply_own_host(&store, id, false).unwrap();
        let saved_next = store.get(id).unwrap();
        assert_eq!(
            saved_next.view()["ownHostLastRevert"]["undoId"],
            first.undo_id.to_string()
        );
        assert_eq!(saved_next.view()["ownHostLastRevert"]["complete"], true);
        assert_eq!(
            revert(&store, id, request_for(&next, "first"))
                .unwrap_err()
                .code,
            "idempotency_conflict"
        );
        let delayed = Request {
            action_id: "delayed".into(),
            ..first.clone()
        };
        assert_eq!(
            revert(&store, id, delayed).unwrap_err().code,
            "own_host_undo_changed"
        );
        assert_eq!(store.get(id).unwrap(), saved_next);

        let new_epoch = Uuid::new_v4().to_string();
        store
            .with(|state| {
                let peer = state.peers.get_mut(id).unwrap();
                peer.owner_pair_epoch = Some(new_epoch.clone());
                peer.policy = original.policy.clone();
                Ok(())
            })
            .unwrap();
        policy::apply_own_host(&store, id, false).unwrap();
        let saved_current = store.get(id).unwrap();
        assert!(saved_current.view()["ownHostLastRevert"].is_null());
        assert_eq!(saved_current.view()["ownHostUndo"]["epoch"], new_epoch);
        let error = revert(&store, id, first).unwrap_err();
        assert_eq!(error.code, "owner_pair_epoch_changed");
        assert_eq!(error.details["current"], new_epoch);
        assert_eq!(store.get(id).unwrap(), saved_current);
    }
}

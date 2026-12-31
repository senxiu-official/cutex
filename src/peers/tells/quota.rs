//! Only accepted tells consume the sender's rolling hour. The peer id is
//! the authenticated remote instance, never a label or a request field.
use super::{Error, Peer, Result, Store, WireTellV1};
use crate::peers::{self, store::State};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use chrono::{DateTime, SecondsFormat, Utc};
use ring::hmac;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::cmp::Reverse;
use std::collections::BTreeMap;

const HOUR: i64 = 3_600_000;
const ACTIVE_SENDERS: usize = 4096;

#[derive(Clone, Copy)]
enum Kind {
    Tell,
    Wake,
}

impl Kind {
    fn name(self) -> &'static str {
        match self {
            Self::Tell => "asksPerHour",
            Self::Wake => "tellWakesPerHour",
        }
    }

    fn limit(self, peer: &Peer) -> usize {
        match self {
            Self::Tell => peer.policy.inbound.asks_per_hour,
            Self::Wake => peer.policy.inbound.tell_wakes_per_hour,
        }
    }
}

#[derive(Default, Serialize, Deserialize)]
pub(super) struct Hourly(BTreeMap<String, BTreeMap<String, Vec<i64>>>);

impl Hourly {
    pub(super) fn release(&mut self, peer: &Peer, sender: &str, at: i64) {
        if let Some(times) = self
            .0
            .get_mut(&peer.peer_id)
            .and_then(|rows| rows.get_mut(sender))
        {
            if let Some(index) = times.iter().position(|stamp| *stamp == at) {
                times.swap_remove(index);
            }
        }
    }

    pub(super) fn prune_names(&self, names: &mut BTreeMap<String, BTreeMap<String, String>>) {
        names.retain(|id, rows| {
            let Some(senders) = self.0.get(id) else {
                return false;
            };
            rows.retain(|sender, _| senders.contains_key(sender));
            !rows.is_empty()
        });
    }

    pub(super) fn prune(&mut self, now: i64) {
        self.0.retain(|_, senders| {
            senders.retain(|_, times| {
                times.retain(|at| *at > now - HOUR);
                !times.is_empty()
            });
            !senders.is_empty()
        });
    }

    pub(super) fn record(&mut self, peer: &Peer, sender: &str, now: i64) {
        self.0
            .entry(peer.peer_id.clone())
            .or_default()
            .entry(sender.to_owned())
            .or_default()
            .push(now);
    }

    fn status(&self, peer: &Peer, sender: &str, now: i64) -> Value {
        self.usage(Kind::Tell, peer, sender, now)
    }

    pub(super) fn wake_limit(&self, peer: &Peer, sender: &str, now: i64) -> Option<Value> {
        let status = self.usage(Kind::Wake, peer, sender, now);
        (status["retryAfterSecs"] != 0).then_some(status)
    }

    fn usage(&self, kind: Kind, peer: &Peer, sender: &str, now: i64) -> Value {
        let limit = kind.limit(peer);
        let mut times = self
            .0
            .get(&peer.peer_id)
            .and_then(|senders| senders.get(sender))
            .into_iter()
            .flatten()
            .copied()
            .filter(|at| *at > now - HOUR)
            .collect::<Vec<_>>();
        let count = times.len();
        // Lowering the limit may require several timestamps to expire.
        let reset = if limit > 0 && count >= limit {
            let (_, at, _) = times.select_nth_unstable(count - limit);
            Some((*at).min(now) + HOUR)
        } else {
            None
        };
        let wait = reset.map_or(0, |at| (at - now + 999) / 1000);
        fields(
            kind,
            &peer.peer_id,
            sender,
            limit as u64,
            count as u64,
            wait as u64,
            reset.and_then(DateTime::<Utc>::from_timestamp_millis),
        )
    }

    pub(super) fn check(&self, peer: &Peer, sender: &str, now: i64) -> Result<()> {
        // Callers prune first under the receipts lock. Never displace a
        // live sender to admit another identity supplied by the same peer.
        if let Some(active) = self
            .0
            .get(&peer.peer_id)
            .filter(|active| active.len() >= ACTIVE_SENDERS && !active.contains_key(sender))
        {
            let first_free = active
                .values()
                .filter_map(|times| times.iter().max())
                .min()
                .copied()
                .unwrap_or(now)
                .min(now)
                + HOUR;
            if first_free > now {
                return Err(capacity_error(((first_free - now + 999) / 1000) as u64));
            }
        }
        let status = self.status(peer, sender, now);
        if status["retryAfterSecs"] != 0 {
            let mut error = Error::new("peer_rate_limited", 429);
            error.details = json!({"retryAfterSecs":status["retryAfterSecs"],"rateLimit":status});
            return Err(error);
        }
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
pub(super) struct Hold {
    digest: String,
    at: i64,
    wake: bool,
    downgrade: Option<Value>,
}

/// Atomically charge a tell and, if permitted, its wake. Callers prune
/// first and persist their recovery record in this same transaction.
pub(super) fn reserve(
    receipts: &mut super::Receipts,
    peer: &Peer,
    sender: &str,
    at: i64,
    wants_wake: bool,
) -> Result<Option<Value>> {
    receipts.hourly.check(peer, sender, at)?;
    let limit = if wants_wake {
        receipts.wake_hourly.wake_limit(peer, sender, at)
    } else {
        None
    };
    receipts.hourly.record(peer, sender, at);
    if wants_wake && limit.is_none() {
        receipts.wake_hourly.record(peer, sender, at);
    }
    Ok(limit)
}

pub(super) fn prune(receipts: &mut super::Receipts, now: i64) {
    receipts.hourly.prune(now);
    receipts.wake_hourly.prune(now);
    receipts.hourly.prune_names(&mut receipts.sender_names);
    receipts.contact_holds.retain(|_, holds| {
        holds.retain(|_, hold| hold.at > now - HOUR);
        !holds.is_empty()
    });
}

// One daemon owns this instance. Coalesce concurrent copies of a tell
// without keeping a mutex, file lock or transaction across stores.
pub(super) struct InFlight((String, String));
static ACTIVE: std::sync::Mutex<BTreeMap<(String, String), String>> =
    std::sync::Mutex::new(BTreeMap::new());

impl InFlight {
    pub(super) fn begin(peer: &Peer, request: &WireTellV1, digest: &str) -> Result<Self> {
        let key = (peer.peer_id.clone(), request.tell_id.clone());
        let mut active = ACTIVE.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(existing) = active.get(&key) {
            // A second URL can race a commit. 5xx preserves unknown outcome.
            return Err(if existing == digest {
                Error::new("receiptPending", 503)
            } else {
                Error::new("idempotency_conflict", 409)
            });
        }
        active.insert(key.clone(), digest.to_owned());
        Ok(Self(key))
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        ACTIVE
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.0);
    }
}

/// A PA inbox has its own atomic idempotency receipt. Reserve in the same
/// counters as normal tells, release the peer lock, then deliver. A retry
/// after a crash reconciles the hold with the committed PA receipt. Abandoned
/// holds age out with their original timestamps and never grant a new slot.
pub(in crate::peers) fn contact(
    store: &Store,
    peer: &Peer,
    request: &WireTellV1,
    wants_wake: bool,
    exempt: bool,
    prior: impl Fn() -> Result<Option<Value>>,
    deliver: impl FnOnce(Option<Value>) -> Result<Value>,
) -> Result<Value> {
    let sender = &request.requester.cutex_session_id;
    let digest = request.digest();
    let _active = InFlight::begin(peer, request, &digest)?;
    let prior_result = prior()?;
    if exempt && prior_result.is_none() {
        return deliver(None);
    }
    let result = if let Some(reply) = prior_result {
        Ok(reply)
    } else {
        let downgrade = super::with_receipts(store, |receipts| {
            let at = Utc::now().timestamp_millis();
            prune(receipts, at);
            let holds = receipts
                .contact_holds
                .entry(peer.peer_id.clone())
                .or_default();
            if let Some(hold) = holds.get(&request.tell_id) {
                if hold.digest != digest || (wants_wake && !hold.wake && hold.downgrade.is_none()) {
                    return Err(Error::new("idempotency_conflict", 409));
                }
                return Ok(super::ReceiptEdit::Read(hold.downgrade.clone()));
            }
            let downgrade = reserve(receipts, peer, sender, at, wants_wake)?;
            let wake = wants_wake && downgrade.is_none();
            receipts.contact_holds.entry(peer.peer_id.clone()).or_default().insert(
                request.tell_id.clone(),
                Hold {
                    at,
                    digest: digest.clone(),
                    wake,
                    downgrade: downgrade.clone(),
                },
            );
            Ok(super::ReceiptEdit::Commit(downgrade))
        })?;
        match deliver(downgrade) {
            Ok(reply) => Ok(reply),
            // A notification can fail after SQLite commit. Never release
            // either slot on an unknown outcome.
            Err(error) => prior()?.ok_or(error),
        }
    };
    super::with_receipts(store, |receipts| {
        let now = Utc::now().timestamp_millis();
        prune(receipts, now);
        let Some(hold) = receipts
            .contact_holds
            .get_mut(&peer.peer_id)
            .and_then(|rows| rows.remove(&request.tell_id))
        else {
            return Ok(super::ReceiptEdit::Commit(()));
        };
        if hold.digest != digest {
            return Err(Error::new("idempotency_conflict", 409));
        }
        if result.is_err() {
            receipts.hourly.release(peer, sender, hold.at);
        } else if let Some(name) = request
            .requester
            .name
            .as_deref()
            .map(peers::wire::sanitize_name)
            .filter(|name| !name.is_empty())
        {
            receipts
                .sender_names
                .entry(peer.peer_id.clone())
                .or_default()
                .insert(sender.clone(), name);
        }
        if hold.wake
            && !result
                .as_ref()
                .is_ok_and(|reply| reply["deliveryKind"] == "wake")
        {
            receipts.wake_hourly.release(peer, sender, hold.at);
        }
        prune(receipts, now);
        Ok(super::ReceiptEdit::Commit(()))
    })?;
    result
}

fn capacity_error(wait: u64) -> Error {
    let mut error = Error::new("peer_sender_capacity", 429);
    error.details = json!({
        "kind":"activeTellSenders", "limit":ACTIVE_SENDERS, "retryAfterSecs":wait,
        "detail":format!("The receiving host tracks up to {ACTIVE_SENDERS} active senders per peer. A slot may open in {wait} seconds.")
    });
    error
}

fn fields(
    kind: Kind,
    id: &str,
    sender: &str,
    limit: u64,
    count: u64,
    wait: u64,
    reset: Option<DateTime<Utc>>,
) -> Value {
    json!({
        "kind":kind.name(), "scope":"peerSender", "peerId":id, "senderSessionId":sender,
        "limit":limit, "count":count, "windowSecs":3600, "retryAfterSecs":wait,
        "resetAt":reset.map(|at| at.to_rfc3339_opts(SecondsFormat::Millis, true)),
        "settingsPath":format!("/v2/peers/{id}"), "settingsField":format!("policy.inbound.{}",kind.name())
    })
}

pub(in crate::peers) fn view(store: &Store, peer: &Peer, path: &str) -> Result<Value> {
    let invalid = || Error::new("invalid_request", 400);
    let query = path.split_once('?').map_or("", |(_, query)| query);
    // Atomic replacement gives a committed snapshot without serializing a
    // Management read behind bus delivery, creating a file or charging it.
    let receipts = super::read_receipts(store)?;
    let now = Utc::now().timestamp_millis();
    let usage = |sender: &str| {
        json!({
            "rateLimit":receipts.hourly.status(peer, sender, now),
            "wakeRateLimit":receipts.wake_hourly.usage(Kind::Wake, peer, sender, now)
        })
    };
    let mut after = None;
    if !query.is_empty() {
        let mut params = url::form_urlencoded::parse(query.as_bytes());
        let (key, value) = params.next().ok_or_else(invalid)?;
        if params.next().is_some() {
            return Err(invalid());
        }
        match key.as_ref() {
            "senderSessionId" if super::single_line_id(&value) => return Ok(usage(&value)),
            "cursor" if value.len() <= 1024 => {
                let bytes = URL_SAFE_NO_PAD
                    .decode(value.as_bytes())
                    .map_err(|_| invalid())?;
                let (host, count, id): (String, usize, String) =
                    serde_json::from_slice(&bytes).map_err(|_| invalid())?;
                if host != peer.peer_id || count == 0 || !super::single_line_id(&id) {
                    return Err(invalid());
                }
                after = Some((Reverse(count), id));
            }
            _ => return Err(invalid()),
        }
    }
    // Every metered wake also counts as a tell. Exempt deliveries leave
    // no entry. Names are presentation only, never evidence of identity.
    let mut senders = receipts
        .hourly
        .0
        .get(&peer.peer_id)
        .into_iter()
        .flatten()
        .filter_map(|(id, times)| {
            let count = times.iter().filter(|t| **t > now - HOUR).count();
            let key = (Reverse(count), id);
            (count > 0 && after.as_ref().is_none_or(|(n, last)| key > (*n, last))).then_some(key)
        })
        .collect::<Vec<_>>();
    senders.sort_unstable();
    const PAGE: usize = 200;
    let mut page = json!({"truncated":senders.len() > PAGE});
    if senders.len() > PAGE {
        let (Reverse(count), id) = senders[PAGE - 1];
        let cursor = serde_json::to_vec(&(&peer.peer_id, count, id)).expect("primitive cursor");
        page["nextCursor"] = json!(URL_SAFE_NO_PAD.encode(cursor));
    }
    let rows = senders
        .into_iter()
        .take(PAGE)
        .map(|(_, sender)| {
            let mut row = usage(sender);
            row["senderSessionId"] = json!(sender);
            row["senderName"] = json!(receipts
                .sender_names
                .get(&peer.peer_id)
                .and_then(|m| m.get(sender)));
            row
        })
        .collect::<Vec<_>>();
    page["rateLimits"] = Value::Array(rows);
    Ok(page)
}

// Keep only bounded protocol fields. Never follow a path, display text or
// copy arbitrary JSON supplied by the responding host.
pub(in crate::peers) fn remote(value: &Value) -> Option<Value> {
    if value["code"] == "peer_sender_capacity" {
        let wait = value["details"]["retryAfterSecs"].as_u64()?;
        return (value["details"]["kind"] == "activeTellSenders"
            && value["details"]["limit"] == ACTIVE_SENDERS
            && (1..=3600).contains(&wait))
        .then(|| capacity_error(wait).details);
    }
    let status = checked_remote(value.get("details")?, Kind::Tell)?;
    Some(json!({"retryAfterSecs":status["retryAfterSecs"],"rateLimit":status}))
}

pub(super) fn downgraded(response: &Value, caller: &str) -> Option<Value> {
    if response["reason"] != "rate_limited" || response["deliveryKind"] != "note" {
        return None;
    }
    let status = checked_remote(response, Kind::Wake)?;
    (status["senderSessionId"] == caller && status["peerId"] == peers::instance_id())
        .then_some(status)
}

fn checked_remote(value: &Value, kind: Kind) -> Option<Value> {
    let status = value.get(match kind {
        Kind::Tell => "rateLimit",
        Kind::Wake => "wakeRateLimit",
    })?;
    let sender = status["senderSessionId"].as_str()?;
    let id = status["peerId"].as_str()?;
    let limit = status["limit"].as_u64()?;
    let count = status["count"].as_u64()?;
    let wait = status["retryAfterSecs"].as_u64()?;
    let reset = DateTime::parse_from_rfc3339(status["resetAt"].as_str()?)
        .ok()?
        .with_timezone(&Utc);
    if status["kind"] != kind.name()
        || status["scope"] != "peerSender"
        || status["windowSecs"] != 3600
        || !peers::valid_id(id)
        || !super::single_line_id(sender)
        || !(1..=100_000).contains(&limit)
        || !(limit..=100_000).contains(&count)
        || !(1..=3600).contains(&wait)
        || value.get("retryAfterSecs")?.as_u64()? != wait
    {
        return None;
    }
    Some(fields(kind, id, sender, limit, count, wait, Some(reset)))
}

pub(super) fn describe_refusal(error: &mut Error, caller: &str) {
    if error.code != "peer_rate_limited" || error.status != 429 {
        return;
    }
    let status = &error.details["rateLimit"];
    if status["senderSessionId"] != caller || status["peerId"] != peers::instance_id() {
        if let Some(object) = error.details.as_object_mut() {
            object.remove("rateLimit");
        }
        return;
    }
    error.details["detail"] = json!(format!(
        "The receiving host limited your messages ({}/{} per hour). Retry in {} seconds. Adjust policy.inbound.asksPerHour on that host under {}.",
        status["count"], status["limit"], status["retryAfterSecs"], status["settingsPath"].as_str().unwrap_or_default()));
}

// Like PA owner decisions, use the reverse direction of a confirmed owner
// pair in addition to normal RPC authentication. The sender attests only to
// metering, never to an authorization role. Nothing comes from tool options.
fn transcript(
    request: &WireTellV1,
    source: &str,
    target: &str,
    epoch: &str,
    issued: i64,
) -> Vec<u8> {
    serde_json::to_vec(&(
        "cutex/peer-tell/quota/v2",
        source,
        target,
        epoch,
        issued,
        &request.tell_id,
        request.assistant_wake_depth,
        request.granted_contact_wake_depth,
        request.wake_chain_depth,
        request.digest(),
    ))
    .expect("string-only proof transcript")
}

fn privileged(sender: &str, owner_relay: bool) -> bool {
    if crate::agent_management::pending_forget::contains(sender) {
        return false;
    }
    crate::personal_assistants::communications::current_directors(sender)
        .is_ok_and(|seats| !seats.is_empty())
        || owner_relay
            && crate::personal_assistants::Store::bound_session_for_listing(sender)
                .is_ok_and(|row| row.enabled && row.session_id.as_deref() == Some(sender))
}

pub(in crate::peers) fn issue(
    store: &Store,
    peer: &Peer,
    request: &WireTellV1,
    owner_relay: bool,
) -> Option<Value> {
    attest(
        store,
        peer,
        &request.requester.cutex_session_id,
        owner_relay,
        |source, target, epoch, issued| transcript(request, source, target, epoch, issued),
    )
}

pub(in crate::peers) fn attest(
    store: &Store,
    peer: &Peer,
    sender: &str,
    owner_relay: bool,
    payload: impl FnOnce(&str, &str, &str, i64) -> Vec<u8>,
) -> Option<Value> {
    let epoch = peer.owner_pair_epoch.as_deref()?;
    let state = store.snapshot().ok()?;
    let current = state.peers.get(&peer.peer_id)?;
    if !peers::pa_scope::owner_pair_enabled(&state, current)
        || current.owner_pair_epoch != peer.owner_pair_epoch
        || !privileged(sender, owner_relay)
    {
        return None;
    }
    let issued = Utc::now().timestamp();
    let key = hmac::Key::new(hmac::HMAC_SHA256, current.inbound_token_sha256.as_bytes());
    let payload = payload(&peers::instance_id(), &peer.peer_id, epoch, issued);
    let tag = hmac::sign(&key, &payload);
    Some(json!({"issued":issued,"tag":URL_SAFE_NO_PAD.encode(tag.as_ref())}))
}

pub(super) fn verified(store: &Store, state: &State, peer: &Peer, request: &WireTellV1) -> bool {
    verify_attestation(
        store,
        state,
        peer,
        request.quota_proof.as_ref(),
        |source, target, epoch, issued| transcript(request, source, target, epoch, issued),
    )
}

pub(in crate::peers) fn verify_attestation(
    store: &Store,
    state: &State,
    peer: &Peer,
    proof: Option<&Value>,
    payload: impl FnOnce(&str, &str, &str, i64) -> Vec<u8>,
) -> bool {
    let Some(proof) = proof else {
        return false;
    };
    let Some(epoch) = peer.owner_pair_epoch.as_deref() else {
        return false;
    };
    let Some(current) = state.peers.get(&peer.peer_id) else {
        return false;
    };
    if !peers::pa_scope::owner_pair_enabled(state, current)
        || current.owner_pair_epoch != peer.owner_pair_epoch
    {
        return false;
    }
    let Some(issued) = proof["issued"].as_i64() else {
        return false;
    };
    if issued.abs_diff(Utc::now().timestamp()) > 60 {
        return false;
    }
    let Some(tag) = proof["tag"]
        .as_str()
        .filter(|s| s.len() == 43)
        .and_then(|s| URL_SAFE_NO_PAD.decode(s).ok())
    else {
        return false;
    };
    let Ok(secret) = store.secret(&peer.peer_id) else {
        return false;
    };
    let key = hmac::Key::new(hmac::HMAC_SHA256, peers::token::hash(&secret).as_bytes());
    let payload = payload(&peer.peer_id, &peers::instance_id(), epoch, issued);
    hmac::verify(&key, &payload, &tag).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::peers::tests::peer;

    #[test]
    fn granted_contacts_share_both_counters_and_recover_the_pa_action() {
        use std::cell::Cell;
        let home = crate::profiles::lifecycle::tests::TestHome::new();
        let store = Store::at(home.root().join("quota"));
        let mut source = peer();
        source.policy.inbound.asks_per_hour = 2;
        source.policy.inbound.tell_wakes_per_hour = 1;
        let request = |n| {
            serde_json::from_value::<WireTellV1>(json!({
                "tellId":format!("ptl-{n:032x}"),
                "requester":{"cutexSessionId":"member","name":"Member"},
                "target":"assistant","text":"hello","grantedContactWakeDepth":1
            }))
            .unwrap()
        };
        let view_usage = || view(&store, &source, "?senderSessionId=member").unwrap();
        let fresh = || Ok(None);
        let fail = |_| Err(Error::new("grantRevoked", 403));
        assert!(contact(&store, &source, &request(1), true, false, fresh, fail).is_err());
        assert_eq!(view_usage()["rateLimit"]["count"], 0);
        let delivered = json!({"deliveryKind":"wake","communicationId":"pc-test"});
        let begun = Cell::new(false);
        let ambiguous = || {
            if begun.get() {
                Err(Error::new("persistence_unavailable", 503))
            } else {
                Ok(None)
            }
        };
        let commit = |limit: Option<Value>| {
            assert!(limit.is_none());
            let file = std::fs::OpenOptions::new()
                .write(true)
                .open(store.dir.join("tell-receipts.lock"))
                .unwrap();
            fs2::FileExt::try_lock_exclusive(&file).unwrap();
            begun.set(true);
            Err(Error::new("outcome_unknown", 503))
        };
        assert!(contact(&store, &source, &request(2), true, false, ambiguous, commit).is_err());
        let prior = || Ok(Some(delivered.clone()));
        for _ in 0..2 {
            let replay = contact(&store, &source, &request(2), true, false, prior, |_| {
                panic!("duplicate")
            })
            .unwrap();
            assert_eq!(replay, delivered);
            assert_eq!(view_usage()["rateLimit"]["count"], 1);
            assert_eq!(view_usage()["wakeRateLimit"]["count"], 1);
        }
        let downgraded = contact(&store, &source, &request(3), true, false, fresh, |limit| {
            assert_eq!(limit.unwrap()["count"], 1);
            Ok(json!({"deliveryKind":"note"}))
        })
        .unwrap();
        assert_eq!(downgraded["deliveryKind"], "note");
        assert_eq!(view_usage()["wakeRateLimit"]["count"], 1);
        let denied = contact(
            &store,
            &source,
            &request(4),
            false,
            false,
            fresh,
            |_| panic!(),
        )
        .unwrap_err();
        assert_eq!(denied.code, "peer_rate_limited");
        contact(&store, &source, &request(5), true, true, fresh, |_| {
            Ok(delivered.clone())
        })
        .unwrap();
        assert_eq!(view_usage()["rateLimit"]["count"], 2);
    }

    #[test]
    fn sender_capacity_protects_live_records_but_releases_idle_sessions() {
        let mut ledger = Hourly::default();
        let source = peer();
        let now = 1_800_000_000_000;
        for n in 0..ACTIVE_SENDERS {
            ledger.record(&source, &n.to_string(), now);
        }
        ledger.record(&source, "0", now + 100);
        let error = ledger.check(&source, "new", now).unwrap_err();
        assert_eq!(error.code, "peer_sender_capacity");
        assert_eq!(remote(&error.value()).unwrap()["retryAfterSecs"], 3600);
        assert!(ledger.check(&source, "0", now).is_ok());
        assert!(ledger.check(&peer(), "new", now).is_ok());
        assert_eq!(ledger.status(&source, "0", now)["count"], 2);
        ledger.prune(now + HOUR);
        assert!(ledger.check(&source, "new", now + HOUR).is_ok());
        assert_eq!(ledger.status(&source, "0", now + HOUR)["count"], 1);
    }

    #[test]
    fn sender_quota_rolling_boundary_lower_limit_and_cache_eviction() {
        let mut quota = Hourly::default();
        let mut source = peer();
        let now = 1_800_000_000_000;
        let sender = "first";
        assert_eq!(source.policy.inbound.asks_per_hour, 60);
        for offset in [0, 1, 1001, 2001] {
            quota.record(&source, sender, now - HOUR + offset);
        }
        source.policy.inbound.asks_per_hour = 2;
        let status = quota.status(&source, sender, now);
        assert_eq!(status["count"], 3);
        assert_eq!(status["retryAfterSecs"], 2);
        assert_eq!(
            status["resetAt"],
            DateTime::from_timestamp_millis(now + 1001)
                .unwrap()
                .to_rfc3339_opts(SecondsFormat::Millis, true)
        );
        assert_eq!(
            quota.status(&source, sender, now + 1000)["retryAfterSecs"],
            1
        );
        assert!(quota.check(&source, sender, now + 1001).is_ok());
        assert!(quota.check(&source, "second", now).is_ok());
        assert!(quota.check(&peer(), sender, now).is_ok());
        quota.prune(now + 2001);
        assert!(quota.0.is_empty());
        for _ in 0..=super::super::RECEIPTS_PER_PEER {
            quota.record(&source, sender, now);
        }
        assert_eq!(
            quota.status(&source, sender, now)["count"],
            super::super::RECEIPTS_PER_PEER + 1
        );
        assert_eq!(quota.status(&source, sender, now + HOUR)["count"], 0);
    }

    #[test]
    fn sender_quota_trust_requires_current_pair_exact_tell_and_local_role() {
        use crate::management::instance::PEER_FIXTURE_ID;
        use crate::personal_assistants::{Config, Store as Assistants};
        let home = crate::profiles::lifecycle::tests::TestHome::new();
        let source = Store::at(home.root().join("a"));
        let destination = Store::at(home.root().join("b"));
        let mut a = peer();
        let mut b = peer();
        let epoch = uuid::Uuid::new_v4().to_string();
        for p in [&mut a, &mut b] {
            p.owner_pair_epoch = Some(epoch.clone());
            p.owner_pair_confirmed = true;
            p.negotiated_features.push(peers::pa_scope::FEATURE.into());
        }
        let send_token = peers::token::generate();
        let reverse_token = peers::token::generate();
        a.inbound_token_sha256 = peers::token::hash(&send_token);
        b.inbound_token_sha256 = peers::token::hash(&reverse_token);
        for store in [&source, &destination] {
            store
                .with(|state| {
                    state.settings.enabled = true;
                    Ok(())
                })
                .unwrap();
        }
        source.insert(b.clone(), &send_token).unwrap();
        destination.insert(a.clone(), &reverse_token).unwrap();
        let state = destination.snapshot().unwrap();
        let sender = format!("cutex.{}", uuid::Uuid::new_v4());
        let mut request: WireTellV1 = serde_json::from_value(json!({
            "tellId":"ptl-00000000000000000000000000000000",
            "requester":{"cutexSessionId":sender,"name":"Director","role":"owner"},
            "target":"recipient","text":"Sent for the owner","ownerSource":{"turnId":"fake"}
        }))
        .unwrap();
        struct Restore(Option<String>);
        impl Drop for Restore {
            fn drop(&mut self) {
                PEER_FIXTURE_ID.with(|s| s.replace(self.0.take()));
            }
        }
        let _restore = Restore(PEER_FIXTURE_ID.with(|id| id.replace(Some(a.peer_id.clone()))));
        assert!(issue(&source, &b, &request, false).is_none());
        assert!(issue(&source, &b, &request, true).is_none());
        let store = Assistants::open_default().unwrap();
        let row = store
            .begin(
                "owner",
                "bind",
                Config {
                    name: "pa".into(),
                    profile: "test".into(),
                    home_instance_id: a.peer_id.clone(),
                    project_ids: Default::default(),
                },
                |_| Ok(()),
            )
            .unwrap();
        store.bind(&row.id, &sender).unwrap();
        assert!(issue(&source, &b, &request, false).is_none());
        request.quota_proof = Some(issue(&source, &b, &request, true).unwrap());
        PEER_FIXTURE_ID.with(|id| id.replace(Some(b.peer_id.clone())));
        assert!(verified(&destination, &state, &a, &request));
        for field in ["target", "tellId", "text", "requester"] {
            let mut wire = json!(request);
            wire[field] = if field == "requester" {
                json!({"cutexSessionId":"another"})
            } else {
                json!("changed")
            };
            assert!(!verified(
                &destination,
                &state,
                &a,
                &serde_json::from_value(wire).unwrap()
            ));
        }
        let mut revoked = state.clone();
        revoked
            .peers
            .get_mut(&a.peer_id)
            .unwrap()
            .owner_pair_confirmed = false;
        assert!(!verified(&destination, &revoked, &a, &request));
        request.quota_proof.as_mut().unwrap()["issued"] = json!(Utc::now().timestamp() - 61);
        assert!(!verified(&destination, &state, &a, &request));
        PEER_FIXTURE_ID.with(|id| id.replace(Some(a.peer_id.clone())));
        let director = format!("cutex.{}", uuid::Uuid::new_v4());
        let roster = crate::agent_management::AgentManagementStore::open_default().unwrap();
        {
            let _guard = roster.lock_mutations().unwrap();
            roster
                .with_state(true, |mut state| {
                    let project =
                        crate::agent_management::ProjectId::new("quota".to_owned()).unwrap();
                    state.projects.insert(project,serde_json::from_value(json!({
                    "project_id":"quota","authorized_director_session":director,"authority_epoch":1,
                    "updated_at":"2026-12-22T00:00:00Z"
                })).unwrap());
                    Ok((state, (), true))
                })
                .unwrap();
        }
        request.requester.cutex_session_id = director.clone();
        assert!(issue(&source, &b, &request, false).is_some());
        crate::agent_management::pending_forget::mark(&director).unwrap();
        assert!(issue(&source, &b, &request, false).is_none());
    }
}

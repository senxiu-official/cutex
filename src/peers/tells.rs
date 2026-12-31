//! Cross-host `agent_tell`: an FYI note to an exported agent on a paired host.
//!
//! Sending is synchronous (`POST /peer/v1/tells`), so a refusal writes nothing
//! locally. The receiver authenticates the peer, applies the same target
//! validation and policy as incoming asks (exports, `inbound.accept`), dedupes
//! by the sender's tell ID and enqueues an ordinary passive note on its local
//! Agent Bus (`agent_bus::peer_tell`). Receipts live in
//! `runtime/peers/tell-receipts.json`, created on first use; older binaries
//! ignore the file.
//!
//! Cross-host wake (`tells.v2`, cutex-desktop
//! docs/research/peer-tell-wake-20261019.md §10): `wake:true` travels as
//! schemaVersion 2, only to a peer that negotiated `tells.v2`. The receiver
//! refuses it (403 `wake_not_allowed`, nothing delivered or stored) unless
//! the peer's `inbound.tellWake` is on, the target is enabled and the peer's
//! review setting does not require review for it; beyond
//! a sender's `inbound.tellWakesPerHour` it delivers a note (`wakeDowngraded`,
//! `rate_limited`). No hop or cooldown control.
use super::{store::Peer, store::Store, Error, Result};
use super::receipt::{CrossHost, DeliveryState, Direction};
use crate::asks::{store::AskError, tools::ToolContext};
use fs2::FileExt;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;

mod ordinary;
pub(super) mod quota;

/// Optional hello feature: advertised, never required by `validate_hello`.
pub const FEATURE: &str = "tells.v1";
/// Optional hello feature: this host accepts `wake:true` (schemaVersion 2).
pub const FEATURE_V2: &str = "tells.v2";
pub const ROUTE: &str = "/peer/v1/tells";
pub const TEXT_MAX: usize = 16 * 1024;
pub const UNSUPPORTED_DETAIL: &str = "peer host does not support cross-host tells (upgrade it)";
pub const WAKE_UNSUPPORTED_DETAIL: &str = "the other host's version does not support cross-host wake (upgrade it); send a note (wake=false) or use agent_delegate";
const RECEIPT_DAYS: i64 = 7;
const RECEIPTS_PER_PEER: usize = 2000;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WireTellRequesterV1 {
    pub cutex_session_id: String,
    #[serde(default)]
    pub name: Option<String>,
}

/// Unknown fields are ignored (additive evolution); semantics that an older
/// receiver must not drop silently need a new feature: `wake` is sent only
/// with schemaVersion 2 (`tells.v2`), which an older receiver refuses.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WireTellV1 {
    #[serde(default = "one")]
    pub schema_version: u32,
    pub tell_id: String,
    pub requester: WireTellRequesterV1,
    pub target: String,
    pub text: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub wake: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) assistant_wake_depth: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) granted_contact_wake_depth: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) wake_chain_depth: Option<u32>,
    // Additive, never used to authorize a target or a wake. An old peer or
    // an unrecognised proof still receives ordinary metered delivery.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    quota_proof: Option<Value>,
}
fn one() -> u32 {
    1
}

fn valid_tell_id(id: &str) -> bool {
    id.strip_prefix("ptl-")
        .is_some_and(|v| v.len() == 32 && v.bytes().all(|b| b.is_ascii_hexdigit()))
}

fn single_line_id(value: &str) -> bool {
    !value.is_empty() && value.len() <= 128 && !value.chars().any(char::is_control)
}

impl WireTellV1 {
    /// Dedupe digest. A wake adds `wake` (a note's digest is unchanged, so
    /// receipts of older notes still match): a note and a wake with the
    /// same tell ID conflict.
    fn digest(&self) -> String {
        let mut value = json!({"requester":{"cutexSessionId":self.requester.cutex_session_id,"name":self.requester.name},"target":self.target,"text":self.text});
        if self.wake {
            value["wake"] = json!(true);
        }
        crate::asks::sha256_hex(value.to_string().as_bytes())
    }
}

/// Whether the peer negotiated cross-host wake (`agent_list`
/// `otherHosts[].tellWake`; the sender sends `wake:true` only then).
pub fn supports_wake(peer: &Peer) -> bool {
    peer.negotiated_features.iter().any(|f| f == FEATURE_V2)
}

/// Why a cross-host wake from `peer` to `agent` is refused, if it is: the
/// peer's `inbound.tellWake` is off, the target takes no agent input, or
/// the peer's review setting requires review for it (`ifTargetWider` uses
/// the target's capabilities from `target_caps`; unknown = review).
pub(crate) fn wake_refusal(
    peer: &Peer,
    agent: &crate::asks::directory::AgentInfo,
    target_caps: impl FnOnce() -> Option<super::policy::Caps>,
) -> Option<&'static str> {
    if !peer.policy.inbound.tell_wake {
        return Some("policy");
    }
    if agent.archived || !agent.agent_enabled {
        return Some("agent_disabled");
    }
    let review = match peer.policy.inbound.review {
        super::policy::Review::Always => true,
        super::policy::Review::Never => false,
        super::policy::Review::IfTargetWider => {
            target_caps().is_none_or(|caps| peer.policy.needs_review(&caps))
        }
    };
    review.then_some("review")
}

pub(crate) fn production_target_caps(target: &str) -> Option<super::policy::Caps> {
    crate::asks::gate::GateInputs::load(None, target)
        .ok()
        .map(|inputs| super::policy::Caps::from(&inputs.target.caps))
}

/// One local bus enqueue (injected for tests).
pub struct Delivery<'a> {
    pub target: &'a str,
    pub text: &'a str,
    pub facts: &'a crate::agent_bus::peer_tell::PeerTellFacts,
    pub message_id: &'a str,
    /// A permitted wake: `after_turn`, control type `cutex.peer.tell.v2`.
    pub wake: bool,
}

/// Production delivery: the local Agent Bus send path.
pub fn bus_delivery(delivery: &Delivery<'_>) -> Result<String> {
    let config = crate::config::store::load_codez_config();
    let sent = crate::agent_bus::client::send_peer_tell(
        &config,
        delivery.target,
        delivery.text,
        delivery.facts,
        delivery.message_id,
        delivery.wake,
    )
    .map_err(|_| Error::new("bus_unavailable", 503))?;
    if sent.get("ok").and_then(Value::as_bool) == Some(false) {
        return Err(Error::new("bus_unavailable", 503));
    }
    Ok(sent["id"]
        .as_str()
        .unwrap_or(delivery.message_id)
        .to_string())
}

#[derive(Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Receipts {
    #[serde(default)]
    peers: BTreeMap<String, BTreeMap<String, Receipt>>,
    // Commit evidence and full replies change in the same atomic publication.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    ordinary_commits: BTreeMap<String, BTreeMap<String, ordinary::CommitProof>>,
    // The bounded replay cache can evict a receipt well before an hour.
    // Keep accounting separate, but commit both with one atomic replacement.
    #[serde(default)]
    hourly: quota::Hourly,
    #[serde(default)]
    wake_hourly: quota::Hourly,
    #[serde(default)]
    sender_names: BTreeMap<String, BTreeMap<String, String>>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    contact_holds: BTreeMap<String, BTreeMap<String, quota::Hold>>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    ordinary_holds: BTreeMap<String, BTreeMap<String, ordinary::Pending>>,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Receipt {
    digest: String,
    at: String,
    response: Value,
}

fn read_receipts(store: &Store) -> Result<Receipts> {
    match std::fs::read(store.dir.join("tell-receipts.json")) {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map_err(|_| Error::new("persistence_unavailable", 503)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Receipts::default()),
        Err(_) => Err(Error::new("persistence_unavailable", 503)),
    }
}

enum ReceiptEdit<T> {
    Read(T),
    Commit(T),
}

fn receipt_file(path: &std::path::Path) -> std::io::Result<Option<std::fs::File>> {
    match std::fs::File::open(path) {
        Ok(file) => Ok(Some(file)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

// All writers publish by replacement. Pin the original until validation so
// a removed inode cannot be recycled, even across multiple intervening writes.
fn unchanged(
    original: Option<std::fs::File>,
    current: Option<std::fs::File>,
) -> std::io::Result<bool> {
    match (original, current) {
        (Some(a), Some(b)) => {
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                let (left, right) = (a.metadata()?, b.metadata()?);
                Ok((left.dev(), left.ino()) == (right.dev(), right.ino()))
            }
            #[cfg(windows)]
            {
                // ReFS needs the full 128-bit ID, not a legacy file index.
                use crate::platform::private_fs::identity;
                let left = identity(&a).map_err(std::io::Error::other)?;
                let right = identity(&b).map_err(std::io::Error::other)?;
                Ok(left == right)
            }
            #[cfg(not(any(unix, windows)))]
            {
                Ok(same_file::Handle::from_file(a)? == same_file::Handle::from_file(b)?)
            }
        }
        (None, None) => Ok(true),
        _ => Ok(false),
    }
}

// Only replayable in-memory edits belong here. Delivery, policy checks and
// cross-store lookups must remain outside the optimistic retry loop.
fn with_receipts<T>(
    store: &Store,
    edit: impl Fn(&mut Receipts) -> Result<ReceiptEdit<T>>,
) -> Result<T> {
    use crate::platform::lock_accounting::runtime::Wait;
    use std::io::Read;
    crate::management::client_tokens::ensure_private_dir(&store.dir)?;
    let path = store.dir.join("tell-receipts.json");
    for _ in 0..16 {
        let mut original = receipt_file(&path)?;
        let mut receipts = if let Some(file) = &mut original {
            let mut bytes = Vec::new();
            file.read_to_end(&mut bytes)?;
            serde_json::from_slice(&bytes).map_err(|_| Error::new("persistence_unavailable", 503))?
        } else {
            Receipts::default()
        };
        let result = match edit(&mut receipts)? {
            ReceiptEdit::Read(result) => return Ok(result),
            ReceiptEdit::Commit(result) => result,
        };
        let bytes = serde_json::to_vec(&receipts)
            .map_err(|_| Error::new("persistence_unavailable", 503))?;
        drop(receipts);
        let lock = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(store.dir.join("tell-receipts.lock"))?;
        let mut publication = None;
        // The private temp file is written and synced before this callback.
        // Hold the same cross-process lock through rename and directory sync.
        let committed = crate::config::atomic::write_private_bytes_if_current(&path, &bytes, || {
            let wait = Wait::start();
            lock.lock_exclusive()?;
            publication = Some(wait.guard(lock, "peer_tell_receipts"));
            Ok(unchanged(original, receipt_file(&path)?)?)
        });
        drop(publication);
        if committed? {
            return Ok(result);
        }
    }
    // Heavy contention may have raced a successful delivery. Preserve the
    // pending hold for recovery and keep the sender's outcome uncertain.
    Err(Error::new("receiptPending", 503))
}

/// Handle `POST /peer/v1/tells` from an authenticated peer.
pub fn receive(
    store: &Store,
    peer: &Peer,
    data: Value,
    deliver: &dyn Fn(&Delivery<'_>) -> Result<String>,
) -> Result<Value> {
    receive_with(store, peer, data, deliver, &production_target_caps)
}

pub(crate) fn receive_with(
    store: &Store,
    peer: &Peer,
    data: Value,
    deliver: &dyn Fn(&Delivery<'_>) -> Result<String>,
    target_caps: &dyn Fn(&str) -> Option<super::policy::Caps>,
) -> Result<Value> {
    receive_checked(store,peer,data,deliver,target_caps,None)
}

pub(crate) fn receive_granted(store:&Store,peer:&Peer,data:Value,grant:String)->Result<Value>{
    receive_checked(store,peer,data,&bus_delivery,&production_target_caps,Some(Contact::Mention(grant)))
}

enum Contact {
    Mention(String),
    Member(super::pa_members::Proof),
    Reply(super::pa_members::Reply),
}

pub(super) fn receive_member(store: &Store, peer: &Peer, data: Value) -> Result<Value> {
    receive_member_with(store, peer, data, &bus_delivery, &production_target_caps)
}

pub(super) fn receive_member_with(
    store: &Store, peer: &Peer, data: Value, deliver: &dyn Fn(&Delivery<'_>) -> Result<String>,
    target_caps: &dyn Fn(&str) -> Option<super::policy::Caps>,
) -> Result<Value> {
    let contact = match (data.get("proof"), data.get("reply")) {
        (Some(proof), None) => Contact::Member(serde_json::from_value(proof.clone()).map_err(|_| Error::new("invalid_request", 400))?),
        (None, Some(reply)) => Contact::Reply(serde_json::from_value(reply.clone()).map_err(|_| Error::new("invalid_request", 400))?),
        _ => return Err(Error::new("invalid_request", 400)),
    };
    receive_checked(store, peer, data["request"].clone(), deliver, target_caps, Some(contact))
}

fn receive_checked(store:&Store,peer:&Peer,data:Value,deliver:&dyn Fn(&Delivery<'_>)->Result<String>,
    target_caps:&dyn Fn(&str)->Option<super::policy::Caps>,contact:Option<Contact>)->Result<Value>{
    let request: WireTellV1 =
        serde_json::from_value(data).map_err(|_| Error::new("peer_protocol_error", 400))?;
    // v1 is a note; v2 (`tells.v2`) may carry `wake`.
    match (request.schema_version, request.wake) {
        (1, false) | (2, _) => {}
        _ => return Err(Error::new("peer_protocol_error", 400)),
    }
    if !valid_tell_id(&request.tell_id)
        || request.text.trim().is_empty()
        || request.text.len() > TEXT_MAX
        || !single_line_id(&request.requester.cutex_session_id)
        || !single_line_id(&request.target)
        || request
            .requester
            .name
            .as_ref()
            .is_some_and(|n| n.len() > 128)
    {
        return Err(Error::new("invalid_request", 400));
    }
    let state = store.snapshot()?;
    if !state.settings.enabled {
        return Err(Error::new("peer_unavailable", 409));
    }
    let (grant, member, reply) = match contact {
        Some(Contact::Mention(grant)) => (Some(grant), None, None),
        Some(Contact::Member(member)) => (None, Some(member), None),
        Some(Contact::Reply(reply)) => (None, None, Some(reply)),
        None => (None, None, None),
    };
    let proof = grant.map(|grant_id| crate::mention_grants::peer_contact::Proof {
        grant_id, kind: crate::mention_grants::peer_contact::Kind::Message, operation_id: request.tell_id.clone(),
        sender: request.requester.cutex_session_id.clone(), target: request.target.clone(), digest: request.digest(),
    });
    let wake_depth_supported = peer.negotiated_features.iter()
        .any(|f| f == crate::personal_assistants::message_wake::FEATURE);
    let contact_wakes = wake_depth_supported && super::pa_scope::owner_pair_enabled(&state, peer);
    // Dedicated PA admission requires a current owner contact grant. Other
    // tells retain their regular export visibility and recipient checks.
    let is_assistant = crate::personal_assistants::boundaries::is_assistant_session(&request.target)
        .map_err(|_| Error::new("persistence_unavailable", 503))?;
    if let Some(reply) = &reply {
        if !is_assistant || !contact_wakes || reply.proof.sender != request.target
            || reply.proof.target != request.requester.cutex_session_id {
            return Err(Error::new("project_outside_scope", 403));
        }
        let revision = reply.admit(store, peer)?;
        return receive_assistant_contact(store, peer, &request, AssistantContact::Reply(reply, revision), target_caps, quota::verified(store, &state, peer, &request));
    }
    if is_assistant && contact_wakes {
        if let Some(proof) = &proof {
            crate::mention_grants::peer_contact::inbound(peer, proof).map_err(crate::mention_grants::peer_contact::error)?;
            return receive_assistant_contact(store, peer, &request, AssistantContact::Grant(proof), target_caps, quota::verified(store, &state, peer, &request));
        }
    }
    super::asks::validate_inbound(peer, &request.target)?;
    if is_assistant {
        return Err(Error::new(crate::personal_assistants::boundaries::REQUEST_REQUIRED, 403));
    }
    let assistant_depth = request.assistant_wake_depth.filter(|_| contact_wakes).map(|depth| depth.max(1));
    let ordinary_depth = request.wake_chain_depth.filter(|depth| wake_depth_supported && *depth > 0);
    let mut assistant_wake = assistant_depth.is_some();
    if request.wake || assistant_wake {
        let directory = crate::asks::directory::Directory::load()
            .map_err(|_| Error::new("persistence_unavailable", 503))?;
        let agent = directory
            .get(&request.target)
            .ok_or_else(|| Error::new("recipient_outside_boundary", 403))?;
        if let Some(reason) = wake_refusal(peer, agent, || target_caps(&request.target)) {
            if request.wake {
                let mut e = Error::new("wake_not_allowed", 403);
                e.details = json!({"reason":reason});
                return Err(e);
            }
            assistant_wake = false;
        }
    }
    let digest = request.digest();
    if let Some(proof)=&proof {
        crate::mention_grants::peer_contact::inbound(peer,proof).map_err(crate::mention_grants::peer_contact::error)?;
    }
    if let Some(member) = &member {
        if member.sender != request.requester.cutex_session_id || member.target != request.target {
            return Err(Error::new("project_outside_scope", 403));
        }
        member.inbound(peer)?;
    }
    // A PA's permission to contact a member does not attest an owner relay.
    let exempt = quota::verified(store, &state, peer, &request);
    let _active = quota::InFlight::begin(peer, &request, &digest)?;
    let ordinary_wake = request.wake && assistant_depth.is_none();
    let loop_guard = ordinary_wake && ordinary_depth.is_some_and(|depth|
        crate::config::agent_bus::current().wake_chain_limit.is_some_and(|limit| depth > limit));
    let tell = ordinary::Tell {
        store, peer, request: &request, digest: &digest, exempt,
        wants_wake: ordinary_wake || assistant_wake, loop_guard,
    };
    let message_id = format!(
        "{}{}",
        crate::agent_bus::peer_tell::MESSAGE_ID_PREFIX,
        crate::asks::sha256_hex(
            format!("{}\u{1f}{}", peer.peer_id, request.tell_id).as_bytes()
        )
        .get(..32)
        .unwrap_or_default()
    );
    use ordinary::Admission;
    let mut admission = tell.admit(None)?;
    let (hold, prior) = loop {
        match admission {
            Admission::Replay(response) => return Ok(response),
            Admission::Deliver(hold) => break (hold, None),
            Admission::Recover(hold) => {
                if let Some(id) = tell.prior(&message_id, &hold)? {
                    break (hold, Some(id));
                }
                admission = tell.admit(Some(&hold))?;
            }
        }
    };

    let wake = hold.wake;
    let wake_limit = &hold.wake_limit;
    use crate::agent_bus::model::{WAKE_DOWNGRADE_LOOP_GUARD, WAKE_DOWNGRADE_RATE_LIMITED};
    let downgrade = if hold.loop_guard {
        Some((WAKE_DOWNGRADE_LOOP_GUARD, "wake_chain_limit"))
    } else {
        wake_limit.is_some().then_some((WAKE_DOWNGRADE_RATE_LIMITED, WAKE_DOWNGRADE_RATE_LIMITED))
    };
    use crate::agent_bus::peer_tell::ContactProof;
    let facts = crate::agent_bus::peer_tell::PeerTellFacts {
        grant_proof: proof.clone().map(ContactProof::Mention).or_else(|| member.clone().map(|member|
            ContactProof::Assistant { member, operation: request.tell_id.clone() })),
        peer_id: peer.peer_id.clone(),
        host: peer.label.clone(),
        sender_id: request.requester.cutex_session_id.clone(),
        sender_name: request
            .requester
            .name
            .as_deref()
            .map(super::wire::sanitize_name)
            .filter(|n| !n.is_empty()),
        tell_id: request.tell_id.clone(),
        contact_wake_depth: assistant_depth.or(ordinary_depth).filter(|_| wake),
        wake_downgraded: downgrade.map(|(code, _)| code.to_string()),
    };
    let presence = crate::asks::store::AskStore::open_default()
        .ok()
        .and_then(|s| s.snapshot().ok())
        .and_then(|s| s.presence.get(&request.target).cloned())
        .unwrap_or_default();
    let recipient_state = match (presence.online, presence.busy) {
        (false, _) => "offline",
        (true, true) => "busy",
        (true, false) => "idle",
    };
    // Recheck authority outside the receipt transaction, including on a
    // retry. Neither a pending hold nor a directory name grants access.
    let recheck = || {
        let directory = crate::asks::directory::Directory::load()
            .map_err(|_| Error::new("persistence_unavailable", 503))?;
        let target = directory.get(&request.target)
            .ok_or_else(|| Error::new("recipient_outside_boundary", 403))?;
        if wake {
            if let Some(reason) = wake_refusal(peer, target, || target_caps(&request.target)) {
                let mut error = Error::new("wake_not_allowed", 403);
                error.details = json!({"reason":reason});
                return Err(error);
            }
        }
        let current = store.snapshot()?;
        let fresh = match current.peers.get(&peer.peer_id) {
            Some(fresh) => fresh,
            // Isolated receiver fixtures inject an unpaired, synthetic peer.
            #[cfg(test)]
            None if peer.inbound_token_sha256.is_empty() && !state.peers.contains_key(&peer.peer_id) => peer,
            None => return Err(Error::new("peer_unavailable", 409)),
        };
        if !current.settings.enabled || !fresh.enabled || fresh.pending_until.is_some()
            || fresh.status == "removedByPeer" || fresh.policy_revision != peer.policy_revision
            || fresh.user_id != peer.user_id || fresh.inbound_token_sha256 != peer.inbound_token_sha256
            || fresh.owner_pair_epoch != peer.owner_pair_epoch
            || fresh.owner_pair_confirmed != peer.owner_pair_confirmed
            || (assistant_depth.is_some() && !super::pa_scope::owner_pair_enabled(&current, fresh))
            || (exempt && !quota::verified(store, &current, fresh, &request))
        {
            return Err(Error::new("peer_unavailable", 409));
        }
        super::asks::validate_inbound(peer, &request.target)?;
        if crate::personal_assistants::boundaries::is_assistant_session(&request.target)
            .map_err(|_| Error::new("persistence_unavailable", 503))? {
            return Err(Error::new(crate::personal_assistants::boundaries::REQUEST_REQUIRED, 403));
        }
        if let Some(proof) = &proof {
            crate::mention_grants::peer_contact::recheck_inbound(peer, proof)
                .map_err(crate::mention_grants::peer_contact::error)?;
        }
        if let Some(member) = &member { member.recheck(peer)?; }
        Ok(target.clone())
    };
    let target = match recheck() {
        Ok(target) => target,
        Err(error) => {
            if prior.is_none() { tell.finish(&hold, None, None)?; }
            return Err(error);
        }
    };
    let recovered = prior.is_some();
    let bus_id = match prior {
        Some(id) => id,
        None => match deliver(&Delivery {
            target: &request.target, text: &request.text, facts: &facts, message_id: &message_id, wake,
        }) {
            Ok(id) => id,
            Err(error) => match tell.prior(&message_id, &hold)? {
                Some(id) => id,
                None => {
                    tell.finish(&hold, None, None)?;
                    return Err(error);
                }
            },
        },
    };
    let mut response = json!({
        "schemaVersion": request.schema_version,
        "tellId": request.tell_id,
        "messageId": bus_id,
        "deliveryKind": if wake { "wake" } else { "note" },
        "recipientState": recipient_state,
        "target": {"cutexSessionId": target.cutex_session_id, "name": target.name.as_deref().map(super::wire::sanitize_name)},
    });
    if crate::personal_assistants::communications::peer::pair_supports(store,peer) {
        if let Ok(directors) = crate::personal_assistants::communications::current_directors(&request.target) {
            if !directors.is_empty() {
                response["assistantDirectorSeats"] = json!(directors);
            }
        }
    }
    if wake && recipient_state == "busy" { response["busyWake"] = crate::asks::tell_busy_detail::policy_hint(&target.cutex_session_id); }
    if let Some((code, reason)) = downgrade {
        response["wakeDowngraded"] = json!(true);
        response["wakeDowngradedReason"] = json!(code);
        response["reason"] = json!(reason);
    }
    if let Some(status) = wake_limit {
        response["retryAfterSecs"] = status["retryAfterSecs"].clone();
        response["wakeRateLimit"] = status.clone();
    }
    tell.finish(&hold, Some(&response), facts.sender_name.as_ref())?;
    if recovered { response["deduplicated"] = json!(true); }
    Ok(response)
}

enum AssistantContact<'a> {
    Grant(&'a crate::mention_grants::peer_contact::Proof),
    Reply(&'a super::pa_members::Reply, u64),
}

fn receive_assistant_contact(
    peers: &Store,
    peer: &Peer,
    request: &WireTellV1,
    contact: AssistantContact<'_>,
    target_caps: &dyn Fn(&str) -> Option<super::policy::Caps>,
    exempt: bool,
) -> Result<Value> {
    use crate::mention_grants::peer_contact;
    use crate::personal_assistants::{communications, Store as PaStore};
    let directory = crate::asks::directory::Directory::load()
        .map_err(|_| Error::new("persistence_unavailable", 503))?;
    let agent = directory.get(&request.target).ok_or_else(|| Error::new("recipient_outside_boundary", 403))?;
    let wake = request.granted_contact_wake_depth
        .or_else(|| request.wake.then_some(1))
        .filter(|depth| *depth > 0);
    let depth = if wake_refusal(peer, agent, || target_caps(&request.target)).is_none() { wake } else { None };
    let store = PaStore::open_default()?;
    let input = |wake_rate_limit| communications::GrantedTell {
        host: &peer.peer_id,
        sender: &request.requester.cutex_session_id,
        name: request.requester.name.as_deref(),
        target: &request.target,
        action: &request.tell_id,
        text: &request.text,
        wake: Some(request.wake),
        depth,
        pair_epoch: peer.owner_pair_epoch.as_deref(),
        wake_rate_limit,
    };
    let map_error = |error: anyhow::Error| {
        if let Some(fault) = error.downcast_ref::<crate::personal_assistants::Fault>() {
            Error::new(fault.0, 403)
        } else {
            peer_contact::error(error)
        }
    };
    let prior = || communications::prior_granted_tell(
        &store, &peer.peer_id, &request.requester.cutex_session_id, &request.target,
        &request.tell_id, &request.text, request.wake,
    ).map_err(map_error);
    let deliver = |limit| match contact {
        AssistantContact::Reply(reply, revision) =>
            communications::peer_member_reply(&store, input(limit), revision, &reply.proof.project),
        AssistantContact::Grant(proof) => communications::granted_tell(&store, input(limit), || {
            peer_contact::recheck_inbound(peer, proof)?;
            Ok(proof.grant_id.clone())
        }),
    }.map_err(map_error);
    let mut receipt = quota::contact(peers, peer, request, depth.is_some(), exempt, prior, deliver)?;
    receipt["schemaVersion"] = json!(request.schema_version);
    receipt["tellId"] = json!(request.tell_id);
    receipt["messageId"] = receipt["communicationId"].clone();
    receipt["target"] = json!({"cutexSessionId":request.target,"name":receipt["name"]});
    Ok(receipt)
}

fn unsupported(detail: &str) -> AskError {
    AskError::new("remote_unsupported", detail)
}

/// Arguments of a cross-host `agent_tell`: `to`, inline `text` and a boolean
/// `wake` (the other host decides). Checked before any ID resolution. A
/// model-supplied `action_id` (the retry key, removed by `tools::handle`
/// but still present when the facade's ID preflight sees the call) is
/// accepted too.
pub fn check_options(args: &Value) -> std::result::Result<(), AskError> {
    let object = args
        .as_object()
        .ok_or_else(|| crate::asks::tools::invalid("arguments must be an object"))?;
    for key in object.keys() {
        match key.as_str() {
            "to" | "text" | "action_id" | "ownerSource" => {}
            "targetScope" => {
                serde_json::from_value::<crate::agent_names::NameScope>(object[key].clone())
                    .map_err(|_| crate::asks::tools::invalid("targetScope: project with projectId, or unassigned"))?;
            }
            "wake" if object[key].is_boolean() => {}
            "wake" => return Err(crate::asks::tools::invalid("wake: true or false")),
            "delegation" | "supersedes" if object[key].is_null() => {}
            "delegation" | "supersedes" => return Err(unsupported("delegation revisions are unavailable across hosts (remote brief revisions are unsupported)")),
            "attachments" if args["attachments"].as_array().is_some_and(|items|items.iter().any(|v|v.as_str().is_some_and(|s|s.starts_with("cutex:attachment/")))) =>
                return Err(AskError::new("attachmentForwardDenied","Images cannot be forwarded to members on another host.")),
            "attachments" => return Err(unsupported("cross-host tells carry inline text only (no attachments)")),
            "arguments" => return Err(crate::asks::tools::tell_argument_error("unknown field `arguments`")),
            other => return Err(crate::asks::tools::invalid(format!("unknown field `{other}`"))),
        }
    }
    Ok(())
}

/// `agent_tell` with `to: name@host`. Only inline text: options that cannot
/// cross hosts are refused before anything is sent or written.
fn send_granted_tell(store: &Store, peer: &Peer, wire: &WireTellV1, grant: &str) -> Result<Value> {
    use crate::mention_grants::peer_contact;
    let proof = peer_contact::Proof {
        grant_id: grant.into(),
        kind: peer_contact::Kind::Message,
        operation_id: wire.tell_id.clone(),
        sender: wire.requester.cutex_session_id.clone(),
        target: wire.target.clone(),
        digest: wire.digest(),
    };
    peer_contact::outbound(peer, &proof).map_err(peer_contact::error)?;
    if let Some(epoch) = peer.owner_pair_epoch.as_deref().filter(|_| wire.granted_contact_wake_depth.is_some()) {
        crate::personal_assistants::message_wake::record_origin(
            &peer.peer_id, epoch, &wire.tell_id, &wire.requester.cutex_session_id, &wire.target, None,
        )?;
    }
    let body = json!({"grantId":grant,"request":wire});
    super::client::call(store, peer, "POST", "/peer/v1/mention-grants/tell", Some(&body))
}

pub fn send(
    ctx: &ToolContext<'_>,
    args: &Value,
    action_id: &str,
) -> std::result::Result<Value, AskError> {
    if !args["ownerSource"].is_null() {
        return Ok(crate::asks::tools::refuse_tell_owner_source());
    }
    send_inner(ctx, args, action_id, None)
}

pub(crate) fn send_relay(
    ctx: &ToolContext<'_>, args: &Value, action_id: &str,
    relay: crate::asks::tools::RelayCheck<'_>,
) -> std::result::Result<Value, AskError> {
    send_inner(ctx, args, action_id, Some(relay))
}

fn send_inner(
    ctx: &ToolContext<'_>, args: &Value, action_id: &str,
    relay: Option<crate::asks::tools::RelayCheck<'_>>,
) -> std::result::Result<Value, AskError> {
    check_options(args)?;
    let object = args.as_object().expect("checked");
    let to = object["to"].as_str().unwrap_or_default().trim().to_string();
    let text = object
        .get("text")
        .and_then(Value::as_str)
        .ok_or_else(|| crate::asks::tools::tell_argument_error("text must be a string"))?
        .to_string();
    if text.trim().is_empty() || text.len() > TEXT_MAX {
        return Err(crate::asks::tools::tell_argument_error("text must be 1 byte to 16 KiB and nonempty after trimming"));
    }
    let wake = object.get("wake").and_then(Value::as_bool).unwrap_or(false);
    let assistant_wake = object.get("wake") != Some(&Value::Bool(false));
    let scope = object.get("targetScope").map(|v| serde_json::from_value::<crate::agent_names::NameScope>(v.clone()))
        .transpose().map_err(|_| crate::asks::tools::invalid("invalid targetScope"))?;
    let mut request = json!({"to": to, "text": text, "remote": true});
    if let Some(relay) = &relay { request["ownerSource"] = json!(relay.source()); }
    if let Some(scope) = &scope { request["targetScope"] = serde_json::to_value(scope).unwrap(); }
    if let Some(wake) = object.get("wake") {
        request["wake"] = wake.clone();
    }
    let binding_digest=crate::approvals::request_digest(&request);
    crate::asks::tools::once(
        ctx,
        crate::asks::tools::AGENT_TELL,
        action_id,
        &request,
        || {
            let mut destination = None;
            if relay.as_ref().is_some_and(|check| !check.verified_for(ctx.caller)) {
                // A lost response releases the local action reservation but
                // leaves the original target pin. Never resend an expired
                // owner instruction and never claim no_write for this case.
                let key = super::name_bindings::Key {
                    caller: ctx.caller, tool: crate::asks::tools::AGENT_TELL,
                    action: action_id, digest: &binding_digest,
                };
                return match Store::open().and_then(|store| super::name_bindings::lookup(&store, &key)) {
                    Ok(None) => Err(AskError::new("invalid_owner_source",
                        "Use an authenticated Personal Assistant owner instruction from the current turn.")),
                    Err(error) if error.code == "idempotency_conflict" => Err(super::asks::ask_error(error)),
                    Ok(Some(_)) | Err(_) => Err(AskError::new("outcome_unknown",
                        "The earlier relay may have reached its destination. Its owner source is no longer current. Nothing was resent. Check delivery before sending another message.")
                        .with(json!({"status":"response_uncertain"}))),
                };
            }
            let result = (|| -> Result<Value> {
                use crate::personal_assistants::communications::peer as pa;
                let (mut peer, mut target) = super::asks::resolve_action(&to, scope.clone(), ctx.caller,
                    crate::asks::tools::AGENT_TELL, action_id, &binding_digest)?;
                destination = Some(super::asks::Destination::new(&peer));
                if target.get("assistantDirector").is_some() {
                    let mut input = json!({"actionId":action_id,"kind":"note","text":text});
                    if let Some(wake) = object.get("wake") {
                        input["wake"] = wake.clone();
                    }
                    return crate::personal_assistants::communications::peer::send_director_tell(
                        &peer, &target, ctx.caller, &input,
                    );
                }
                let rename_detail = super::names::detail(&target);
                let target_id = target["cutexSessionId"]
                    .as_str()
                    .ok_or_else(|| Error::new("peer_protocol_error", 502))?
                    .to_string();
                let store = Store::open()?;
                let member = super::pa_members::pinned(&target, ctx.caller)?;
                let reply: Option<super::pa_members::Reply> = target.get("assistantMemberReply").cloned()
                    .map(serde_json::from_value).transpose().map_err(|_| Error::new("scope_changed", 409))?;
                let assistant = if member.is_some() || reply.is_some() {
                    None
                } else if target.get("assistantContact").is_some() {
                    Some((peer.clone(), target.clone()))
                } else {
                    let exact = format!("{target_id}@{}", peer.peer_id);
                    match pa::resolve_assistant_tell(&store, &exact, ctx.caller) {
                        Ok((assistant_peer, assistant)) if assistant_peer.peer_id == peer.peer_id && assistant["cutexSessionId"] == target_id => {
                            Some((assistant_peer, assistant))
                        }
                        Err(error) if error.code != "id_not_found" => return Err(error),
                        _ => None,
                    }
                };
                if let Some((assistant_peer, assistant)) = assistant {
                    let refusal = match pa::send_assistant_tell(&assistant_peer, &assistant, ctx.caller, action_id, &text, assistant_wake) {
                        Ok(receipt) => return Ok(receipt),
                        Err(error) if error.code == pa::TELL_UPGRADE_REQUIRED => error,
                        Err(error) => return Err(error),
                    };
                    let address = format!("{target_id}@{}", peer.label);
                    let Ok((grant_peer, grant)) = crate::mention_grants::peer_contact::resolve(
                        &store, &address, ctx.caller, crate::mention_grants::peer_contact::Kind::Message,
                    ) else { return Err(refusal) };
                    if grant_peer.peer_id != peer.peer_id || grant["cutexSessionId"] != target_id {
                        return Err(refusal);
                    }
                    peer = grant_peer;
                    target = grant;
                }
                if wake && !supports_wake(&peer) {
                    return Err(Error::new("wake_unsupported", 409));
                }
                let directory = ctx
                    .world
                    .directory()
                    .map_err(|_| Error::new("persistence_unavailable", 503))?;
                // Deterministic: a retry after a lost response reuses the ID and
                // the receiver answers from its receipt instead of a second note.
                let tell_id = format!(
                    "ptl-{}",
                    crate::asks::sha256_hex(
                        format!(
                            "{}\u{1f}{}\u{1f}{action_id}",
                            super::instance_id(),
                            ctx.caller
                        )
                        .as_bytes()
                    )
                    .get(..32)
                    .unwrap_or_default()
                );
                let wake_depth_supported = supports_wake(&peer)
                    && peer.negotiated_features.iter().any(|f| f == crate::personal_assistants::message_wake::FEATURE);
                let assistant_sender = wake_depth_supported && object.get("wake") != Some(&Value::Bool(false))
                    && crate::personal_assistants::boundaries::is_assistant_session(ctx.caller)
                        .map_err(|_| Error::new("persistence_unavailable", 503))?;
                let next_depth = || crate::personal_assistants::message_wake::next_depth(ctx.caller, &target_id);
                let assistant_wake_depth = if assistant_sender && super::pa_scope::owner_pair_enabled(&store.snapshot()?, &peer) {
                    Some(next_depth())
                } else {
                    None
                };
                let contact_depth = || {
                    if !peer.negotiated_features.iter().any(|f| f == crate::personal_assistants::message_wake::FEATURE) {
                        return None;
                    }
                    Some(if object.get("wake") == Some(&Value::Bool(false)) { 0 } else {
                        next_depth()
                    })
                };
                let mut wire = WireTellV1 {
                    schema_version: if wake { 2 } else { 1 },
                    tell_id: tell_id.clone(),
                    requester: WireTellRequesterV1 {
                        cutex_session_id: ctx.caller.into(),
                        name: directory
                            .get(ctx.caller)
                            .and_then(|a| a.name.as_deref())
                            .map(super::wire::sanitize_name),
                    },
                    target: target_id.clone(),
                    text: text.clone(),
                    wake,
                    assistant_wake_depth,
                    granted_contact_wake_depth: None,
                    wake_chain_depth: (wake_depth_supported && wake && !assistant_sender).then(next_depth),
                    quota_proof: None,
                };
                let attest = |wire: &mut WireTellV1| {
                    wire.quota_proof = quota::issue(&store, &peer, wire, relay.is_some());
                };
                let mut remote = if let Some(reply) = &reply {
                    if reply.proof.sender != target_id || reply.proof.target != ctx.caller {
                        return Err(Error::new("project_outside_scope", 403));
                    }
                    reply.check_delivery(&peer)?;
                    wire.granted_contact_wake_depth = contact_depth();
                    attest(&mut wire);
                    super::client::call(&store, &peer, "POST", super::pa_members::TELL,
                        Some(&json!({"request":wire,"reply":reply})))
                } else if let Some(member) = &member {
                    member.outbound(&store, &peer)?;
                    attest(&mut wire);
                    super::client::call(&store, &peer, "POST", super::pa_members::TELL,
                        Some(&json!({"request":wire,"proof":member})))
                } else if let Some(grant) = target["mentionGrantId"].as_str() {
                    wire.granted_contact_wake_depth = contact_depth();
                    attest(&mut wire);
                    send_granted_tell(&store, &peer, &wire, grant)
                } else {
                    attest(&mut wire);
                    super::client::call(&store, &peer, "POST", ROUTE, Some(&serde_json::to_value(&wire)?))
                };
                if member.is_none() && reply.is_none() && target["mentionGrantId"].is_null()
                    && remote.as_ref().is_err_and(|error| error.code == crate::personal_assistants::boundaries::REQUEST_REQUIRED)
                    && super::pa_scope::owner_pair_enabled(&store.snapshot()?, &peer)
                {
                    // The ordinary route explicitly refused this PA before
                    // admission. Keep the same pinned host and session.
                    let exact = format!("{target_id}@{}", peer.label);
                    let granted = crate::mention_grants::peer_contact::resolve(
                        &store, &exact, ctx.caller, crate::mention_grants::peer_contact::Kind::Message,
                    );
                    if let Ok((granted_peer, grant)) = granted {
                        if granted_peer.peer_id == peer.peer_id {
                            if let Some(grant) = grant["mentionGrantId"].as_str() {
                                wire.granted_contact_wake_depth = contact_depth();
                                attest(&mut wire);
                                remote = send_granted_tell(&store, &peer, &wire, grant);
                            }
                        }
                    } else if let Ok((assistant_peer, assistant)) =
                        crate::personal_assistants::communications::peer::resolve_director_tell(
                            &store, &exact, ctx.caller, scope.as_ref(),
                        )
                    {
                        if assistant_peer.peer_id == peer.peer_id && assistant["cutexSessionId"] == target_id {
                            let input = json!({"actionId":action_id,"kind":"note","text":text,"wake":object.get("wake")});
                            return crate::personal_assistants::communications::peer::send_director_tell(
                                &peer, &assistant, ctx.caller, &input,
                            );
                        }
                    }
                }
                if remote.as_ref().is_err_and(|error| error.code == crate::personal_assistants::boundaries::REQUEST_REQUIRED)
                    && !peer.negotiated_features.iter().any(|feature| feature == crate::personal_assistants::communications::peer::TELL_FEATURE)
                    && super::pa_scope::owner_pair_enabled(&store.snapshot()?, &peer)
                    && crate::personal_assistants::boundaries::is_assistant_session(ctx.caller)
                        .map_err(|_| Error::new("persistence_unavailable", 503))?
                {
                    return Err(Error::new(crate::personal_assistants::communications::peer::TELL_UPGRADE_REQUIRED, 409));
                }
                let response = remote
                .map_err(|e| {
                    if e.status == 404 && e.code == "not_found" {
                        Error::new("remote_unsupported", 404)
                    } else if wake && e.status == 400 && e.code == "peer_protocol_error" {
                        // A receiver without tells.v2 refuses schemaVersion 2.
                        Error::new("wake_unsupported", 400)
                    } else {
                        e
                    }
                })
                .map_err(|mut error| {
                    quota::describe_refusal(&mut error, ctx.caller);
                    let (state, reason) = super::receipt::tell_failure(&error);
                    super::receipt::insert(&mut error.details, CrossHost::new(
                        Direction::Outbound, &peer.peer_id, &peer.label, state,
                        Some(reason), None,
                    ));
                    error
                })?;
                let name = super::wire::sanitize_name(
                    response["target"]["name"]
                        .as_str()
                        .or_else(|| target["name"].as_str())
                        .unwrap_or(&target_id),
                );
                let state = match response["recipientState"].as_str() {
                    Some(s @ ("idle" | "busy" | "offline")) => s,
                    _ => "offline",
                };
                let address = format!("{name}@{}", peer.label);
                let woke = response["deliveryKind"] == "wake";
                let wake_limit = quota::downgraded(&response, ctx.caller);
                let downgrade = (!woke && (wake_limit.is_some() || (response["communicationId"].is_null()
                    && (wake || response["reason"] == "wake_chain_limit")))).then(|| match response["reason"].as_str() {
                    Some(reason)
                        if !reason.is_empty()
                            && reason.len() <= 32
                            && reason.bytes().all(|b| b.is_ascii_lowercase() || b == b'_') =>
                    {
                        reason.to_string()
                    }
                    _ => "rate_limited".to_string(),
                });
                let outcome = crate::asks::tools::tell_detail_for(
                    &address, state, woke, false, ctx.facade, false,
                );
                let outcome = crate::asks::tell_busy_detail::from_hint(state, woke, outcome, &response["busyWake"]);
                let mut detail = match &downgrade {
                    Some(reason) if reason == "wake_chain_limit" => format!(
                        "Delivered to host {} after reaching its consecutive wake limit. {outcome}", peer.label),
                    Some(reason) if wake_limit.is_some() => format!("Delivered to host {} as a note, not a wake ({reason}: the sender's hourly wake limit was reached). {outcome}", peer.label),
                    Some(reason) => format!("Delivered to host {} as a note, not a wake ({reason}). {outcome}", peer.label),
                    None => format!("Delivered to host {}. {outcome}", peer.label),
                };
                if !rename_detail.is_empty() { detail.push(' '); detail.push_str(&rename_detail); }
                let mut value = json!({
                    "ok": true,
                    "to": address,
                    "name": name,
                    "cutexSessionId": target_id,
                    "host": peer.label,
                    "peerId": peer.peer_id,
                    "remote": true,
                    "tellId": tell_id,
                    "deliveryKind": if woke { "wake" } else { "note" },
                    "recipientState": state,
                    "detail": detail,
                });
                if let Some(reason) = downgrade {
                    value["wakeDowngraded"] = json!(true);
                    value["wakeDowngradedReason"] = if reason == "wake_chain_limit" {
                        json!(crate::agent_bus::model::WAKE_DOWNGRADE_LOOP_GUARD)
                    } else {
                        json!(reason)
                    };
                    value["reason"] = json!(reason);
                }
                if let Some(status) = wake_limit {
                    value["retryAfterSecs"] = status["retryAfterSecs"].clone();
                    value["wakeRateLimit"] = status;
                }
                if let Some(communication) = response.get("communicationId") {
                    value["communicationId"] = communication.clone();
                }
                if let Some(epoch) = peer.owner_pair_epoch.as_deref() {
                    if crate::personal_assistants::communications::told_remote_director(ctx.caller,
                        &target_id,&peer.peer_id,&tell_id,response["messageId"].as_str(),epoch,&response["assistantDirectorSeats"]).is_err() {
                        value["assistantReplyGrantPending"] = json!(true);
                    }
                }
                super::receipt::insert(&mut value, CrossHost::new(
                    Direction::Outbound, &peer.peer_id, &peer.label,
                    DeliveryState::DeliveredToPeer, None, Some(&super::now()),
                ));
                Ok(value)
            })();
            result.map_err(|error| {
            if error.code == "remote_unsupported" && error.status == 404 {
                return unsupported(UNSUPPORTED_DETAIL).with(error.details);
            }
            if error.code == "wake_unsupported" {
                return unsupported(WAKE_UNSUPPORTED_DETAIL).with(error.details);
            }
            if let Some(refusal) = crate::personal_assistants::communications::tell_refusal(&error.code) {
                return refusal.with(error.details);
            }
            if error.code == "wake_not_allowed" {
                let reason = match error.details["reason"].as_str() {
                    Some("review") => "that host reviews work from your host, so it does not let your host wake its agents",
                    Some("agent_disabled") => "that agent does not take agent input",
                    _ => "that host does not let your host wake its agents",
                };
                let mut details = error.details;
                details["reason"] = json!(details["reason"].as_str().unwrap_or("policy"));
                return AskError::new(
                    "wake_not_allowed",
                    format!("You may not wake {to}: {reason}. Nothing was sent. A note (wake=false) is still possible; for work you need done, use agent_delegate."),
                )
                .with(details);
            }
            let uncertain = super::receipt::tell_failure(&error).0 == DeliveryState::OutcomeUnknown;
            let remote_code = error.details["remoteCode"].as_str().map(str::to_owned);
            let mut e = super::asks::ask_error(error);
            if uncertain {
                // The note may have arrived; the same action_id retries safely.
                e.detail = "the other host did not answer; it may or may not have the note. Retrying with the same action_id is safe (it is never delivered twice)".into();
                if !e.extra.is_object() {
                    e.extra = json!({});
                }
                e.extra["status"] = json!("response_uncertain");
            }
            if let Some(code) = remote_code {
                e.extra["code"] = json!(code);
            }
            e
        }).map_err(|error| match destination {
            Some(peer) => peer.failure(error),
            None => error,
        })
        },
    )
}

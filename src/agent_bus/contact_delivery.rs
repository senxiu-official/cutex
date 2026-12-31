//! Admission for queued grant-scoped notes and wakes. Projection is pure.
use super::{model::AgentBusMessage, peer_tell};
use crate::management::v2::agent_bus_state::AgentBusMessageMeta;
use crate::personal_assistants::project_rules::MemberEvidence;
use anyhow::{Context, Result};
use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

const PEER_CHECKS_IN_FLIGHT: usize = 8;
const PEER_CHECK_LIMIT: usize = 128;
const PEER_USE_WINDOW: Duration = Duration::from_secs(25);
const PEER_RETRY_DELAY: Duration = Duration::from_secs(3);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Decision {
    Allowed,
    Revoked,
    Retry,
}

struct PeerUse {
    digest: String,
    started: Instant,
    outcome: Option<(Decision, Instant)>,
    evidence: Option<MemberEvidence>,
}

fn peer_uses() -> &'static Mutex<HashMap<String, PeerUse>> {
    static USES: OnceLock<Mutex<HashMap<String, PeerUse>>> = OnceLock::new();
    USES.get_or_init(Default::default)
}

fn revoked() -> anyhow::Error {
    crate::app_server::bus_bridge::grant_revoked_delivery_error()
}

pub fn requires_check(message: &AgentBusMessage, meta: Option<&AgentBusMessageMeta>) -> bool {
    meta.is_some_and(|m| m.facts.mention_grant_contact || m.facts.assistant_project.is_some()) || peer_tell::has_grant(message)
}

/// Check at the point of admission, before building a new native request.
/// The worker performs peer IO without the Bus or recipient input lane; a
/// caller holding that lane never waits for the worker. A successful result
/// is short-lived and can be taken only once for this exact queued operation.
pub fn admit(message: &AgentBusMessage, meta: Option<&AgentBusMessageMeta>) -> Result<()> {
    if requires_check(message,meta) {
        let target=message.to_cutex_session_id.as_deref().ok_or_else(revoked)?;
        if crate::personal_assistants::boundaries::is_assistant_session(target)? {
            return Err(revoked());
        }
    }
    if peer_tell::has_grant(message) {
        let facts = peer_tell::validated_facts(message).map_err(|_| revoked())?;
        return match take_peer_use(message, facts.clone(), check_peer)? {
            Decision::Allowed => {
                let result = (|| {
                    let peer = peer_tell::check_local_policy(message, &facts)?;
                    let proof = facts
                        .grant_proof
                        .as_ref()
                        .context("peer contact proof absent")?;
                    match proof {
                        peer_tell::ContactProof::Mention(grant) => crate::mention_grants::peer_contact::recheck_inbound(&peer, grant),
                        peer_tell::ContactProof::Assistant { member, .. } => member.recheck(&peer).map_err(Into::into),
                    }
                })();
                result.map_err(|error| {
                    if peer_error(&error) == Decision::Revoked {
                        revoked()
                    } else {
                        error
                    }
                })
            }
            Decision::Revoked => Err(revoked()),
            Decision::Retry => anyhow::bail!("peerUnavailable"),
        };
    }
    if !requires_check(message, meta) {
        return Ok(());
    }
    let sender = message
        .from_cutex_session_id
        .as_deref()
        .ok_or_else(revoked)?;
    let target = message.to_cutex_session_id.as_deref().ok_or_else(revoked)?;
    let directory = crate::asks::directory::Directory::load()
        .map_err(|error| anyhow::anyhow!(error.to_string()))?;
    if directory.get(sender).is_none_or(|agent| agent.archived) {
        return Err(revoked());
    }
    let agent = directory.get(target).ok_or_else(revoked)?;
    if !agent.agent_enabled || agent.archived {
        return Err(revoked());
    }
    let wake = message.delivery_mode.trigger_turn();
    let ordinary = directory.may_interact(sender, target)
        || (!wake && directory.boundary.may_message(sender, target));
    let assistant_project = meta.and_then(|meta| meta.facts.assistant_project.as_deref());
    if let Some(project) = assistant_project {
        if agent.project.as_deref() != Some(project) { return Err(revoked()); }
        let evidence = match MemberEvidence::local_only(sender).map_err(member_error)? {
            Some(evidence) => evidence,
            None => {
                let assistant = sender.to_owned();
                match take_use(message, Some(project), move |_| MemberEvidence::prepare(&assistant))? {
                    (Decision::Allowed, Some(evidence)) => evidence,
                    (Decision::Retry, _) => anyhow::bail!("peerUnavailable"),
                    _ => return Err(revoked()),
                }
            }
        };
        let roster = crate::asks::directory::Directory::director_snapshot_shared()
            .map_err(|error| anyhow::anyhow!(error.to_string()))?;
        evidence.authorize_member(&roster, sender, target, project).map_err(member_error)?;
    } else if !ordinary
        && !crate::mention_grants::checked_contact(
            sender,
            target,
            crate::mention_grants::Contact::Message,
        )?
    {
        return Err(revoked());
    }
    if wake {
        let mut inputs = crate::asks::gate::GateInputs::load(Some(sender), target)
            .map_err(|error| anyhow::anyhow!(error.to_string()))?;
        if let Some(project) = assistant_project { inputs.include_assistant_project(project); }
        if crate::asks::gate::evaluate(&serde_json::json!({}), &inputs).required {
            return Err(revoked());
        }
    }
    if ordinary || assistant_project.is_some() {
        super::audit::append_agent_bus_audit_record(serde_json::json!({
            "event": "contact_authorized",
            "message_id": message.id,
            "from_cutex_session_id": sender,
            "to_cutex_session_id": target,
            "basis": if assistant_project.is_some() { "assistantProject" } else { "ordinary" },
            "project_id": assistant_project,
            "timestamp": chrono::Utc::now().to_rfc3339(),
        }))?;
    }
    Ok(())
}

fn member_error(error: anyhow::Error) -> anyhow::Error {
    if error.downcast_ref::<crate::personal_assistants::Fault>().is_some_and(|fault| {
        matches!(fault.0, "assistant_required" | "assistant_disabled" | "assistant_not_found"
            | "assistant_capability_disabled" | "project_outside_scope" | "project_observe_only" | "project_scope_folder_unknown")
    }) {
        revoked()
    } else {
        error
    }
}

fn peer_error(error: &anyhow::Error) -> Decision {
    let code = error
        .downcast_ref::<crate::peers::Error>()
        .map(|error| error.code.as_str());
    let detail = error.to_string();
    match code.unwrap_or(&detail) {
        "grantRevoked"
        | "grantExpired"
        | "grantNotFound"
        | "peerPolicyDenied"
        | "scope_changed"
        | "grant_replaced"
        | "project_outside_scope"
        | "project_observe_only"
        | "assistant_capability_disabled"
        | "owner_pair_mismatch"
        | "peer_unsupported"
        | "featureUnsupported"
        | "recipient_outside_boundary"
        | "peer_asks_disabled"
        | "wake_not_allowed"
        | "actionConflict" => Decision::Revoked,
        _ => Decision::Retry,
    }
}

fn check_peer(message: &AgentBusMessage, facts: &peer_tell::PeerTellFacts) -> Result<()> {
    let peer = peer_tell::check_local_policy(message, facts)?;
    let proof = facts
        .grant_proof
        .as_ref()
        .context("peer contact proof absent")?;
    match proof {
        peer_tell::ContactProof::Mention(grant) => crate::mention_grants::peer_contact::inbound(&peer, grant),
        peer_tell::ContactProof::Assistant { member, .. } => member.inbound(&peer).map_err(Into::into),
    }
}

fn take_peer_use(
    message: &AgentBusMessage,
    facts: peer_tell::PeerTellFacts,
    check: impl FnOnce(&AgentBusMessage, &peer_tell::PeerTellFacts) -> Result<()> + Send + 'static,
) -> Result<Decision> {
    take_use(message, None, move |message| check(message, &facts).map(|_| None))
        .map(|(decision, _)| decision)
}

fn take_use(
    message: &AgentBusMessage,
    project: Option<&str>,
    check: impl FnOnce(&AgentBusMessage) -> Result<Option<MemberEvidence>> + Send + 'static,
) -> Result<(Decision, Option<MemberEvidence>)> {
    let digest = crate::asks::sha256_hex(&serde_json::to_vec(&(message, project))?);
    let message = message.clone();
    take_challenge(message.id.clone(), digest, move || check(&message))
}

pub(crate) fn queued_peer_assistant(
    ask: &crate::asks::model::AskRecord, proof: &crate::peers::pa_members::Proof,
) -> Result<Option<(String, String)>> {
    let crate::asks::model::Requester::Peer { peer_id, cutex_session_id, .. } = &ask.requester else {
        return Ok(None);
    };
    if cutex_session_id != &proof.sender || ask.target_cutex_session_id != proof.target
        || ask.project_id.as_ref() != Some(&proof.project) {
        return Ok(None);
    }
    let peers = crate::peers::store::Store::open()?;
    let Some(peer) = peers.snapshot()?.peers.remove(peer_id) else { return Ok(None) };
    let key = format!("assistant-peer-ask:{peer_id}:{}", ask.ask_id);
    let digest = crate::asks::sha256_hex(&serde_json::to_vec(&(proof, &peer.host_id, &peer.owner_pair_epoch, peer.policy_revision))?);
    let home = peer.clone();
    let member = proof.clone();
    match take_challenge(key, digest, move || {
        member.inbound(&home)?;
        Ok(None)
    })? {
        (Decision::Allowed, _) => match proof.recheck(&peer) {
            Ok(()) => Ok(Some((peer.peer_id, peer.host_id))),
            Err(error) if peer_error(&error.clone().into()) == Decision::Revoked => Ok(None),
            Err(error) => Err(error.into()),
        },
        (Decision::Revoked, _) => Ok(None),
        (Decision::Retry, _) => anyhow::bail!("peerUnavailable"),
    }
}

pub(crate) fn queued_assistant(ask: &crate::asks::model::AskRecord) -> Result<Option<MemberEvidence>> {
    let Some(sender) = ask.requester.session() else { return Ok(None) };
    match MemberEvidence::local_only(sender) {
        Ok(Some(evidence)) => return Ok(Some(evidence)),
        Err(error) if error.downcast_ref::<crate::personal_assistants::Fault>().is_some_and(|fault|
            matches!(fault.0, "assistant_required" | "assistant_disabled" | "assistant_not_found"
                | "assistant_capability_disabled")) => return Ok(None),
        Err(error) => return Err(error),
        Ok(None) => {}
    }
    let key = format!("assistant-ask:{}", ask.ask_id);
    let digest = crate::asks::sha256_hex(&serde_json::to_vec(&(sender, &ask.project_id, &ask.target_cutex_session_id))?);
    let sender = sender.to_owned();
    match take_challenge(key, digest, move || MemberEvidence::prepare(&sender))? {
        (Decision::Allowed, evidence) => Ok(evidence),
        (Decision::Revoked, _) => Ok(None),
        (Decision::Retry, _) => anyhow::bail!("peerUnavailable"),
    }
}

fn take_challenge(
    id: String, digest: String,
    check: impl FnOnce() -> Result<Option<MemberEvidence>> + Send + 'static,
) -> Result<(Decision, Option<MemberEvidence>)> {
    let mut uses = peer_uses()
        .lock()
        .map_err(|_| anyhow::anyhow!("peer contact state unavailable"))?;
    let now = Instant::now();
    uses.retain(|_, entry| entry.outcome.is_none_or(|(_, until)| until > now));
    if let Some(entry) = uses.get(&id) {
        anyhow::ensure!(entry.digest == digest, "peer contact identity changed");
        return match entry.outcome {
            Some((decision @ (Decision::Allowed | Decision::Revoked), _)) => {
                let saved = uses.remove(&id).and_then(|entry| entry.evidence);
                Ok((decision, saved))
            }
            _ => Ok((Decision::Retry, None)),
        };
    }
    if uses.len() >= PEER_CHECK_LIMIT
        || uses
            .values()
            .filter(|entry| entry.outcome.is_none())
            .count()
            >= PEER_CHECKS_IN_FLIGHT
    {
        return Ok((Decision::Retry, None));
    }
    uses.insert(
        id.clone(),
        PeerUse {
            digest,
            started: now,
            outcome: None,
            evidence: None,
        },
    );
    let key = id.clone();
    #[cfg(test)]
    let selection = crate::config::instance::selected()?;
    #[cfg(test)]
    let fixture_id = crate::management::instance::PEER_FIXTURE_ID.with(|value| value.borrow().clone());
    let spawn = std::thread::Builder::new()
        .name("grant-contact-check".into())
        .spawn(move || {
            #[cfg(test)]
            let _selection = crate::config::instance::scoped_test_selection(selection);
            #[cfg(test)]
            crate::management::instance::PEER_FIXTURE_ID.with(|value| value.replace(fixture_id));
            let (decision, evidence) = match check() {
                Ok(evidence) => (Decision::Allowed, evidence),
                Err(error) => (peer_error(&error), None),
            };
            if let Ok(mut uses) = peer_uses().lock() {
                if let Some(entry) = uses.get_mut(&key) {
                    // Count from the start of the challenge, including network time.
                    let until = match decision {
                        Decision::Allowed => entry.started + PEER_USE_WINDOW,
                        Decision::Revoked => Instant::now() + PEER_USE_WINDOW,
                        Decision::Retry => Instant::now() + PEER_RETRY_DELAY,
                    };
                    entry.evidence = evidence;
                    entry.outcome = Some((decision, until));
                }
            }
        });
    if let Err(error) = spawn {
        uses.remove(&id);
        return Err(error.into());
    }
    Ok((Decision::Retry, None))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn grant_contact_projection_does_not_consult_peer_state() {
        let mut message = super::super::peer_tell::tests::message();
        message.control_payload.as_mut().unwrap()["grantProof"] = json!({
            "grantId":"test-grant", "sender":"cutex.remote", "target":"cutex.local",
            "kind":"message", "operationId":"ptl-1", "digest":"test-digest"
        });
        assert!(requires_check(&message, None));
        assert!(peer_tell::model_text(&message)
            .unwrap()
            .1
            .ends_with("see /tmp/x"));
        message.to_cutex_session_id = Some("cutex.other".into());
        assert!(peer_tell::model_text(&message).is_err());
    }

    #[test]
    fn grant_contact_peer_use_is_nonblocking_and_consumed_once() -> Result<()> {
        let mut message = super::super::peer_tell::tests::message();
        message.id = uuid::Uuid::new_v4().to_string();
        let facts = peer_tell::validated_facts(&message)?;
        let (release, hold) = std::sync::mpsc::sync_channel(0);
        let lane = std::sync::Arc::new(Mutex::new(()));
        let guard = lane.lock().unwrap();
        let worker_lane = lane.clone();
        assert_eq!(
            take_peer_use(&message, facts.clone(), move |_, _| {
                hold.recv_timeout(Duration::from_secs(5))?;
                let _lane = worker_lane
                    .try_lock()
                    .expect("caller released the input lane");
                Ok(())
            })?,
            Decision::Retry
        );
        let unexpected = |_: &AgentBusMessage, _: &peer_tell::PeerTellFacts| -> Result<()> {
            panic!("the pending check was replaced")
        };
        assert_eq!(
            take_peer_use(&message, facts.clone(), unexpected)?,
            Decision::Retry
        );
        let mut modified = message.clone();
        modified.content.push('x');
        assert!(take_peer_use(&modified, facts.clone(), unexpected).is_err());
        drop(guard);
        release.send(())?;
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let result = take_peer_use(&message, facts.clone(), unexpected)?;
            if result == Decision::Allowed {
                break;
            }
            anyhow::ensure!(Instant::now() < deadline, "peer use was not published");
            std::thread::yield_now();
        }
        assert!(!peer_uses().lock().unwrap().contains_key(&message.id));
        Ok(())
    }

    #[test]
    fn grant_contact_peer_transport_failure_is_retryable() {
        let remote = |code, status| anyhow::Error::from(crate::peers::Error::new(code, status));
        assert_eq!(peer_error(&remote("grantRevoked", 409)), Decision::Revoked);
        assert_eq!(
            peer_error(&remote("peer_unavailable", 409)),
            Decision::Retry
        );
        assert_eq!(
            peer_error(&remote("peer_request_failed", 503)),
            Decision::Retry
        );
    }
}

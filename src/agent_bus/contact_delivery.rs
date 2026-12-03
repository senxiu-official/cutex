//! Admission for queued grant-scoped notes and wakes. Projection is pure.
use super::{model::AgentBusMessage, peer_tell};
use crate::management::v2::agent_bus_state::AgentBusMessageMeta;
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
}

fn peer_uses() -> &'static Mutex<HashMap<String, PeerUse>> {
    static USES: OnceLock<Mutex<HashMap<String, PeerUse>>> = OnceLock::new();
    USES.get_or_init(Default::default)
}

fn revoked() -> anyhow::Error {
    crate::app_server::bus_bridge::grant_revoked_delivery_error()
}

pub fn requires_check(message: &AgentBusMessage, meta: Option<&AgentBusMessageMeta>) -> bool {
    meta.is_some_and(|m| m.facts.mention_grant_contact) || peer_tell::has_grant(message)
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
                    crate::mention_grants::peer_contact::recheck_inbound(&peer, proof)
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
    if !meta.is_some_and(|m| m.facts.mention_grant_contact) {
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
    if !ordinary
        && !crate::mention_grants::checked_contact(
            sender,
            target,
            crate::mention_grants::Contact::Message,
        )?
    {
        return Err(revoked());
    }
    if wake {
        let inputs = crate::asks::gate::GateInputs::load(Some(sender), target)
            .map_err(|error| anyhow::anyhow!(error.to_string()))?;
        if crate::asks::gate::evaluate(&serde_json::json!({}), &inputs).required {
            return Err(revoked());
        }
    }
    if ordinary {
        super::audit::append_agent_bus_audit_record(serde_json::json!({
            "event": "contact_authorized",
            "message_id": message.id,
            "from_cutex_session_id": sender,
            "to_cutex_session_id": target,
            "basis": "ordinary",
            "timestamp": chrono::Utc::now().to_rfc3339(),
        }))?;
    }
    Ok(())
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
    crate::mention_grants::peer_contact::inbound(&peer, proof)
}

fn take_peer_use(
    message: &AgentBusMessage,
    facts: peer_tell::PeerTellFacts,
    check: impl FnOnce(&AgentBusMessage, &peer_tell::PeerTellFacts) -> Result<()> + Send + 'static,
) -> Result<Decision> {
    let digest = crate::asks::sha256_hex(&serde_json::to_vec(message)?);
    let mut uses = peer_uses()
        .lock()
        .map_err(|_| anyhow::anyhow!("peer contact state unavailable"))?;
    let now = Instant::now();
    uses.retain(|_, entry| entry.outcome.is_none_or(|(_, until)| until > now));
    if let Some(entry) = uses.get(&message.id) {
        anyhow::ensure!(entry.digest == digest, "peer contact identity changed");
        return match entry.outcome {
            Some((decision @ (Decision::Allowed | Decision::Revoked), _)) => {
                uses.remove(&message.id);
                Ok(decision)
            }
            _ => Ok(Decision::Retry),
        };
    }
    if uses.len() >= PEER_CHECK_LIMIT
        || uses
            .values()
            .filter(|entry| entry.outcome.is_none())
            .count()
            >= PEER_CHECKS_IN_FLIGHT
    {
        return Ok(Decision::Retry);
    }
    uses.insert(
        message.id.clone(),
        PeerUse {
            digest,
            started: now,
            outcome: None,
        },
    );
    let message = message.clone();
    let id = message.id.clone();
    let spawn = std::thread::Builder::new()
        .name("grant-contact-check".into())
        .spawn(move || {
            let decision = match check(&message, &facts) {
                Ok(()) => Decision::Allowed,
                Err(error) => peer_error(&error),
            };
            if let Ok(mut uses) = peer_uses().lock() {
                if let Some(entry) = uses.get_mut(&message.id) {
                    // Count from the start of the challenge, including network time.
                    let until = match decision {
                        Decision::Allowed => entry.started + PEER_USE_WINDOW,
                        Decision::Revoked => Instant::now() + PEER_USE_WINDOW,
                        Decision::Retry => Instant::now() + PEER_RETRY_DELAY,
                    };
                    entry.outcome = Some((decision, until));
                }
            }
        });
    if let Err(error) = spawn {
        uses.remove(&id);
        return Err(error.into());
    }
    Ok(Decision::Retry)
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

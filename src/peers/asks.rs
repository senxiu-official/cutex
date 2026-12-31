//! The local ask scheduler owns execution; this module owns transport state only.
use super::{
    model::{Create, Event, Inbound, Op, Remote, Snapshot, Sync},
    policy::{Caps, Visibility},
    store::{Peer, Store},
    Error, Result,
};
use crate::asks::{
    model::*,
    scheduler::SchedulerWorld,
    store::{AskError, AskState, AskStore, NewAsk},
};
use chrono::{DateTime, Utc};
use serde_json::{json, Value};

pub(super) mod quota;

pub fn ask_error(error: Error) -> AskError {
    if let Some(refusal) = super::receipt::RoutingRefusal::from_code(&error.code) {
        return refusal.ask_error().with(error.details);
    }
    let code = match error.code.as_str() {
        "personal_assistant_request_required" => "personal_assistant_request_required",
        "grantRevoked" => "grantRevoked",
        "grantNotFound" => "grantNotFound",
        "project_outside_scope" => "project_outside_scope",
        "project_observe_only" => "project_observe_only",
        "assistant_capability_disabled" => "assistant_capability_disabled",
        "scope_changed" | "owner_pair_mismatch" | "grant_replaced" => "scope_changed",
        "peerPolicyDenied" => "peerPolicyDenied",
        "peerUnavailable" => "peer_unavailable",
        "persistenceUnavailable" => "persistence_unavailable",
        "peer_not_found" => "peer_not_found",
        "peer_unavailable" => "peer_unavailable",
        "peer_unreachable" => "peer_unreachable",
        "peer_protocol_error" => "peer_protocol_error",
        "persistence_unavailable" | "peer_store_corrupt" => "persistence_unavailable",
        "peer_unsupported" => "peer_unsupported",
        "peer_name_resolution_unsupported" => "peer_name_resolution_unsupported",
        "recipient_archived" => "recipient_archived",
        "recipient_retired" => "recipient_retired",
        "recipient_outside_boundary" => "recipient_outside_boundary",
        "peer_asks_disabled" => "peer_asks_disabled",
        "delegation_loop" => "delegation_loop",
        "peer_hops_exceeded" => "peer_hops_exceeded",
        "remote_unsupported" => "remote_unsupported",
        "id_ambiguous" => "id_ambiguous",
        "id_not_found" => "id_not_found",
        "idempotency_conflict" => "idempotency_conflict",
        "peer_rate_limited" => "peer_rate_limited",
        "local_outbound_backlog" => "local_outbound_backlog",
        "peer_sender_capacity" => "peer_sender_capacity",
        "wake_not_allowed" => "wake_not_allowed",
        _ => "peer_request_failed",
    };
    let fallback = match code {
        "local_outbound_backlog" => "This host has 200 delegations with pending operations for the destination. Retry with the same action ID once the local queue drains.",
        crate::personal_assistants::boundaries::REQUEST_REQUIRED => "Send an asynchronous Personal Assistant request instead.",
        "project_outside_scope" => "The project or member is outside the current Personal Assistant scope. Check project access and membership.",
        "project_observe_only" => "The Personal Assistant has read-only access to this project. Messages, replies and delegations require Coordinate access.",
        "assistant_capability_disabled" => crate::personal_assistants::error_message(code),
        "scope_changed" => "The paired host or project authorization changed. Refresh the member directory and retry after scope synchronization.",
        _ => code,
    };
    let message = error.details["detail"].as_str().unwrap_or(fallback);
    AskError::new(code, message).with(error.details)
}
fn from_ask(e: AskError) -> Error {
    if let Some(refusal) = super::receipt::RoutingRefusal::from_code(&e.code) {
        return refusal.peer_error();
    }
    let status = match e.code {
        "peer_rate_limited" => 429,
        "peer_unavailable" => 409,
        "assistant_capability_disabled" => 403,
        "persistence_unavailable" => 503,
        _ => 400,
    };
    let mut error = Error::new(e.code, status);
    error.details = e
        .extra
        .as_object()
        .map(|v| Value::Object(v.clone()))
        .unwrap_or_else(|| json!({}));
    error
}

#[cfg(test)]
mod error_tests {
    use super::*;

    #[test]
    fn backlog_is_not_a_remote_hourly_quota() {
        let local = ask_error(Error::new("local_outbound_backlog", 429)).to_json();
        assert_eq!(local["code"], "local_outbound_backlog");
        assert!(local.get("rateLimit").is_none());
        assert!(local["detail"].as_str().unwrap().contains("local queue"));
        assert_ne!(Error::remote_failure_code("local_outbound_backlog"), "local_outbound_backlog");
        assert_eq!(Error::remote_failure_code("peer_cancellation_backlog"), "peer_cancellation_backlog");
    }

    #[test]
    fn internal_refusal_keeps_a_closed_code_after_crossing_the_ask_boundary() {
        let mapped = from_ask(ask_error(Error::new("fixture_internal_refusal", 400)));
        assert_eq!((mapped.code.as_str(), mapped.status), ("peer_request_failed", 400));
        let disabled = from_ask(ask_error(Error::new("assistant_capability_disabled", 403)));
        assert_eq!((disabled.code.as_str(), disabled.status), ("assistant_capability_disabled", 403));
        assert_eq!(disabled.request_failure_code(), "assistant_capability_disabled");
        let unavailable = from_ask(ask_error(Error::new("peer_unavailable", 409)));
        assert_eq!((unavailable.code.as_str(), unavailable.status), ("peer_unavailable", 409));
    }
}

pub fn same_requester(a: &Requester, b: &Requester) -> bool {
    match (a, b) {
        (
            Requester::Agent {
                cutex_session_id: a,
                ..
            },
            Requester::Agent {
                cutex_session_id: b,
                ..
            },
        ) => a == b,
        (
            Requester::Peer {
                peer_id: a,
                cutex_session_id: x,
                ..
            },
            Requester::Peer {
                peer_id: b,
                cutex_session_id: y,
                ..
            },
        ) => a == b && x == y,
        (Requester::Owner, Requester::Owner) => true,
        _ => false,
    }
}
pub fn snapshot(state: &AskState, ask: &AskRecord) -> Snapshot {
    Snapshot {
        remote_state: None,
        ask_id: ask.ask_id.clone(),
        revision: ask.revision,
        execution: ask.execution,
        hold: ask.hold.clone(),
        closed: ask.closed,
        review: ask.review,
        answer: ask
            .answer_id
            .as_ref()
            .and_then(|id| state.answers.get(id))
            .cloned(),
        text: None,
        interrupt_reason: ask.current_attempt().and_then(|a| a.interrupt_reason),
        last_error: ask
            .current_attempt()
            .and_then(|a| a.last_error.clone())
            .or_else(|| ask.peer_inbound.as_ref().and_then(|i| i.last_error.clone()))
            .map(|error| super::model::sanitize_diagnostic(&error)),
    }
}
pub fn queue_snapshots(state: &mut AskState, before: &AskState) {
    use crate::agent_management::roster_map::Delta;
    let events: Vec<_> = state.asks.diff(&before.asks).into_iter().filter_map(|change| match change {
        Delta::Put(_, ask) => Some(ask),
        Delta::Delete(_) => None,
    })
        .filter(|a| {
            a.peer_inbound.as_ref().is_some_and(|i| !i.delivery_stopped)
                && before
                    .asks
                    .get(&a.ask_id)
                    .is_none_or(|b| b.revision != a.revision)
        })
        .map(|a| Event {
            event_id: crate::asks::new_id("pev"),
            ask_id: a.ask_id.clone(),
            revision: a.revision,
            snapshot: snapshot(state, a),
        })
        .collect();
    for event in events {
        if let Some(inbound) = state
            .asks
            .get_mut(&event.ask_id)
            .and_then(|a| a.peer_inbound.as_mut())
        {
            // Snapshots subsume earlier states, including the latest answer. Bound backlog per ask.
            if inbound.peer_deliveries.is_empty() {
                inbound.queued_at = Some(super::now());
            }
            inbound.peer_deliveries.clear();
            inbound.peer_deliveries.push(event);
        }
    }
}
pub fn wire_snapshot(store: &AskStore, mut snapshot: Snapshot, label: &str) -> Result<Snapshot> {
    if let Some(answer) = &mut snapshot.answer {
        if let Some(id) = &answer.artifact_id {
            if let Some((_, bytes)) = store.read_artifact(id, None)? {
                let text = String::from_utf8_lossy(&bytes);
                snapshot.text = Some(if text.len() > 65536 {
                    format!(
                        "{}\n[full text stays on {label}]",
                        crate::asks::byte_prefix(&text, 65000)
                    )
                } else {
                    text.into_owned()
                });
            }
        }
        answer.artifact_id = None;
        answer.metadata.native_diff = None;
        answer.metadata.included_notes.clear();
        answer.metadata.profile = None;
        answer.metadata.model = None;
        answer.metadata.token_usage = None;
    }
    Ok(snapshot)
}
/// The peer policy as ask approval evidence binds it: the tell-wake fields
/// do not affect ask admission, so adding them (upgrade) keeps the evidence
/// of asks awaiting approval valid.
fn ask_policy_value(policy: &super::policy::Policy) -> Value {
    let mut value = serde_json::to_value(policy).unwrap_or_default();
    if let Some(inbound) = value.get_mut("inbound").and_then(Value::as_object_mut) {
        inbound.remove("tellWake");
        inbound.remove("tellWakesPerHour");
    }
    value
}
pub fn validate_inbound(peer: &Peer, target: &str) -> Result<()> {
    if !peer.enabled || peer.pending_until.is_some() {
        return Err(Error::new("peer_unavailable", 409));
    }
    let directory = crate::asks::directory::Directory::load().map_err(from_ask)?;
    let agent = directory
        .get(target)
        .filter(|agent| super::policy::visible(peer, agent))
        .ok_or_else(|| Error::new("recipient_outside_boundary", 403))?;
    let path = crate::session::store::cutex_sessions_path()
        .map_err(|_| Error::new("persistence_unavailable", 503))?;
    let (_, record) = crate::session::store::load_session_row(&path, target)
        .map_err(|_| Error::new("persistence_unavailable", 503))?
        .ok_or_else(|| Error::new("recipient_outside_boundary", 403))?;
    if crate::agent_management::agent_execution_blocked(&record) {
        return Err(Error::new("recipient_outside_boundary", 403));
    }
    if !super::policy::can_deliver(peer, agent) {
        return Err(Error::new("peer_asks_disabled", 403));
    }
    Ok(())
}
pub fn gate_inputs(
    world: &dyn SchedulerWorld,
    ask: &AskRecord,
) -> std::result::Result<crate::asks::gate::GateInputs, AskError> {
    // A local ask is gated with who stands behind it now (design 044): the
    // handover controller's caps and reach, else the original requester; an
    // unknown handover is an error (the scheduler keeps the ask queued).
    let controller = ask.controller()?;
    let mut inputs = world.gate_inputs(controller.as_deref(), &ask.target_cutex_session_id)?;
    if let Some(project) = ask.project_id.as_deref().filter(|_| ask.assistant_project_route
        && ask.requester.session().is_some() && ask.requester.session() == controller.as_deref()) {
        inputs.include_assistant_project(project);
    }
    if let Requester::Peer {
        peer_id,
        cutex_session_id,
        ..
    } = &ask.requester
    {
        let store = Store::open().map_err(ask_error)?;
        let peer = store.get(peer_id).map_err(ask_error)?;
        if !store.snapshot().map_err(ask_error)?.settings.enabled {
            return Err(AskError::new("peer_unavailable", "peers are disabled"));
        }
        validate_inbound(&peer, &ask.target_cutex_session_id).map_err(ask_error)?;
        let source = ask
            .peer_inbound
            .as_ref()
            .ok_or_else(|| AskError::new("peer_unavailable", "missing peer request"))?;
        if let Some(proof)=source.request.contact_proof(&ask.ask_id) {
            crate::mention_grants::peer_contact::inbound(&peer,&proof).map_err(|e|ask_error(crate::mention_grants::peer_contact::error(e)))?;
        }
        let target_caps = Caps::from(&inputs.target.caps);
        let needs = peer.policy.needs_review(&target_caps)
            || (source.request.assistant_member.is_some() && super::policy::needs_review(
                &super::policy::Review::IfTargetWider, &source.request.requester.caps, &target_caps));
        // Keep incomparable host-local roots and reach equal. The peer policy determines the gate.
        let mut caps = inputs.target.caps.clone();
        if needs {
            caps.sandbox = None;
        }
        inputs.requester = Some(crate::asks::gate::GateParty {
            cutex_session_id: format!("peer:{peer_id}:{cutex_session_id}"),
            name: Some(ask.requester.label()),
            caps,
            profile: None,
            approval_policy: None,
        });
        inputs.links_version = crate::approvals::request_digest(
            &json!({"peerId":peer_id,"userId":peer.user_id,"policyRevision":peer.policy_revision,"policy":ask_policy_value(&peer.policy),"claimedCaps":source.request.requester.caps,"assumedCaps":peer.policy.inbound.assumed_caps,"targetLinks":inputs.links_version}),
        );
        inputs.project_policy = if needs {
            "peer-review-required-v1"
        } else {
            "peer-review-skipped-v1"
        }
        .into();
    }
    Ok(inputs)
}
pub fn receive(store: &AskStore, peer: &Peer, id: &str, request: Create) -> Result<Value> {
    receive_with_proof(store, peer, id, request, None)
}

pub(super) fn receive_with_proof(
    store: &AskStore, peer: &Peer, id: &str, request: Create, proof: Option<&Value>,
) -> Result<Value> {
    if !id
        .strip_prefix("ask-")
        .is_some_and(|v| v.len() == 32 && v.bytes().all(|b| b.is_ascii_hexdigit()))
    {
        return Err(Error::new("invalid_request", 400));
    }
    if request.text.trim().is_empty()
        || request.text.len() > crate::asks::INLINE_BRIEF_MAX_BYTES
        || request.title.len() > 1024
        || request.requester.cutex_session_id.len() > 128
        || request
            .requester
            .name
            .as_ref()
            .is_some_and(|n| n.len() > 128)
    {
        return Err(Error::new("invalid_request", 400));
    }
    if request.request_sha256 != request.digest() {
        return Err(Error::new("idempotency_conflict", 409));
    }
    if !matches!(
        request.options.context,
        ContextOption::None | ContextOption::Brief
    ) {
        return Err(Error::new("remote_unsupported", 400));
    }
    let state = store.lookup_snapshot(&[id])?;
    if let Some((owner, _)) = state.peer_cancellations.get(id) {
        return Err(Error::new(
            if owner == &peer.peer_id {
                "ask_gone"
            } else {
                "ask_id_conflict"
            },
            if owner == &peer.peer_id { 410 } else { 409 },
        ));
    }
    if let Some(ask) = state.asks.get(id) {
        if !matches!(&ask.requester,Requester::Peer{peer_id,..} if peer_id==&peer.peer_id) {
            return Err(Error::new("ask_id_conflict", 409));
        }
        if !ask
            .peer_inbound
            .as_ref()
            .is_some_and(|i| i.request.request_sha256 == request.request_sha256)
        {
            return Err(Error::new("idempotency_conflict", 409));
        }
        return super::stall::response(store, peer, &state, ask);
    }
    validate_inbound(peer, &request.target)?;
    if let Some(member) = &request.assistant_member {
        if request.mention_grant_id.is_some() || member.target != request.target
            || member.sender != request.requester.cutex_session_id {
            return Err(Error::new("project_outside_scope", 403));
        }
        member.inbound(peer)?;
    }
    let peers = Store::open()?;
    let peer_state = peers.snapshot()?;
    if request.hops > peer_state.settings.max_hops {
        return Err(Error::new("peer_hops_exceeded", 400));
    }
    let verified = quota::verified(&peers, &peer_state, peer, id, &request, proof);
    let now = Utc::now();
    let mut options = request.options.clone();
    options.questions = QuestionRoute::Owner;
    let mut new = NewAsk {
        owner_project: None,
        ask_id: Some(id.into()),
        action_id: format!("peer:{}:{id}", peer.peer_id),
        requester: Requester::Peer {
            peer_id: peer.peer_id.clone(),
            cutex_session_id: request.requester.cutex_session_id.clone(),
            name: request.requester.name.clone(),
            label: peer.label.clone(),
        },
        target_cutex_session_id: request.target.clone(),
        target_name: None,
        project_id: None,
        body: crate::asks::tools::ask_body(store, &request.text, vec![], &[], now)
            .map_err(from_ask)?,
        title: Some(request.title.clone()),
        options,
        follow_up_of: None,
        parent_ask: None,
        gate: None,
    };
    let directory = crate::asks::directory::Directory::load().map_err(from_ask)?;
    let target = directory
        .get(&request.target)
        .ok_or_else(|| Error::new("recipient_outside_boundary", 403))?;
    new.target_name = target.name.clone();
    new.project_id = request.assistant_member.as_ref().map(|proof| proof.project.clone()).or_else(|| target.project.clone());
    let mut inbound = Inbound {
        hourly_exempt: false,
        dead_letters: vec![],
        queued_at: None,
        result_undeliverable: false,
        delivery_stopped: false,
        last_error: None,
        request,
        peer_deliveries: vec![],
        received_ops: vec![],
        next_attempt_at: None,
        failures: 0,
    };
    let mut provisional = AskState::provisional(&new, now);
    provisional.peer_inbound = Some(inbound.clone());
    let inputs =
        gate_inputs(&crate::asks::scheduler::HostWorld::load(), &provisional).map_err(from_ask)?;
    new.gate = Some(crate::asks::gate::evaluate(
        &crate::asks::gate::ask_facts(&provisional),
        &inputs,
    ));
    crate::asks::routing_policy::integration::with_authority(|authority| {
    // Resolution is not an admission token. Recheck the bound immutable SID
    // under the lifecycle fence immediately before its first durable enqueue.
    let current_state = peers.snapshot().map_err(ask_error)?;
    let current_peer = current_state.peers.get(&peer.peer_id).cloned()
        .ok_or_else(|| ask_error(Error::new("peer_not_found",404)))?;
    inbound.hourly_exempt = verified && current_peer.owner_pair_epoch == peer.owner_pair_epoch
        && super::pa_scope::owner_pair_enabled(&current_state, &current_peer);
    validate_inbound(&current_peer, &new.target_cutex_session_id).map_err(ask_error)?;
    crate::personal_assistants::boundaries::delegation_handler(&new.target_cutex_session_id)?;
    let mut controllers=crate::asks::routing_policy::integration::ControllerView::load(authority)?;
    if let Some(proof) = &inbound.request.assistant_member {
        proof.recheck(&current_peer).map_err(ask_error)?;
        controllers.bind_peer_assistant_route(authority, proof, Some((&current_peer.peer_id, &current_peer.host_id)));
    }
    let routing_host=crate::asks::routing_policy::integration::local_host_id();
    store.with_records(&[id],|state| -> Result<()> {
        if state.peer_cancellations.contains_key(id) {
            return Err(Error::new("ask_gone", 410));
        }
        if let Some(existing) = state.asks.get(id) {
            if existing
                .peer_inbound
                .as_ref()
                .is_some_and(|i| i.request == inbound.request)
                && same_requester(&existing.requester, &new.requester)
            {
                return Ok(());
            }
            return Err(Error::new("idempotency_conflict", 409));
        }
        // Admission and the durable count share one serialized mutation.
        // Replays above consume neither a second slot nor an hourly unit.
        let now = Utc::now();
        quota::check(state, &current_peer, &inbound.request.requester.cutex_session_id, inbound.hourly_exempt, now)?;
        if new.options.if_busy == IfBusy::Fail {
            if let Some(e) = crate::asks::tools::busy_refusal(state, target, "if_busy=queue") {
                return Err(from_ask(e));
            }
        }
        let mut next = state.clone();
        let (mut ask, _) = next.create_ask(new, now).map_err(from_ask)?;
        ask.hops = inbound.request.hops;
        ask.assistant_project_route = inbound.request.assistant_member.is_some();
        ask.peer_inbound = Some(inbound);
        crate::asks::routing_policy::integration::register_created(&mut next, authority, &mut ask,
            &routing_host, Some(&peer.host_id), now,&controllers)
            .map_err(|_| super::receipt::RoutingRefusal::Destination.peer_error())?;
        next.asks.insert(id.into(), ask.into());
        *state = next;
        Ok(())
    }).map_err(|e| AskError::new("persistence_unavailable",format!("{e:#}")))?.map_err(ask_error)
    }).map_err(from_ask)?;
    let state = store.lookup_snapshot(&[id])?;
    Ok(serde_json::to_value(super::wire::WireSnapshotV1::from(
        &snapshot(&state, &state.asks[id]),
    ))?)
}
pub fn authorized<'a>(state: &'a AskState, peer: &Peer, id: &str) -> Result<&'a AskRecord> {
    state
        .asks
        .get(id)
        .map(|a| &**a)
        .filter(|a| matches!(&a.requester,Requester::Peer{peer_id,..}if peer_id==&peer.peer_id))
        .ok_or_else(|| Error::new("ask_not_found", 404))
}
// Reconciliation often returns an unchanged revision. It still proves contact,
// but must not replay execution, answers or result deliveries. Keep this check
// under the ask-store lock so a concurrent newer snapshot stays authoritative.
fn acknowledge_unchanged_snapshot(
    state: &mut AskState,
    peer: &Peer,
    snapshot: &Snapshot,
) -> Result<()> {
    let ask = state
        .asks
        .get_mut(&snapshot.ask_id)
        .filter(|a| a.remote.as_ref().is_some_and(|r| r.peer_id == peer.peer_id))
        .ok_or_else(|| Error::new("ask_not_found", 404))?;
    let remote = ask.remote.as_mut().unwrap();
    if snapshot.revision != remote.sync.last_remote_revision {
        return Ok(());
    }
    remote.sync.last_received_at = super::now();
    if remote.sync.local_terminal
        || ask.closed.is_some()
        || !matches!(
            ask.hold,
            Some(Hold::PeerUnreachable | Hold::PeerIdentityChanged | Hold::PeerVersionMismatch)
        )
    {
        return Ok(());
    }
    let unknown = snapshot.unknown_state_message();
    state.update_ask(&snapshot.ask_id, Utc::now(), |a| {
        // Restore the destination's hold, including an unknown state; only the
        // local transport/identity/version overlay is being removed.
        a.hold = unknown
            .as_ref()
            .map(|raw| Hold::PeerUnknown { raw: raw.clone() })
            .or_else(|| snapshot.hold.clone());
        let remote = a.remote.as_mut().unwrap();
        remote.sync.state = if unknown.is_some() {
            "remoteStateUnknown"
        } else {
            "synced"
        }
        .into();
        remote.sync.last_error = unknown.or_else(|| snapshot.last_error.clone());
        remote.sync.failures = 0;
    });
    Ok(())
}

pub fn apply(store: &AskStore, peer: &Peer, snapshot: Snapshot) -> Result<()> {
    apply_snapshot(store, peer, snapshot, None, chrono::Duration::zero()).map(|_| ())
}

pub(super) fn apply_wire(
    store: &AskStore,
    peer: &Peer,
    mut wire: super::wire::WireSnapshotV1,
    ttl: chrono::Duration,
) -> Result<bool> {
    let stall = wire.stall.take();
    apply_snapshot(store, peer, wire.into(), stall, ttl)
}

fn apply_snapshot(
    store: &AskStore,
    peer: &Peer,
    mut snapshot: Snapshot,
    stall: Option<super::wire::WireStallV1>,
    ttl: chrono::Duration,
) -> Result<bool> {
    if snapshot.text.as_ref().is_some_and(|t| t.len() > 65536)
        || snapshot
            .answer
            .as_ref()
            .is_some_and(|a| a.ask_id != snapshot.ask_id)
    {
        return Err(Error::new("invalid_request", 400));
    }
    snapshot.last_error = snapshot
        .last_error
        .as_deref()
        .map(super::model::sanitize_diagnostic);
    if let Some(answer) = &mut snapshot.answer {
        answer.metadata.last_error = answer
            .metadata
            .last_error
            .as_deref()
            .map(super::model::sanitize_diagnostic);
    }
    let replay = |state: &mut AskState| -> Result<bool> {
        acknowledge_unchanged_snapshot(state, peer, &snapshot)?;
        Ok(super::stall::accept(state, peer, &snapshot, stall.as_ref(), ttl, true, Utc::now()))
    };
    let state = store.lookup_snapshot(&[&snapshot.ask_id])?;
    let ask = state
        .asks
        .get(&snapshot.ask_id)
        .filter(|a| a.remote.as_ref().is_some_and(|r| r.peer_id == peer.peer_id))
        .ok_or_else(|| Error::new("ask_not_found", 404))?;
    if snapshot.revision <= ask.remote.as_ref().unwrap().sync.last_remote_revision {
        return store.with_records(&[&snapshot.ask_id], replay)?;
    }
    let readers: Vec<_> = ask
        .requester
        .session()
        .map(|s| vec![s.to_string()])
        .unwrap_or_default();
    let artifact = snapshot
        .text
        .as_ref()
        .map(|text| {
            store.put_artifact(
                text.as_bytes(),
                "text/plain",
                &readers,
                Some(&snapshot.ask_id),
                Utc::now(),
            )
        })
        .transpose()?;
    store.with_records(&[&snapshot.ask_id],|state| -> Result<bool> {
        let Some(ask) = state.asks.get(&snapshot.ask_id).cloned() else {
            return Err(Error::new("ask_not_found", 404));
        };
        let Some(remote) = ask.remote.as_ref().filter(|r| r.peer_id == peer.peer_id) else {
            return Err(Error::new("ask_not_found", 404));
        };
        if snapshot.revision <= remote.sync.last_remote_revision {
            return replay(state);
        }
        let now = Utc::now();
        let wire = super::wire::WireSnapshotV1::from(&snapshot);
        // Local outcomes are final even if the create acknowledgement was lost.
        if remote.sync.local_terminal || ask.closed.is_some() {
            let a = state.asks.get_mut(&snapshot.ask_id).unwrap();
            let r = a.remote.as_mut().unwrap();
            r.remote_state = Some(wire.clone().into());
            if wire.answer.is_some() {
                r.late_answer = Some(super::model::LateAnswer::new(wire, artifact.clone()));
            }
            r.sync.last_remote_revision = snapshot.revision;
            r.sync.last_received_at = super::now();
            r.sync.accepted = true;
            crate::asks::continuation::stall::receive(state, &snapshot.ask_id, None, now);
            return Ok(false);
        }
        if let Some(raw) = snapshot.unknown_state_message() {
            let hold = Hold::PeerUnknown { raw: raw.clone() };
            let changed = ask.hold.as_ref() != Some(&hold)
                && !matches!(&ask.hold, Some(Hold::PeerUnknown { raw }) if snapshot.matches_legacy_unknown_state(raw));
            state.update_ask(&snapshot.ask_id, now, |a| {
                a.hold = Some(hold);
                let r = a.remote.as_mut().unwrap();
                r.remote_state = Some(wire.into());
                r.sync.last_remote_revision = snapshot.revision;
                r.sync.last_received_at = super::now();
                r.sync.accepted = true;
                r.sync.state = "remoteStateUnknown".into();
                r.sync.last_error = Some(raw);
            });
            if changed {
                let a = state.asks[&snapshot.ask_id].clone();
                crate::asks::delivery::record_state_delivery(state, &a, "remoteStateUnknown", now);
            }
            crate::asks::continuation::stall::receive(state, &snapshot.ask_id, None, now);
            return Ok(false);
        }
        let mut answer_id = None;
        if let Some(mut answer) = snapshot.answer.clone() {
            answer.answer_id = format!(
                "ans-{}",
                crate::asks::sha256_hex(
                    format!("{}:{}", snapshot.ask_id, answer.revision).as_bytes()
                )
            );
            answer.artifact_id = artifact;
            answer.bytes = snapshot.text.as_ref().map_or(0, |t| t.len());
            answer.created_at = super::now();
            answer.preview = snapshot
                .text
                .as_deref()
                .and_then(super::model::diagnostic_preview);
            answer.metadata.native_diff = None;
            answer.metadata.included_notes.clear();
            answer_id = Some(answer.answer_id.clone());
            state
                .answers
                .entry(answer.answer_id.clone())
                .or_insert(answer);
        }
        state.update_ask(&snapshot.ask_id, now, |a| {
            a.execution = snapshot.execution;
            a.hold = snapshot.hold.clone();
            a.closed = snapshot.closed;
            a.review = snapshot.review;
            a.closed_at = snapshot.closed.map(|_| super::now());
            if let Some(id) = &answer_id {
                a.answer_id = Some(id.clone());
            }
            let r = a.remote.as_mut().unwrap();
            r.remote_state = Some(wire.into());
            r.sync.local_terminal = a.closed.is_some();
            r.sync.last_remote_revision = snapshot.revision;
            r.sync.last_received_at = super::now();
            r.sync.accepted = true;
            r.sync.admitted |= super::receipt::execution_proves_admission(snapshot.execution);
            r.sync.state = "synced".into();
            r.sync.last_error = snapshot.last_error.clone();
            r.sync.interrupt_reason = snapshot.interrupt_reason;
            r.sync.failures = 0;
        });
        let updated = state.asks[&snapshot.ask_id].clone();
        if let Some(id) = answer_id {
            crate::asks::delivery::record_answer_delivery(state, &updated, &id, now);
        } else if snapshot.execution != ask.execution || snapshot.hold != ask.hold {
            crate::asks::delivery::record_state_delivery(state, &updated, "peerState", now);
        }
        Ok(super::stall::accept(state, peer, &snapshot, stall.as_ref(), ttl, false, now))
    })?
}
pub fn other_hosts() -> Value {
    let Ok(store) = Store::open() else {
        return json!([]);
    };
    let Ok(state) = store.snapshot() else {
        return json!([]);
    };
    if !state.settings.enabled {
        return json!([]);
    }
    json!(state.peers.values().filter(|p|p.enabled&&p.pending_until.is_none()&&p.policy.outbound.visibility==Visibility::All).map(|p|{
        let cache=super::routes::cached(&store,p);
        let age=cache["fetchedAt"].as_str().and_then(crate::asks::parse_time).map(|at|(Utc::now()-at).num_seconds().max(0));
        let names=p.negotiated_features.iter().any(|f|f==super::names::FEATURE);
        let agents=cache["agents"].as_array().cloned().unwrap_or_default().into_iter().map(|mut a|{let name=if names{a["name"].as_str().or_else(||a["cutexSessionId"].as_str())}else{a["cutexSessionId"].as_str()}.unwrap_or("agent");a["address"]=json!(format!("{name}@{}",p.label));a}).collect::<Vec<_>>();
        json!({"peerId":p.peer_id,"label":p.label,"status":p.status,"cacheAgeSecs":age,"agentNameResolution":names,"tells":p.features.iter().any(|f|f==super::tells::FEATURE),"tellWake":super::tells::supports_wake(p),"agents":agents})
    }).collect::<Vec<_>>())
}
pub fn resolve(target: &str) -> Result<(Peer, Value)> {
    resolve_scoped(target, None)
}

pub(crate) fn resolve_action(target:&str,scope:Option<crate::agent_names::NameScope>,
    caller:&str,tool:&str,action:&str,digest:&str)->Result<(Peer,Value)> {
    let store=Store::open()?;
    let key=super::name_bindings::Key{caller,tool,action,digest};
    use crate::mention_grants::peer_contact::{self,Kind};
    let kind=match tool {"agent_tell"=>Some(Kind::Message),"agent_delegate"=>Some(Kind::Delegate),_=>None};
    if let Some((id,row))=super::name_bindings::lookup(&store,&key)? {
        if tool == "agent_tell" && (row.get("assistantDirector").is_some() || row.get("assistantContact").is_some()) {
            return Ok((store.get(&id)?, row));
        }
        if row.get("mentionGrantId").is_some() {
            let peer=store.get(&id)?;
            let kind=kind.ok_or_else(||Error::new("peer_policy_denied",403))?;
            peer_contact::check_bound(&store,&peer,&row,caller,kind).map_err(peer_contact::error)?;
            return Ok((peer,row));
        }
        return Ok((super::name_bindings::peer(&store,&id)?,row));
    }
    let member = kind.is_some() && crate::personal_assistants::project_rules::MemberEvidence::is_bound(caller);
    let reply = if !member && scope.is_none() && tool == "agent_tell" {
        super::pa_members::reply_target(&store, target, caller)?
    } else { None };
    let lookup = if let Some(reply) = reply {
        Ok(reply)
    } else if member {
        super::pa_members::resolve_member(target, scope.as_ref(), caller)
    } else { resolve_scoped(target,scope.clone()) };
    let (peer,resolved)=match lookup {
        Ok((peer,mut row))=>{
            if let Some(object)=row.as_object_mut(){
                object.remove("mentionGrantId");
                if !member { object.remove("assistantMember"); }
            }
            (peer,row)
        }
        Err(e) => {
            if member && !matches!(e.code.as_str(), "id_not_found" | "peer_not_found" | "project_outside_scope") {
                return Err(e);
            }
            if let Some(contact) = kind.filter(|_| scope.is_none())
                .and_then(|kind| peer_contact::resolve(&store, target, caller, kind).ok())
            {
                contact
            } else if tool == "agent_tell" && matches!(e.code.as_str(), "id_not_found" | "peer_not_found" | "project_outside_scope") {
                use crate::personal_assistants::communications::peer;
                let pa = if scope.is_none() { peer::resolve_assistant_tell(&store, target, caller).map(Some) } else { Ok(None) };
                match pa {
                    Ok(Some(contact)) => contact,
                    Err(fallback) if fallback.code != "id_not_found" => return Err(fallback),
                    _ => match peer::resolve_director_tell(&store, target, caller, scope.as_ref()) {
                        Err(fallback) if fallback.code == "id_not_found" => return Err(e),
                        fallback => fallback?,
                    },
                }
            } else {
                return Err(e);
            }
        }
    };
    let (id,row)=super::name_bindings::bind(&store,&key,&peer,&resolved)?;
    let bound=if row.get("mentionGrantId").is_some() || row.get("assistantDirector").is_some() || row.get("assistantContact").is_some() {
        store.get(&id)?
    } else {super::name_bindings::peer(&store,&id)?};
    Ok((bound,row))
}

// Keep the sender's routing identity separate from receiver-side quota fields.
// Capture only the visible or bound peer, never a host claimed in a reply.
pub(super) struct Destination(String, String);

impl Destination {
    pub(super) fn new(peer: &Peer) -> Self {
        Self(peer.peer_id.clone(), super::wire::sanitize_name(&peer.label))
    }

    fn insert(&self, details: &mut Value) {
        if !details.is_object() {
            *details = json!({});
        }
        details["peerId"] = json!(self.0);
        details["host"] = json!(self.1);
    }

    pub(super) fn failure(&self, mut error: AskError) -> AskError {
        self.insert(&mut error.extra);
        error
    }

    pub(super) fn resolution_failure(&self, mut error: Error) -> Error {
        self.insert(&mut error.details);
        error
    }
}

pub fn resolve_scoped(target: &str, scope: Option<crate::agent_names::NameScope>) -> Result<(Peer, Value)> {
    let (who, label) = target
        .rsplit_once('@')
        .ok_or_else(|| Error::new("id_not_found", 404))?;
    let store = Store::open()?;
    let state = store.snapshot()?;
    let peer = state
        .peers
        .values()
        .find(|p| p.label == label && p.policy.outbound.visibility == Visibility::All)
        .cloned()
        .ok_or_else(|| Error::new("peer_not_found", 404))?;
    let destination = Destination::new(&peer);
    if !state.settings.enabled || !peer.enabled || peer.pending_until.is_some() {
        return Err(destination.resolution_failure(Error::new("peer_unavailable", 409)));
    }
    if matches!(
        peer.status.as_str(),
        "identityChanged" | "versionMismatch" | "removedByPeer"
    ) {
        return Err(destination.resolution_failure(Error::new("peer_unsupported", 409)));
    }
    super::names::resolve(&store, &peer, &crate::agent_names::NameResolutionRequest {
        target: who.to_owned(), scope,
    }).map_err(|error| destination.resolution_failure(error))
}
pub fn delegate(
    ctx: &crate::asks::tools::ToolContext<'_>,
    target: &str,
    text: &str,
    title: Option<String>,
    options: AskOptions,
    action_id: &str,
) -> std::result::Result<Value, AskError> {
    delegate_fenced(ctx,target,text,title,options,action_id,None)
}

/// A role-addressed tool already holds the authority fence. Ordinary peer
/// enqueue tries the fence once and reports no write while lifecycle is busy;
/// it must not block a worker lifecycle may be joining. Outbox enqueue remains
/// inside the same scope/role ordering, with no transport under a nested fence.
pub fn delegate_fenced(
    ctx: &crate::asks::tools::ToolContext<'_>, target: &str, text: &str,
    title: Option<String>, options: AskOptions, action_id: &str,
    authority: Option<&crate::agent_management::AgentManagementSnapshot>,
) -> std::result::Result<Value, AskError> {
    delegate_scoped_fenced(ctx,target,text,title,options,action_id,None,authority)
}

/// Resolve and durably bind the remote target before acquiring a broad role
/// or lifecycle fence. Pass these same normalized arguments to delegation;
/// that later call reads this pin without repeating resolution network IO.
pub fn prepare_delegate_target(
    ctx: &crate::asks::tools::ToolContext<'_>, target: &str, text: &str,
    title: Option<String>, options: AskOptions, action_id: &str,
    scope: Option<crate::agent_names::NameScope>,
) -> std::result::Result<(), AskError> {
    prepare_delegate_inner(ctx,target,text,&title,&options,action_id,scope).map(|_|()).map_err(ask_error)
}

fn prepare_delegate_inner(
    ctx: &crate::asks::tools::ToolContext<'_>, target: &str, text: &str,
    title: &Option<String>, options: &AskOptions, action_id: &str,
    scope: Option<crate::agent_names::NameScope>,
) -> Result<(Peer,Value)> {
    if text.trim().is_empty() || text.len()>crate::asks::INLINE_BRIEF_MAX_BYTES {
        return Err(Error::new("remote_unsupported",400));
    }
    let state=ctx.store.snapshot()?;
    let digest=crate::approvals::request_digest(&json!({"target":target,"scope":scope,"text":text,"title":title,"options":options}));
    let key=super::name_bindings::Key{caller:ctx.caller,tool:crate::asks::tools::AGENT_DELEGATE,action:action_id,digest:&digest};
    let requester=Requester::Agent{cutex_session_id:ctx.caller.into(),name:None};
    let existing=state.find_by_action(&requester,action_id).cloned()
        .or(ctx.store.archived_by_action(&requester,action_id)?);
    if let Some(existing)=existing {
        // A pre-upgrade outbox already owns an immutable SID, but has no
        // original scoped-address digest with which to authorize a new lookup.
        if super::name_bindings::lookup(&Store::open()?,&key)?.is_none() {
            let mut error=Error::new("idempotency_conflict",409);
            error.details=json!({"delegationId":existing.ask_id,"cutexSessionId":existing.target_cutex_session_id,
                "detail":"This action already has a delegation created by an older version. Read that delegation by its ID; no name was resolved and nothing new was sent."});
            return Err(error);
        }
    }
    resolve_action(target,scope,ctx.caller,crate::asks::tools::AGENT_DELEGATE,action_id,&digest)
}

pub fn delegate_scoped_fenced(
    ctx: &crate::asks::tools::ToolContext<'_>, target: &str, text: &str,
    title: Option<String>, options: AskOptions, action_id: &str,
    scope: Option<crate::agent_names::NameScope>,
    authority: Option<&crate::agent_management::AgentManagementSnapshot>,
) -> std::result::Result<Value, AskError> {
    let prepared=prepare_delegate_inner(ctx,target,text,&title,&options,action_id,scope.clone()).map_err(ask_error)?;
    let destination = Destination::new(&prepared.0);
    (|| {
    let Some(authority)=authority else {
        if let Some(proof) = super::pa_members::pinned(&prepared.1, ctx.caller).map_err(ask_error)? {
            proof.outbound(&Store::open().map_err(ask_error)?, &prepared.0).map_err(ask_error)?;
        }
        return crate::asks::routing_policy::integration::try_with_authority_for_world(ctx.world,|snapshot|
            delegate_scoped_fenced(ctx,target,text,title,options,action_id,scope,Some(snapshot)))?
            .ok_or_else(||AskError::new("routing_authority_busy","Lifecycle transition in progress; no peer delegation was enqueued. Retry the same action ID."));
    };
    let result = (|| -> Result<Value> {
        let state = ctx.store.snapshot()?;
        let (peer, target) = prepared;
        let rename_detail = super::names::detail(&target);
        let parent = state.leases.get(ctx.caller).and_then(|l| match &l.holder {
            LeaseHolder::Ask { ask_id, .. } => Some(ask_id.clone()),
            _ => None,
        });
        let hops = state.inherited_hops(parent.as_deref()).saturating_add(1);
        let hops_exceeded = hops > Store::open()?.snapshot()?.settings.max_hops;
        let directory = ctx.world.directory().map_err(from_ask)?;
        let caps = ctx
            .world
            .gate_inputs(Some(ctx.caller), ctx.caller)
            .map_err(from_ask)?
            .target
            .caps;
        let mut options = options;
        options.questions = QuestionRoute::Owner;
        let target_id = target["cutexSessionId"]
            .as_str()
            .ok_or_else(|| Error::new("peer_protocol_error", 502))?
            .to_string();
        let mut request = Create {
            mention_grant_id:target["mentionGrantId"].as_str().map(str::to_owned),
            assistant_member:super::pa_members::pinned(&target, ctx.caller)?,
            requester: super::model::Requester {
                cutex_session_id: ctx.caller.into(),
                name: directory
                    .get(ctx.caller)
                    .and_then(|a| a.name.as_deref())
                    .map(super::wire::sanitize_name),
                caps: Caps::from(&caps),
            },
            target: target_id.clone(),
            title: title.clone().unwrap_or_else(|| crate::asks::title_of(text)),
            text: text.into(),
            options: options.clone(),
            hops,
            request_sha256: String::new(),
        };
        request.request_sha256 = request.digest();
        if let Some(member) = &request.assistant_member {
            member.check_source_project(directory.get(ctx.caller).and_then(|agent| agent.project.as_deref()))?;
        }
        let name = super::wire::sanitize_name(target["name"].as_str().unwrap_or(&target_id));
        let new = NewAsk {
            owner_project: None,
            ask_id: None,
            action_id: action_id.into(),
            requester: Requester::Agent {
                cutex_session_id: ctx.caller.into(),
                name: request.requester.name.clone(),
            },
            target_cutex_session_id: target_id,
            target_name: Some(format!("{name}@{}", peer.label)),
            project_id: directory.get(ctx.caller).and_then(|a| a.project.clone()),
            body: crate::asks::tools::ask_body(
                ctx.store,
                text,
                vec![],
                &[ctx.caller.into()],
                ctx.now,
            )
            .map_err(from_ask)?,
            title,
            options,
            follow_up_of: None,
            parent_ask: parent,
            gate: None,
        };
        let mut new=new;
        if crate::project_agendas::selection::selected_creation() {
            new.ask_id=Some(crate::asks::new_id("ask"));
            crate::project_agendas::selection::capture_candidate(
                &crate::platform::host::current_host_name(),&crate::asks::store::AskState::provisional(&new,ctx.now))
                .map_err(|e|from_ask(crate::project_agendas::selection::error(e)))?;
        }
        let (ask, created) = ctx.store.with_new_ask_state(&new,|s| -> Result<(AskRecord, bool)> {
            if let Some(a) = s.find_by_action(&new.requester, action_id) {
                if !a
                    .remote
                    .as_ref()
                    .is_some_and(|r| r.peer_id == peer.peer_id && r.request == request)
                {
                    return Err(Error::new("idempotency_conflict", 409));
                }
                return Ok((a.clone(), false));
            }
            if s.asks
                .values()
                .filter(|a| {
                    a.remote.as_ref().is_some_and(|r| {
                        r.peer_id == peer.peer_id && !r.sync.pending_ops.is_empty()
                    })
                })
                .count()
                >= 200
            {
                return Err(Error::new("local_outbound_backlog", 429));
            }
            crate::asks::routing_policy::integration::configure_test_world(s,ctx.world,ctx.now).map_err(from_ask)?;
            crate::asks::routing_policy::integration::check_peer_source(authority,s,&directory,ctx.caller,
                &crate::asks::routing_policy::integration::local_host_id(), request.assistant_member.as_ref())
                .map_err(|_| super::receipt::RoutingRefusal::Source.peer_error())?;
            let mut provisional=crate::asks::store::AskState::provisional(&new,ctx.now);
            crate::asks::routing_policy::integration::stamp_requester_project(authority,&mut provisional,None).map_err(from_ask)?;
            let (mut a, created) = s.create_ask(new.clone(), ctx.now).map_err(from_ask)?;
            a.requester_project_id=provisional.requester_project_id;
            a.hops = hops;
            a.hold = Some(Hold::PeerUnreachable);
            a.remote = Some(Remote {
                remote_state: None,
                late_answer: None,
                peer_id: peer.peer_id.clone(),
                label: peer.label.clone(),
                target_name: name,
                request,
                sync: Sync {
                    local_terminal: false,
                    reconcile_at: None,
                    interrupt_reason: None,
                    state: "queued".into(),
                    last_remote_revision: 0,
                    pending_ops: vec![Op {
                        op_id: crate::asks::new_id("pop"),
                        op: "create".into(),
                        outcome: None,
                        reason: None,
                    }],
                    last_error: None,
                    next_attempt_at: None,
                    last_received_at: super::now(),
                    failures: 0,
                    accepted: false,
                    admitted: false,
                    rate_limit: None,
                },
            });
            s.asks.insert(a.ask_id.clone(), a.clone().into());
            Ok((a, created))
        })?.map_err(|mut error| {
            if error.code == super::receipt::RoutingRefusal::Source.code() {
                use super::receipt::{CrossHost, DeliveryState, Direction, Reason};
                super::receipt::insert(&mut error.details, CrossHost::new(
                    Direction::Outbound, &peer.peer_id, &peer.label, DeliveryState::Failed,
                    Some(Reason::SourceRoutingRefused), None,
                ));
            }
            error
        })?;
        if hops_exceeded {
            super::worker::fail(ctx.store, &ask.ask_id, "peer_hops_exceeded", false)?;
        }
        super::worker::wake();
        let state = ctx.store.snapshot()?;
        let mut view = crate::asks::view::requester_view(&state, &state.asks[&ask.ask_id]);
        view["ok"] = json!(true);
        view["created"] = json!(created);
        view["detail"] = json!(if hops_exceeded {
            "Cross-host hop limit exceeded. The delegation failed; its state delivery is available.".to_string()
        } else {
            let arrival = if ctx.wait { crate::asks::tools::ARRIVAL_WAIT } else { crate::asks::tools::ARRIVAL_NO_WAIT };
            format!("Recorded on this host. See the cross-host receipt for delivery status. Questions go to the destination owner. {arrival}")
        });
        if !rename_detail.is_empty() {
            view["detail"] = json!(format!("{} {}", view["detail"].as_str().unwrap_or_default(), rename_detail));
        }
        Ok(view)
    })();
    result.map_err(ask_error)
    })().map_err(|error| destination.failure(error))
}
pub fn queue_op(
    state: &mut AskState,
    id: &str,
    outcome: &str,
    now: DateTime<Utc>,
) -> std::result::Result<Value, AskError> {
    if !matches!(outcome, "stop" | "abandoned" | "accepted") {
        return Err(AskError::new(
            "remote_unsupported",
            "unsupported remote operation",
        ));
    }
    if outcome == "accepted"
        && state
            .asks
            .get(id)
            .is_none_or(|a| a.review != Some(ReviewState::AwaitingAcceptance))
    {
        return Err(AskError::new(
            "ask_not_awaiting_acceptance",
            "only a delegation whose result waits for review can be accepted",
        ));
    }
    state.update_ask(id, now, |a| {
        if outcome == "accepted" {
            a.review = Some(ReviewState::Accepted);
        } else if outcome == "abandoned" && a.options.review {
            a.review = Some(ReviewState::Abandoned);
        }
        let remote = a.remote.as_mut().unwrap();
        remote.sync.pending_ops.push(Op {
            op_id: crate::asks::new_id("pop"),
            op: if outcome == "stop" { "stop" } else { "close" }.into(),
            outcome: Some(outcome.into()),
            reason: None,
        });
        remote.sync.next_attempt_at = None;
        if outcome != "stop" {
            remote.sync.local_terminal = true;
            a.closed = Some(if outcome == "accepted" {
                CloseOutcome::Accepted
            } else {
                CloseOutcome::Abandoned
            });
            a.closed_at = Some(super::now());
        }
    });
    crate::asks::continuation::stall::receive(state, id, None, now);
    super::worker::wake();
    Ok(
        json!({"ok":true,"ask_id":id,"stopping":outcome=="stop","detail":"Remote operation queued."}),
    )
}

/// Commit the effect and the op receipt together, including runtime stop commands.
pub fn receive_op(store: &AskStore, peer: &Peer, id: &str, op: Op) -> Result<()> {
    if !id
        .strip_prefix("ask-")
        .is_some_and(|v| v.len() == 32 && v.bytes().all(|b| b.is_ascii_hexdigit()))
        || op
            .reason
            .as_ref()
            .is_some_and(|v| v.len() > 128 || v.chars().any(char::is_control))
        || op.op_id.is_empty()
        || op.op_id.len() > 128
        || !matches!(op.op.as_str(), "stop" | "close")
        || (op.op == "close"
            && !matches!(op.outcome.as_deref(), None | Some("accepted" | "abandoned")))
    {
        return Err(Error::new("remote_unsupported", 400));
    }
    store.with_records(&[id],|s| -> Result<()> {
        if !s.asks.contains_key(id) && op.op == "close" && op.outcome.as_deref() != Some("accepted")
        {
            if let Some((owner, old)) = s.peer_cancellations.get(id) {
                return if owner == &peer.peer_id && old == &op {
                    Ok(())
                } else {
                    Err(Error::new("idempotency_conflict", 409))
                };
            }
            if s.peer_cancellations
                .values()
                .filter(|(owner, _)| owner == &peer.peer_id)
                .count()
                >= 10000
            {
                return Err(Error::new("peer_cancellation_backlog", 429));
            }
            s.peer_cancellations
                .insert(id.into(), (peer.peer_id.clone(), op));
            return Ok(());
        }
        let a = authorized(s, peer, id)?;
        if let Some(old) = a
            .peer_inbound
            .as_ref()
            .and_then(|i| i.received_ops.iter().find(|o| o.op_id == op.op_id))
        {
            return if old == &op {
                Ok(())
            } else {
                Err(Error::new("idempotency_conflict", 409))
            };
        }
        if a.is_open() {
            crate::asks::tools::close_in_state(
                s,
                None,
                id,
                if op.op == "stop" {
                    "stop"
                } else {
                    op.outcome.as_deref().unwrap_or("abandoned")
                },
                false,
                Utc::now(),
            )
            .map_err(from_ask)?;
        }
        s.asks
            .get_mut(id)
            .and_then(|a| a.peer_inbound.as_mut())
            .ok_or_else(|| Error::new("ask_not_found", 404))?
            .received_ops
            .push(op);
        Ok(())
    })??;
    Ok(())
}

/// Suggestions never broaden local target resolution or expose invisible peers.
pub fn suggestions(name: &str) -> Vec<String> {
    other_hosts()
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|p| p["agents"].as_array().into_iter().flatten())
        .filter(|a| a["name"].as_str() == Some(name))
        .filter_map(|a| a["address"].as_str().map(str::to_string))
        .take(10)
        .collect()
}

//! Direct same-owner PA transport. No peer call is made inside a PA transaction.
use super::*;
use crate::peers::{
    self,
    store::{Peer, State, Store as PeerStore},
    Error as PeerError,
};

pub(crate) const FEATURE: &str = "pa.communications.v1";
pub(crate) const TELL_FEATURE: &str = "pa.communications-tell.v1";
pub(crate) const TELL_UPGRADE_REQUIRED: &str = "pa_tell_peer_upgrade_required";
pub(crate) const ROUTE: &str = "/peer/v1/pa/communications";
pub(crate) const CHECK_DIRECTOR_ROUTE: &str = "/peer/v1/pa/check-communications-director";

pub(super) fn allowed(state: &State, peer: &Peer) -> bool {
    peers::pa_scope::owner_pair_enabled(state, peer)
        && peer
            .negotiated_features
            .iter()
            .any(|feature| feature == FEATURE)
}

fn current<'a>(state: &'a State, previous: &Peer, epoch: &str) -> peers::Result<&'a Peer> {
    state
        .peers
        .get(&previous.peer_id)
        .filter(|peer| {
            allowed(state, peer)
                && peer.owner_pair_epoch.as_deref() == Some(epoch)
                && peer.inbound_token_sha256 == previous.inbound_token_sha256
        })
        .ok_or_else(|| PeerError::new("pair_changed", 403))
}

pub(crate) fn pair_supports(store: &PeerStore, peer: &Peer) -> bool {
    peer.owner_pair_epoch.as_deref().is_some_and(|epoch| {
        store
            .snapshot()
            .is_ok_and(|state| current(&state, peer, epoch).is_ok())
    })
}

pub(super) fn resolve(peers: &PeerStore, instance: &str) -> Result<Peer> {
    let state = peers.snapshot()?;
    let peer = state
        .peers
        .get(instance)
        .ok_or_else(|| fault("target_unavailable"))?;
    require(allowed(&state, peer), "capability_required")?;
    Ok(peer.clone())
}

pub(super) fn send_peer(instance: &str, refresh: bool) -> Result<Peer> {
    let peers = PeerStore::open()?;
    let peer = resolve(&peers, instance)?;
    if !refresh {
        return Ok(peer);
    }
    match peers::routes::refresh_capabilities(&peers, &peer) {
        Ok(_) => resolve(&peers, instance),
        Err(error) if error.is_transport() => Ok(peer),
        Err(error) => Err(fault_for_peer(error)),
    }
}

#[derive(Serialize, Deserialize)]
#[serde(
    tag = "operation",
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
enum Request {
    Directory {
        after: String,
    },
    Lookup {
        assistant_id: String,
    },
    Stage {
        message: Box<Message>,
    },
    Commit {
        id: String,
        digest: String,
    },
    Receipt {
        id: String,
    },
    DirectorContact {
        director: DirectorRef,
        session_id: String,
        action_id: String,
        kind: Operation,
        text: String,
        communication_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        wake: Option<bool>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        wake_depth: Option<u32>,
    },
    DirectorCheck {
        director: DirectorRef,
    },
    ImageCheck { id:String, digest:String },
    DirectorReceipt {
        id: String,
        caller: String,
    },
    ContactReply(super::super::message_wake::RemoteReply),
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Envelope {
    epoch: String,
    request: Request,
}

fn request(peers: &PeerStore, to: &Peer, request: Request) -> peers::Result<Value> {
    let epoch = to
        .owner_pair_epoch
        .clone()
        .ok_or_else(|| PeerError::new("pair_changed", 403))?;
    let route = if matches!(&request, Request::DirectorCheck { .. } | Request::ImageCheck { .. }) {
        CHECK_DIRECTOR_ROUTE
    } else {
        ROUTE
    };
    let input = Envelope { epoch, request };
    peers::client::call(peers, to, "POST", route, Some(&json!(input)))
}

fn fault_for_peer(mut error: PeerError) -> anyhow::Error {
    fault(match error.code.as_str() {
        "attachmentForwardDenied" => "attachmentForwardDenied",
        "pair_changed" => "pair_changed",
        "target_unavailable" => "target_unavailable",
        "communication_attachment_not_granted" => "communication_attachment_not_granted",
        "communication_inbox_full" => "communication_inbox_full",
        "communication_identity_changed" => "communication_identity_changed",
        "communication_revoked" => "communication_revoked",
        "communication_not_allowed" => "communication_not_allowed",
        "communication_not_found" => "communication_not_found",
        "director_required" => "director_required",
        _ => {
            if !error.details["remoteCode"].is_string() {
                error.details["remoteCode"] = json!(error.code);
            }
            return error.into();
        }
    })
}

pub(crate) fn display_error(error: &anyhow::Error) -> Option<(u16, &str)> {
    let peer = error.downcast_ref::<PeerError>()?;
    Some((peer.status, peer.details["remoteCode"].as_str()?))
}

fn peer_error(error: anyhow::Error) -> PeerError {
    if let Some(peer) = error.downcast_ref::<PeerError>() {
        let mut peer = peer.clone();
        if let Some(code) = peer.details["remoteCode"].as_str() {
            peer.code = code.to_owned();
        }
        return peer;
    }
    match error.downcast_ref::<super::super::Fault>().map(|e| e.0) {
        Some("target_unavailable" | "assistant_not_found" | "assistant_disabled") => {
            PeerError::new("target_unavailable", 404)
        }
        Some("pair_changed") => PeerError::new("pair_changed", 403),
        Some(
            code @ ("attachmentForwardDenied" | "communication_revoked"
            | "communication_not_allowed"
            | "director_required"
            | "communication_not_found"),
        ) => PeerError::new(code, 403),
        Some(
            code @ ("action_conflict"
            | "invalid_arguments"
            | "communication_attachment_not_granted"
            | "communication_inbox_full"
            | "communication_identity_changed"),
        ) => PeerError::new(code, 409),
        Some(code) => PeerError::new(code, super::super::error_status(&error).0),
        None => PeerError::new("persistence_unavailable", 503),
    }
}

pub(super) fn directory() -> Result<Vec<Contact>> {
    let peers = PeerStore::open()?;
    let state = peers.snapshot()?;
    let db = Store::open_default()?.connection()?;
    let mut contacts = Vec::new();
    for peer in state
        .peers
        .values()
        .filter(|peer| allowed(&state, peer) && peer.status == "online")
    {
        let mut after = String::new();
        for _ in 0..10 {
            let Ok(output) = request(&peers, peer, Request::Directory { after }) else {
                break;
            };
            let Some(next) = output.get("next").and_then(Value::as_str) else {
                read_directory_page(&db, peer, &output, &mut contacts)?;
                break;
            };
            after = next.to_owned();
            read_directory_page(&db, peer, &output, &mut contacts)?;
        }
    }
    Ok(contacts)
}

pub(crate) fn resolve_director_tell(
    peers: &PeerStore,
    address: &str,
    caller: &str,
    scope: Option<&crate::agent_names::NameScope>,
) -> peers::Result<(Peer, Value)> {
    use crate::agent_names::NameScope;
    let (name, host) = address.rsplit_once('@').ok_or_else(|| PeerError::new("id_not_found", 404))?;
    let state = peers.snapshot()?;
    let mut candidates = state.peers.values().filter(|peer| {
        (peer.label == host || peer.peer_id == host) && allowed(&state, peer)
            && peer.negotiated_features.iter().any(|feature| feature == super::super::message_wake::FEATURE)
    });
    let peer = candidates.next().ok_or_else(|| PeerError::new("id_not_found", 404))?;
    if candidates.next().is_some() {
        return Err(PeerError::new("id_ambiguous", 409));
    }
    let directors = super::current_directors(caller).map_err(peer_error)?;
    let mut projects = directors.iter().filter(|director|
        scope.is_none_or(|scope| matches!(scope, NameScope::Project { project_id } if *project_id == director.project_id)));
    let director = projects.next().ok_or_else(|| PeerError::new("id_not_found", 404))?;
    if projects.next().is_some() {
        return Err(PeerError::new("id_ambiguous", 409));
    }
    let mut after = String::new();
    let mut matched = None;
    for _ in 0..100 {
        let page = request(peers, peer, Request::Directory { after })?;
        for contact in serde_json::from_value::<Vec<Contact>>(page["items"].clone())? {
            if contact.reference.instance_id != peer.peer_id {
                return Err(PeerError::new("peer_protocol_error", 502));
            }
            let target = json!({"cutexSessionId":contact.session_id,"name":contact.label,"assistantDirector":director});
            if contact.session_id == name || contact.reference.assistant_id == name {
                return Ok((peer.clone(), target));
            }
            if contact.label.eq_ignore_ascii_case(name) {
                if matched.replace(target).is_some() {
                    return Err(PeerError::new("id_ambiguous", 409));
                }
            }
        }
        let Some(next) = page["next"].as_str() else { break };
        after = next.to_owned();
    }
    matched.map(|target| (peer.clone(), target)).ok_or_else(|| PeerError::new("id_not_found", 404))
}

pub(crate) fn send_director_tell(
    peer: &Peer, target: &Value, caller: &str, args: &Value,
) -> peers::Result<Value> {
    let director: DirectorRef = serde_json::from_value(target["assistantDirector"].clone())?;
    if director.session_id != caller {
        return Err(PeerError::new("director_required", 403));
    }
    super::super::host::read_directory(|roster| verify_seat(roster, &director)).map_err(peer_error)?;
    let target_id = target["cutexSessionId"].as_str().ok_or_else(|| PeerError::new("peer_protocol_error", 502))?;
    let receipt = director_contact(&peer.peer_id, &director, target_id, args).map_err(peer_error)?;
    let mut response = receipt;
    response["ok"] = json!(true);
    response["remote"] = json!(true);
    response["host"] = json!(peer.label);
    response["peerId"] = json!(peer.peer_id);
    response["cutexSessionId"] = json!(target_id);
    response["action_id"] = args["actionId"].clone();
    Ok(response)
}

pub(crate) fn resolve_assistant_tell(
    peers: &PeerStore, address: &str, caller: &str,
) -> peers::Result<(Peer, Value)> {
    let missing = || PeerError::new("id_not_found", 404);
    let (name, host) = address.rsplit_once('@').ok_or_else(missing)?;
    if !super::super::boundaries::is_assistant_session(caller).map_err(peer_error)? {
        return Err(missing());
    }
    let state = peers.snapshot()?;
    let mut matches = state.peers.values().filter(|peer| {
        (peer.label == host || peer.peer_id == host) && allowed(&state, peer)
    });
    let peer = matches.next().ok_or_else(missing)?;
    if matches.next().is_some() {
        return Err(PeerError::new("id_ambiguous", 409));
    }
    let mut after = String::new();
    let mut matched = None;
    for _ in 0..100 {
        let page = request(peers, peer, Request::Directory { after })?;
        for contact in serde_json::from_value::<Vec<Contact>>(page["items"].clone())? {
            if contact.reference.instance_id != peer.peer_id {
                return Err(PeerError::new("peer_protocol_error", 502));
            }
            let row = json!({"cutexSessionId":contact.session_id,"name":contact.label,"assistantContact":contact});
            if contact.session_id == name || contact.reference.assistant_id == name {
                return Ok((peer.clone(), row));
            }
            if contact.label.eq_ignore_ascii_case(name) && matched.replace(row).is_some() {
                return Err(PeerError::new("id_ambiguous", 409));
            }
        }
        let Some(next) = page["next"].as_str() else { break };
        after = next.to_owned();
    }
    matched.map(|row| (peer.clone(), row)).ok_or_else(missing)
}

pub(crate) fn send_assistant_tell(
    peer: &Peer, target: &Value, caller: &str, action_id: &str, text: &str, wake: bool,
) -> peers::Result<Value> {
    let contact: Contact = serde_json::from_value(target["assistantContact"].clone())?;
    if contact.reference.instance_id != peer.peer_id || target["cutexSessionId"] != contact.session_id {
        return Err(PeerError::new("communication_identity_changed", 409));
    }
    let peers = PeerStore::open()?;
    let peer = peers::routes::refresh_capabilities(&peers, peer)?;
    let store = Store::open_default().map_err(peer_error)?;
    if !peer.negotiated_features.iter().any(|feature| feature == TELL_FEATURE) {
        // Only an otherwise permitted direction may use the compatibility
        // route. An independent mention grant can't reopen a closed direction.
        let sender = store.for_session(caller).map_err(peer_error)?;
        sender.require_active().map_err(peer_error)?;
        peer_permission(&store.connection().map_err(peer_error)?, &sender, &contact, Operation::Note).map_err(peer_error)?;
        return Err(PeerError::new(TELL_UPGRADE_REQUIRED, 409));
    }
    let mut receipt = send_tell(&store, caller, &contact, action_id, text, wake).map_err(peer_error)?;
    receipt["ok"] = json!(true);
    receipt["remote"] = json!(true);
    receipt["host"] = json!(peer.label);
    let name = peers::wire::sanitize_name(&contact.label);
    receipt["to"] = json!(format!("{name}@{}", peer.label));
    receipt["name"] = json!(name);
    receipt["peerId"] = json!(peer.peer_id);
    receipt["cutexSessionId"] = json!(contact.session_id);
    receipt["action_id"] = json!(action_id);
    receipt["deliveryKind"] = json!("queued");
    receipt["wakeRequested"] = json!(wake);
    receipt["detail"] = json!("Queued for Personal Assistant delivery. Read the communication receipt for confirmation.");
    use peers::receipt::{self, CrossHost, DeliveryState, Direction as ReceiptDirection};
    receipt::insert(&mut receipt, CrossHost::new(ReceiptDirection::Outbound, &peer.peer_id, &peer.label,
        DeliveryState::QueuedAtSource, None, None));
    Ok(receipt)
}

fn read_directory_page(
    db: &Connection,
    peer: &Peer,
    value: &Value,
    contacts: &mut Vec<Contact>,
) -> Result<()> {
    for contact in serde_json::from_value::<Vec<Contact>>(value["items"].clone())? {
        require(
            contact.reference.instance_id == peer.peer_id,
            "communication_identity_changed",
        )?;
        remember(db, peer, &contact)?;
        contacts.push(contact);
    }
    Ok(())
}

fn remember(db: &Connection, peer: &Peer, contact: &Contact) -> Result<()> {
    contact.reference.check()?;
    crate::role_revision::CutexSessionId::new(contact.session_id.as_str())
        .map_err(|_| fault("communication_identity_changed"))?;
    require(
        contact.label.len() <= 1024,
        "communication_identity_changed",
    )?;
    db.execute("INSERT INTO pa_communication_contacts VALUES(?1,?2,?3,?4,?5)
        ON CONFLICT(instance,assistant) DO UPDATE SET epoch=excluded.epoch,observed_at=excluded.observed_at,body=excluded.body",
        params![peer.peer_id,contact.reference.assistant_id,peer.owner_pair_epoch,Utc::now().timestamp_millis(),
            serde_json::to_string(contact)?])?;
    db.execute("DELETE FROM pa_communication_contacts WHERE instance=?1 AND assistant IN (
        SELECT assistant FROM pa_communication_contacts WHERE instance=?1 ORDER BY observed_at DESC,assistant LIMIT -1 OFFSET 500)",
        [&peer.peer_id])?;
    Ok(())
}

pub(super) fn contact(reference: &AssistantRef) -> Result<Contact> {
    let peers = PeerStore::open()?;
    let peer = resolve(&peers, &reference.instance_id)?;
    let db = Store::open_default()?.connection()?;
    let error = match request(
        &peers,
        &peer,
        Request::Lookup {
            assistant_id: reference.assistant_id.clone(),
        },
    ) {
        Ok(output) => {
            let contact: Contact = serde_json::from_value(output)?;
            require(
                &contact.reference == reference,
                "communication_identity_changed",
            )?;
            remember(&db, &peer, &contact)?;
            return Ok(contact);
        }
        Err(error) => error,
    };
    if error.code == "target_unavailable" {
        db.execute(
            "DELETE FROM pa_communication_contacts WHERE instance=?1 AND assistant=?2",
            params![reference.instance_id, reference.assistant_id],
        )?;
        return Err(fault("target_unavailable"));
    }
    if !error.is_transport() {
        return Err(fault_for_peer(error));
    }

    // A cached identity only supports an offline queue. The destination
    // checks the same exact active session at stage and commit.
    let prior = db.query_row(
        "SELECT body FROM pa_communication_contacts WHERE instance=?1 AND assistant=?2 AND epoch=?3",
        params![reference.instance_id,reference.assistant_id,peer.owner_pair_epoch],
        |row| row.get::<_,String>(0),
    ).optional()?;
    let Some(prior) = prior else {
        return Err(fault_for_peer(error));
    };
    Ok(serde_json::from_str(&prior)?)
}

fn references(message: &Message) -> Result<(AssistantRef, AssistantRef)> {
    fn reference(endpoint: &Endpoint) -> Result<AssistantRef> {
        let Endpoint::Assistant {
            instance_id,
            assistant_id,
            ..
        } = endpoint
        else {
            return Err(fault("invalid_arguments"));
        };
        let reference = AssistantRef {
            instance_id: instance_id.clone(),
            assistant_id: assistant_id.clone(),
        };
        reference.check()?;
        Ok(reference)
    }
    Ok((reference(&message.sender)?, reference(&message.recipient)?))
}

fn frozen(message: &Message) -> String {
    let mut value = json!({"id":message.id,"actionId":message.action_id,"requestDigest":message.request_digest,"sender":message.sender,
        "recipient":message.recipient,"senderKey":message.sender_key,"recipientKey":message.recipient_key,
        "senderSession":message.sender_session,"recipientSession":message.recipient_session,
        "kind":message.kind,"text":message.text,"summary":message.summary,"attachments":message.attachments,
        "grantId":message.grant_id,"generation":message.generation,"pairEpoch":message.pair_epoch});
    if !message.owner_images.is_empty() { value["ownerImages"] = json!(message.owner_images); }
    if let Some(depth) = message.tell_wake_depth { value["tellWakeDepth"] = json!(depth); }
    digest(&value)
}

/// Rebuild the transfer identity from the PA message. A chunk sender
/// cannot select a different recipient, proof, file or delivery mode.
fn image_manifest(message: &Message, resource_host: &str) -> Result<crate::peers::owner_images::Manifest> {
    use crate::peers::owner_images::{ArtifactGrant, Authority, Image, Manifest, Route};
    let (from,to) = references(message)?;
    let mut images = Vec::new();
    let mut origins = message.owner_images.iter();
    for attachment in &message.attachments {
        let Some(reference) = &attachment.owner_image_ref else { continue };
        let origin = origins.next().ok_or_else(|| fault("attachmentForwardDenied"))?;
        require(attachment.host_id == resource_host && origin["attachmentRef"] == *reference &&
            origin["origin"]["kind"] == "owner" && origin["origin"]["hostId"] == from.instance_id &&
            origin["origin"]["sessionId"] == message.sender_session, "attachmentForwardDenied")?;
        let field = |value: &Value| value.as_str().map(str::to_owned).ok_or_else(|| fault("attachmentForwardDenied"));
        images.push(Image {attachment_ref:reference.clone(),source_owner_session_id:message.sender_session.clone(),
            source_owner_message_id:field(&origin["origin"]["messageId"])?,
            mime:field(&origin["mime"])?,size:origin["size"].as_u64().ok_or_else(||fault("attachmentForwardDenied"))?,
            sha256:field(&origin["sha256"])?,artifact_grant:Some(ArtifactGrant {host_id:attachment.host_id.clone(),
                artifact_id:attachment.artifact_id.clone(),version:attachment.version,grant_id:attachment.grant_id.clone()})});
    }
    require(origins.next().is_none(), "attachmentForwardDenied")?;
    let epoch = message.pair_epoch.clone().ok_or_else(||fault("pair_changed"))?;
    let manifest = Manifest {version:2,pair_epoch:epoch.clone(),source_host_id:from.instance_id.clone(),
        target_host_id:to.instance_id.clone(),action_id:message.action_id.clone(),route_kind:Route::PaCommunication,
        delivery_id:message.id.clone(),delivery_mode:crate::agent_bus::delivery::AgentDeliveryMode::Passive,
        sender_session_id:message.sender_session.clone(),recipient_session_id:message.recipient_session.clone(),
        authority:Authority::AssistantContact {assistant_id:from.assistant_id,recipient_assistant_id:to.assistant_id,
            grant_revision:message.generation},images};
    manifest.validate(&from.instance_id,&to.instance_id,&epoch).map_err(fault_for_peer)?;
    Ok(manifest)
}

pub(crate) fn receive(
    peers: &PeerStore,
    sender: &Peer,
    body: Value,
    check_only: bool,
) -> peers::Result<Value> {
    let envelope: Envelope =
        serde_json::from_value(body).map_err(|_| PeerError::new("invalid_arguments", 400))?;
    if check_only != matches!(&envelope.request, Request::DirectorCheck { .. } | Request::ImageCheck { .. }) {
        return Err(PeerError::new("invalid_arguments", 400));
    }
    current(&peers.snapshot()?, sender, &envelope.epoch)?;
    let store = Store::open_default().map_err(peer_error)?;
    let local = crate::management::instance::instance_id();
    let result = match envelope.request {
        Request::Directory { after } => directory_page(&store, &after),
        Request::Lookup { assistant_id } => {
            lookup_local(&store, &assistant_id).map(|contact| json!(contact))
        }
        Request::Stage { message } => {
            let (from, to) = references(&message).map_err(peer_error)?;
            if from.instance_id != sender.peer_id
                || to.instance_id != local
                || message.pair_epoch.as_deref() != Some(&envelope.epoch)
            {
                return Err(PeerError::new("pair_changed", 403));
            }
            stage(peers, sender, &envelope.epoch, &store, &to, *message)
        }
        Request::Commit { id, digest } => {
            commit(peers, sender, &envelope.epoch, &store, &id, &digest)
        }
        Request::Receipt { id } => receipt(&store, sender, &envelope.epoch, &id),
        Request::ImageCheck{id,digest} => confirm_source_images(&store,sender,&envelope.epoch,&id,&digest),
        Request::DirectorContact {
            director,
            session_id,
            action_id,
            kind,
            text,
            communication_id,
            wake,
            wake_depth,
        } => {
            if director.instance_id != sender.peer_id {
                return Err(PeerError::new("director_required", 403));
            }
            if request(
                peers,
                sender,
                Request::DirectorCheck {
                    director: director.clone(),
                },
            )?["current"]
                != true
            {
                return Err(PeerError::new("director_required", 403));
            }
            let row = store
                .for_session(&session_id)
                .map_err(|_| PeerError::new("target_unavailable", 404))?;
            let contact = super::DirectorContact {
                action_id,
                recipient: AssistantRef::from_row(&row),
                recipient_session: session_id,
                director,
                kind,
                text,
                communication_id,
                wake,
                wake_depth: wake_depth.filter(|_| sender.policy.inbound.tell_wake
                    && sender.policy.inbound.review != peers::policy::Review::Always),
            };
            locked(peers, sender, &envelope.epoch, || {
                director_contact_local(&store, &contact, Some(&envelope.epoch))
            })
        }
        Request::DirectorCheck { director } => {
            if director.instance_id != local {
                return Err(PeerError::new("director_required", 403));
            }
            super::super::host::read_directory(|roster| verify_seat(roster, &director))
                .map(|_| json!({"current":true}))
        }
        Request::DirectorReceipt { id, caller } => {
            director_receipt_inbound(peers, &store, sender, &envelope.epoch, &caller, &id)
        }
        Request::ContactReply(reply) => {
            let id = receive_contact_reply(&store, sender, &envelope.epoch, reply)?;
            Ok(json!({"messageId":id}))
        }
    };
    result.map_err(peer_error)
}

#[derive(Deserialize)]
#[serde(rename_all="camelCase",deny_unknown_fields)]
struct ImageChunk {
    epoch: String,
    communication_id: String,
    manifest_digest: String,
    ordinal: usize,
    offset: u64,
    data: String,
}

pub(crate) fn receive_image_chunk(peers:&PeerStore, sender:&Peer, body:Value) -> peers::Result<Value> {
    use base64::{engine::general_purpose::STANDARD,Engine};
    use crate::peers::owner_images::{staging,CHUNK_BYTES,FEATURE};
    let chunk: ImageChunk = serde_json::from_value(body).map_err(|_|PeerError::new("invalid_image_chunk",400))?;
    current(&peers.snapshot()?,sender,&chunk.epoch)?;
    if !sender.negotiated_features.iter().any(|f|f==FEATURE) || chunk.data.len()>CHUNK_BYTES.div_ceil(3)*4 {
        return Err(PeerError::new("attachmentForwardDenied",403));
    }
    let bytes=STANDARD.decode(chunk.data).map_err(|_|PeerError::new("invalid_image_chunk",400))?;
    let store=Store::open_default().map_err(peer_error)?;
    let message=inbound_message(&store,sender,&chunk.epoch,&chunk.communication_id).map_err(peer_error)?;
    let manifest=image_manifest(&message,&sender.host_id).map_err(peer_error)?;
    if message.state!=MessageState::Staged || manifest.digest()?!=chunk.manifest_digest {
        return Err(PeerError::new("attachmentMessageConflict",409));
    }
    attachment_check(&message.attachments,&message.recipient_session).map_err(peer_error)?;
    let (_,to)=references(&message).map_err(peer_error)?;
    if lookup_local(&store,&to.assistant_id).map_err(peer_error)?.session_id!=message.recipient_session {
        return Err(PeerError::new("attachmentForwardDenied",403));
    }
    let now=Utc::now().timestamp();
    locked(peers,sender,&chunk.epoch,|| {
        let mut db=store.connection()?;
        staging::reserve(&mut db,&manifest,&sender.peer_id,&to.instance_id,&chunk.epoch,now)?;
        staging::put_chunk(&mut db,&manifest,chunk.ordinal,chunk.offset,&bytes,now)?;
        Ok(json!({"manifestDigest":chunk.manifest_digest,"ordinal":chunk.ordinal,"nextOffset":chunk.offset+bytes.len() as u64}))
    }).map_err(peer_error)
}

pub(super) fn director_contact(
    home: &str,
    director: &DirectorRef,
    session: &str,
    args: &Value,
) -> Result<Value> {
    let peers = PeerStore::open()?;
    let peer = resolve(&peers, home)?;
    let field = |key: &str| args[key].as_str().ok_or_else(|| fault("invalid_arguments"));
    let kind = if field("kind")? == "reply" {
        Operation::Reply
    } else {
        Operation::Note
    };
    let wake_supported = peer.negotiated_features.iter()
        .any(|feature| feature == super::super::message_wake::FEATURE);
    if wake_supported {
        super::super::message_wake::record_origin(
            &peer.peer_id, peer.owner_pair_epoch.as_deref().ok_or_else(|| fault("pair_changed"))?,
            &director_contact_id(director, field("actionId")?), &director.session_id, session, Some(director),
        )?;
    }
    request(
        &peers,
        &peer,
        Request::DirectorContact {
            director: director.clone(),
            session_id: session.into(),
            action_id: field("actionId")?.into(),
            kind,
            text: field("text")?.into(),
            communication_id: args["communicationId"].as_str().map(str::to_owned),
            wake: wake_supported.then(|| args["wake"].as_bool()).flatten(),
            wake_depth: (wake_supported && args["wake"] != false)
                .then(|| super::super::message_wake::next_depth(&director.session_id, session)),
        },
    )
    .map_err(fault_for_peer)
}

pub(super) fn director_receipt(home: &str, caller: &str, id: &str) -> Result<Value> {
    let peers = PeerStore::open()?;
    let peer = resolve(&peers, home)?;
    request(
        &peers,
        &peer,
        Request::DirectorReceipt {
            id: id.into(),
            caller: caller.into(),
        },
    )
    .map_err(fault_for_peer)
}

fn director_receipt_inbound(
    peers: &PeerStore,
    store: &Store,
    source: &Peer,
    epoch: &str,
    caller: &str,
    id: &str,
) -> Result<Value> {
    let message =
        message_read(&store.connection()?, id)?.ok_or_else(|| fault("communication_not_found"))?;
    let director = message
        .sender
        .director_ref()
        .ok_or_else(|| fault("communication_not_found"))?;
    require(
        message.sender_session == caller
            && message.pair_epoch.as_deref() == Some(epoch)
            && director.instance_id == source.peer_id,
        "communication_not_found",
    )?;
    require(
        request(peers, source, Request::DirectorCheck { director }).map_err(fault_for_peer)?
            ["current"]
            == true,
        "communication_not_found",
    )?;
    Ok(json!({"receipt":message.receipt(),"reply":message.reply}))
}

fn directory_page(store: &Store, after: &str) -> Result<Value> {
    require(after.len() <= 180, "invalid_arguments")?;
    let rows = store.list(after, 50)?;
    let items = rows
        .iter()
        .filter_map(|row| Contact::local(row).ok())
        .collect::<Vec<_>>();
    let next = (rows.len() == 50).then(|| &rows.last().expect("full page").id);
    Ok(json!({"items":items,"next":next}))
}

fn lookup_local(store: &Store, id: &str) -> Result<Contact> {
    Contact::local(&store.get(id).map_err(|_| fault("target_unavailable"))?)
}

fn locked<T>(
    peers: &PeerStore,
    sender: &Peer,
    epoch: &str,
    body: impl FnOnce() -> Result<T>,
) -> Result<T> {
    peers
        .with(|state| {
            current(state, sender, epoch)?;
            body().map_err(peer_error)
        })
        .map_err(fault_for_peer)
}

fn stage(
    peers: &PeerStore,
    sender: &Peer,
    epoch: &str,
    store: &Store,
    to: &AssistantRef,
    mut message: Message,
) -> Result<Value> {
    // Image provenance must come through the negotiated transfer admission.
    // Legacy communication envelopes do not prove an owner image source.
    let has_images=message.attachments.iter().any(|a|a.owner_image_ref.is_some()) || !message.owner_images.is_empty();
    let image_transfer=if has_images {
        require(sender.negotiated_features.iter().any(|f|f==crate::peers::owner_images::FEATURE),"attachmentForwardDenied")?;
        Some(image_manifest(&message,&sender.host_id)?)
    } else {None};
    require(
        message.state == MessageState::Queued
            && message.revision == 1
            && message.reply.is_none()
            && message.reason.is_none()
            && message.in_reply_to.is_none()
            && matches!(message.kind, Operation::Note | Operation::Request),
        "invalid_arguments",
    )?;
    let (from, _) = references(&message)?;
    if message.tell_wake_depth.is_some() {
        require(sender.negotiated_features.iter().any(|feature| feature == TELL_FEATURE), "capability_required")?;
    }
    require(
        message.id
            == format!(
                "pc-{}",
                digest(&(&from, &message.sender_session, &message.action_id))
            )
            && message.sender_key == from.key()
            && message.recipient_key == to.key()
            && message.grant_id == peer_grant_id(&from, to),
        "invalid_arguments",
    )?;
    validated_text(&message.text, Some(&message.summary))?;
    super::super::bounded(&message.action_id, 160)?;
    let contact = lookup_local(store, &to.assistant_id)?;
    require(
        contact.session_id == message.recipient_session,
        "communication_identity_changed",
    )?;
    attachment_check(&message.attachments, &contact.session_id)?;
    locked(peers, sender, epoch, || {
        let mut db = store.connection()?;
        let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let current = Contact::local(&Store::read(&tx, &to.assistant_id)?)?;
        require(
            current.session_id == contact.session_id,
            "communication_identity_changed",
        )?;
        let hash = frozen(&message);
        if let Some(prior) = message_read(&tx, &message.id)? {
            require(frozen(&prior) == hash, "action_conflict")?;
            if has_images && prior.state != MessageState::Staged {
                return Ok(json!({"id":message.id,"digest":hash,"delivered":prior.receipt()}));
            }
        } else {
            let count: i64 = tx.query_row("SELECT count(*) FROM (SELECT 1 FROM pa_communication_messages
                WHERE target=?1 AND json_extract(body,'$.state') IN ('staged','delivered','accepted')
                AND json_extract(body,'$.kind')='request' LIMIT 100)",[to.key()],|row|row.get(0))?;
            require(
                message.kind != Operation::Request || count < 100,
                "communication_inbox_full",
            )?;
            message.state = MessageState::Staged;
            message.updated_at = Utc::now();
            message_save(&tx, &message)?;
        }
        tx.commit()?;
        let mut result=json!({"id":message.id,"digest":hash});
        if let Some(manifest)=&image_transfer {
            let digest=crate::peers::owner_images::staging::reserve(&mut db,manifest,&sender.peer_id,&to.instance_id,epoch,Utc::now().timestamp())?;
            result["manifestDigest"]=json!(digest);
            result["nextChunk"]=json!(crate::peers::owner_images::staging::next_missing(&db,manifest)?);
        }
        Ok(result)
    })
}

fn inbound_message(store: &Store, sender: &Peer, epoch: &str, id: &str) -> Result<Message> {
    let message =
        message_read(&store.connection()?, id)?.ok_or_else(|| fault("target_unavailable"))?;
    let (from, to) = references(&message)?;
    require(
        message.pair_epoch.as_deref() == Some(epoch)
            && from.instance_id == sender.peer_id
            && to.instance_id == crate::management::instance::instance_id(),
        "pair_changed",
    )?;
    Ok(message)
}

// All PA writes, including the wake and image payloads, are uncommitted
// until the same pair is confirmed under the peer lock. Never wait for it.
fn publish_images(
    peers: &PeerStore, sender: &Peer, epoch: &str, tx: rusqlite::Transaction<'_>,
) -> Result<()> {
    peers.try_with_snapshot(|state| {
        let peer = current(state, sender, epoch)?;
        if peer.host_id != sender.host_id
            || !peer.negotiated_features.iter().any(|f| f == peers::owner_images::FEATURE)
        {
            return Err(PeerError::new("pair_changed", 403));
        }
        tx.commit().map_err(|error| peer_error(error.into()))
    }).map_err(fault_for_peer)
}

fn commit(
    peers: &PeerStore,
    sender: &Peer,
    epoch: &str,
    store: &Store,
    id: &str,
    hash: &str,
) -> Result<Value> {
    let staged = inbound_message(store, sender, epoch, id)?;
    let (_, to) = references(&staged)?;
    require(frozen(&staged) == hash, "action_conflict")?;
    if staged.state != MessageState::Staged {
        return Ok(staged.receipt());
    }
    attachment_check(&staged.attachments, &staged.recipient_session)?;
    if !staged.owner_images.is_empty() {
        let proof=request(peers,sender,Request::ImageCheck{id:id.into(),digest:hash.into()}).map_err(fault_for_peer)?;
        require(proof["id"]==id && proof["digest"]==hash,"attachmentForwardDenied")?;
    }
    let deliver = |tx: &rusqlite::Transaction<'_>, mut message: Message| -> Result<Value> {
        require(frozen(&message) == hash, "action_conflict")?;
        let active = Contact::local(&Store::read(tx, &to.assistant_id)?)?;
        require(
            active.session_id == message.recipient_session,
            "communication_identity_changed",
        )?;
        if message.state == MessageState::Staged {
            if !message.owner_images.is_empty() {
                use crate::peers::owner_images::staging;
                let manifest=image_manifest(&message,&sender.host_id)?;
                let now=Utc::now().timestamp();
                for (ordinal,image) in manifest.images.iter().enumerate() {
                    let bytes=staging::verified_bytes(tx,&manifest,ordinal,now)?;
                    // Publish to the recipient namespace only on durable admission.
                    store_delivered_image(tx,&message.recipient_session,&message.id,ordinal,&image.sha256,&bytes)?;
                }
                // Remove payloads explicitly: this connection may not enable FK cascades.
                let digest=manifest.digest().map_err(fault_for_peer)?;
                tx.execute("DELETE FROM image_chunks WHERE digest=?1",[&digest])?;
                tx.execute("DELETE FROM image_reservations WHERE digest=?1",[&digest])?;
            }
            // An inbox cursor may already have passed this hidden staging
            // row. Allocate its public position only when delivery commits.
            tx.execute(
                "UPDATE pa_communication_messages
                SET seq=(SELECT COALESCE(MAX(seq),0)+1 FROM pa_communication_messages) WHERE id=?1",
                [id],
            )?;
            message.state = MessageState::Delivered;
            message.revision = 2;
            message.updated_at = Utc::now();
            message_save(tx, &message)?;
            if let Some(depth) = message.tell_wake_depth {
                wake_inbox(tx, &active, &message, Some(depth))?;
            }
        }
        Ok(message.receipt())
    };
    let result = if staged.owner_images.is_empty() {
        locked(peers, sender, epoch, || {
            let mut db = store.connection()?;
            let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            let message = message_read(&tx, id)?.ok_or_else(|| fault("target_unavailable"))?;
            let receipt = deliver(&tx, message)?;
            tx.commit()?;
            Ok(receipt)
        })?
    } else {
        use crate::peers::owner_images::staging;
        let manifest = image_manifest(&staged, &sender.host_id)?;
        let mut db = store.connection()?;
        // Leave WAL checkpoint work to connection close / other writers.
        db.pragma_update(None, "wal_autocheckpoint", 0)?;
        let (tx, digest) = staging::prepare_reservation(
            &mut db, &manifest, &sender.peer_id, &to.instance_id, epoch, Utc::now().timestamp(),
        )?;
        let message = message_read(&tx, id)?.ok_or_else(|| fault("target_unavailable"))?;
        require(frozen(&message) == hash, "action_conflict")?;
        if message.state != MessageState::Staged {
            // A concurrent Commit won. Discard our provisional reservation.
            tx.rollback()?;
            current(&peers.snapshot()?, sender, epoch)?;
            return Ok(message.receipt());
        }
        let receipt = if let Some(chunk) = staging::next_missing(&tx, &manifest)? {
            json!({"manifestDigest":digest,"nextChunk":chunk})
        } else {
            deliver(&tx, message)?
        };
        publish_images(peers, sender, epoch, tx)?;
        receipt
    };
    if result.get("nextChunk").is_none() { notify(store, &to.assistant_id)?; }
    Ok(result)
}

fn confirm_source_images(store:&Store, peer:&Peer, epoch:&str, id:&str, hash:&str)->Result<Value> {
    let message=message_read(&store.connection()?,id)?.ok_or_else(||fault("attachmentForwardDenied"))?;
    let (from,to)=references(&message)?;
    require(from.instance_id==crate::management::instance::instance_id() && to.instance_id==peer.peer_id &&
        message.pair_epoch.as_deref()==Some(epoch) && message.state==MessageState::Final && frozen(&message)==hash,
        "attachmentForwardDenied")?;
    let source=store.for_session(&message.sender_session)?;
    let target=Contact{reference:to,session_id:message.recipient_session.clone(),label:String::new()};
    let grant=peer_permission(&store.connection()?,&source,&target,message.kind)?;
    require(grant.id==message.grant_id && grant.generation==message.generation,"communication_revoked")?;
    let manifest=image_manifest(&message,&crate::peers::pair::host())?;
    for image in &manifest.images {
        let proof=image.artifact_grant.as_ref().ok_or_else(||fault("attachmentForwardDenied"))?;
        let snapshot=crate::management::v2::owner_images::assistant_snapshot(&message.sender_session,&source,&image.attachment_ref)
            .map_err(|_|fault("attachmentForwardDenied"))?;
        require(snapshot.message_id==image.source_owner_message_id &&
            crate::asks::sha256_hex(&snapshot.bytes)==image.sha256 && crate::mention_grants::peer_use::resource_read_exact(
                peer,&message.recipient_session,&proof.artifact_id,proof.version,&proof.grant_id)?, "attachmentForwardDenied")?;
    }
    Ok(json!({"id":id,"digest":hash}))
}

fn receipt(store: &Store, sender: &Peer, epoch: &str, id: &str) -> Result<Value> {
    let message = inbound_message(store, sender, epoch, id)?;
    require(message.state != MessageState::Staged, "target_unavailable")?;
    let (_, to) = references(&message)?;
    require(
        lookup_local(store, &to.assistant_id)?.session_id == message.recipient_session,
        "communication_identity_changed",
    )?;
    Ok(json!({"receipt":message.receipt(),"reply":message.reply}))
}

pub(crate) fn tick(peers: &PeerStore, to: &Peer) -> Result<()> {
    let state = peers.snapshot()?;
    if !allowed(&state, to) || !Store::present()? {
        return Ok(());
    }
    let store = Store::open_default()?;
    let db = store.connection()?;
    send_contact_replies(peers, to, &db)?;
    let origin = crate::management::instance::instance_id();
    let messages = due_messages(&db, &origin, &to.peer_id, Utc::now())?;
    for body in messages {
        let stub: Message = serde_json::from_str(&body)?;
        let Some(message) = message_read(&db, &stub.id)? else { continue };
        db.execute(
            "UPDATE pa_communication_messages SET last_attempt_ms=?1 WHERE id=?2",
            params![Utc::now().timestamp_millis(), message.id],
        )?;
        let _ = drive(peers, to, &store, message);
    }
    db.execute(
        "DELETE FROM pa_communication_messages WHERE json_extract(body,'$.state')='staged'
        AND updated_at<?1",
        [(Utc::now() - Duration::hours(24)).timestamp_millis()],
    )?;
    Ok(())
}

fn send_contact_replies(peers: &PeerStore, to: &Peer, db: &Connection) -> Result<()> {
    let Some(epoch) = to.owner_pair_epoch.as_deref().filter(|_| to.negotiated_features.iter()
        .any(|feature| feature == super::super::message_wake::FEATURE)) else {
        return Ok(());
    };
    let now = Utc::now().timestamp();
    db.execute("DELETE FROM pa_contact_reply_outbox WHERE peer=?1 AND epoch<>?2", params![to.peer_id,epoch])?;
    let replies = db.prepare("SELECT id,body FROM pa_contact_reply_outbox WHERE peer=?1 AND retry_at<=?2
        ORDER BY retry_at,id LIMIT 4")?.query_map(params![to.peer_id,now], |row|
            Ok((row.get::<_,String>(0)?,row.get::<_,String>(1)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (id, body) in replies {
        let reply = serde_json::from_str(&body)?;
        match request(peers, to, Request::ContactReply(reply)) {
            Ok(_) | Err(PeerError { status: 403 | 404, .. }) => {
                db.execute("DELETE FROM pa_contact_reply_outbox WHERE peer=?1 AND id=?2 AND epoch=?3", params![to.peer_id,id,epoch])?;
            }
            Err(_) => {
                db.execute("UPDATE pa_contact_reply_outbox SET retry_at=?4 WHERE peer=?1 AND id=?2 AND epoch=?3",
                    params![to.peer_id,id,epoch,now+30])?;
            }
        }
    }
    Ok(())
}

fn receive_contact_reply(
    store: &Store, peer: &Peer, epoch: &str, reply: super::super::message_wake::RemoteReply,
) -> peers::Result<String> {
    use crate::peers::tells;
    let local = crate::management::instance::instance_id();
    if !peer.negotiated_features.iter().any(|feature| feature == super::super::message_wake::FEATURE)
        || !peers::names::full_session_id(&reply.assistant_session)
        || !peers::names::full_session_id(&reply.recipient)
        || !(1..=180).contains(&reply.id.len())
        || validated_text(&reply.text, Some("Personal Assistant reply")).is_err()
    {
        return Err(PeerError::new("invalid_arguments", 400));
    }
    if !super::super::message_wake::origin_matches(&store.connection()?, &peer.peer_id, epoch,
        &reply.id, &reply.recipient, &reply.assistant_session, reply.director.as_ref())?
    {
        return Err(PeerError::new("communication_not_found", 403));
    }
    if let Some(director) = &reply.director {
        if director.session_id != reply.recipient || director.instance_id != local {
            return Err(PeerError::new("director_required", 403));
        }
        super::super::host::read_directory(|roster| verify_seat(roster, director)).map_err(peer_error)?;
    }
    let fresh = PeerStore::open()?.snapshot()?;
    let peer = current(&fresh, peer, epoch)?;
    peers::asks::validate_inbound(peer, &reply.recipient)?;
    let directory = crate::asks::directory::Directory::load()
        .map_err(|_| PeerError::new("persistence_unavailable", 503))?;
    let target = directory.get(&reply.recipient).ok_or_else(|| PeerError::new("recipient_outside_boundary", 403))?;
    let depth = reply.depth.filter(|depth| *depth > 0)
        .filter(|_| tells::wake_refusal(peer, target, || tells::production_target_caps(&reply.recipient)).is_none());
    let facts = crate::agent_bus::peer_tell::PeerTellFacts {
        grant_proof: None,
        peer_id: peer.peer_id.clone(),
        host: peer.label.clone(),
        sender_id: reply.assistant_session,
        sender_name: None,
        tell_id: reply.id.clone(),
        contact_wake_depth: depth,
        wake_downgraded: None,
    };
    let message_id = format!("{}{}", crate::agent_bus::peer_tell::MESSAGE_ID_PREFIX,
        &digest(&("contact-reply", &peer.peer_id, epoch, &reply.id))[..32]);
    let ledger = crate::management::v2::agent_bus_state::agent_bus_message_repository()?;
    if let Some(prior) = ledger.peer_tell_by_external_id(
        &message_id, &peer.peer_id, &facts.sender_id, &reply.recipient,
    )? {
        return Ok(prior.message_id);
    }
    tells::bus_delivery(&tells::Delivery {
        target: &reply.recipient,
        text: &reply.text,
        facts: &facts,
        message_id: &message_id,
        wake: depth.is_some(),
    })
}

pub(super) fn due_messages(
    db: &Connection,
    origin: &str,
    target: &str,
    now: DateTime<Utc>,
) -> Result<Vec<String>> {
    let mut sends = db.prepare("SELECT body FROM pa_communication_messages WHERE json_extract(body,'$.sender.instanceId')=?1
          AND json_extract(body,'$.recipient.instanceId')=?2 AND json_extract(body,'$.state') IN ('queued','final')
        ORDER BY last_attempt_ms,seq LIMIT 4")?;
    let mut messages = sends
        .query_map(params![origin, target], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    // One receipt slot preserves progress without delaying fresh deliveries
    // behind an arbitrarily large history of unanswered messages.
    let receipt:Option<String> = db.query_row("SELECT body FROM pa_communication_messages WHERE json_extract(body,'$.sender.instanceId')=?1
          AND json_extract(body,'$.recipient.instanceId')=?2 AND json_extract(body,'$.state') IN ('delivered','accepted')
          AND receipt_poll_stopped=0 AND updated_at>=?3 AND last_attempt_ms<=?4
        ORDER BY last_attempt_ms,seq LIMIT 1",
        params![origin,target,(now-Duration::days(30)).timestamp_millis(),
            (now-Duration::seconds(10)).timestamp_millis()],|row|row.get(0)).optional()?;
    messages.extend(receipt);
    Ok(messages)
}

fn drive(peers: &PeerStore, to: &Peer, store: &Store, mut message: Message) -> Result<()> {
    let (from, target) = references(&message)?;
    if message.pair_epoch != to.owner_pair_epoch {
        return block(store, &message, &from, "pair_changed");
    }
    if message.tell_wake_depth.is_some() && message.state == MessageState::Queued
        && !to.negotiated_features.iter().any(|feature| feature == TELL_FEATURE)
        && !peers.get(&to.peer_id).map_err(fault_for_peer)?.negotiated_features.iter().any(|feature| feature == TELL_FEATURE)
    {
        return block(store, &message, &from, TELL_UPGRADE_REQUIRED);
    }
    let epoch = message
        .pair_epoch
        .clone()
        .ok_or_else(|| fault("pair_changed"))?;
    let hash = frozen(&message);
    if message.state == MessageState::Queued {
        let fresh = message_read(&store.connection()?, &message.id)?
            .ok_or_else(|| fault("communication_not_found"))?;
        if fresh.state != MessageState::Queued {
            return Ok(());
        }
        let proof = match request(
            peers,
            to,
            Request::Stage {
                message: Box::new(message.clone()),
            },
        ) {
            Ok(proof) => proof,
            Err(error) => return handle_delivery_error(store, &message, &from, error),
        };
        require(
            proof["id"] == message.id && proof["digest"] == hash,
            "action_conflict",
        )?;
        if !message.owner_images.is_empty() {
            let manifest = image_manifest(&message,&crate::peers::pair::host())?;
            let digest=manifest.digest().map_err(fault_for_peer)?;
            require(proof["manifestDigest"]==digest && proof.get("nextChunk").is_some(),"action_conflict")?;
            if !proof["nextChunk"].is_null() {
                let (ordinal,offset):(usize,u64)=serde_json::from_value(proof["nextChunk"].clone())?;
                send_image_chunk(peers,to,store,&message,&manifest,ordinal,offset)?;
                return Ok(());
            }
        }
        let authorization = peers.with(|state| {
            current(state, to, &epoch)?;
            finalize(store, &message, &from, &target).map_err(|error| {
                match error
                    .downcast_ref::<super::super::Fault>()
                    .map(|fault| fault.0)
                {
                    Some(
                        code @ ("communication_revoked"
                        | "communication_not_allowed"
                        | "communication_identity_changed"),
                    ) => PeerError::new(code, 403),
                    _ => peer_error(error),
                }
            })
        });
        match authorization {
            Ok(confirmed) => message = confirmed,
            Err(error) => return handle_delivery_error(store, &message, &from, error),
        }
    }

    let confirmed = if message.state == MessageState::Final {
        request(
            peers,
            to,
            Request::Commit {
                id: message.id.clone(),
                digest: hash,
            },
        )
        .map(|receipt| json!({"receipt":receipt}))
    } else {
        request(
            peers,
            to,
            Request::Receipt {
                id: message.id.clone(),
            },
        )
    };
    let confirmed = match confirmed {
        Ok(receipt) => receipt,
        Err(error) => return handle_delivery_error(store, &message, &from, error),
    };
    if let Some(chunk) = confirmed.pointer("/receipt/nextChunk") {
        require(message.state == MessageState::Final && !message.owner_images.is_empty(), "action_conflict")?;
        let manifest = image_manifest(&message, &crate::peers::pair::host())?;
        let digest = manifest.digest().map_err(fault_for_peer)?;
        require(confirmed["receipt"]["manifestDigest"] == digest, "action_conflict")?;
        let (ordinal, offset) = serde_json::from_value(chunk.clone())?;
        return send_image_chunk(peers,to,store,&message,&manifest,ordinal,offset);
    }
    record_confirmation(store, &message, &from, &target, &confirmed)
}

fn send_image_chunk(peers:&PeerStore,to:&Peer,store:&Store,message:&Message,
    manifest:&crate::peers::owner_images::Manifest,ordinal:usize,offset:u64)->Result<()> {
    // Final reaches this point only after Commit explicitly returned a
    // matching manifest and a missing chunk. An uncertain Commit stays Final.
    let result = transfer_chunk(peers, to, store, message, manifest, ordinal, offset);
    settle_chunk(store, message, result)
}

pub(super) fn settle_chunk(store: &Store, message: &Message, result: Result<()>) -> Result<()> {
    let Err(error) = result else { return Ok(()) };
    let Some(&super::super::Fault(code)) = error.downcast_ref() else { return Err(error) };
    let reason = match code {
        "assistant_required" => "communication_identity_changed",
        code if permanent_denial(code) => code,
        _ => return Err(error),
    };
    let (from, _) = references(message)?;
    block(store, message, &from, reason)
}

fn transfer_chunk(peers:&PeerStore,to:&Peer,store:&Store,message:&Message,
    manifest:&crate::peers::owner_images::Manifest,ordinal:usize,offset:u64)->Result<()> {
    use base64::{engine::general_purpose::STANDARD,Engine};
    use crate::peers::owner_images::{CHUNK_ROUTE,CHUNK_BYTES};
    let image=manifest.images.get(ordinal).ok_or_else(||fault("invalid_image_chunk"))?;
    require(offset<image.size && offset % CHUNK_BYTES as u64==0, "invalid_image_chunk")?;
    let source=store.for_session(&message.sender_session)?;
    let (_,target)=references(message)?;
    let contact=Contact{reference:target,session_id:message.recipient_session.clone(),label:String::new()};
    let grant=peer_permission(&store.connection()?,&source,&contact,message.kind)?;
    require(grant.id==message.grant_id && grant.generation==message.generation, "communication_revoked")?;
    let snapshot=crate::management::v2::owner_images::assistant_snapshot(&message.sender_session,&source,&image.attachment_ref)?;
    require(snapshot.message_id==image.source_owner_message_id && snapshot.bytes.len() as u64==image.size &&
        crate::asks::sha256_hex(&snapshot.bytes)==image.sha256,"attachmentForwardDenied")?;
    let end=(offset as usize+CHUNK_BYTES).min(snapshot.bytes.len());
    let digest=manifest.digest().map_err(fault_for_peer)?;
    let body=json!({"epoch":manifest.pair_epoch,"communicationId":message.id,"manifestDigest":digest,
        "ordinal":ordinal,"offset":offset,"data":STANDARD.encode(&snapshot.bytes[offset as usize..end])});
    let response=peers::client::call(peers,to,"POST",CHUNK_ROUTE,Some(&body))
        .map_err(|error| {
            if error.retryable || error.status == 429 || error.status >= 500 {
                anyhow::Error::new(error)
            } else {
                fault_for_peer(error)
            }
        })?;
    require(response["manifestDigest"]==digest && response["ordinal"]==ordinal && response["nextOffset"]==end,"action_conflict")
}

fn finalize(
    store: &Store,
    candidate: &Message,
    source: &AssistantRef,
    target: &AssistantRef,
) -> Result<Message> {
    let mut db = store.connection()?;
    let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let mut message =
        message_read(&tx, &candidate.id)?.ok_or_else(|| fault("target_unavailable"))?;
    require(
        message.state == MessageState::Queued && frozen(&message) == frozen(candidate),
        "action_conflict",
    )?;
    let origin = Store::read(&tx, &source.assistant_id)?;
    let active = Contact::local(&origin)?;
    require(
        active.session_id == message.sender_session,
        "communication_identity_changed",
    )?;
    let recipient = Contact {
        reference: target.clone(),
        session_id: message.recipient_session.clone(),
        label: String::new(),
    };
    let grant = peer_permission(&tx, &origin, &recipient, message.kind)?;
    require(
        grant.id == message.grant_id && grant.generation == message.generation,
        "communication_revoked",
    )?;
    message.state = MessageState::Final;
    message_save(&tx, &message)?;
    tx.commit()?;
    Ok(message)
}

fn handle_delivery_error(
    store: &Store,
    message: &Message,
    from: &AssistantRef,
    error: PeerError,
) -> Result<()> {
    if permanent_denial(&error.code) {
        block(store, message, from, &error.code)
    } else {
        Err(fault_for_peer(error))
    }
}

fn permanent_denial(code: &str) -> bool {
    matches!(code, "attachmentForwardDenied" | "pair_changed"
        | "communication_revoked"
        | "communication_not_allowed"
        | "target_unavailable"
        | "communication_identity_changed"
        | "communication_attachment_not_granted"
        | "communication_inbox_full")
}

fn block(store: &Store, snapshot: &Message, from: &AssistantRef, reason: &str) -> Result<()> {
    let mut db = store.connection()?;
    let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let mut message =
        message_read(&tx, &snapshot.id)?.ok_or_else(|| fault("communication_not_found"))?;
    if matches!(message.state, MessageState::Queued | MessageState::Final) {
        // A late Stage/chunk rejection cannot settle a newer Commit.
        if message.state != snapshot.state || message.revision != snapshot.revision
            || frozen(&message) != frozen(snapshot)
        {
            return Ok(());
        }
        message.state = MessageState::Blocked;
        message.reason = Some(reason.into());
        message.revision += 1;
        message.updated_at = Utc::now();
        message_save(&tx, &message)?;
        tx.commit()?;
        return notify(store, &from.assistant_id);
    }
    if matches!(
        message.state,
        MessageState::Delivered | MessageState::Accepted
    ) && matches!(
        reason,
        "pair_changed" | "target_unavailable" | "communication_identity_changed"
    ) {
        // A permanent identity loss ends receipt monitoring. Keep the
        // existing delivered or accepted state in history.
        tx.execute(
            "UPDATE pa_communication_messages SET receipt_poll_stopped=1 WHERE id=?1",
            [&snapshot.id],
        )?;
    }
    tx.commit()?;
    Ok(())
}

fn record_confirmation(
    store: &Store,
    snapshot: &Message,
    from: &AssistantRef,
    to: &AssistantRef,
    confirmed: &Value,
) -> Result<()> {
    let receipt = &confirmed["receipt"];
    let state: MessageState = serde_json::from_value(receipt["state"].clone())?;
    let revision = receipt["revision"]
        .as_u64()
        .ok_or_else(|| fault("invalid_arguments"))?;
    require(
        receipt["communicationId"] == snapshot.id
            && matches!(
                state,
                MessageState::Delivered
                    | MessageState::Accepted
                    | MessageState::Declined
                    | MessageState::Replied
                    | MessageState::Reported
            )
            && (2..=4).contains(&revision),
        "invalid_arguments",
    )?;
    let reply = confirmed["reply"].as_str().map(str::to_owned);
    if let Some(reply) = &reply {
        validated_text(reply, None)?;
    }
    let mut db = store.connection()?;
    let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let mut message =
        message_read(&tx, &snapshot.id)?.ok_or_else(|| fault("communication_not_found"))?;
    if revision <= message.revision
        || !matches!(
            message.state,
            MessageState::Final | MessageState::Delivered | MessageState::Accepted
        )
    {
        return Ok(());
    }
    if message.state == MessageState::Final {
        let origin = Store::read(&tx, &from.assistant_id)?;
        let grant = default_grant(&origin, to, None);
        let mut grant = find_grant(&tx, &from.assistant_id, &grant.id)?.unwrap_or(grant);
        mark_used(&tx, &from.assistant_id, &mut grant, Utc::now())?;
    }
    message.state = state;
    message.revision = revision;
    message.reply = reply;
    message.updated_at = Utc::now();
    message_save(&tx, &message)?;
    tx.commit()?;
    notify(store, &from.assistant_id)
}

#[cfg(test)]
mod image_publication_tests {
    use super::*;

    #[test]
    fn publication_rolls_back_on_pair_contention_and_revocation() {
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let root = crate::config::paths::runtime_dir().unwrap();
        let peers = PeerStore::at(root.join("peers"));
        let mut sender = peers::tests::peer();
        sender.owner_pair_epoch = Some("epoch".into());
        sender.owner_pair_confirmed = true;
        for feature in [FEATURE, peers::pa_scope::FEATURE, peers::owner_images::FEATURE] {
            sender.negotiated_features.push(feature.into());
        }
        let other = peers::tests::peer();
        peers.with(|state| {
            state.settings.enabled = true;
            for peer in [&sender, &other] {
                state.peers.insert(peer.peer_id.clone(), peer.clone());
            }
            Ok(())
        }).unwrap();
        let mut db = Connection::open(root.join("publish.sqlite")).unwrap();
        db.execute_batch("PRAGMA journal_mode=WAL; CREATE TABLE images(payload BLOB)").unwrap();
        let reader = Connection::open(root.join("publish.sqlite")).unwrap();
        let visible = || reader.query_row("SELECT count(*) FROM images", [], |r| r.get::<_, i64>(0)).unwrap();
        let prepare = |tx: &rusqlite::Transaction<'_>| {
            tx.execute("INSERT INTO images VALUES(zeroblob(131072))", []).unwrap();
            assert_eq!(visible(), 0);
        };
        let tx = db.transaction().unwrap();
        prepare(&tx);
        peers.with(|state| {
            state.peers.get_mut(&other.peer_id).unwrap().label = "other".into();
            let err = publish_images(&peers, &sender, "epoch", tx).unwrap_err();
            assert_eq!(err.downcast_ref::<PeerError>().unwrap().status, 503);
            Ok(())
        }).unwrap();
        assert_eq!(visible(), 0);

        let tx = db.transaction().unwrap();
        prepare(&tx);
        peers.with(|state| {
            state.peers.get_mut(&sender.peer_id).unwrap().owner_pair_epoch = Some("next".into());
            Ok(())
        }).unwrap();
        let err = publish_images(&peers, &sender, "epoch", tx).unwrap_err();
        assert_eq!(err.to_string(), "pair_changed");
        assert_eq!(visible(), 0);

        let tx = db.transaction().unwrap();
        prepare(&tx);
        let fresh = peers.get(&sender.peer_id).unwrap();
        publish_images(&peers, &fresh, "next", tx).unwrap();
        assert_eq!(visible(), 1);
    }
}

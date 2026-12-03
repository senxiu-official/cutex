use super::*;
use crate::peers::{self,owner_images::{staging,Authority,Manifest,Route,CHUNK_BYTES,DIRECTOR_CHUNK_ROUTE,FEATURE},store::{Peer,Store as PeerStore}};
use base64::{engine::general_purpose::STANDARD,Engine};

fn denied()->peers::Error { peers::Error::new("attachmentForwardDenied",403) }

pub(crate) fn read_for_director(store:&super::super::Store, caller:&str, id:&str, ordinal:usize, include_bytes:bool)->Result<Value> {
    let missing = || super::super::fault("request_not_found");
    let db = store.connection()?;
    let (home,assistant,epoch,body):(String,String,String,String) = db.query_row(
        "SELECT home,assistant,epoch,intent FROM pa_crosshost_requests WHERE request_id=?1
        AND state IN ('queued','accepted','completed') AND json_extract(intent,'$.director.sessionId')=?2",
        params![id,caller],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional()?.ok_or_else(missing)?;
    let intent:Intent = serde_json::from_str(&body)?;
    let manifest = intent.image_manifest.as_ref().ok_or_else(missing)?;
    let image = manifest.images.get(ordinal).ok_or_else(missing)?;
    let peers = PeerStore::open()?;
    let peer = peers.get(&home)?;
    let revision = peers.with(|state| {
        let current = crate::peers::pa_scope::current_pair(state,&peer,&epoch)?;
        current.pa_scopes.get(&assistant).filter(|s|s.projects.get(&intent.target.project_id).is_some_and(|r|*r!=Role::Observe))
            .map(|s|s.revision).ok_or_else(denied)
    })?;
    let role = crate::peers::pa_scope::home_role(&peers,&peer,&assistant,&epoch,revision,&intent.target.project_id,
        intent.grant_revision.ok_or_else(missing)?)?;
    require(role!=Role::Observe,"attachmentForwardDenied")?;
    super::super::host::with_directory(|dir| {
        require(super::super::host::seat(dir,&intent.target.project_id)?==intent.director,"request_not_found")?;
        let bytes: Option<Vec<u8>> = db.query_row("SELECT CASE WHEN ?6 THEN b.bytes END FROM pa_delivered_owner_images b JOIN pa_crosshost_requests r
            ON r.request_id=b.communication WHERE b.recipient=?1 AND b.communication=?2 AND b.ordinal=?3 AND b.sha256=?4
            AND r.intent=?5 AND r.state IN ('queued','accepted','completed')",
            params![caller,id,ordinal as i64,image.sha256,body,include_bytes],|r|r.get(0)).optional()?.ok_or_else(missing)?;
        let mut result=json!({"requestId":id,"ownerImages":[{"attachmentRef":image.attachment_ref,
            "mime":image.mime,"size":image.size,"origin":{"kind":"owner","hostId":home,"hostLabel":peer.label,
            "sessionId":image.source_owner_session_id,"messageId":image.source_owner_message_id}}]});
        if let Some(bytes) = bytes {
            require(bytes.len() as u64==image.size && crate::asks::sha256_hex(&bytes)==image.sha256 &&
                crate::management::v2::attachments::bytes_match(&image.mime,&bytes),"attachmentUnavailable")?;
            result["paImageBlocks"]=json!([{"type":"image","mimeType":image.mime,"data":STANDARD.encode(bytes)}]);
        }
        Ok(result)
    })
}

#[derive(Deserialize)]
#[serde(rename_all="camelCase",deny_unknown_fields)]
struct Chunk {
    check:Value, manifest_digest:String, ordinal:usize, offset:u64,
}

/// All file and recipient identities come from a durable source-side
/// request. The peer can ask only for an offset of an image on that request.
pub(crate) fn read_chunk(peers:&PeerStore,peer:&Peer,body:Value)->peers::Result<Value> {
    if !peer.negotiated_features.iter().any(|f|f==FEATURE) {return Err(denied());}
    let q:Chunk=serde_json::from_value(body)?;
    let proof=confirm_delivery(peers,peer,q.check.clone())?;
    let check_id=|key:&str|q.check[key].as_str().ok_or_else(denied);
    let store=super::super::Store::open_default()?;
    let assistant=store.get(check_id("assistantId")?)?;
    let session=assistant.session_id.as_deref().ok_or_else(denied)?;
    if proof["sessionId"]!=session {return Err(denied());}
    let db=store.connection()?;
    let body:String=db.query_row("SELECT intent FROM pa_crosshost_outbox WHERE assistant=?1 AND action=?2 AND destination=?3 AND epoch=?4",
        params![assistant.id,check_id("actionId")?,peer.peer_id,check_id("epoch")?],|r|r.get(0)).map_err(|_|denied())?;
    if crate::asks::sha256_hex(body.as_bytes())!=check_id("digest")? {return Err(denied());}
    let intent:Intent=serde_json::from_str(&body)?;
    let manifest=intent.image_manifest.ok_or_else(denied)?;
    if manifest.digest()?!=q.manifest_digest {return Err(denied());}
    let image=manifest.images.get(q.ordinal).ok_or_else(denied)?;
    if q.offset>=image.size || q.offset%CHUNK_BYTES as u64!=0 {return Err(denied());}
    let snapshot=crate::management::v2::owner_images::assistant_snapshot(session,&assistant,&image.attachment_ref)?;
    if snapshot.message_id!=image.source_owner_message_id || snapshot.bytes.len() as u64!=image.size ||
        crate::asks::sha256_hex(&snapshot.bytes)!=image.sha256 {return Err(denied());}
    let start=q.offset as usize;
    let end=(start+CHUNK_BYTES).min(snapshot.bytes.len());
    Ok(json!({"manifestDigest":q.manifest_digest,"ordinal":q.ordinal,"offset":q.offset,"data":STANDARD.encode(&snapshot.bytes[start..end])}))
}

pub(super) fn ready(peers:&PeerStore,peer:&Peer,store:&super::super::Store,intent:&Intent,manifest:&Manifest,
    sender:&str,recipient:&str,assistant:&str,action:&str,project:&str,epoch:&str,revision:u64,digest:&str)->peers::Result<bool> {
    let local=crate::peers::instance_id();
    if !peer.negotiated_features.iter().any(|f|f==FEATURE) || !matches!(manifest.route_kind,Route::PaDirectorRequest) ||
        manifest.sender_session_id!=sender || manifest.recipient_session_id!=recipient || manifest.action_id!=action ||
        !matches!(&manifest.authority,Authority::AssistantDirector{assistant_id,project_id,project_host_id,seat_epoch,grant_revision}
            if assistant_id==assistant && project_id==project && project_host_id==&local && *seat_epoch==intent.director.epoch &&
            Some(*grant_revision)==intent.grant_revision) {return Err(denied());}
    let mut db=store.connection()?;
    let now=chrono::Utc::now().timestamp();
    let hash=staging::reserve(&mut db,manifest,&peer.peer_id,&local,epoch,now)?;
    let Some((ordinal,offset))=staging::next_missing(&db,manifest)? else {return Ok(true)};
    let check=json!({"assistantId":assistant,"projectId":project,"epoch":epoch,"revision":revision,
        "digest":digest,"actionId":action});
    let response=peers::client::call(peers,peer,"POST",DIRECTOR_CHUNK_ROUTE,Some(&json!({
        "check":check,"manifestDigest":hash,"ordinal":ordinal,"offset":offset})))?;
    if response["manifestDigest"]!=hash || response["ordinal"]!=ordinal || response["offset"]!=offset {return Err(denied());}
    let encoded=response["data"].as_str().filter(|s|s.len()<=CHUNK_BYTES.div_ceil(3)*4).ok_or_else(denied)?;
    staging::put_chunk(&mut db,manifest,ordinal,offset,&STANDARD.decode(encoded).map_err(|_|denied())?,chrono::Utc::now().timestamp())?;
    // Re-enter through the durable scope and seat checks before dispatch.
    Ok(false)
}

pub(super) fn commit(tx:&Transaction<'_>,manifest:&Manifest,id:&str,recipient:&str,label:&str)->Result<Value> {
    let mut origins=Vec::new();
    for (ordinal,image) in manifest.images.iter().enumerate() {
        let bytes=staging::verified_bytes(tx,manifest,ordinal,chrono::Utc::now().timestamp())?;
        super::super::communications::store_delivered_image(tx,recipient,id,ordinal,&image.sha256,&bytes)?;
        origins.push(json!({"attachmentRef":image.attachment_ref,"mime":image.mime,"size":image.size,"sha256":image.sha256,
            "origin":{"kind":"owner","hostId":manifest.source_host_id,"hostLabel":label,
                "sessionId":image.source_owner_session_id,"messageId":image.source_owner_message_id}}));
    }
    let hash=manifest.digest()?;
    tx.execute("DELETE FROM image_chunks WHERE digest=?1",[&hash])?;
    tx.execute("DELETE FROM image_reservations WHERE digest=?1",[hash])?;
    Ok(json!(origins))
}

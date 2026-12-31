use super::{
    agent_presentation::Presentation,
    store::{Peer, Store},
    Error, Result,
};
use crate::http::server::{write_json_response, SimpleHttpRequest};
use serde_json::{json, Value};
use std::{cell::OnceCell, collections::BTreeMap, net::TcpStream};

pub fn changed(peer: &str, reason: &str) {
    crate::management::v2::documents::publish_host_event(
        "cutex/peers/changed",
        json!({"peerId":peer,"reason":reason}),
    );
}
pub(super) const MAX_REQUEST_BODY: usize = 128 * 1024;

fn body(request: &SimpleHttpRequest) -> Result<Value> {
    if request.body.len() > MAX_REQUEST_BODY {
        return Err(Error::new("request_too_large", 413));
    }
    if request.body.is_empty() {
        Ok(json!({}))
    } else {
        Ok(serde_json::from_slice(&request.body)?)
    }
}
fn respond(stream: &mut TcpStream, result: Result<Value>, status: u16) -> anyhow::Result<()> {
    match result {
        Ok(value) => write_json_response(
            stream,
            status,
            if status == 201 { "Created" } else { "OK" },
            &value,
        ),
        Err(error) => write_json_response(
            stream,
            error.status,
            match error.status {
                400 => "Bad Request",
                401 => "Unauthorized",
                403 => "Forbidden",
                404 => "Not Found",
                409 => "Conflict",
                413 => "Payload Too Large",
                428 => "Precondition Required", // r290 P10 (B6)
                429 => "Too Many Requests",
                _ => "Service Unavailable",
            },
            &error.value(),
        ),
    }
}
pub fn exported(peer: &Peer) -> Result<Value> {
    let directory = crate::asks::directory::Directory::load()
        .map_err(|_| Error::new("persistence_unavailable", 503))?;
    // Only the display status comes from AskState. Keep the shared presence
    // map and leave authorization and all other store access outside the projection.
    let presence = crate::asks::store::AskStore::open_default()?
        .project_snapshot(|state| state.presence.clone())?;
    let authority = crate::asks::directory::Directory::director_snapshot_shared()
        .map_err(|_| Error::new("persistence_unavailable", 503))?;
    let scope = OnceCell::new();
    let visible: Vec<_> = directory.agents.values().filter(|agent| {
        super::policy::visible_with(peer, agent, |user| scope.get_or_init(|| {
            let users = crate::management::users::UserStore::open_default().ok()?.snapshot().ok()?;
            let grant = users.user(user)?.grant.as_ref()?;
            crate::management::users::Scope::load(grant).ok()
        }).clone())
    }).collect();
    let profiles = OnceCell::new();
    let config = OnceCell::new();
    let mut presentations = BTreeMap::new();
    let index=crate::short_ids::Index::new(visible.iter().map(|a|crate::short_ids::Entry{id:a.cutex_session_id.clone(),name:a.name.clone()}));
    let agents: Vec<_> = visible.into_iter().map(|a| {
        let mut row = json!({
            "avatar":a.avatar,"avatarPicture":a.avatar_picture,"cutexSessionId":a.cutex_session_id,"name":a.name,"short":index.short(&a.cutex_session_id,6),
            "status":presence.get(&a.cutex_session_id).map(|p|match p.status(){"idle"=>"idle","busy"=>"busy",_=>"offline"}).unwrap_or("offline"),"runtime":if a.claude{"claude"}else{"codex"},
            "scope":crate::agent_names::NameScope::for_project(crate::memory::project_for_session(&authority,&a.cutex_session_id).as_ref().map(|p|p.as_str()))
        });
        if let Some(profile) = a.profile.as_deref() {
            let presentation = presentations.entry(profile).or_insert_with(|| {
                let profiles = profiles.get_or_init(|| crate::profiles::settings_api::load_store().ok()).as_ref()?;
                let account = crate::profiles::settings_api::find(profiles, profile)?;
                let config = config.get_or_init(|| crate::config::store::load_codez_config_checked().ok()).as_ref();
                Some(json!(Presentation::for_peer(peer, account, config.map(|c| &c.appearance))))
            });
            if let Some(presentation) = presentation { row["presentation"] = presentation.clone(); }
        }
        row
    }).collect();
    Ok(json!({"fetchedAt":super::now(),"agents":agents}))
}
pub fn refresh(store: &Store, peer: &Peer) -> Result<Value> {
    let result = refresh_inner(store, peer);
    if let Err(error) = &result {
        super::worker::note_error(store, peer, error)?;
    }
    result
}
fn refresh_inner(store: &Store, peer: &Peer) -> Result<Value> {
    let peer = &refresh_capabilities(store, peer)?;
    refresh_directory(store, peer)
}

/// Re-probe capabilities before binding a name, including on an old successful
/// directory cache hit. A downgrade or failed probe cannot reuse stale features.
pub fn refresh_capabilities(store: &Store, peer: &Peer) -> Result<Peer> {
    let hello = super::client::call(store, peer, "GET", "/peer/v1/hello", None)?;
    super::profiles::note_hello(&peer.peer_id, &hello);
    store.with(|s| {
        if let Some(p) = s.peers.get_mut(&peer.peer_id) {
            p.features = super::pair::declared_features(&hello);
            p.negotiated_features = super::pair::negotiated_features(&hello);
        }
        Ok(())
    })?;
    if let Err(error) = super::pair::validate_hello(peer, &hello) {
        return Err(error);
    }
    store.get(&peer.peer_id)
}

fn refresh_directory(store: &Store, peer: &Peer) -> Result<Value> {
    let value = super::client::call(store, peer, "GET", "/peer/v1/agents", None)?;
    let mut value = value;
    let agents = value["agents"]
        .as_array_mut()
        .ok_or_else(|| Error::new("peer_protocol_error", 502))?;
    if agents.len() > 10000 {
        return Err(Error::new("peer_protocol_error", 502));
    }
    for agent in agents {
        if !agent["cutexSessionId"]
            .as_str()
            .is_some_and(|id| id.len() <= 128 && !id.chars().any(char::is_control))
        {
            return Err(Error::new("peer_protocol_error", 502));
        }
        if let Some(name) = agent["name"].as_str() {
            agent["name"] = json!(super::wire::sanitize_name(name));
        }
        if let Some(avatar) = agent.get_mut("avatar") {
            *avatar = directory_avatar(avatar).unwrap_or(Value::Null);
        }
        if let Some(picture) = agent.get_mut("avatarPicture") {
            if !crate::session::model::is_session_avatar_picture(picture) {
                *picture = Value::Null;
            }
        }
        if let Some(object) = agent.as_object_mut() {
            if let Some(presentation) = object.remove("presentation").as_ref().and_then(Presentation::received) {
                object.insert("presentation".into(), json!(presentation));
            }
        }
    }
    value["stale"] = json!(false);
    value["fetchedAt"] = json!(super::now());
    crate::config::atomic::write_private_pretty_json_atomic(
        &store.dir.join(format!("directory-{}.json", peer.peer_id)),
        &value,
        "peer directory",
    )?;
    store.with(|s| {
        if let Some(p) = s.peers.get_mut(&peer.peer_id) {
            p.status = "online".into();
            p.last_error = None;
            p.probe_failures = 0;
            p.next_probe_at = None;
            p.last_seen_at = Some(super::now());
        }
        Ok(())
    })?;
    Ok(value)
}
fn directory_avatar(value: &Value) -> Option<Value> {
    use crate::session::model::{CutexSessionAvatar, validate_session_avatar};
    let avatar: CutexSessionAvatar = serde_json::from_value(value.clone()).ok()?;
    validate_session_avatar(&avatar).ok()?;
    serde_json::to_value(avatar).ok()
}

pub fn cached(store: &Store, peer: &Peer) -> Value {
    std::fs::read(store.dir.join(format!("directory-{}.json", peer.peer_id)))
        .ok()
        .and_then(|v| serde_json::from_slice(&v).ok())
        .unwrap_or_else(|| json!({"fetchedAt":null,"agents":[]}))
}

fn management_directory(store: &Store, peer: &Peer) -> Result<Value> {
    let unavailable = || json!({"fetchedAt":null,"stale":true,"agents":[]});
    let current = store.snapshot()?;
    if !current.settings.enabled || !peer.enabled || peer.pending_until.is_some() || peer.status == "removedByPeer" {
        return Ok(unavailable());
    }
    let refreshed = refresh(store, peer);
    let current = store.snapshot()?;
    if !current.settings.enabled || !current.peers.get(&peer.peer_id).is_some_and(|p| {
        p.enabled && p.pending_until.is_none() && p.status != "removedByPeer" && p.policy_revision == peer.policy_revision
    }) { return Ok(unavailable()); }
    match refreshed {
        Ok(directory) => Ok(directory),
        Err(error) if matches!(error.status, 401 | 403 | 404) => {
            Ok(unavailable())
        }
        Err(_) => {
            let mut directory = cached(store, peer);
            let Some(object) = directory.as_object_mut() else { return Ok(unavailable()); };
            let Some(agents) = object.get_mut("agents").and_then(Value::as_array_mut) else { return Ok(unavailable()); };
            for row in agents.iter_mut().filter_map(Value::as_object_mut) { row.remove("presentation"); }
            object.insert("stale".into(), json!(true));
            Ok(directory)
        }
    }
}

pub(super) fn inflight_view(asks: &crate::asks::store::AskStore, id: &str) -> Result<Value> {
    use crate::asks::model::{AskRecord, ExecutionState, Requester};
    let state = asks.shared()?;
    let queued = |a: &AskRecord| a.remote.is_none() && a.execution == ExecutionState::Queued;
    let selected: Vec<&AskRecord> = state.asks.values().map(|a| &**a).filter(|a| {
        a.is_open() && (a.remote.as_ref().is_some_and(|r| r.peer_id == id)
            || matches!(&a.requester, Requester::Peer { peer_id, .. } if peer_id == id))
    }).collect();
    // Match queue_position: even other peers' queued requests count for the same target.
    let mut queues = BTreeMap::<&str, Vec<u64>>::new();
    for a in &selected {
        if queued(a) {
            queues.entry(&a.target_cutex_session_id).or_default();
        }
    }
    if !queues.is_empty() {
        for a in state.asks.values() {
            if queued(a) {
                if let Some(seq) = queues.get_mut(a.target_cutex_session_id.as_str()) {
                    seq.push(a.seq);
                }
            }
        }
        for seq in queues.values_mut() {
            seq.sort_unstable();
        }
    }
    let rows = selected.iter().map(|a| {
        let position = queued(a).then(|| {
            let seq = &queues[a.target_cutex_session_id.as_str()];
            seq.partition_point(|&n| n < a.seq) as u64 + 1
        });
        crate::asks::view::owner_view_at_position(&state, a, position)
    }).collect::<Vec<_>>();
    Ok(Value::Object(serde_json::Map::from_iter([("asks".into(), Value::Array(rows))])))
}

pub fn handle(stream: &mut TcpStream, request: &SimpleHttpRequest, context: crate::management::server::ManagementRequestContext) -> anyhow::Result<()> {
    use super::relay_auth;
    let result = if relay_auth::is_route(&request.path) {
        (|| {
            let store = Store::open()?;
            if request.path == relay_auth::CHALLENGE_PATH {
                return relay_auth::challenge(&store, &request.body);
            }
            let (peer, inner, reply) = relay_auth::open_request(&store, &request.body)?;
            let result = crate::management::listeners::with_remote_request(stream.peer_addr()?, || {
                dispatch(&inner, context, Some(peer))
            });
            reply.finish(result)
        })()
    } else {
        dispatch(request, context, None)
    };
    respond(stream, result, 200)
}

fn dispatch(
    request: &SimpleHttpRequest,
    context: crate::management::server::ManagementRequestContext,
    relay_peer: Option<Peer>,
) -> Result<Value> {
    let mut audited_peer = None;
    let result = (|| {
        let store = Store::open()?;
        let path = request.path.split('?').next().unwrap_or("");
        let data = body(request)?;
        if request.method == "POST" && path == "/peer/v1/pair" {
            return super::pair::receive(&store, &data);
        }
        let peer = match relay_peer {
            Some(peer) => peer,
            None => store.authenticate(
                super::token::bearer(request).unwrap_or(""),
                request
                    .headers
                    .get("x-cutex-peer-instance")
                    .map(String::as_str)
                    .unwrap_or(""),
            )?,
        };
        audited_peer = Some(peer.clone());
        if peer.pending_until.is_some()
            && !matches!(
                path,
                "/peer/v1/hello" | "/peer/v1/confirm" | "/peer/v1/abort"
            )
        {
            return Err(Error::new("pair_incomplete", 409));
        }
        let data = if crate::mention_grants::peer_envelope::applies(path) {
                    if !crate::management::v2::input_ledger::enabled() { return Err(Error::new("featureUnsupported",409)); }
            crate::mention_grants::peer_envelope::receive(&request.method,path,&peer,&store.secret(&peer.peer_id)?,data)?
        } else {data};
        let result = match (request.method.as_str(), path) {
            ("POST", super::owner_pair_upgrade::ROUTE) => super::owner_pair_upgrade::receive(&store, &peer, data),
            ("POST", "/peer/v1/reset-credit/schedule-status") => crate::management::v2::reset_credit_schedule::peer_status(&store, &peer, &data),
            ("POST", "/peer/v1/pa/scope-sync") => super::pa_scope::receive(&store, &peer, data),
            ("POST", super::owner_images::CHUNK_ROUTE) => crate::personal_assistants::communications::peer::receive_image_chunk(&store,&peer,data),
            ("POST", super::owner_images::DIRECTOR_CHUNK_ROUTE) => crate::personal_assistants::crosshost_requests::director_images::read_chunk(&store,&peer,data),
            ("POST", crate::personal_assistants::communications::peer::ROUTE) =>
                crate::personal_assistants::communications::peer::receive(&store, &peer, data, false),
            ("POST", crate::personal_assistants::communications::peer::CHECK_DIRECTOR_ROUTE) =>
                crate::personal_assistants::communications::peer::receive(&store, &peer, data, true),
            ("POST", "/peer/v1/pa/folder") => super::pa_catalog::folder_page(&store,&peer,data),
            ("POST", "/peer/v1/pa/catalog") => super::pa_catalog::page(&store,&peer,data),
            ("POST", "/peer/v1/pa/project-lookup") => super::pa_scope::lookup_projects(&store,&peer,data),
            ("POST", super::pa_members::DIRECTORY) => super::pa_members::receive_directory(&store, &peer, data),
            ("POST", super::pa_members::CHECK) => super::pa_members::confirm(&store, &peer, data),
            ("POST", super::pa_members::REPLY_CHECK) => super::pa_members::confirm_reply(&peer, data),
            ("POST", super::pa_members::TELL) => super::tells::receive_member(&store, &peer, data),
            ("POST", "/peer/v1/pa/activity") => super::pa_scope::activity(&store, &peer, data, context.load_runtime_status),
            ("POST", "/peer/v1/pa/check-scope") => super::pa_scope::confirm_live_scope(&store, &peer, data),
            ("POST", crate::personal_assistants::project_admin::roles_peer::APPLY) =>
                crate::personal_assistants::project_admin::roles_peer::receive(&store, &peer, data, context),
            ("POST", crate::personal_assistants::project_admin::roles_peer::CHECK) =>
                crate::personal_assistants::project_admin::roles_peer::confirm(&peer, data),
            ("POST", "/peer/v1/pa/check-delivery") => crate::personal_assistants::crosshost_requests::confirm_delivery(&store,&peer,data),
            ("POST", "/peer/v1/pa/prepare") => crate::personal_assistants::crosshost_requests::handle(&store,&peer,data,true),
            ("POST", "/peer/v1/pa/receipt") => crate::personal_assistants::crosshost_requests::handle(&store,&peer,data,false),
            ("POST", "/peer/v1/pa/cards") => crate::personal_assistants::crosshost_requests::cards(&store,&peer,data),
            ("POST", "/peer/v1/pa/owner-rules") => crate::personal_assistants::owner_rule_edits::receive(&store, &peer, data),
            ("POST", "/peer/v1/pa/owner-decision") => crate::personal_assistants::crosshost_requests::forwarded_decision(&store,&peer,data),
            ("POST","/peer/v1/mention-grants/child-revoke")=>{
                let input=serde_json::from_value(data).map_err(|_|Error::new("invalidIntent",400))?;
                let mut db=crate::config::paths::runtime_dir().and_then(|dir|crate::mention_grants::open(&dir.join("mention-grants")))
                    .map_err(|_|Error::new("persistenceUnavailable",503))?;
                crate::mention_grants::peer_child::receive_revoke(&mut db,&peer,input,chrono::Utc::now().timestamp_millis())
                    .map_err(crate::mention_grants::peer::response_error)
            }
            ("POST","/peer/v1/mention-grants/child-source-use"|"/peer/v1/mention-grants/child-target-use"|"/peer/v1/mention-grants/child-read")=>{
                let input=serde_json::from_value(data).map_err(|_|Error::new("invalidIntent",400))?;
                let db=crate::config::paths::runtime_dir().and_then(|dir|crate::mention_grants::open(&dir.join("mention-grants")))
                    .map_err(|_|Error::new("persistenceUnavailable",503))?;
                let now=chrono::Utc::now().timestamp_millis();
                if path.ends_with("/child-read"){crate::mention_grants::peer_child::usage::serve(&db,Some(&peer),&input,now)}
                else{crate::mention_grants::peer_child::usage::authorize(&db,&peer,input,path.ends_with("/child-source-use"),now)}
                    .map_err(crate::mention_grants::peer::response_error)
            }
            ("POST","/peer/v1/mention-grants/prepare-child"|"/peer/v1/mention-grants/commit-child"|"/peer/v1/mention-grants/finalize-child"|"/peer/v1/mention-grants/confirm-source")=>{
                let ticket=serde_json::from_value(data).map_err(|_|Error::new("invalidIntent",400))?;
                let mut db=crate::config::paths::runtime_dir().and_then(|dir|crate::mention_grants::open(&dir.join("mention-grants")))
                    .map_err(|_|Error::new("persistenceUnavailable",503))?;
                let now=chrono::Utc::now().timestamp_millis();
                match path {
                    "/peer/v1/mention-grants/prepare-child"=>crate::mention_grants::peer_child::prepare_participant(&mut db,&peer,ticket,now),
                    "/peer/v1/mention-grants/commit-child"=>crate::mention_grants::peer_child::commit_participant(&mut db,&peer,ticket,now),
                    "/peer/v1/mention-grants/finalize-child"=>crate::mention_grants::peer_child::finalize_participant(&mut db,&peer,ticket,now),
                    _=>crate::mention_grants::peer_child::confirm_source(&db,&peer,ticket,now),
                }
                    .map_err(crate::mention_grants::peer::response_error)
            }
            ("POST","/peer/v1/mention-grants/authorize-contact")=>{
                let input=serde_json::from_value(data).map_err(|_|Error::new("invalidIntent",400))?;
                crate::mention_grants::peer_contact::authorize(&peer,input).map_err(crate::mention_grants::peer_contact::error)
            }
            ("POST","/peer/v1/mention-grants/tell")=>{
                let grant=data["grantId"].as_str().ok_or_else(||Error::new("invalidIntent",400))?;
                super::tells::receive_granted(&store,&peer,data["request"].clone(),grant.into())
            }
            ("POST","/peer/v1/mention-grants/read"|"/peer/v1/mention-grants/see"|"/peer/v1/mention-grants/validate-use")=>{
                let input=serde_json::from_value(data.clone()).map_err(|_|Error::new("invalidIntent",400))?;
                let mut db=crate::config::paths::runtime_dir().and_then(|dir|crate::mention_grants::open(&dir.join("mention-grants")))
                    .map_err(|_|Error::new("persistenceUnavailable",503))?;
                let now=chrono::Utc::now().timestamp_millis();
                let result=if !path.ends_with("/validate-use"){crate::mention_grants::peer_use::serve(&db,&peer,input,now,path.ends_with("/see"))}
                    else{crate::mention_grants::peer_use::validate_use(&mut db,&peer,input,now)};
                result.map_err(crate::mention_grants::peer::response_error)
            }
            ("POST","/peer/v1/mention-grants/revoke") => {
                let input=serde_json::from_value(data.clone()).map_err(|_|Error::new("invalidIntent",400))?;
                let mut db=crate::config::paths::runtime_dir().and_then(|dir|crate::mention_grants::open(&dir.join("mention-grants")))
                    .map_err(|_|Error::new("persistenceUnavailable",503))?;
                crate::mention_grants::peer_revoke::receive(&mut db,&peer,input,chrono::Utc::now().timestamp_millis())
                    .map_err(crate::mention_grants::peer::response_error)
            }
            ("POST","/peer/v1/mention-grants/abort") => {
                let input=serde_json::from_value(data.clone()).map_err(|_|Error::new("invalidIntent",400))?;
                let mut db=crate::config::paths::runtime_dir().and_then(|dir|crate::mention_grants::open(&dir.join("mention-grants")))
                    .map_err(|_|Error::new("persistenceUnavailable",503))?;
                crate::mention_grants::peer_revoke::abort(&mut db,&peer,input,chrono::Utc::now().timestamp_millis())
                    .map_err(crate::mention_grants::peer::response_error)
            }
            ("POST","/peer/v1/mention-grants/commit"|"/peer/v1/mention-grants/status") => {
                let input=serde_json::from_value(data.clone()).map_err(|_|Error::new("invalidIntent",400))?;
                let mut db=crate::config::paths::runtime_dir().and_then(|dir|crate::mention_grants::open(&dir.join("mention-grants")))
                    .map_err(|_|Error::new("persistenceUnavailable",503))?;
                let now=chrono::Utc::now().timestamp_millis();
                let result=if path.ends_with("/status"){crate::mention_grants::peer::status(&db,&peer,input,now)}
                    else{crate::mention_grants::peer::commit(&mut db,&peer,input,now)};
                result
                    .map_err(crate::mention_grants::peer::response_error)
            }
            ("GET", "/peer/v1/hello") => Ok(super::pair::hello()),
            ("POST", "/peer/v1/confirm") => super::pair::confirm(&store, &peer),
            ("POST", "/peer/v1/abort") => {
                if peer.pending_until.is_none() {
                    return Err(Error::new("peer_already_active", 409));
                }
                store.remove(&peer.peer_id)?;
                Ok(json!({"removed":true}))
            }
            ("POST", "/peer/v1/unpair") => {
                store.with(|s| {
                    if let Some(p) = s.peers.get_mut(&peer.peer_id) {
                        p.enabled = false;
                        p.status = "removedByPeer".into();
                    }
                    Ok(())
                })?;
                let _ = std::fs::remove_file(store.secret_path(&peer.peer_id)?);
                super::worker::removed_with_reason(
                    &crate::asks::store::AskStore::open_default()?,
                    &peer.peer_id,
                    "removedByPeer",
                )?;
                changed(&peer.peer_id, "removedByPeer");
                Ok(json!({"removed":true}))
            }
            ("GET", "/peer/v1/agents") => exported(&peer),
            ("GET", path) if path.starts_with("/peer/v1/agents/") => {
                let Some((session, version)) = path.strip_prefix("/peer/v1/agents/")
                    .and_then(|tail| tail.split_once("/avatar/")) else {
                    return Err(Error::new("not_found", 404));
                };
                crate::management::v2::session_avatars::peer_picture(session, version, &peer)
            }
            ("POST",crate::personal_assistants::default_target::ROUTE)=>crate::personal_assistants::default_target::receive(&peer,data),
            ("POST", crate::browser_identities::peer::PATH) => {
                crate::browser_identities::peer::receive(&peer, data)
            }
            ("POST", super::names::ROUTE) => super::names::receive(&peer, data),
            ("GET", super::profiles::ROUTE | super::profiles::AVATAR_ROUTE) => {
                super::profiles::handle(path)
            }
            ("POST", super::tells::ROUTE) => {
                super::tells::receive(&store, &peer, data, &super::tells::bus_delivery)
            }
            ("POST", "/peer/v1/events") => {
                let asks = crate::asks::store::AskStore::open_default()?;
                let age = super::worker::max_age(store.snapshot()?.settings.outbox_max_age_hours);
                super::stall::receive_events(&asks, &peer, &data, age)
            }
            (_, path) if path.starts_with("/peer/v1/asks/") => {
                let tail = path.trim_start_matches("/peer/v1/asks/");
                let (id, rest) = tail.split_once('/').unwrap_or((tail, ""));
                if !id
                    .strip_prefix("ask-")
                    .is_some_and(|s| s.len() == 32 && s.bytes().all(|b| b.is_ascii_hexdigit()))
                {
                    return Err(Error::new("invalid_request", 400));
                }
                let asks = crate::asks::store::AskStore::open_default()?;
                let quota_proof = data.get("quotaProof").cloned();
                match (request.method.as_str(), rest) {
                    ("PUT", "member-create") => {
                        let wire: super::wire::WireCreateV1 = serde_json::from_value(data["request"].clone())
                            .map_err(|_| Error::new("peer_protocol_error", 400))?;
                        let mut create = super::model::Create::try_from(wire)
                            .map_err(|_| Error::new("peer_protocol_error", 400))?;
                        create.assistant_member = Some(serde_json::from_value(data["proof"].clone())
                            .map_err(|_| Error::new("peer_protocol_error", 400))?);
                        super::asks::receive_with_proof(&asks, &peer, id, create, quota_proof.as_ref())
                    }
                    ("PUT", "grant-create")=>{
                        let wire:super::wire::WireCreateV1=serde_json::from_value(data["request"].clone()).map_err(|_|Error::new("invalidIntent",400))?;
                        let mut create=super::model::Create::try_from(wire).map_err(|_|Error::new("invalidIntent",400))?;
                        if create.digest()!=create.request_sha256{return Err(Error::new("invalidIntent",400));}
                        create.mention_grant_id=Some(data["grantId"].as_str().ok_or_else(||Error::new("invalidIntent",400))?.into());
                        let proof=create.contact_proof(id).ok_or_else(||Error::new("invalidIntent",400))?;
                        crate::mention_grants::peer_contact::inbound(&peer,&proof).map_err(crate::mention_grants::peer_contact::error)?;
                        super::asks::receive_with_proof(&asks,&peer,id,create,quota_proof.as_ref())
                    }
                    ("PUT", "") => {
                        let wire: super::wire::WireCreateV1 = serde_json::from_value(data)
                            .map_err(|_| Error::new("peer_protocol_error", 400))?;
                        let create = super::model::Create::try_from(wire)
                            .map_err(|_| Error::new("peer_protocol_error", 400))?;
                        super::asks::receive_with_proof(&asks, &peer, id, create, quota_proof.as_ref())
                    }
                    ("GET", "") => {
                        let s = asks.lookup_snapshot(&[id])?;
                        let a = super::asks::authorized(&s, &peer, id)?;
                        super::stall::response(&asks, &peer, &s, a)
                    }
                    ("POST", "ops") => {
                        let op: super::model::Op = serde_json::from_value(data)?;
                        if op.op_id.is_empty()
                            || op.op_id.len() > 128
                            || !matches!(op.op.as_str(), "stop" | "close")
                        {
                            return Err(Error::new("remote_unsupported", 400));
                        }
                        super::asks::receive_op(&asks, &peer, id, op)?;
                        let s = asks.lookup_snapshot(&[id])?;
                        if s.peer_cancellations
                            .get(id)
                            .is_some_and(|(owner, _)| owner == &peer.peer_id)
                        {
                            return Ok(
                                json!({"schemaVersion":1,"askId":id,"revision":1,"execution":"interrupted","closed":"abandoned","interruptReason":"stopped","lastError":"expired"}),
                            );
                        }
                        let a = super::asks::authorized(&s, &peer, id)?;
                        super::stall::response(&asks, &peer, &s, a)
                    }
                    _ => Err(Error::new("not_found", 404)),
                }
            }
            _ => Err(Error::new("not_found", 404)),
        };
        result
    })();
    if let Ok(store) = Store::open() {
        super::audit::record(
            &store,
            "inbound",
            audited_peer.as_ref(),
            &request.path,
            &result,
            request.body.len(),
            serde_json::from_slice::<Value>(&request.body).ok().as_ref(),
        );
    }
    result
}
/// Root-identity peer actions (owner-local-only; cutex-desktop
/// docs/research/host-ownership-20261019.md §5 limit 2): pairing with
/// another host (invite / add) and enabling a peer. Only owner-local
/// (`users::request_is_owner_local`: the local desktop, the CLI, an
/// SSH-tunnelled desktop's CLI-issued owner token); a paired device's token
/// on loopback gets 403 `owner_local_only`. Disabling, removing, labels,
/// urls and policy stay as before (loopback).
/// r290 P10 (B6): a full-scope owner device (any listener) gets 428
/// `owner_confirm_required` instead and may repeat with `?ownerConfirm=`;
/// disabling / removing is open to it on any listener
/// (`owner_turn_off_action`).
pub fn owner_local_action(method: &str, path: &str, data: &Value) -> Option<&'static str> {
    match (method, path) {
        ("POST", "/v2/peers/invites") | ("POST", "/v2/peers") => Some("peerPair"),
        ("POST", path) if path.strip_prefix("/v2/peers/")
            .and_then(|tail| tail.strip_suffix("/confirm-owner-pair")).is_some_and(super::valid_id) => Some("peerPair"),
        ("POST", path) if path.strip_prefix("/v2/peers/")
            .and_then(|tail| tail.strip_suffix("/upgrade-owner-pair")).is_some_and(super::valid_id) => Some("peerOwnerPairUpgrade"),
        ("PATCH", path) if path.starts_with("/v2/peers/") && data.get("enabled") == Some(&Value::Bool(true)) => {
            Some("peerEnable")
        }
        _ => None,
    }
}

/// r290 P10 (B6): peer actions that only turn off / remove
/// (`users::OWNER_TURN_OFF_ACTIONS`): `DELETE /v2/peers/{id}` and `PATCH
/// /v2/peers/{id}` with exactly `{enabled: false}`.
pub fn owner_turn_off_action(method: &str, path: &str, data: &Value) -> Option<&'static str> {
    path.strip_prefix("/v2/peers/").filter(|id| !id.is_empty() && !id.contains('/') && *id != "invites")?;
    match method {
        "DELETE" => Some("peerRemove"),
        "PATCH" if data.as_object().is_some_and(|o| o.len() == 1 && o.get("enabled") == Some(&Value::Bool(false))) => {
            Some("peerDisable")
        }
        _ => None,
    }
}

/// r290 P10 (B6): the widening requests a remote owner device may make
/// (after the confirm): pairing (POST), and `PATCH /v2/peers/{id}` with
/// exactly `{enabled: true}` (labels / urls / policy stay loopback-only).
fn remote_widening_shape(method: &str, data: &Value) -> bool {
    method == "POST" || data.as_object().is_some_and(|o| o.len() == 1)
}

pub fn handle_v2(stream: &mut TcpStream, request: &SimpleHttpRequest) -> anyhow::Result<()> {
    let result = (|| {
        // r290 P10 (B6): a full-scope owner device may turn a peer off or
        // remove it on any listener; widening (pair / enable) needs a fresh
        // confirm (users::owner_widening_gate). Labels, urls and policy stay
        // loopback-only.
        let store = Store::open()?;
        let data = body(request)?;
        let path = request.path.split('?').next().unwrap_or("");
        if request.method == "POST" {
            if let Some(id) = path.strip_prefix("/v2/peers/")
                .and_then(|tail| tail.strip_suffix("/revert-own-host"))
                .filter(|id| super::valid_id(id))
            {
                return revert_own_host_result(&store, id, data, request);
            }
        }
        let turn_off = owner_turn_off_action(&request.method, path, &data);
        let widening = owner_local_action(&request.method, path, &data);
        let remote_preset = request.method == "POST" && !super::policy::own_host_allowed()
            && path.strip_prefix("/v2/peers/").and_then(|tail| tail.strip_suffix("/own-host"))
                .is_some_and(super::valid_id);
        let modern_owner_action = widening.filter(|action| *action == "peerOwnerPairUpgrade")
            .or(remote_preset.then_some("peerOwnHost"));
        if let Some(action) = modern_owner_action {
            if !(super::policy::own_host_allowed() || crate::management::users::request_is_full_owner_device()) {
                let mut error = Error::new("owner_local_only", 403);
                error.details = crate::management::users::owner_local_only(action).details;
                return Err(error);
            }
        }
        if request.method != "GET" && !crate::management::listeners::current_request_is_loopback() {
            let remote_ok = match (turn_off, widening.or(modern_owner_action)) {
                (Some(_), _) => crate::management::users::owner_may_turn_off(),
                (None, Some(_)) => remote_widening_shape(&request.method, &data)
                    && crate::management::users::request_is_full_owner_device(),
                _ => false,
            };
            if !remote_ok {
                return Err(Error::new("loopback_only", 403));
            }
        }
        if let Some(action) = widening.or(modern_owner_action) {
            if let Err(refused) = crate::management::users::owner_widening_gate(action, request) {
                let mut error = Error::new(refused.code, refused.status);
                error.details = refused.details;
                return Err(error);
            }
        }
        match (request.method.as_str(), path) {
            ("POST", "/v2/peers/invites") => super::pair::invite(&data),
            // r290 P10 (c): `ownHost: true` applies the owner-to-owner preset
            // once the pairing succeeded (owner-local, full scope, owner-bound).
            ("POST", "/v2/peers") => {
                let own_host = super::policy::own_host_requested(&data)?;
                if own_host {
                    if !super::policy::own_host_allowed() {
                        let mut error = Error::new("owner_local_only", 403);
                        error.details = crate::management::users::owner_local_only("peerOwnHost").details;
                        return Err(error);
                    }
                    if super::pair::requested_owner_user(&data, "userId")? != super::store::OWNER_USER_ID {
                        return Err(Error::new("invalid_request", 400));
                    }
                }
                let paired = super::pair::add(&store, &data)?;
                if !own_host {
                    return Ok(paired);
                }
                own_host_result(&store, paired["peer"]["peerId"].as_str().unwrap_or_default(), false)
                    .or_else(|error| Ok(json!({"peer":paired["peer"],"ownHost":{"applied":false,"error":error.code}})))
            }
            ("GET", "/v2/peers") => {
                let state = store.snapshot()?;
                let asks = crate::asks::store::AskStore::open_default()?;
                Ok(json!({"peers":peer_views(&state, &asks)?.into_values().collect::<Vec<_>>()}))
            }
            _ => {
                let tail = path
                    .strip_prefix("/v2/peers/")
                    .ok_or_else(|| Error::new("not_found", 404))?;
                let (id, rest) = tail.split_once('/').unwrap_or((tail, ""));
                let peer = store.get(id)?;
                match (request.method.as_str(), rest) {
                    ("POST", "upgrade-owner-pair") if widening == Some("peerOwnerPairUpgrade") => {
                        super::owner_pair_upgrade::manage(&store, id, data)
                    }
                    ("POST", "confirm-owner-pair") => {
                        let epoch = data.get("epoch").and_then(Value::as_str)
                            .and_then(|value| value.parse::<uuid::Uuid>().ok()).map(|v| v.to_string())
                            .ok_or_else(|| Error::new("invalid_request", 400))?;
                        if !(super::policy::own_host_allowed() || crate::management::users::request_is_full_owner_device()) {
                            return Err(Error::new("full_owner_pair_required", 403));
                        }
                        store.with(|state| {
                            let enabled = state.settings.enabled;
                            let peer = state.peers.get_mut(id).ok_or_else(|| Error::new("peer_not_found", 404))?;
                            if !enabled || !peer.enabled || peer.pending_until.is_some()
                                || peer.user_id != super::store::OWNER_USER_ID
                                || peer.owner_pair_epoch.as_ref() != Some(&epoch) || peer.status == "removedByPeer" {
                                return Err(Error::new("owner_pair_mismatch", 409));
                            }
                            peer.owner_pair_confirmed = true;
                            Ok(json!({"confirmed":true,"epoch":epoch}))
                        })
                    }
                    ("GET", "tell-rate-limit") => {
                        super::tells::quota::view(&store, &peer, &request.path)
                    }
                    ("GET", "inflight") => {
                        inflight_view(&crate::asks::store::AskStore::open_default()?, id)
                    }
                    ("GET", "audit") => {
                        let limit = request
                            .path
                            .split("limit=")
                            .nth(1)
                            .and_then(|v| v.split('&').next())
                            .and_then(|v| v.parse::<usize>().ok())
                            .unwrap_or(100)
                            .min(1000);
                        let text = std::fs::read_to_string(store.dir.join("peer-audit.jsonl"))
                            .unwrap_or_default();
                        let entries: Vec<Value> = text
                            .lines()
                            .rev()
                            .filter_map(|l| serde_json::from_str::<Value>(l).ok())
                            .filter(|v| v["peerId"] == id)
                            .take(limit)
                            .collect();
                        Ok(json!({"entries":entries}))
                    }
                    ("GET", "agents") => {
                        management_directory(&store, &peer)
                    }
                    // r290 P10 (c): the own-host preset for an existing peer.
                    ("POST", "own-host") => {
                        if !super::policy::own_host_allowed() && !remote_preset {
                            let mut error = Error::new("owner_local_only", 403);
                            error.details = crate::management::users::owner_local_only("peerOwnHost").details;
                            return Err(error);
                        }
                        own_host_result(&store, id, remote_preset)
                    }
                    ("DELETE", "") => {
                        let _ = super::client::call(
                            &store,
                            &peer,
                            "POST",
                            "/peer/v1/unpair",
                            Some(&json!({})),
                        );
                        store.remove(id)?;
                        super::profiles::forget(id);
                        super::worker::removed(&crate::asks::store::AskStore::open_default()?, id)?;
                        changed(id, "removed");
                        Ok(json!({"removed":true}))
                    }
                    ("PATCH", "") => {
                        let relay_url = if let Some(value) = data.get("relayUrl") {
                            if !crate::management::users::request_has_owner_local_secret_access() {
                                let refusal = crate::management::users::owner_local_only("peerRelayUrl");
                                let mut error = Error::new(refusal.code, refusal.status);
                                error.details = refusal.details;
                                return Err(error);
                            }
                            let url: Option<String> = serde_json::from_value(value.clone())?;
                            if let Some(url) = &url {
                                super::client::validate_relay_url(url)?;
                            }
                            url
                        } else {
                            None
                        };
                        if let Some(urls) = data.get("urls") {
                            for url in serde_json::from_value::<Vec<String>>(urls.clone())? {
                                super::client::addresses(&url)?;
                            }
                        }
                        let next = store.with(|s| {
                            let mut next = s
                                .peers
                                .get(id)
                                .cloned()
                                .ok_or_else(|| Error::new("peer_not_found", 404))?;
                            for (key, value) in data
                                .as_object()
                                .ok_or_else(|| Error::new("invalid_request", 400))?
                            {
                                match key.as_str() {
                                    "label" => {
                                        let label = value
                                            .as_str()
                                            .filter(|s| super::valid_label(s))
                                            .ok_or_else(|| Error::new("invalid_request", 400))?;
                                        next.label = label.into();
                                    }
                                    "urls" => {
                                        let urls: Vec<String> =
                                            serde_json::from_value(value.clone())?;
                                        if urls.is_empty() || urls.len() > 8 {
                                            return Err(Error::new("invalid_request", 400));
                                        }
                                        next.urls = urls;
                                        next.last_seen_at = None;
                                        next.next_probe_at = None;
                                        next.status = "unreachable".into();
                                    }
                                    "relayUrl" => {
                                        if next.relay_url != relay_url {
                                            next.relay_url = relay_url.clone();
                                            next.next_probe_at = None;
                                        }
                                    }
                                    "enabled" => {
                                        next.enabled = value
                                            .as_bool()
                                            .ok_or_else(|| Error::new("invalid_request", 400))?
                                    }
                                    "policy" => {
                                        let policy = next.policy.patched(value)?;
                                        super::own_host_undo::edit_policy(&mut next, policy);
                                        next.policy_revision += 1;
                                    }
                                    _ => return Err(Error::new("invalid_request", 400)),
                                }
                            }
                            if s.peers
                                .values()
                                .any(|p| p.peer_id != id && p.label == next.label)
                            {
                                return Err(Error::new("label_taken", 409));
                            }
                            s.peers.insert(id.into(), next.clone());
                            Ok(next)
                        })?;
                        super::worker::maintain(
                            &store,
                            &crate::asks::store::AskStore::open_default()?,
                        )?;
                        super::worker::wake();
                        changed(id, "updated");
                        Ok(json!({"peer":next.view()}))
                    }
                    _ => Err(Error::new("not_found", 404)),
                }
            }
        }
    })();
    respond(
        stream,
        result,
        if request.method == "POST" { 201 } else { 200 },
    )
}

use crate::asks::overview_headers::PeerActivity;

impl PeerActivity {
    fn view(&self, peer: &Peer, enabled: bool) -> Value {
        let mut view = peer.view();
        if !enabled && peer.status != "removedByPeer" {
            view["state"] = json!("disabled");
        }
        let age = self
            .oldest
            .map(|t| (chrono::Utc::now() - t).num_seconds().max(0));
        let oldest = self.oldest.map(crate::asks::now_rfc3339);
        view["outboxPending"] = json!(self.pending);
        view["outboxOldestAt"] = json!(oldest);
        view["outboxOldestAgeSecs"] = json!(age);
        view["deadLetterCount"] = json!(self.dead);
        view["inflight"] = json!({"outbound":self.outbound,"inbound":self.inbound});
        view["outbox"] = json!({"pending":self.pending,"oldestAt":oldest,"oldestAgeSecs":age});
        view
    }
}

/// An empty peer directory needs no store. Otherwise read one consistent
/// projection of inbound, outbound and pending work for all peers.
pub(crate) fn peer_views(
    peers: &super::store::State,
    asks: &crate::asks::store::AskStore,
) -> Result<std::collections::BTreeMap<String, Value>> {
    if peers.peers.is_empty() {
        return Ok(Default::default());
    }
    let activity = asks.peer_activity()?;
    Ok(peers
        .peers
        .values()
        .map(|peer| {
            let empty = PeerActivity::default();
            let stats = activity.get(&peer.peer_id).unwrap_or(&empty);
            (
                peer.peer_id.clone(),
                stats.view(peer, peers.settings.enabled),
            )
        })
        .collect())
}

/// Age is presentation-only. Stable timestamps determine whether a host event is needed.
pub(crate) fn peer_change_key(view: &Value) -> Value {
    let mut key = view.clone();
    if let Some(object) = key.as_object_mut() {
        object.remove("outboxOldestAgeSecs");
    }
    if let Some(outbox) = key.get_mut("outbox").and_then(Value::as_object_mut) {
        outbox.remove("oldestAgeSecs");
    }
    key
}

pub fn peer_view(store: &Store, peer: &Peer) -> Value {
    let result = (|| -> Result<Value> {
        let mut peers = store.snapshot()?;
        peers.peers = std::collections::BTreeMap::from([(peer.peer_id.clone(), peer.clone())]);
        let asks = crate::asks::store::AskStore::open_default()?;
        Ok(peer_views(&peers, &asks)?
            .remove(&peer.peer_id)
            .unwrap_or_else(|| peer.view()))
    })();
    result.unwrap_or_else(|_| peer.view())
}

/// r290 P10 (c): apply the own-host preset (`policy::apply_own_host`) and
/// answer `{peer, ownHost: {applied: true, verified}}`. `verified: false`
/// means pairing did not show one of this host's owner keys on the peer: the
/// preset is then only the owner's explicit choice on this host.
fn own_host_result(store: &Store, id: &str, require_confirmation: bool) -> Result<Value> {
    let peer = super::policy::apply_own_host(store, id, require_confirmation)?;
    let verified = (peer.owner_pair_confirmed && peer.owner_pair_epoch.is_some())
        || super::policy::own_host_verified(id);
    super::worker::maintain(store, &crate::asks::store::AskStore::open_default()?)?;
    super::worker::wake();
    changed(id, "updated");
    Ok(json!({"peer":peer.view(),"ownHost":{"applied":true,"verified":verified}}))
}

fn revert_own_host_result(store: &Store, id: &str, data: Value, request: &SimpleHttpRequest) -> Result<Value> {
    use super::own_host_undo::{self, ACTION};
    use crate::management::users;

    let owner_local = super::policy::own_host_allowed();
    if !(owner_local || users::request_is_full_owner_device()) {
        let refusal = users::owner_local_only(ACTION);
        let mut error = Error::new(refusal.code, refusal.status);
        error.details = refusal.details;
        return Err(error);
    }
    let input = own_host_undo::Request::parse(data)?;
    if !owner_local {
        if let Some(replayed) = own_host_undo::replay_from_store(store, id, &input)? {
            return Ok(replayed);
        }
        if let Err(refusal) = users::owner_widening_gate(ACTION, request) {
            let mut error = Error::new(refusal.code, refusal.status);
            error.details = refusal.details;
            return Err(error);
        }
    }
    let (response, committed) = own_host_undo::revert(store, id, input)?;
    if committed {
        if let Err(error) = crate::asks::store::AskStore::open_default()
            .and_then(|asks| super::worker::maintain(store, &asks).map_err(Into::into))
        {
            eprintln!("peer {id}: maintenance after reverting the own-host preset: {error:#}");
        }
        super::worker::wake();
        changed(id, "updated");
    }
    Ok(response)
}

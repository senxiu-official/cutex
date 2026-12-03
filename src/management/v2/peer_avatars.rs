//! Owner-visible peer avatars via the authenticated local Management transport.
use std::net::TcpStream;

use serde_json::{Value, json};

use crate::http::server::SimpleHttpRequest;
use crate::peers::store::{Peer, Store};
use crate::session::model::{is_session_avatar_picture, is_session_avatar_picture_tag};

use super::session_avatars::{PEER_FEATURE, decode_picture, tag};

pub(super) const FEATURE: &str = "peer-agent-avatar-pictures";

pub(super) fn parse_path(path: &str) -> Option<(&str, &str)> {
    let (peer, tail) = path.strip_prefix("/v2/peers/")?.split_once("/agents/")?;
    Some((peer, tail.strip_suffix("/avatar")?))
}

fn requested_version(path: &str) -> Option<String> {
    let (_, query) = path.split_once('?')?;
    let mut params = url::form_urlencoded::parse(query.as_bytes());
    let (key, version) = params.next()?;
    (key == "version" && is_session_avatar_picture_tag(&version) && params.next().is_none())
        .then(|| version.into_owned())
}

fn visible_peer(
    store: &Store,
    peer: &str,
    session: &str,
    version: &str,
) -> anyhow::Result<Option<Peer>> {
    let state = store.snapshot()?;
    let Some(peer) = state.peers.get(peer).filter(|peer| {
        state.settings.enabled
            && peer.enabled
            && peer.pending_until.is_none()
            && peer.status != "removedByPeer"
            && peer
                .negotiated_features
                .iter()
                .any(|feature| feature == PEER_FEATURE)
    }) else {
        return Ok(None);
    };
    let directory = crate::peers::routes::cached(store, peer);
    let mut matches = directory["agents"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|agent| agent["cutexSessionId"] == session);
    let Some(agent) = matches.next() else {
        return Ok(None);
    };
    let picture = &agent["avatarPicture"];
    Ok((matches.next().is_none()
        && is_session_avatar_picture(picture)
        && picture["version"] == version)
        .then(|| peer.clone()))
}

fn same_pairing(before: &Peer, after: &Peer) -> bool {
    before.policy_revision == after.policy_revision
        && before.user_id == after.user_id
        && before.urls == after.urls
        && before.inbound_token_sha256 == after.inbound_token_sha256
        && before.allow_loopback == after.allow_loopback
}

fn decode_peer_picture(mut response: Value, expected: &str) -> Option<(String, Vec<u8>)> {
    if response.as_object_mut()?.remove("version")?.as_str() != Some(expected) {
        return None;
    }
    let (mime, bytes) = decode_picture(&response).ok()?;
    (tag(&bytes) == expected).then_some((mime, bytes))
}

pub(super) fn handle(
    stream: &mut TcpStream,
    request: &SimpleHttpRequest,
    peer_id: &str,
    session: &str,
) -> anyhow::Result<()> {
    let reply = |stream: &mut TcpStream, status, code, message| {
        super::server::write_v2_error(
            stream,
            status,
            super::server::http_reason_for(status),
            code,
            message,
            status >= 500,
            json!({}),
        )
    };
    let missing = |stream: &mut TcpStream| {
        reply(
            stream,
            404,
            "avatar_not_found",
            "the selected peer picture is unavailable",
        )
    };
    let bad_gateway = |stream: &mut TcpStream| {
        reply(
            stream,
            502,
            "peer_avatar_unavailable",
            "the peer did not return a valid picture",
        )
    };
    if !crate::management::users::caller_is_owner() {
        return reply(
            stream,
            403,
            "owner_required",
            "the peer directory requires the Management owner",
        );
    }
    if !crate::peers::valid_id(peer_id)
        || !crate::agent_bus::routing::is_full_durable_cutex_session_id(session)
    {
        return missing(stream);
    }
    let Some(version) = requested_version(&request.path) else {
        return reply(
            stream,
            400,
            "invalid_avatar_version",
            "version must be one lowercase SHA-256 value",
        );
    };

    let store = match Store::open() {
        Ok(store) => store,
        Err(_) => return bad_gateway(stream),
    };
    let peer = match visible_peer(&store, peer_id, session, &version) {
        Ok(Some(peer)) => peer,
        Ok(None) => return missing(stream),
        Err(_) => return bad_gateway(stream),
    };
    let path = format!("/peer/v1/agents/{session}/avatar/{version}");
    let response = match crate::peers::client::call(&store, &peer, "GET", &path, None) {
        Ok(response) => response,
        Err(error) if matches!(error.status, 403 | 404) => return missing(stream),
        Err(_) => return bad_gateway(stream),
    };
    let Some((mime, bytes)) = decode_peer_picture(response, &version) else {
        return bad_gateway(stream);
    };
    match visible_peer(&store, peer_id, session, &version) {
        Ok(Some(current)) if same_pairing(&peer, &current) => {
            super::users_api::write_versioned_image(stream, request, &version, &mime, &bytes, true)
        }
        Ok(_) => missing(stream),
        Err(_) => bad_gateway(stream),
    }
}

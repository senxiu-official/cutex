use std::{
    collections::BTreeSet,
    io::{Read, Write},
    net::TcpStream,
};

use anyhow::Result;
use serde_json::{json, Value};

use crate::{
    chat_bubbles::{self as bubbles, BubbleError, Selection},
    http::server::{self as http, SimpleHttpRequest},
    management::{
        user_profiles,
        users::{self, UserStore},
    },
    personal_assistants::Store,
};

const LIBRARY: &str = "/appearance/bubbles";
const USERS: &str = "/users/";
const APPEARANCE: &str = "/appearance";
const COLORS: &str = "/users/me/bubble-colors";
const ARCHIVE: &str = "application/zip";

#[derive(Clone, Copy)]
enum Route<'a> {
    Library(Option<&'a str>),
    Appearance(&'a str),
    Colors(Option<&'a str>),
}

fn parse(path: &str) -> Option<Route<'_>> {
    let path = path
        .strip_prefix("/v2")
        .or_else(|| path.strip_prefix("/v1"))?;
    if path == COLORS {
        return Some(Route::Colors(None));
    }
    if let Some(sha) = path.strip_prefix(COLORS).and_then(|rest| rest.strip_prefix('/')) {
        return (!sha.is_empty() && !sha.contains('/')).then_some(Route::Colors(Some(sha)));
    }
    if path == LIBRARY {
        return Some(Route::Library(None));
    }
    if let Some(digest) = path
        .strip_prefix(LIBRARY)
        .and_then(|rest| rest.strip_prefix('/'))
    {
        return (!digest.is_empty() && !digest.contains('/'))
            .then_some(Route::Library(Some(digest)));
    }
    let user = path.strip_prefix(USERS)?.strip_suffix(APPEARANCE)?;
    (!user.is_empty() && !user.contains('/')).then_some(Route::Appearance(user))
}

pub(crate) fn matches(path: &str) -> bool {
    parse(path).is_some()
}

pub(crate) fn is_upload(method: &str, path: &str) -> bool {
    let path = path.split('?').next().unwrap_or_default();
    method == "POST" && matches!(parse(path), Some(Route::Library(_)))
}

pub(super) fn own_appearance(path: &str) -> bool {
    matches!(parse(path), Some(Route::Appearance("me") | Route::Colors(Some(_))))
}

pub(super) fn owner_event_visible(event: &super::model::EventEnvelope) -> bool {
    event.cutex.as_ref().is_none_or(|message| {
        message.method != bubbles::CHANGED_EVENT || message.params["area"] != "colors"
            || message.params["userId"] == users::OWNER
    })
}

pub(crate) fn receive_upload(
    stream: &mut TcpStream,
    request: &mut SimpleHttpRequest,
    incoming: super::file_data::IncomingChunk,
) -> Result<()> {
    if crate::management::listeners::current_client_token()
        .is_some_and(|token| !token.scope.is_full())
    {
        return Err(bubbles::error(403, "device_scope_denied"));
    }
    let principal = users::current_principal();
    let viewer = user_profiles::me(principal.as_ref())
        .ok_or_else(|| bubbles::error(403, "access_pending"))?;
    if UserStore::open_default()?
        .snapshot()?
        .user(&viewer)
        .is_none()
    {
        return Err(bubbles::error(403, "access_pending"));
    }
    if incoming.length > bubbles::MAX_PACK_BYTES {
        return Err(bubbles::error(413, "too_big"));
    }
    if !incoming.strict_framing || !request.headers.contains_key("content-length") {
        return Err(bubbles::error(400, "bubble_upload_framing"));
    }
    check_content_type(request)?;
    if let Some(expect) = request.headers.get("expect") {
        if !expect.eq_ignore_ascii_case("100-continue") {
            return Err(bubbles::error(417, "bubble_upload_expectation"));
        }
        stream.write_all(b"HTTP/1.1 100 Continue\r\n\r\n")?;
    }
    let mut bytes = incoming.prefix;
    let received = bytes.len().min(incoming.length);
    bytes.resize(incoming.length, 0);
    stream
        .read_exact(&mut bytes[received..])
        .map_err(|_| bubbles::error(400, "bubble_upload_incomplete"))?;
    request.body = bytes;
    Ok(())
}

fn check_content_type(request: &SimpleHttpRequest) -> Result<()> {
    let content_type = request
        .headers
        .get("content-type")
        .and_then(|value| value.split(';').next())
        .map(str::trim);
    if !matches!(content_type, Some(ARCHIVE | "application/octet-stream")) {
        return Err(bubbles::error(415, "bubble_content_type"));
    }
    Ok(())
}

pub(super) fn handle(
    stream: &mut TcpStream,
    request: &SimpleHttpRequest,
    path: &str,
) -> Result<()> {
    let route = parse(path).expect("matched chat bubble route");
    let result = (|| {
        let principal = users::current_principal();
        let viewer = user_profiles::me(principal.as_ref())
            .ok_or_else(|| bubbles::error(403, "access_pending"))?;
        let users = UserStore::open_default()?.snapshot()?;
        if users.user(&viewer).is_none() {
            return Err(bubbles::error(403, "access_pending"));
        }
        let store = Store::open_default()?;
        match route {
            Route::Library(digest) => {
                let user_ids = || {
                    users
                        .users
                        .iter()
                        .map(|user| user.id.clone())
                        .collect::<BTreeSet<_>>()
                };
                library(stream, request, &store, &viewer, digest, user_ids)
            }
            Route::Appearance(user) => {
                let subject = if user == "me" { &viewer } else { user };
                if users.user(subject).is_none()
                    || !super::users_api::may_see_user(&users, principal.as_ref(), subject)
                {
                    return Err(bubbles::error(404, "user_not_found"));
                }
                let appearance = match request.method.as_str() {
                    "GET" => bubbles::user_appearance(&store, subject)?,
                    "PATCH" => set_appearance(request, &store, &viewer, subject)?,
                    _ => return Err(bubbles::error(405, "method_not_allowed")),
                };
                http::write_json_response(stream, 200, "OK", &json!({"user": appearance}))
            }
            Route::Colors(sha) => {
                use bubbles::colors;
                let body = match (request.method.as_str(), sha) {
                    ("GET", None) => {
                        let query = |key| crate::http::query::query_value(&request.path, key);
                        let after = query("after");
                        let limit = query("limit").map(|value| value.parse::<usize>()).transpose()
                            .map_err(|_| bubbles::error(400, "bubble_list_page_invalid"))?
                            .unwrap_or(bubbles::LIST_LIMIT);
                        serde_json::to_value(colors::list(&store, &viewer, after.as_deref(), limit)?)?
                    }
                    ("GET", Some(sha)) => serde_json::to_value(colors::get(&store, &viewer, sha)?)?,
                    ("PATCH", Some(sha)) => {
                        let patch = serde_json::from_slice(&request.body)
                            .map_err(|_| bubbles::error(400, "invalid_request"))?;
                        serde_json::to_value(colors::patch(&store, &viewer, sha, patch)?)?
                    }
                    _ => return Err(bubbles::error(405, "method_not_allowed")),
                };
                http::write_json_response(stream, 200, "OK", &body)
            }
        }
    })();
    match result {
        Ok(()) => Ok(()),
        Err(error) => write_error(stream, &request.method, error),
    }
}

fn library(
    stream: &mut TcpStream,
    request: &SimpleHttpRequest,
    store: &Store,
    viewer: &str,
    digest: Option<&str>,
    user_ids: impl FnOnce() -> BTreeSet<String>,
) -> Result<()> {
    match (request.method.as_str(), digest) {
        ("GET", None) => {
            let mut after = String::new();
            let mut limit = bubbles::LIST_LIMIT;
            if let Some((_, query)) = request.path.split_once('?') {
                for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
                    match key.as_ref() {
                        "after" => after = value.into_owned(),
                        "limit" => {
                            limit = value
                                .parse()
                                .map_err(|_| bubbles::error(400, "bubble_list_page_invalid"))?
                        }
                        _ => {}
                    }
                }
            }
            let page = bubbles::list(store, viewer, &user_ids(), &after, limit)?;
            http::write_json_response(stream, 200, "OK", &serde_json::to_value(page)?)
        }
        ("GET" | "HEAD", Some(sha)) => read_archive(stream, request, store, sha),
        ("POST", sha) => {
            check_content_type(request)?;
            let uploaded = bubbles::upload(store, viewer, sha, &request.body)?;
            let (status, reason) = if uploaded.created {
                (201, "Created")
            } else {
                (200, "OK")
            };
            http::write_json_response(stream, status, reason, &serde_json::to_value(uploaded)?)
        }
        ("DELETE", Some(sha)) => {
            bubbles::delete(store, viewer, sha, &user_ids())?;
            http::write_json_response(stream, 200, "OK", &json!({"deleted": true}))
        }
        _ => Err(bubbles::error(405, "method_not_allowed")),
    }
}

fn read_archive(
    stream: &mut TcpStream,
    request: &SimpleHttpRequest,
    store: &Store,
    sha: &str,
) -> Result<()> {
    let head = request.method == "HEAD";
    let etag = format!("\"{sha}\"");
    let unchanged = request.headers.get("if-none-match").is_some_and(|value| {
        value
            .split(',')
            .map(str::trim)
            .any(|tag| tag == "*" || tag.trim_start_matches("W/") == etag)
    });
    let (size, bytes) = bubbles::get(store, sha, !head && !unchanged)?;
    let old = http::extra_response_headers();
    http::set_extra_response_headers(format!(
        "{old}ETag: {etag}\r\nCache-Control: private, no-cache\r\nX-Content-Type-Options: nosniff\r\n"
    ));
    let response = if unchanged {
        http::write_http_response(stream, 304, "Not Modified", ARCHIVE, &[])
    } else if head {
        http::write_http_head_response(stream, 200, "OK", ARCHIVE, size)
    } else {
        http::write_http_response(
            stream,
            200,
            "OK",
            ARCHIVE,
            bytes.as_deref().unwrap_or_default(),
        )
    };
    http::set_extra_response_headers(old);
    response
}

fn set_appearance(
    request: &SimpleHttpRequest,
    store: &Store,
    viewer: &str,
    subject: &str,
) -> Result<bubbles::Appearance> {
    if viewer != subject && viewer != users::OWNER {
        return Err(bubbles::error(403, "owner_required"));
    }
    let object: Value = serde_json::from_slice(&request.body)
        .map_err(|_| bubbles::error(400, "invalid_bubble_selection"))?;
    let fields = object
        .as_object()
        .filter(|fields| !fields.is_empty())
        .ok_or_else(|| bubbles::error(400, "invalid_bubble_selection"))?;
    if fields
        .keys()
        .any(|key| !matches!(key.as_str(), "chatBubble" | "chatBubbleEnabled"))
    {
        return Err(bubbles::error(400, "invalid_bubble_selection"));
    }
    let selection: Option<Option<Selection>> = fields
        .get("chatBubble")
        .cloned()
        .map(serde_json::from_value)
        .transpose()
        .map_err(|_| bubbles::error(400, "invalid_bubble_selection"))?;
    let enabled = fields
        .get("chatBubbleEnabled")
        .map(|value| {
            if viewer != users::OWNER || subject != users::OWNER {
                return Err(bubbles::error(403, "owner_required"));
            }
            value
                .as_bool()
                .ok_or_else(|| bubbles::error(400, "invalid_bubble_selection"))
        })
        .transpose()?;
    bubbles::set_user(store, subject, selection, enabled)
}

pub(crate) fn write_error(
    stream: &mut TcpStream,
    method: &str,
    error: anyhow::Error,
) -> Result<()> {
    let error = bubbles::storage_error(error);
    let (status, code, details) = error
        .downcast_ref::<BubbleError>()
        .map_or((503, "bubble_library_unavailable", json!({})), |error| {
            (error.status, error.code, error.details.clone())
        });
    let reason = match status {
        415 => "Unsupported Media Type",
        417 => "Expectation Failed",
        507 => "Insufficient Storage",
        _ => users::reason_phrase(status),
    };
    if method == "HEAD" {
        return http::write_http_head_response(stream, status, reason, "application/json", 0);
    }
    super::server::write_v2_error(stream, status, reason, code, reason, status == 503, details)
}

/// Preserve the shape of older profile responses at the default appearance.
pub(super) fn decorate(view: &mut Value, appearance: Option<&bubbles::Appearance>) {
    if let Some(appearance) =
        appearance.filter(|a| a.chat_bubble.is_some() || !a.chat_bubble_enabled)
    {
        view["chatBubble"] = json!(appearance.chat_bubble);
        view["chatBubbleEnabled"] = json!(appearance.chat_bubble_enabled);
    }
}

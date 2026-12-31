//! Explicitly pinned, bounded HTTP transport. No redirects or proxy environment.
use super::{
    policy::Settings,
    relay_auth,
    store::{Peer, Store},
    Error, Result,
};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    io::{Read, Write},
    net::{IpAddr, SocketAddr, TcpStream},
    path::PathBuf,
    sync::{Arc, Mutex, OnceLock, Weak},
    time::{Duration, Instant},
};

#[path = "resolver.rs"]
mod resolver;

type PeerGate = Mutex<()>;
type PeerGates = BTreeMap<(PathBuf, String, PeerLane), Weak<PeerGate>>;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum PeerLane { General, Authority, Folder, BrowserDirectory, ImageChunk, GrantRead, GrantConfirmation }

// Bulk work never owns the ordinary RPC lane. Count ordinary requests
// before DNS/serialization, so a waiting foreground caller also has priority.
use std::sync::atomic::{AtomicUsize,Ordering};
static FOREGROUND: AtomicUsize = AtomicUsize::new(0);
struct Foreground;
impl Foreground {
    fn enter() -> Self { FOREGROUND.fetch_add(1,Ordering::SeqCst); Self }
}
impl Drop for Foreground {
    fn drop(&mut self) { FOREGROUND.fetch_sub(1,Ordering::SeqCst); }
}
static LAST_CHUNK: Mutex<Option<Instant>> = Mutex::new(None);

fn chunk_slot_due(last: Option<Instant>, now: Instant, foreground: bool) -> bool {
    let interval = Duration::from_secs(if foreground { 5 } else { 1 });
    last.is_none_or(|last| now.saturating_duration_since(last) >= interval)
}

fn peer_gate(store: &Store, peer: &Peer, lane: PeerLane) -> Arc<PeerGate> {
    static GATES: OnceLock<Mutex<PeerGates>> = OnceLock::new();
    let mut gates = GATES
        .get_or_init(|| Mutex::new(BTreeMap::new()))
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    gates.retain(|_, gate| gate.strong_count() != 0);
    let key = (store.dir.clone(), peer.peer_id.clone(), lane);
    if let Some(gate) = gates.get(&key).and_then(Weak::upgrade) {
        return gate;
    }
    let gate = Arc::new(Mutex::new(()));
    gates.insert(key, Arc::downgrade(&gate));
    gate
}

pub fn permitted(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => ip.is_loopback() || (u32::from(ip) & 0xffc00000) == 0x64400000,
        IpAddr::V6(ip) => ip.is_loopback() || ip.segments()[..3] == [0xfd7a, 0x115c, 0xa1e0],
    }
}
pub fn addresses(raw: &str) -> Result<(url::Url, Vec<SocketAddr>)> {
    addresses_until(raw, Instant::now() + Duration::from_secs(Settings::default().connect_timeout_secs.into()))
}

pub(super) fn validate_relay_url(raw: &str) -> Result<()> {
    let url = url::Url::parse(raw).map_err(|_| Error::new("peer_url_insecure", 400))?;
    // A relay grant is for a literal loopback address with a port. It cannot
    // authorize a callback name that resolves to loopback later.
    if !matches!(url.host(), Some(url::Host::Ipv4(ip)) if ip.is_loopback())
        && !matches!(url.host(), Some(url::Host::Ipv6(ip)) if ip.is_loopback())
    {
        return Err(Error::new("peer_url_insecure", 400));
    }
    if !url.port().is_some_and(|port| port != 0) {
        return Err(Error::new("peer_url_insecure", 400));
    }
    addresses(raw)?;
    Ok(())
}

fn addresses_until(raw: &str, deadline: Instant) -> Result<(url::Url, Vec<SocketAddr>)> {
    let u = url::Url::parse(raw).map_err(|_| Error::new("peer_url_insecure", 400))?;
    if u.scheme() != "http"
        || !u.username().is_empty()
        || u.password().is_some()
        || u.query().is_some()
        || u.fragment().is_some()
        || u.path() != "/"
    {
        return Err(Error::new("peer_url_insecure", 400));
    }
    let port = u
        .port_or_known_default()
        .ok_or_else(|| Error::new("peer_url_insecure", 400))?;
    let addrs: Vec<_> = match u
        .host()
        .ok_or_else(|| Error::new("peer_url_insecure", 400))?
    {
        url::Host::Ipv4(ip) => vec![SocketAddr::new(ip.into(), port)],
        url::Host::Ipv6(ip) => vec![SocketAddr::new(ip.into(), port)],
        url::Host::Domain(host) => crate::platform::lock_accounting::checked_operation!(
            Http, resolver::resolve(host, port, deadline)
        ).map_err(|_| Error::new("peer_unreachable", 503))?,
    };
    if addrs.is_empty() || addrs.iter().any(|a| !permitted(a.ip())) {
        return Err(Error::new("peer_url_insecure", 400));
    }
    Ok((u, addrs))
}
pub fn request(
    url: &str,
    method: &str,
    path: &str,
    token: Option<&str>,
    body: Option<&Value>,
) -> Result<Value> {
    request_with_settings(url, method, path, token, body, &Settings::default(), true)
}

pub fn request_with_settings(
    url: &str,
    method: &str,
    path: &str,
    token: Option<&str>,
    body: Option<&Value>,
    settings: &Settings,
    allow_loopback: bool,
) -> Result<Value> {
    let (url, addrs) = addresses_until(url, Instant::now() + Duration::from_secs(settings.connect_timeout_secs.into()))?;
    request_resolved(url, addrs, method, path, token, body, settings, allow_loopback)
}

#[allow(clippy::too_many_arguments)]
fn request_resolved(
    url: url::Url,
    addrs: Vec<SocketAddr>,
    method: &str,
    path: &str,
    token: Option<&str>,
    body: Option<&Value>,
    settings: &Settings,
    allow_loopback: bool,
) -> Result<Value> {
    validate_callback_addresses(&addrs, allow_loopback)?;
    let bytes = exchange(&url, &addrs, method, path, token, body, settings, MAX_RESPONSE)?;
    decode_request_response(&bytes, method, path)
}

pub(super) fn valid_rpc(method: &str, path: &str) -> bool {
    path.starts_with("/peer/v1/")
        && !path.chars().any(|c| c.is_control() || c.is_whitespace())
        && matches!(method, "GET" | "POST" | "PUT" | "DELETE")
}

const MAX_RESPONSE: usize = 1024 * 1024;

#[allow(clippy::too_many_arguments)]
fn exchange(
    url: &url::Url,
    addrs: &[SocketAddr],
    method: &str,
    path: &str,
    token: Option<&str>,
    body: Option<&Value>,
    settings: &Settings,
    response_limit: usize,
) -> Result<Vec<u8>> {
    if !valid_rpc(method, path) {
        return Err(Error::new("invalid_request", 400));
    }
    crate::platform::lock_accounting::check_slow_operation(crate::platform::lock_accounting::SlowOperation::Http);
    let connect_timeout = Duration::from_secs(settings.connect_timeout_secs.into());
    let read_timeout = Duration::from_secs(settings.read_timeout_secs.into());
    let deadline = Instant::now() + connect_timeout;
    let mut stream = addrs
        .iter()
        .find_map(|addr| {
            let left = deadline.checked_duration_since(Instant::now()).filter(|left| !left.is_zero())?;
            TcpStream::connect_timeout(addr, left).ok()
        })
        .ok_or_else(|| Error::new("peer_unreachable", 503))?;
    stream
        .set_write_timeout(Some(read_timeout))
        .map_err(|_| Error::new("peer_unreachable", 503))?;
    let data = body
        .map(serde_json::to_vec)
        .transpose()?
        .unwrap_or_default();
    let mut headers = format!(
        "{method} {path} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n",
        &url[url::Position::BeforeHost..url::Position::AfterPort],
        data.len()
    );
    if let Some(token) = token {
        if !super::token::valid(token) {
            return Err(Error::new("peer_credential_required", 401));
        }
        headers.push_str(&format!(
            "Authorization: Bearer {token}\r\nX-Cutex-Peer-Instance: {}\r\n",
            super::instance_id()
        ));
    }
    headers.push_str("\r\n");
    let mut send = || -> std::io::Result<()> {
        stream.write_all(headers.as_bytes())?;
        stream.write_all(&data)?;
        Ok(())
    };
    send().map_err(|_| Error::new("peer_unreachable", 503))?;
    read_response(&mut stream, read_timeout, response_limit)
}

#[allow(clippy::too_many_arguments)]
fn relay_exchange(
    url: &url::Url,
    addrs: &[SocketAddr],
    peer: &Peer,
    secret: &str,
    method: &str,
    path: &str,
    body: Option<&Value>,
    settings: &Settings,
) -> Result<Vec<u8>> {
    let result = (|| {
        if !valid_rpc(method, path) || addrs.iter().any(|address| !address.ip().is_loopback()) {
            return Err(Error::new("invalid_request", 400));
        }
        let auth = relay_auth::Outbound::new(peer, secret)?;
        let mut challenge_settings = settings.clone();
        challenge_settings.connect_timeout_secs = settings.connect_timeout_secs.min(2);
        challenge_settings.read_timeout_secs = settings.read_timeout_secs.min(2);
        let challenge = auth.challenge()?;
        let reply = exchange(
            url, addrs, "POST", relay_auth::CHALLENGE_PATH, None, Some(&challenge),
            &challenge_settings, 4096,
        )?;
        let (request, response_key) = auth.request(decode_response(&reply)?, method, path, body)?;
        let reply = exchange(
            url, addrs, "POST", relay_auth::REQUEST_PATH, None, Some(&request),
            settings, MAX_RESPONSE * 2,
        )?;
        let (status, value) = response_key.open(decode_response(&reply)?)?;
        let mut bytes = format!("HTTP/1.1 {status}\r\n\r\n").into_bytes();
        serde_json::to_writer(&mut bytes, &value)?;
        if bytes.len() > MAX_RESPONSE {
            return Err(Error::new("peer_response_too_large", 502));
        }
        Ok(bytes)
    })();
    result.map_err(|_: Error| Error::new("peer_unreachable", 503))
}

// A remote schema rejection describes this mutation, not the peer's negotiated
// protocol. Locally detected response/DTO errors remain peer-level failures.
fn request_error(method: &str, path: &str, mut error: Error) -> Error {
    use super::receipt::{RoutingRefusal, UNSPECIFIED_CREATE_REFUSAL};
    let create = method == "PUT"
        && path.strip_prefix("/peer/v1/asks/").is_some_and(|id| !id.is_empty() && !id.contains('/'));
    if error.code == RoutingRefusal::Destination.code() && !(create && error.status == 403) {
        error.code = "peer_request_failed".into();
    }
    if create && error.status == 400 && error.code == "peer_unavailable" {
        error.code = UNSPECIFIED_CREATE_REFUSAL.into();
    }
    let mutation = match (method, path.strip_prefix("/peer/v1/asks/")) {
        ("PUT", _) => create,
        ("POST", Some(tail)) => tail
            .strip_suffix("/ops")
            .is_some_and(|id| !id.is_empty() && !id.contains('/')),
        _ => method == "POST" && path == "/peer/v1/events",
    };
    if mutation && error.status == 400 && error.code == "peer_protocol_error" {
        error.code = "peer_request_incompatible".into();
        error.retryable = false;
    }
    error
}

// Only create responses can describe a delegation quota. Reconstruct
// settings links locally and discard arbitrary fields from the peer.
fn ask_quota_details(body: &Value) -> Option<Value> {
    let quota = &body["details"]["rateLimit"];
    if quota["kind"] != "maxOpenAsks" {
        return super::tells::quota::remote(body);
    }
    let peer = quota["peerId"].as_str()?;
    let limit = quota["limit"].as_u64()?;
    let count = quota["count"].as_u64()?;
    if quota["scope"] != "peer" || !super::valid_id(peer)
        || !(1..=10_000).contains(&limit) || count < limit {
        return None;
    }
    Some(serde_json::json!({"rateLimit":{
        "kind":"maxOpenAsks", "scope":"peer", "peerId":peer,
        "limit":limit, "count":count, "settingsPath":format!("/v2/peers/{peer}")
    }}))
}

fn decode_request_response(bytes: &[u8], method: &str, path: &str) -> Result<Value> {
    use crate::personal_assistants::communications::peer;
    decode_response(bytes).map_err(|mut error| {
        if method == "PUT" && error.status == 429 && error.code == "peer_rate_limited"
            && path.strip_prefix("/peer/v1/asks/").is_some_and(|tail| {
                let id = tail.strip_suffix("/member-create")
                    .or_else(|| tail.strip_suffix("/grant-create")).unwrap_or(tail);
                !id.is_empty() && !id.contains('/')
            })
        {
            if let Some(details) = bytes.windows(4).position(|part| part == b"\r\n\r\n")
                .and_then(|split| serde_json::from_slice::<Value>(&bytes[split + 4..]).ok())
                .and_then(|body| ask_quota_details(&body))
            {
                error.details = details;
            }
        }
        if method == "POST" && matches!(path, super::tells::ROUTE | super::pa_members::TELL | "/peer/v1/mention-grants/tell")
            && error.status == 429 && matches!(error.code.as_str(), "peer_rate_limited" | "peer_sender_capacity")
        {
            if let Some(details) = bytes.windows(4).position(|part| part == b"\r\n\r\n")
                .and_then(|split| serde_json::from_slice::<Value>(&bytes[split + 4..]).ok())
                .and_then(|body| super::tells::quota::remote(&body))
            {
                error.details = details;
            }
        }
        if matches!(path, peer::ROUTE | peer::CHECK_DIRECTOR_ROUTE | super::owner_images::CHUNK_ROUTE) {
            let remote_code = bytes.windows(4).position(|part| part == b"\r\n\r\n")
                .and_then(|split| serde_json::from_slice::<Value>(&bytes[split + 4..]).ok())
                .and_then(|body| body["code"].as_str().map(str::to_owned))
                .filter(|code| !code.is_empty() && code.len() <= 80
                    && code.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-')));
            if let Some(code) = remote_code {
                error.details["remoteCode"] = code.into();
            }
        }
        request_error(method, path, error)
    })
}

/// This check is repeated on the pinned DNS result for every request. A remote
/// pairing may never later rebind its callback name to a loopback address.
pub fn validate_callback_addresses(addrs: &[SocketAddr], allow_loopback: bool) -> Result<()> {
    if !allow_loopback && addrs.iter().any(|address| address.ip().is_loopback()) {
        return Err(Error::new("peer_callback_forbidden", 403));
    }
    Ok(())
}

fn read_response(stream: &mut TcpStream, timeout: Duration, response_limit: usize) -> Result<Vec<u8>> {
    let deadline = Instant::now() + timeout;
    let mut bytes = Vec::new();
    let mut buffer = [0u8; 8192];
    loop {
        // A trickling peer cannot indefinitely extend the configured deadline.
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(Error::new("peer_unreachable", 503));
        }
        stream
            .set_read_timeout(Some(remaining))
            .map_err(|_| Error::new("peer_unreachable", 503))?;
        let count = stream
            .read(&mut buffer)
            .map_err(|_| Error::new("peer_unreachable", 503))?;
        if count == 0 {
            return Ok(bytes);
        }
        if bytes.len() + count > response_limit {
            return Err(Error::new("peer_response_too_large", 502));
        }
        bytes.extend_from_slice(&buffer[..count]);
    }
}

fn decode_response(bytes: &[u8]) -> Result<Value> {
    // A peer that closes without any HTTP response has not acknowledged the
    // request. In particular a POST may already be durable at the receiver.
    if bytes.is_empty() { return Err(Error::new("peer_unreachable",503)); }
    let split = bytes
        .windows(4)
        .position(|v| v == b"\r\n\r\n")
        .ok_or_else(|| Error::new("peer_protocol_error", 502))?;
    let head =
        std::str::from_utf8(&bytes[..split]).map_err(|_| Error::new("peer_protocol_error", 502))?;
    let mut status_line = head.lines().next().unwrap_or_default().split_whitespace();
    if !matches!(status_line.next(), Some("HTTP/1.0" | "HTTP/1.1")) {
        return Err(Error::new("peer_protocol_error", 502));
    }
    let status: u16 = status_line
        .next()
        .and_then(|s| s.parse().ok())
        .filter(|status| (100..600).contains(status))
        .ok_or_else(|| Error::new("peer_protocol_error", 502))?;
    // HTTP server failures are transport failures, even if the body is not JSON
    // or claims a non-retryable / protocol error. The remote retryable bit never
    // controls our retry policy.
    if status >= 500 {
        let mut error = Error::new("peer_unreachable", status);
        error.details["remoteStatus"] = serde_json::Value::from(status);
        return Err(error);
    }
    if (300..400).contains(&status) {
        return Err(Error::new("peer_protocol_error", 502));
    }
    let value: Value = match serde_json::from_slice(&bytes[split + 4..]) {
        Ok(value) => value,
        // A plain HTTP 404 / 403 remains a semantic refusal and a plain 429
        // remains rate limiting; those do not indicate a bad success DTO.
        Err(_) if (400..500).contains(&status) => serde_json::json!({}),
        Err(_) => return Err(Error::new("peer_protocol_error", 502)),
    };
    if !(200..300).contains(&status) {
        // Only retain protocol fields, never arbitrary remote error bodies.
        let remote_code = value.get("code").and_then(Value::as_str).unwrap_or("");
        let code = Error::remote_failure_code(remote_code);
        let mut error = Error::new(code, status);
        error.retryable = status == 429;
        if let Some(delay) = value
            .pointer("/details/retryAfterSecs")
            .and_then(Value::as_u64)
        {
            error.details = serde_json::json!({"retryAfterSecs":delay.min(300)});
        }
        // A refused cross-host wake keeps its closed-set reason.
        if code == "wake_not_allowed" {
            if let Some(reason @ ("policy" | "review" | "agent_disabled")) =
                value.pointer("/details/reason").and_then(Value::as_str)
            {
                error.details = serde_json::json!({"reason":reason});
            }
        }
        if !remote_code.is_empty() && remote_code.len() <= 96 && remote_code.bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-' | b'.'))
        {
            error.details["remoteCode"] = serde_json::json!(remote_code);
        }
        return Err(error);
    }
    Ok(value)
}
pub fn call(
    store: &Store,
    peer: &Peer,
    method: &str,
    path: &str,
    body: Option<&Value>,
) -> Result<Value> {
    call_with_lookup(store, peer, method, path, body, addresses_until)
}

fn call_with_lookup(
    store: &Store,
    peer: &Peer,
    method: &str,
    path: &str,
    body: Option<&Value>,
    mut lookup: impl FnMut(&str, Instant) -> Result<(url::Url, Vec<SocketAddr>)>,
) -> Result<Value> {
    // Network attempts share a serial lane. DNS runs before acquiring it so
    // a stuck name cannot prevent an IP-address callback to the same peer.
    // A normal request can ask home for authority; that check can read a
    // paired folder catalog. Each nested hop has its own bounded serial lane.
    let lane = match (method, path) {
        ("POST", super::owner_images::CHUNK_ROUTE | super::owner_images::DIRECTOR_CHUNK_ROUTE) => PeerLane::ImageChunk,
        ("POST", super::pa_members::CHECK | super::pa_members::REPLY_CHECK | "/peer/v1/pa/check-scope" | "/peer/v1/pa/check-delivery"
            | "/peer/v1/pa/check-project-role") => PeerLane::Authority,
        ("POST", crate::personal_assistants::communications::peer::CHECK_DIRECTOR_ROUTE) => PeerLane::Authority,
        // PA delivery holds General while the recipient reads a pinned grant.
        // That read calls back to validate its one-time use before returning.
        ("POST", "/peer/v1/mention-grants/read" | "/peer/v1/mention-grants/see") => PeerLane::GrantRead,
        ("POST", "/peer/v1/mention-grants/validate-use") => PeerLane::GrantConfirmation,
        ("POST", "/peer/v1/pa/folder") => PeerLane::Folder,
        ("POST", crate::browser_identities::peer::PATH) => PeerLane::BrowserDirectory,
        _ => PeerLane::General,
    };
    let _foreground = (lane != PeerLane::ImageChunk).then(Foreground::enter);
    let _chunk_slot = if lane == PeerLane::ImageChunk {
        let busy = || Error::new("attachmentTransferBusy",429);
        let mut slot = LAST_CHUNK.try_lock().map_err(|_| busy())?;
        let now = Instant::now();
        if !chunk_slot_due(*slot, now, FOREGROUND.load(Ordering::SeqCst) != 0) {
            return Err(busy());
        }
        // Peer IPs may use relay even when the callback URL stays the same.
        *slot = Some(now);
        Some(slot)
    } else { None };
    let gate = peer_gate(store, peer, lane);
    let required = match (method, path) {
        (_, super::owner_pair_upgrade::ROUTE) => Some(super::OWNER_PAIR_UPGRADE_FEATURE),
        (_, super::owner_images::CHUNK_ROUTE | super::owner_images::DIRECTOR_CHUNK_ROUTE) => Some(super::owner_images::FEATURE),
        (_, crate::personal_assistants::communications::peer::ROUTE
            | crate::personal_assistants::communications::peer::CHECK_DIRECTOR_ROUTE) =>
            Some(crate::personal_assistants::communications::peer::FEATURE),
        (_, crate::personal_assistants::project_admin::roles_peer::APPLY
            | crate::personal_assistants::project_admin::roles_peer::CHECK) =>
            Some(crate::personal_assistants::project_admin::roles_peer::FEATURE),
        (_, super::pa_members::DIRECTORY | super::pa_members::CHECK | super::pa_members::TELL
            | super::pa_members::REPLY_CHECK) => Some(super::pa_members::FEATURE),
        (_,path) if path.starts_with("/peer/v1/pa/") => Some(super::pa_scope::FEATURE),
        (_,path) if path.starts_with("/peer/v1/mention-grants/") => Some(crate::mention_grants::peer::FEATURE),
        (_,crate::personal_assistants::default_target::ROUTE)=>Some(crate::personal_assistants::default_target::FEATURE),
        (_, crate::browser_identities::peer::PATH) => Some(crate::browser_identities::PEER_FEATURE),
        (_, super::names::ROUTE) => Some(super::names::FEATURE),
        (_, "/peer/v1/agents") => Some("agents.list.v1"),
        ("GET", path) if path.starts_with("/peer/v1/agents/") && path.contains("/avatar/") => {
            Some(crate::management::v2::session_avatars::PEER_FEATURE)
        }
        (_, "/peer/v1/events") => Some("asks.snapshot.v1"),
        (_, path) if path.starts_with("/peer/v1/asks/") && path.ends_with("/ops") => {
            Some("asks.close.v1")
        }
        ("GET", path) if path.starts_with("/peer/v1/asks/") => Some("asks.snapshot.v1"),
        (_, path) if path.starts_with(super::profiles::ROUTE) => Some(super::profiles::FEATURE),
        ("PUT", path) if path.starts_with("/peer/v1/asks/") && path.ends_with("/member-create") => Some(super::pa_members::FEATURE),
        (_, path) if path.starts_with("/peer/v1/asks/") => Some("asks.v1"),
        _ => None,
    };
    if let Some(required) = required {
        if !peer
            .negotiated_features
            .iter()
            .any(|feature| feature == required)
        {
            let mut error = Error::new("peer_unsupported", 409);
            error.details = serde_json::json!({"missingFeatures":[required]});
            return Err(error);
        }
    }
    let settings = store.snapshot()?.settings;
    let relay_port = peer.relay_url.as_deref()
        .and_then(|raw| url::Url::parse(raw).ok())
        .and_then(|url| url.port());
    let mut urls: Vec<_> = peer.urls.iter().collect();
    if let Some(relay) = &peer.relay_url {
        urls.retain(|url| *url != relay);
        urls.insert(0, relay);
    } else if let Some(preferred) = &peer.last_successful_url {
        if let Some(index) = urls.iter().position(|url| *url == preferred) {
            let url = urls.remove(index);
            urls.insert(0, url);
        }
    }
    let dns_share = Duration::from_secs(settings.connect_timeout_secs.into()) / urls.len().max(1) as u32;
    let mut result = Err(Error::new("peer_unreachable", 503));
    for url in urls {
        let is_relay = peer.relay_url.as_ref() == Some(url);
        let resolved = if is_relay {
            validate_relay_url(url).and_then(|()| lookup(url, Instant::now() + dns_share))
        } else {
            lookup(url, Instant::now() + dns_share)
        };
        let _serial = gate.lock().unwrap_or_else(|poison| poison.into_inner());
        // Resolve outside all store locks, then read current credentials and
        // pin exactly those addresses through policy checking and connect.
        result = match resolved {
            Ok((resolved_url, mut addresses)) => {
                if !is_relay {
                    // A differently spelled fallback must not send a bearer
                    // to the same local listener as the protected relay.
                    addresses.retain(|address| {
                        !address.ip().is_loopback() || relay_port != Some(address.port())
                    });
                    if addresses.is_empty() {
                        continue;
                    }
                }
                let secret = store.secret(&peer.peer_id)?;
                let wire;
                let body = if crate::mention_grants::peer_envelope::applies(path) {
                    if !crate::management::v2::input_ledger::enabled() { return Err(Error::new("featureUnsupported",409)); }
                    let current = store.get(&peer.peer_id)?;
                    if current.created_at != peer.created_at || current.inbound_token_sha256 != peer.inbound_token_sha256 || current.grant_revision() != peer.grant_revision() {
                        return Err(Error::new("peerPolicyDenied",403));
                    }
                    wire = crate::mention_grants::peer_envelope::send(method,path,peer,&secret,body.ok_or_else(||Error::new("invalidIntent",400))?)?;
                    Some(&wire)
                } else {body};
                if is_relay {
                    if body.map(serde_json::to_vec).transpose()?.is_some_and(|bytes| {
                        bytes.len() > super::routes::MAX_REQUEST_BODY
                    }) {
                        continue;
                    }
                    let Some(attempt) = relay_auth::RelayAttempt::start(store, peer, url) else {
                        continue;
                    };
                    let response = relay_exchange(
                        &resolved_url, &addresses, peer, &secret, method, path, body, &settings,
                    );
                    attempt.finish(response.is_ok());
                    response.and_then(|bytes| {
                        decode_request_response(&bytes, method, path)
                    })
                } else {
                    request_resolved(
                        resolved_url, addresses, method, path, Some(&secret), body, &settings, peer.allow_loopback,
                    )
                }
            }
            Err(error) => Err(error),
        };
        match &result {
            Ok(_) => {
                if peer.relay_url.is_none() && peer.last_successful_url.as_ref() != Some(url) {
                    store.with(|state| {
                        if let Some(current) = state.peers.get_mut(&peer.peer_id) {
                            if current.relay_url.is_none() && current.urls.contains(url) {
                                current.last_successful_url = Some(url.clone());
                            }
                        }
                        Ok(())
                    })?;
                }
                break;
            }
            // Address policy and transport failures affect one URL. A remote
            // refusal or incompatible response applies to the request itself.
            Err(error) if !error.is_transport() && !error.is_address_rejected() => break,
            Err(_) => {}
        }
    }
    super::audit::record(
        store,
        "outbound",
        Some(peer),
        path,
        &result,
        body.map_or(0, |b| b.to_string().len()),
        body,
    );
    result
}

#[cfg(test)]
mod tests {
    #[test]
    fn image_chunk_slots_reopen_under_continuous_foreground_load() {
        use super::{chunk_slot_due, Duration, Instant};
        let start = Instant::now();
        assert!(chunk_slot_due(None, start, true));
        for seconds in [5, 10, 15] {
            let last = Some(start + Duration::from_secs(seconds - 5));
            assert!(!chunk_slot_due(last, start + Duration::from_secs(seconds - 1), true));
            assert!(chunk_slot_due(last, start + Duration::from_secs(seconds), true));
        }
        assert!(!chunk_slot_due(Some(start), start, false));
        assert!(chunk_slot_due(Some(start), start + Duration::from_secs(1), false));
    }
    #[test]
    fn fallback_url_gets_a_fresh_dns_budget() {
        let (url, server) = test_server(200, 1);
        let root = std::env::temp_dir().join(format!("peer-dns-fallback-{}", uuid::Uuid::new_v4()));
        let store = Store::at(root.join("runtime/peers"));
        let mut peer = super::super::tests::peer();
        peer.urls = vec!["http://first.invalid".into(), url];
        store.insert(peer.clone(), &super::super::token::generate()).unwrap();
        store.with(|state| { state.settings.connect_timeout_secs = 1; Ok(()) }).unwrap();
        let result = call_with_lookup(&store, &peer, "GET", "/peer/v1/hello", None, |url, deadline| {
            if url.contains("first.invalid") {
                std::thread::sleep(deadline.saturating_duration_since(Instant::now()) + Duration::from_millis(20));
                Err(Error::new("peer_unreachable", 503))
            } else {
                assert!(deadline.saturating_duration_since(Instant::now()) > Duration::from_millis(400));
                addresses_until(url, deadline)
            }
        });
        server.join().unwrap();
        assert!(result.is_ok());
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn a_slow_lookup_does_not_hold_its_peers_network_lane() {
        use std::sync::mpsc;
        let (url, server) = test_server(200, 1);
        let root = std::env::temp_dir().join(format!("peer-dns-lane-{}", uuid::Uuid::new_v4()));
        let store = Store::at(root.join("runtime/peers"));
        let mut peer = super::super::tests::peer();
        peer.urls = vec![url];
        store.insert(peer.clone(), &super::super::token::generate()).unwrap();
        let (began, ready) = mpsc::sync_channel(1);
        let (release, released) = mpsc::sync_channel(1);
        let (slow_store, mut slow_peer) = (store.clone(), peer.clone());
        slow_peer.urls = vec!["http://stalled.invalid".into()];
        let slow = std::thread::spawn(move || call_with_lookup(
            &slow_store, &slow_peer, "GET", "/peer/v1/hello", None,
            |_, _| {
                began.send(()).unwrap();
                let _ = released.recv_timeout(Duration::from_secs(5));
                Err(Error::new("peer_unreachable", 503))
            },
        ));
        ready.recv_timeout(Duration::from_secs(2)).unwrap();
        let (done, completed) = mpsc::sync_channel(1);
        let (fast_store, fast_peer) = (store.clone(), peer.clone());
        let fast = std::thread::spawn(move || done.send(call(&fast_store, &fast_peer, "GET", "/peer/v1/hello", None)).unwrap());
        let result = completed.recv_timeout(Duration::from_secs(1));
        release.send(()).unwrap();
        assert!(slow.join().unwrap().is_err());
        fast.join().unwrap();
        server.join().unwrap();
        assert!(result.expect("numeric callback was blocked by another caller's DNS").is_ok());
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn numeric_callbacks_do_not_wait_for_dns_capacity_or_deadline() {
        assert!(addresses_until("http://127.0.0.1:12345", Instant::now() - Duration::from_secs(1)).is_ok());
    }

    #[test]
    fn closed_without_response_remains_a_transport_uncertainty() {
        let error=super::decode_response(b"").unwrap_err();
        assert_eq!(error.code,"peer_unreachable");assert!(error.is_transport());
        assert_eq!(super::decode_response(b"malformed").unwrap_err().code,"peer_protocol_error");
    }
    use super::*;
    use std::net::TcpListener;
    #[test]
    fn restricted_addresses() {
        // Bounds of the CGNAT range 100.64.0.0/10, built from octets (the
        // public-export scan flags literal 100.x addresses as tailnet IPs).
        let cgnat = |a: u8, b: u8, c: u8, d: u8| format!("http://{}", std::net::Ipv4Addr::new(a, b, c, d));
        for url in [
            "http://127.0.0.1:26270".to_string(),
            "http://[::1]:26370".to_string(),
            "http://100.64.0.0".to_string(),
            cgnat(100, 127, 255, 255),
            "http://[fd7a:115c:a1e0::1]".to_string(),
        ] {
            assert!(addresses(&url).is_ok(), "{url}");
        }
        for url in [
            cgnat(100, 63, 255, 255),
            cgnat(100, 128, 0, 0),
            "http://10.0.0.1".to_string(),
            "http://8.8.8.8".to_string(),
            "http://[::ffff:127.0.0.1]".to_string(),
            "http://[fd7a:115c:a1e1::1]".to_string(),
            "http://user:secret@127.0.0.1".to_string(),
            "http://127.0.0.1/a".to_string(),
            "http://127.0.0.1?x=y".to_string(),
        ] {
            assert!(addresses(&url).is_err(), "{url}");
        }
    }

    #[test]
    fn remote_callbacks_cannot_rebind_to_loopback() {
        let loopback = ["127.0.0.1:80".parse().unwrap(), "[::1]:80".parse().unwrap()];
        assert_eq!(
            validate_callback_addresses(&loopback, false)
                .unwrap_err()
                .code,
            "peer_callback_forbidden"
        );
        assert!(validate_callback_addresses(&loopback, true).is_ok());
        assert!(validate_callback_addresses(&["100.64.0.12:80".parse().unwrap()], false).is_ok());
    }

    fn http_response(status: u16, body: &str) -> Vec<u8> {
        format!(
            "HTTP/1.1 {status} Status\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
        .into_bytes()
    }

    #[test]
    fn delegation_quota_is_scoped_to_create_and_filters_remote_fields() {
        let peer = "ci-000000000000000000000000000000bd";
        let mut body = serde_json::json!({"code":"peer_rate_limited","details":{
            "rateLimit":{"kind":"maxOpenAsks","scope":"peer","peerId":peer,
            "limit":20,"count":21,"resetAt":"untrusted","settingsPath":"untrusted"}
        }});
        let decode = |path: &str, value: &serde_json::Value| {
            super::decode_request_response(&http_response(429, &value.to_string()), "PUT", path)
                .unwrap_err().details
        };
        for path in ["/peer/v1/asks/ask-a", "/peer/v1/asks/ask-a/grant-create",
            "/peer/v1/asks/ask-a/member-create"] {
            let details = decode(path, &body);
            assert_eq!(details["rateLimit"]["count"], 21);
            assert_eq!(details["rateLimit"]["settingsPath"], format!("/v2/peers/{peer}"));
            assert!(!details.to_string().contains("untrusted"));
        }
        let path = "/peer/v1/asks/ask-a";
        assert!(decode("/peer/v1/asks/ask-a/ops", &body)["rateLimit"].is_null());
        body["details"]["rateLimit"]["limit"] = 0.into();
        assert!(decode(path, &body)["rateLimit"].is_null());
        body["details"] = serde_json::json!({"retryAfterSecs":710,"rateLimit":{
            "peerId":peer,"senderSessionId":"cutex.00000000-0000-0000-0000-000000000001",
            "kind":"asksPerHour","scope":"peerSender","limit":60,"count":60,"windowSecs":3600,
            "retryAfterSecs":710,"resetAt":"2026-12-27T20:14:52Z"}});
        assert_eq!(decode(path, &body)["retryAfterSecs"], 710);
        body["details"]["rateLimit"]["scope"] = "peer".into();
        assert!(decode(path, &body)["rateLimit"].is_null());
    }

    #[test]
    fn project_refusal_from_peer_is_scoped_to_create_and_keeps_transport_separate() {
        use crate::peers::receipt::{RoutingRefusal, UNSPECIFIED_CREATE_REFUSAL};
        let path = "/peer/v1/asks/ask-new";
        let code = RoutingRefusal::Destination.code();
        let reply = |status, code| decode_response(&http_response(
            status, &serde_json::json!({"code":code}).to_string(),
        )).unwrap_err();
        let refusal = request_error("PUT", path, reply(403, code));
        assert_eq!(refusal.request_failure_code(), code);
        assert!(!refusal.is_transport() && !refusal.retryable);
        assert_eq!(request_error("GET", path, reply(403, code)).code, "peer_request_failed");
        assert_eq!(request_error("PUT", path, reply(403, RoutingRefusal::Source.code())).code, "peer_request_failed");
        assert_eq!(request_error("PUT", path, reply(400, "peer_unavailable")).code, UNSPECIFIED_CREATE_REFUSAL);
        assert_eq!(request_error("PUT", path, reply(400, "peer_request_failed")).code, "peer_request_failed");
        assert_eq!(request_error("PUT", path, reply(409, "peer_unavailable")).code, "peer_unavailable");
        assert_eq!(request_error("PUT", path, reply(503, code)).code, "peer_unreachable");
    }

    #[test]
    fn unknown_assistant_error_survives_transport_classification() {
        use crate::personal_assistants::communications::peer;
        let reply = http_response(503, r#"{"code":"future_communication_refusal"}"#);
        let known_transport = decode_request_response(&reply, "POST", peer::ROUTE).unwrap_err();
        assert_eq!(known_transport.code, "peer_unreachable");
        assert_eq!(known_transport.details["remoteCode"], "future_communication_refusal");
        let ordinary = decode_request_response(&reply, "POST", super::super::tells::ROUTE).unwrap_err();
        assert!(ordinary.details.get("remoteCode").is_none());
    }

    #[test]
    fn error_classification_is_local_and_does_not_follow_redirects() {
        let refused = decode_response(&http_response(
            403,
            r#"{"code":"peer_policy_denied","retryable":true}"#,
        ))
        .unwrap_err();
        assert!(!refused.retryable);
        let assistant = decode_response(&http_response(
            403,
            r#"{"code":"personal_assistant_request_required"}"#,
        )).unwrap_err();
        assert_eq!(assistant.code, crate::personal_assistants::boundaries::REQUEST_REQUIRED);
        let failed = decode_response(&http_response(
            503,
            r#"{"code":"peer_protocol_error","retryable":false}"#,
        ))
        .unwrap_err();
        assert!(failed.is_transport());
        assert!(failed.retryable);
        assert_eq!(failed.details["remoteStatus"], 503);
        assert!(decode_response(b"").unwrap_err().details.get("remoteStatus").is_none());
        assert!(
            !decode_response(&http_response(404, "gone"))
                .unwrap_err()
                .retryable
        );
        assert!(
            decode_response(&http_response(429, "slow down"))
                .unwrap_err()
                .retryable
        );
        for response in [http_response(302, ""), http_response(200, "invalid")] {
            let error = decode_response(&response).unwrap_err();
            assert!(error.is_protocol());
            assert!(!error.retryable);
        }
    }

    #[test]
    fn read_deadline_bounds_a_blackhole_connection() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let (done, wait) = std::sync::mpsc::channel();
        let server = std::thread::spawn(move || {
            let (_stream, _) = listener.accept().unwrap();
            let _ = wait.recv_timeout(Duration::from_secs(3));
        });
        let mut stream = TcpStream::connect(address).unwrap();
        let start = Instant::now();
        let result = read_response(&mut stream, Duration::from_millis(80), MAX_RESPONSE);
        done.send(()).unwrap();
        server.join().unwrap();
        assert_eq!(result.unwrap_err().code, "peer_unreachable");
        assert!(start.elapsed() < Duration::from_secs(2));
    }

    fn test_server(status: u16, count: usize) -> (String, std::thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let task = std::thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(8);
            for _ in 0..count {
                let mut stream = loop {
                    match listener.accept() {
                        Ok((stream, _)) => break stream,
                        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                            assert!(Instant::now() < deadline, "expected request not received");
                            std::thread::sleep(Duration::from_millis(5));
                        }
                        Err(error) => panic!("listener: {error}"),
                    }
                };
                stream.set_nonblocking(false).unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(2)))
                    .unwrap();
                let mut headers = vec![];
                let mut byte = [0u8; 1];
                while !headers.ends_with(b"\r\n\r\n") {
                    stream.read_exact(&mut byte).unwrap();
                    headers.push(byte[0]);
                }
                stream.write_all(&http_response(status, "{}")).unwrap();
            }
        });
        (url, task)
    }

    #[test]
    fn tries_alternate_urls_then_prefers_the_last_success() {
        let (failed_url, failed_server) = test_server(503, 1);
        let (healthy_url, healthy_server) = test_server(200, 2);
        let store = Store::at(
            std::env::temp_dir()
                .join(format!("xhost-urls-{}", uuid::Uuid::new_v4()))
                .join("runtime/peers"),
        );
        let peer: Peer = serde_json::from_value(serde_json::json!({
            "peerId": format!("ci-{}", uuid::Uuid::new_v4().simple()),
            "label": "multi", "hostId": "multi", "platform": "test",
            "urls": [failed_url, healthy_url], "allowLoopback": true,
            "enabled": true, "inboundTokenSha256": super::super::token::hash(&super::super::token::generate()),
            "policy": super::super::policy::Policy::default(), "policyRevision":1,
            "protocol":1, "createdAt":super::super::now(), "lastSeenAt":null,
            "lastError":null, "status":"online"
        }))
        .unwrap();
        store
            .insert(peer.clone(), &super::super::token::generate())
            .unwrap();
        call(&store, &peer, "GET", "/peer/v1/hello", None).unwrap();
        failed_server.join().unwrap();
        let preferred = store.get(&peer.peer_id).unwrap();
        assert_eq!(preferred.last_successful_url.as_ref(), Some(&healthy_url));
        call(&store, &preferred, "GET", "/peer/v1/hello", None).unwrap();
        healthy_server.join().unwrap();
    }
}

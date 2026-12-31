//! Asks (委托) for the owner's clients (root credential only), asks design
//! §10:
//!
//! - `GET /v2/asks?project=&requester=&target=&involving=&state=&limit=` →
//!   `{hostId, asks: [AskSummary], hasMore}`, newest first (limit 200, max 1000). `requester` is a session
//!   id or `owner`; `state` is `open`, `closed` or an execution state.
//! - `GET /v2/asks/{askId}` → `{ask}`: the record with attempts, the three
//!   states, questions, answer metadata, queue position.
//! - `GET /v2/asks/{askId}/answer?cursor=&revision=` →
//!   `{askId, answerId, revision, status, cursor, nextCursor, bytes, text,
//!   metadata}` (pages of 8 KiB).
//! - `GET /v2/asks/provenance` → `{agents: [{cutexSessionId, createdBy,
//!   rootCreator, creationDepth, originDomain, displayParent,
//!   lifecycleManager, kind}]}` (§8.2; not yet on the session resource).
//! - `GET /v2/artifacts/{artifactId}` → `{artifact, encoding: "utf8"|"base64",
//!   content}`.
//!
//! Events (`cutex/ask/created|stateChanged|answered|closed`,
//! `cutex/ask/question`) are published on both sessions' streams by the
//! management process from the ask store's notice queue
//! ([`publish_pending_notices`]).

use std::net::TcpStream;

use serde_json::{json, Value};

use crate::asks::store::{AskFilter, AskStore};
use crate::http::server::{write_json_response, SimpleHttpRequest};

pub const ASKS_PATH: &str = "/v2/asks";
pub const ARTIFACTS_PATH: &str = "/v2/artifacts";
/// Answer page size.
pub const ANSWER_PAGE_BYTES: usize = crate::asks::INLINE_ANSWER_MAX_BYTES;
/// `GET /v2/asks` page size: default and maximum `limit` (r208).
pub const DEFAULT_LIMIT: usize = 200;
pub const MAX_LIMIT: usize = 1000;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Route {
    Collection,
    Ask(String),
    Answer(String),
    Close(String),
    Artifact(String),
    /// `GET /v2/asks/provenance`: child-agent provenance of every agent.
    Provenance,
}

fn valid_id(id: &str, prefix: &str) -> bool {
    id.starts_with(prefix)
        && id.len() <= 80
        && id.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
}

pub fn parse_path(path: &str) -> Option<Route> {
    if path == "/v2/asks/provenance" {
        return Some(Route::Provenance);
    }
    if path == ASKS_PATH {
        return Some(Route::Collection);
    }
    if let Some(id) = path.strip_prefix("/v2/artifacts/") {
        return valid_id(id, "art-").then(|| Route::Artifact(id.to_string()));
    }
    let rest = path.strip_prefix("/v2/asks/")?;
    match rest.split_once('/') {
        None => valid_id(rest, "ask-").then(|| Route::Ask(rest.to_string())),
        Some((id, "answer")) if valid_id(id, "ask-") => Some(Route::Answer(id.to_string())),
        Some((id, "close")) if valid_id(id, "ask-") => Some(Route::Close(id.to_string())),
        _ => None,
    }
}

pub fn is_asks_path(path: &str) -> bool {
    path == ASKS_PATH
        || path.starts_with("/v2/asks/")
        || path.starts_with("/v2/artifacts/")
}

/// An error answer: (status, code, message, details).
pub struct RouteError {
    pub status: u16,
    pub code: &'static str,
    pub message: String,
    pub details: Value,
}

fn not_found(code: &'static str, message: &str, details: Value) -> RouteError {
    RouteError { status: 404, code, message: message.into(), details }
}

fn bad_request(message: impl Into<String>) -> RouteError {
    RouteError { status: 400, code: "invalid_request", message: message.into(), details: json!({}) }
}

/// GET routes as pure JSON (testable without a socket).
pub fn route_json(store: &AskStore, full_path: &str, route: &Route) -> Result<Value, RouteError> {
    route_json_with_receipt_loader(store, full_path, route,
        &crate::asks::receipt_uncertainty::read_context::load)
}

/// Resolve positions from the same numbered queue used for admission.
fn admission_positions(
    store: &AskStore,
    state: &crate::asks::store::AskState,
    asks: &[&crate::asks::model::AskRecord],
) -> anyhow::Result<std::collections::HashMap<String, u64>> {
    let sessions: std::collections::BTreeSet<_> = asks.iter()
        .filter(|ask| super::admission::is_numbered_ask(ask))
        .map(|ask| ask.target_cutex_session_id.as_str())
        .collect();
    store.readonly_admission_positions(state, &sessions)
}

const SHORT_ID_MAX_LIMIT: usize = 20;

fn store_unavailable(error: anyhow::Error) -> RouteError {
    RouteError {
        status: 503,
        code: "asks_unavailable",
        message: "the delegation store could not be read".into(),
        details: json!({ "diagnostic": format!("{error:#}") }),
    }
}

fn list_filter(query: impl Fn(&str) -> Option<String>) -> AskFilter {
    AskFilter {
        project: query("project"),
        requester: query("requester"),
        target: query("target"),
        state: query("state"),
        involving: query("involving"),
    }
}

fn matches_peer(ask: &crate::asks::model::AskRecord, peer: Option<&str>) -> bool {
    peer.is_none_or(|id| {
        ask.remote.as_ref().is_some_and(|remote| remote.peer_id == id)
            || matches!(&ask.requester, crate::asks::model::Requester::Peer { peer_id, .. } if peer_id == id)
    })
}

/// The short-ID mode projects only data already in each matched ask row.
pub(super) fn short_id_route(
    store: &AskStore,
    full_path: &str,
    visible: impl Fn(&crate::asks::model::AskRecord) -> bool,
) -> Result<Option<Value>, RouteError> {
    let Some((_, query)) = full_path.split_once('?') else { return Ok(None) };
    let mut params = url::form_urlencoded::parse(query.as_bytes());
    let Some((_, id)) = params.find(|(name, _)| name == "idPrefix") else { return Ok(None) };
    if params.any(|(name, _)| name == "idPrefix") {
        return Err(bad_request("duplicate idPrefix"));
    }
    let input = id.trim().to_ascii_lowercase();
    let input = input.strip_prefix('#').unwrap_or(&input);
    let input = input.strip_prefix("ask-").unwrap_or(input);
    let suffix = input.strip_prefix('…').or_else(|| input.strip_prefix("..."));
    let hex = suffix.unwrap_or(input);
    if !(6..=32).contains(&hex.len()) || !hex.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(bad_request("idPrefix must contain 6 to 32 hexadecimal digits"));
    }
    if url::form_urlencoded::parse(query.as_bytes())
        .any(|(name, _)| name == "updatedBefore" || name == "cursor")
    {
        return Err(bad_request("idPrefix cannot be combined with cleanup pagination"));
    }
    let query = |key: &str| crate::http::query::query_value(full_path, key);
    let limit = match query("limit") {
        None => SHORT_ID_MAX_LIMIT,
        Some(value) => value.parse::<usize>().ok()
            .filter(|limit| (1..=SHORT_ID_MAX_LIMIT).contains(limit))
            .ok_or_else(|| bad_request(format!("limit must be 1..={SHORT_ID_MAX_LIMIT} for idPrefix")))?,
    };
    let filter = list_filter(query);
    let peer = query("peer");
    let candidates = store.lookup_short_id(hex, suffix.is_some())
        .map_err(store_unavailable)?;
    let mut visible_matches = candidates.asks.iter()
        .filter(|ask| visible(ask) && filter.matches(ask) && matches_peer(ask, peer.as_deref()));
    let asks: Vec<_> = visible_matches.by_ref().take(limit).map(|ask| json!({
        "askId": ask.ask_id,
        "title": ask.title,
        "target": ask.target_cutex_session_id,
        "targetName": ask.target_name,
        "projectId": ask.project_id,
        "execution": ask.execution,
        "closed": ask.closed,
        "updatedAt": ask.updated_at,
    })).collect();
    Ok(Some(json!({
        "hostId": crate::platform::host::current_host_name(),
        "asks": asks,
        "hasMore": candidates.truncated || visible_matches.next().is_some(),
    })))
}

fn route_json_with_receipt_loader(
    store: &AskStore, full_path: &str, route: &Route,
    read_receipts: &dyn Fn(&[&crate::asks::model::AskRecord]) -> crate::asks::receipt_uncertainty::read_views::ReceiptReadContext,
) -> Result<Value, RouteError> {
    read_route(store, full_path, route, read_receipts, None)
}

pub(super) fn scoped_collection(
    store: &AskStore, full_path: &str, visibility: crate::asks::collection_window::Visibility<'_>,
) -> Result<Value, RouteError> {
    read_route(store, full_path, &Route::Collection, &crate::asks::receipt_uncertainty::read_context::load, Some(visibility))
}

fn read_route(
    store: &AskStore, full_path: &str, route: &Route,
    read_receipts: &dyn Fn(&[&crate::asks::model::AskRecord]) -> crate::asks::receipt_uncertainty::read_views::ReceiptReadContext,
    visibility: Option<crate::asks::collection_window::Visibility<'_>>,
) -> Result<Value, RouteError> {
    let unavailable = store_unavailable;
    let query = |key: &str| crate::http::query::query_value(full_path, key);
    match route {
        Route::Close(_) => Err(bad_request("use POST to close an ask")),
        Route::Collection => {
            if let Some(value) = short_id_route(store, full_path, |ask| visibility.is_none_or(|v| v.allows(ask)))? {
                return Ok(value);
            }
            let filter = list_filter(query);
            let limit = match query("limit") {
                None => DEFAULT_LIMIT,
                Some(value) => value
                    .parse::<usize>()
                    .ok()
                    .filter(|limit| (1..=MAX_LIMIT).contains(limit))
                    .ok_or_else(|| bad_request(format!("limit must be 1..={MAX_LIMIT}")))?,
            };
            let peer = query("peer");
            let cleanup_query = |key: &str| -> Result<Option<String>, RouteError> {
                let values = full_path.split_once('?').into_iter()
                    .flat_map(|(_, query)| query.split('&'))
                    .filter(|part| part.split('=').next() == Some(key))
                    .collect::<Vec<_>>();
                if values.len() > 1 { return Err(bad_request(format!("duplicate {key}"))); }
                values.first().map(|part| {
                    let (_, value) = part.split_once('=').ok_or_else(|| bad_request(format!("missing {key} value")))?;
                    super::attachments::percent_decode(value).ok_or_else(|| bad_request(format!("invalid {key} encoding")))
                }).transpose()
            };
            let updated_before = cleanup_query("updatedBefore")?;
            let cursor = cleanup_query("cursor")?;
            if cursor.is_some() && updated_before.is_none() {
                return Err(bad_request("cursor requires updatedBefore"));
            }
            let invalid_page = |error: crate::asks::store::AskError| RouteError {
                status: if error.code == "invalid_request" { 400 } else { 503 },
                code: error.code, message: error.detail, details: json!({}),
            };
            let bounds = updated_before.as_deref().map(|cutoff| {
                crate::asks::view::CleanupBounds::parse(
                    &filter, peer.as_deref(), Some(cutoff), cursor.as_deref(), limit,
                )
            }).transpose().map_err(invalid_page)?;
            let state;
            let window = if let Some(v) = visibility {
                if bounds.is_some() { return Err(bad_request("scoped cleanup pagination is unavailable")); }
                store.scoped_window(&filter, peer.as_deref(), limit, v)
            } else {
                store.collection_window(&filter, peer.as_deref(), limit, bounds.as_ref())
            };
            let (asks, has_more, next_cursor) = if let Some(page) = window.map_err(unavailable)? {
                state = page.state;
                let asks = page.ids.iter().map(|id| &*state.asks[id]).collect::<Vec<_>>();
                (asks, page.more, page.cursor)
            } else {
                // Only a pre-SQLite store. Index installation is optional.
                state = store.legacy_overview().map_err(unavailable)?;
                if updated_before.is_some() {
                    let page = crate::asks::view::cleanup_page(
                        &state, &filter, peer.as_deref(), updated_before.as_deref(), cursor.as_deref(), limit,
                    ).map_err(invalid_page)?;
                    (page.asks, page.has_more, page.next_cursor)
                } else {
                    let mut asks: Vec<_> = state.asks.values().map(|ask| &**ask)
                        .filter(|ask| filter.matches(ask) && matches_peer(ask, peer.as_deref())).collect();
                    asks.sort_by_key(|ask| std::cmp::Reverse(ask.seq));
                    let mut has_more = asks.len() > limit;
                    asks.truncate(limit);
                    if let Some(v) = visibility {
                        asks.retain(|ask| v.allows(ask));
                        has_more |= asks.len() > v.limit;
                        asks.truncate(v.limit);
                    }
                    (asks, has_more, None)
                }
            };
            // The WAL snapshot is released before any queue/receipt I/O.
            let positions = admission_positions(store, &state, &asks).map_err(unavailable)?;
            let receipts = read_receipts(&asks);
            let mut response = json!({
                "hostId": crate::platform::host::current_host_name(),
                "asks": asks.into_iter().map(|ask| crate::asks::view::summary_with_receipts(
                    &state, ask, positions.get(&ask.ask_id).copied(), &receipts,
                )).collect::<Vec<_>>(),
                "hasMore": has_more,
            });
            if updated_before.is_some() {
                response["nextCursor"] = json!(next_cursor);
            }
            Ok(response)
        }
        Route::Ask(ask_id) => {
            let state = store.detail_snapshot(ask_id).map_err(unavailable)?;
            let ask = state
                .asks
                .get(ask_id)
                .ok_or_else(|| not_found("ask_not_found", "no delegation matches this ID", json!({"askId": ask_id})))?;
            let positions = admission_positions(store, &state, &[ask]).map_err(unavailable)?;
            let receipts = read_receipts(&[ask]);
            let mut view = crate::asks::view::owner_view_with_receipts(
                &state, ask, positions.get(&ask.ask_id).copied(), &receipts,
            );
            let review = super::incoming_review::Store::open_default().map_err(unavailable)?;
            let mut dispositions = Vec::new();
            for delivery in state.deliveries.values().filter(|delivery| delivery.ask_id == *ask_id) {
                if review.abandoned_delivery(&delivery.delivery_id).map_err(unavailable)? {
                    dispositions.push(json!({
                        "deliveryId": delivery.delivery_id, "kind": delivery.kind,
                        "answerId": (delivery.kind == crate::asks::model::DeliveryKind::Answer)
                            .then_some(delivery.ref_id.as_str()),
                        "incomingDisposition": "abandoned",
                    }));
                }
            }
            if !dispositions.is_empty() {
                view["incomingDispositions"] = json!(dispositions);
            }
            Ok(json!({ "ask": view }))
        }
        Route::Answer(ask_id) => {
            let state = store.detail_snapshot(ask_id).map_err(unavailable)?;
            let ask = state
                .asks
                .get(ask_id)
                .ok_or_else(|| not_found("ask_not_found", "no delegation matches this ID", json!({"askId": ask_id})))?;
            let cursor = match query("cursor") {
                None => 0,
                Some(value) => value.parse::<usize>().map_err(|_| bad_request("cursor must be a byte offset"))?,
            };
            let revision = match query("revision") {
                None => None,
                Some(value) => Some(value.parse::<u32>().map_err(|_| bad_request("revision must be a number"))?),
            };
            let answer = state
                .answers
                .values()
                .filter(|answer| answer.ask_id == *ask_id)
                .filter(|answer| revision.is_none_or(|revision| answer.revision == revision))
                .max_by_key(|answer| answer.revision)
                .ok_or_else(|| not_found("answer_not_found", "the ask has no answer (yet)", json!({"askId": ask_id})))?;
            let text = match answer.artifact_id.as_deref() {
                None => String::new(),
                Some(artifact) => store
                    .read_artifact(artifact, None)
                    .map_err(unavailable)?
                    .map(|(_, bytes)| String::from_utf8_lossy(&bytes).into_owned())
                    .unwrap_or_default(),
            };
            let page = crate::asks::answer::page(&text, cursor, ANSWER_PAGE_BYTES);
            let mut value = json!({
                "askId": ask.ask_id,
                "answerId": answer.answer_id,
                "revision": answer.revision,
                "status": answer.status,
                "hasMessage": answer.artifact_id.is_some(),
                "cursor": page.cursor,
                "nextCursor": page.next_cursor,
                "bytes": answer.bytes,
                "text": page.text,
                "metadata": answer.metadata,
            });
            crate::peers::receipt::insert(&mut value, crate::peers::receipt::delegation(ask));
            Ok(value)
        }
        Route::Provenance => crate::asks::children::provenance_json().map_err(unavailable),
        Route::Artifact(artifact_id) => {
            let found = store.read_artifact(artifact_id, None).map_err(unavailable)?;
            let (record, bytes) = found.ok_or_else(|| {
                not_found("artifact_not_found", "no artifact has this id", json!({"artifactId": artifact_id}))
            })?;
            let (encoding, content) = match String::from_utf8(bytes) {
                Ok(text) => ("utf8", text),
                Err(error) => {
                    use base64::Engine as _;
                    ("base64", base64::engine::general_purpose::STANDARD.encode(error.into_bytes()))
                }
            };
            Ok(json!({ "artifact": record, "encoding": encoding, "content": content }))
        }
    }
}

#[derive(Debug, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OwnerCloseRequest {
    pub outcome: String,
    pub action_id: String,
}

/// Root authority is checked before opening the store. No target session read.
pub fn owner_close(
    store: &AskStore,
    ask_id: &str,
    request: &OwnerCloseRequest,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<Value, crate::asks::store::AskError> {
    use crate::asks::{operations, store::AskError};
    if !matches!(
        request.outcome.as_str(),
        "stop" | "abandoned" | "accepted" | "followUpEnded"
    ) {
        return Err(AskError::new(
            "invalid_arguments",
            "outcome: stop, abandoned, accepted or followUpEnded",
        ));
    }
    let canonical = json!({"askId":ask_id,"outcome":request.outcome});
    store
        .with_records(&[ask_id], |state| {
            operations::execute(
                state,
                "owner",
                "owner.ask.close",
                &request.action_id,
                &canonical,
                now,
                |state| {
                    let result = crate::asks::tools::close_in_state_with_authority(
                        state,
                        None,
                        ask_id,
                        &request.outcome,
                        false,
                        true,
                        now,
                    )?;
                    let ask = state
                        .asks
                        .get(ask_id)
                        .ok_or_else(|| AskError::new("ask_not_found", "no such delegation"))?;
                    // A close receipt reports the disposition. A stop still
                    // in flight has already left the admission queue.
                    let view = crate::asks::view::owner_view_at_position(state, ask, None);
                    let mut response = json!({"ask": view});
                    if let Some(stopping) = result.get("stopping") {
                        response["stopping"] = stopping.clone();
                    }
                    Ok((response, operations::EffectState::Committed))
                },
            )
        })
        .map_err(|error| AskError::new("asks_unavailable", format!("{error:#}")))?
}

fn handle_owner_close(
    stream: &mut TcpStream,
    request: &SimpleHttpRequest,
    ask_id: &str,
) -> anyhow::Result<()> {
    if request.method != "POST" {
        return super::server::write_v2_error(
            stream,
            405,
            "Method Not Allowed",
            "method_not_allowed",
            "use POST",
            false,
            json!({}),
        );
    }
    let parsed: OwnerCloseRequest = match serde_json::from_slice(&request.body) {
        Ok(value) => value,
        Err(_) => {
            return super::server::write_v2_error(
                stream,
                400,
                "Bad Request",
                "invalid_request",
                "expected only outcome and actionId",
                false,
                json!({}),
            )
        }
    };
    let store = AskStore::open_default()?;
    let result = crate::asks::pause_admission::try_with_authority(|_| {
        Ok(owner_close(&store, ask_id, &parsed, chrono::Utc::now()))
    })?;
    let response = match result {
        crate::asks::pause_admission::Admission::Ready(result) => result,
        crate::asks::pause_admission::Admission::Deferred => {
            Err(crate::asks::store::AskError::new(
                "admission_busy",
                "owner disposition is busy; retry with the same actionId",
            ))
        }
    };
    publish_pending_notices(&store);
    match response {
        Ok(value) => write_json_response(stream, 200, "OK", &value),
        Err(error) => {
            let status = match error.code {
                "ask_not_found" => 404,
                "invalid_arguments" => 400,
                "asks_unavailable" | "admission_busy" => 503,
                _ => 409,
            };
            super::server::write_v2_error(
                stream,
                status,
                match status {
                    400 => "Bad Request",
                    404 => "Not Found",
                    503 => "Service Unavailable",
                    _ => "Conflict",
                },
                error.code,
                &error.detail,
                status == 503,
                error.extra,
            )
        }
    }
}

pub fn handle(stream: &mut TcpStream, request: &SimpleHttpRequest) -> anyhow::Result<()> {
    let path = request.path.split('?').next().unwrap_or(&request.path);
    let Some(route) = parse_path(path) else {
        return super::server::write_v2_error(stream, 404, "Not Found", "route_not_found",
            "no such ask route", false, json!({}));
    };
    if let Route::Close(id) = &route { return handle_owner_close(stream,request,id); }
    if request.method != "GET" {
        return super::server::write_v2_error(stream, 405, "Method Not Allowed", "method_not_allowed",
            "asks are read with GET; changes are cutex/ask/* requests", false, json!({}));
    }
    let store = match AskStore::open_default() {
        Ok(store) => store,
        Err(error) => {
            return super::server::write_v2_error(stream, 503, "Service Unavailable", "asks_unavailable",
                "the delegation store is unavailable", true, json!({"diagnostic": format!("{error:#}")}))
        }
    };
    match route_json(&store, &request.path, &route) {
        Ok(value) => write_json_response(stream, 200, "OK", &value),
        Err(error) => {
            let reason = match error.status {
                400 => "Bad Request",
                404 => "Not Found",
                _ => "Service Unavailable",
            };
            super::server::write_v2_error(stream, error.status, reason, error.code, &error.message,
                error.status == 503, error.details)
        }
    }
}

/// Publish queued ask notices as Management v2 events (management process).
/// Best effort: a notice that cannot be published is dropped after logging;
/// resources always reflect the store.
fn cutex_delivery_failed() -> &'static str {
    crate::asks::scheduler::DELIVERY_FAILED_EVENT
}

/// A delivery failure also waits on the owner (需要你 `ownerMessage`): the
/// requester agent's card, or the target's when the owner asked.
fn owner_need_for_delivery_failure(params: &Value) {
    let agent = params["requester"].as_str().or(params["target"].as_str());
    let Some(agent) = agent else {
        return;
    };
    let asks: Vec<&str> = params["askIds"].as_array().into_iter().flatten().filter_map(Value::as_str).collect();
    let what = match params["kind"].as_str() {
        Some("results") => "委托结果没能作为消息送达",
        _ => "委托没能送达",
    };
    let text = format!("{what}（{}）：{}", asks.join(", "), params["detail"].as_str().unwrap_or_default());
    crate::documents::notify_owner("deliveryFailed", agent, None, text, asks.first().map(|ask| ask.to_string()));
}

pub fn publish_pending_notices(store: &AskStore) {
    let notices = match store.take_pending_notices() {
        Ok(notices) => notices,
        Err(error) => {
            eprintln!("asks: could not read notices: {error:#}");
            return;
        }
    };
    if notices.is_empty() {
        return;
    }
    let Ok(repository) = super::repository::management_v2_repository() else {
        return;
    };
    for notice in notices.iter().filter(|notice| notice.method == cutex_delivery_failed()) {
        owner_need_for_delivery_failure(&notice.params);
    }
    for notice in notices {
        for session in &notice.sessions {
            if let Err(error) = super::server::append_cutex_event(
                repository,
                session,
                super::model::EventCorrelation::default(),
                &notice.method,
                notice.params.clone(),
            ) {
                eprintln!("asks: could not publish {}: {error:#}", notice.method);
            }
        }
    }
}

// ---- Commands (owner as requester / owner control), asks design §10 ----
//
// On `POST /v2/sessions/{id}/cutex/requests`, root credential only; a
// non-owner user with `send` may run stop / close / retry / respond /
// resume / reopen on an ask it sees whose requester or target is `{id}`
// (P2 access, `access::ask_command_target`); create and pause / resume
// stay the owner's:
// - `cutex/ask/create {text, actionId, followUp?, projectId?, review?, ifBusy?,
//   attachments?}`: an owner ask to session `{id}` (never gated) →
//   `{ask, created}`. Send `projectId` only if the host advertises `project-agendas-v1`.
//   Omit the entire field on r329 and r330. Both reject it even when its value is `null`.
// - `cutex/ask/stop {askId}`: dequeue, or interrupt the running attempt
//   with the gate-preserving interrupt → `{ask, stopping}`.
// - `cutex/ask/close {askId, outcome: accepted|abandoned}` → `{ask}`.
// - `cutex/ask/retry {askId}`: a new attempt of an interrupted ask → `{ask}`.
// - `cutex/ask/respond {questionId, answers}`: the owner answers a question
//   (first response wins) → `{question}`.

pub const CREATE_METHOD: &str = "cutex/ask/create";
pub const STOP_METHOD: &str = "cutex/ask/stop";
pub const CLOSE_METHOD: &str = "cutex/ask/close";
pub const RETRY_METHOD: &str = "cutex/ask/retry";
pub const RESPOND_METHOD: &str = "cutex/ask/respond";
/// Wake a delegation waiting for jobs (delegation await §2.5) or an after continuation:
/// `{askId, note?}` → `{ask}`. Not `cutex/asks/resume` (admission pause).
pub const ASK_RESUME_METHOD: &str = "cutex/ask/resume";
/// Reopen an answered delegation (§4): `{askId, note}` → `{ask}`.
pub const REOPEN_METHOD: &str = "cutex/ask/reopen";
/// Owner delegation pause of session `{id}` (r208, `asks-pause-v2`): `{}` →
/// `{asksPaused: {since, by, origin}, changed}`. The session admits no asks
/// and receives no ANSWER/QUESTION events until `cutex/asks/resume` or the
/// owner's next message to it.
pub const PAUSE_METHOD: &str = "cutex/asks/pause";
/// `{}` → `{asksPaused: null, changed}`.
pub const RESUME_METHOD: &str = "cutex/asks/resume";
pub const AGENT_PAUSE_METHOD: &str = crate::asks::agent_pause::PAUSE_METHOD;
pub const AGENT_RESUME_METHOD: &str = crate::asks::agent_pause::RESUME_METHOD;

pub fn is_command(method: &str) -> bool {
    matches!(
        method,
        CREATE_METHOD
            | STOP_METHOD
            | CLOSE_METHOD
            | RETRY_METHOD
            | RESPOND_METHOD
            | ASK_RESUME_METHOD
            | REOPEN_METHOD
            | PAUSE_METHOD
            | RESUME_METHOD
            | AGENT_PAUSE_METHOD
            | AGENT_RESUME_METHOD
    )
}

/// An ask refusal as a Management v2 operation error.
pub(super) fn operation_error(error: crate::asks::store::AskError) -> super::user_input::UserInputExecutionError {
    super::user_input::UserInputExecutionError {
        stage: "route".into(),
        code: error.code.into(),
        message: error.detail,
        retryable: matches!(error.code, "persistence_unavailable" | "asks_unavailable" | "approvals_unavailable"),
        details: if error.extra.is_null() { json!({}) } else { error.extra },
        outcome_unknown: false,
    }
}

fn str_param<'a>(params: &'a Value, key: &str) -> Result<&'a str, crate::asks::store::AskError> {
    params
        .get(key)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| crate::asks::store::AskError::new("invalid_arguments", format!("{key} is required")))
}

/// Pure command execution against a store and world (testable).
pub fn execute_command(
    store: &AskStore,
    world: &dyn crate::asks::scheduler::SchedulerWorld,
    cutex_session_id: &str,
    method: &str,
    params: &Value,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<Value, crate::asks::store::AskError> {
    use crate::asks::model::*;
    use crate::asks::store::AskError;
    let unavailable = |error: anyhow::Error| AskError::new("asks_unavailable", format!("{error:#}"));
    let ask_view = |ask_id: &str| -> Result<Value, AskError> {
        let state = store.lookup_snapshot(&[ask_id]).map_err(unavailable)?;
        let ask = state.asks.get(ask_id).ok_or_else(|| AskError::new("ask_not_found", "no such ask"))?;
        let positions = admission_positions(store, &state, &[ask]).map_err(unavailable)?;
        Ok(crate::asks::view::owner_view_at_position(&state, ask, positions.get(&ask.ask_id).copied()))
    };
    match method {
        CREATE_METHOD => {
            let owner_project: Option<crate::agent_management::ProjectId> =
                serde_json::from_value(params["projectId"].clone())
                    .map_err(|_| AskError::new("invalid_project_id", "Invalid owner project ID"))?;
            let directory = world.directory()?;
            let target = directory.resolve(None, cutex_session_id)?.clone();
            crate::personal_assistants::boundaries::delegation_handler(&target.cutex_session_id)?;
            let text = str_param(params, "text")?;
            let attachments: Vec<String> = params
                .get("attachments")
                .and_then(Value::as_array)
                .map(|items| items.iter().filter_map(Value::as_str).map(str::to_string).collect())
                .unwrap_or_default();
            let options = AskOptions {
                if_busy: params
                    .get("ifBusy")
                    .cloned()
                    .and_then(|value| serde_json::from_value(value).ok())
                    .unwrap_or_default(),
                review: params.get("review").and_then(Value::as_bool).unwrap_or(false),
                questions: QuestionRoute::Owner,
                notify: Notify::Turn,
                context: ContextOption::Brief,
            };
            let action_id = str_param(params, "actionId")?;
            if options.if_busy == IfBusy::Fail {
                // Refuse at once like agent_ask (a retried actionId replays).
                let state = store.snapshot().map_err(unavailable)?;
                if state.find_by_action(&Requester::Owner, action_id).is_none()
                    && store.archived_by_action(&Requester::Owner,action_id).map_err(unavailable)?.is_none() {
                    if let Some(refusal) = crate::asks::tools::busy_refusal(&state, &target, "ifBusy \"queue\"") {
                        return Err(refusal);
                    }
                }
            }
            let body = crate::asks::tools::ask_body(store, text, attachments, &[target.cutex_session_id.clone()], now)?;
            let new = crate::asks::store::NewAsk {
                owner_project,
                ask_id: None,
                action_id: action_id.to_string(),
                requester: Requester::Owner,
                target_cutex_session_id: target.cutex_session_id.clone(),
                target_name: target.name.clone(),
                project_id: target.project.clone(),
                body,
                title: None,
                options,
                follow_up_of: params.get("followUp").and_then(Value::as_str).map(str::to_string),
                parent_ask: None,
                gate: None,
            };
            let (ask, created) = crate::asks::tools::create_ask(store, world, new, now)?;
            Ok(json!({"ask": ask_view(&ask.ask_id)?, "created": created}))
        }
        STOP_METHOD => {
            let ask_id = str_param(params, "askId")?;
            let stop_jobs = params.get("stopJobs").and_then(Value::as_bool).unwrap_or(false);
            let result = close_owner_command(store, ask_id, "stop", stop_jobs, now)?;
            let mut out = json!({"ask": ask_view(ask_id)?, "stopping": result["stopping"]});
            if stop_jobs {
                out["cancellingJobs"] = result["cancellingJobs"].clone();
            }
            Ok(out)
        }
        CLOSE_METHOD => {
            let ask_id = str_param(params, "askId")?;
            let outcome = str_param(params, "outcome")?;
            if outcome == "changesRequested" {
                crate::asks::awaits::check_handler(store,ask_id,None)?;
                let note = params.get("note").and_then(Value::as_str);
                store
                    .with_records(&[ask_id],|state| crate::asks::awaits::reopen(state, ask_id, None, note, now))
                    .map_err(unavailable)??;
                return Ok(json!({"ask": ask_view(ask_id)?}));
            }
            if !matches!(outcome, "accepted" | "abandoned") {
                return Err(AskError::new(
                    "invalid_arguments",
                    "outcome: accepted, abandoned or changesRequested (cutex/ask/stop stops)",
                ));
            }
            close_owner_command(store, ask_id, outcome, false, now)?;
            Ok(json!({"ask": ask_view(ask_id)?}))
        }
        ASK_RESUME_METHOD => {
            let ask_id = str_param(params, "askId")?;
            crate::asks::awaits::check_handler(store,ask_id,None)?;
            let note = params.get("note").and_then(Value::as_str);
            store
                .with_records(&[ask_id],|state| crate::asks::awaits::resume_now(state, ask_id, None, note, now))
                .map_err(unavailable)??;
            Ok(json!({"ask": ask_view(ask_id)?}))
        }
        REOPEN_METHOD => {
            let ask_id = str_param(params, "askId")?;
            crate::asks::awaits::check_handler(store,ask_id,None)?;
            let note = params.get("note").and_then(Value::as_str);
            store
                .with_records(&[ask_id],|state| crate::asks::awaits::reopen(state, ask_id, None, note, now))
                .map_err(unavailable)??;
            Ok(json!({"ask": ask_view(ask_id)?}))
        }
        RETRY_METHOD => {
            let ask_id = str_param(params, "askId")?;
            store
                .with_records(&[ask_id],|state| crate::asks::lifecycle::retry(state, ask_id, None, now))
                .map_err(unavailable)??;
            Ok(json!({"ask": ask_view(ask_id)?}))
        }
        RESPOND_METHOD => {
            let question_id = str_param(params, "questionId")?;
            let answers = params.get("answers").cloned().unwrap_or(Value::Null);
            let question = crate::asks::questions::respond_in_store(
                store,
                question_id,
                &crate::asks::questions::Responder::Human(super::interaction_history::Actor::current()),
                &answers,
                now,
            )?;
            Ok(json!({"question": question}))
        }
        RESUME_METHOD if params.get("pauseId").is_some() => {
            if !params.as_object().is_some_and(|p| p.len() == 1) {
                return Err(AskError::new("invalid_arguments", "expected only pauseId"));
            }
            let id = str_param(params, "pauseId")?;
            crate::asks::control::owner_resume_checked(store,cutex_session_id,now,Some(id))
                .map_err(unavailable)?
                .ok_or_else(||AskError::new("agent_pause_changed","the expected asks pause is no longer current"))
        }
        PAUSE_METHOD | RESUME_METHOD => {
            if !params.as_object().is_some_and(|params| params.is_empty()) {
                return Err(AskError::new("invalid_arguments", "params must be an empty object"));
            }
            if method == PAUSE_METHOD {
                crate::asks::control::owner_pause_in_store(store, cutex_session_id, now).map_err(unavailable)
            } else {
                crate::asks::control::owner_resume_in_store(store, cutex_session_id, now).map_err(unavailable)
            }
        }
        AGENT_PAUSE_METHOD | AGENT_RESUME_METHOD if params.as_object().is_some_and(|p| p.is_empty()) => {
            if method == AGENT_PAUSE_METHOD {
                crate::asks::agent_pause::pause_owner_request(store, cutex_session_id, now, None, None)
            } else {
                crate::asks::agent_pause::resume_manual_in_store(
                    store, cutex_session_id, None, crate::management::users::caller_is_explicit_owner().then_some(now),
                )
            }
        }
        AGENT_RESUME_METHOD => {
            #[derive(serde::Deserialize)]
            #[serde(rename_all = "camelCase", deny_unknown_fields)]
            struct ConditionalResume {
                expected_pause: crate::asks::agent_pause::ExpectedPause,
            }
            let args: ConditionalResume = serde_json::from_value(params.clone())
                .map_err(|error| AskError::new("invalid_arguments", error.to_string()))?;
            crate::asks::agent_pause::resume_manual_in_store(
                store, cutex_session_id, Some(&args.expected_pause),
                crate::management::users::caller_is_explicit_owner().then_some(now),
            )
        }
        AGENT_PAUSE_METHOD => {
            // The owner's maintenance kit marks its own pauses. The pause stays
            // `by: "owner"`; only its ID carries the reserved prefix.
            #[derive(serde::Deserialize)]
            #[serde(rename_all = "camelCase")]
            enum PauseReason { Maintenance }
            #[derive(serde::Deserialize)]
            #[serde(rename_all = "camelCase", deny_unknown_fields)]
            struct ReasonedPause {
                #[allow(dead_code)]
                reason: PauseReason,
                operation_id: Option<uuid::Uuid>,
                operation_pid: Option<u32>,
                maintenance_active: Option<bool>,
                expected_pause: Option<crate::asks::agent_pause::ExpectedPause>,
            }
            let request = serde_json::from_value::<ReasonedPause>(params.clone()).map_err(|_| AskError::new(
                "invalid_arguments", "params must be an empty object or {\"reason\":\"maintenance\"}"))?;
            let pause_id = match request.operation_id {
                Some(id) if !id.is_nil() && params["operationId"] == id.to_string() =>
                    format!("{}{id}", crate::asks::agent_pause::MAINTENANCE_PAUSE_PREFIX),
                None if params.get("operationId").is_none() => crate::asks::agent_pause::maintenance_pause_id(),
                _ => return Err(AskError::new("invalid_arguments", "operationId requires a non-nil canonical UUID")),
            };
            let evidence = crate::asks::agent_pause::Registration::parse(
                params, request.expected_pause, request.maintenance_active, request.operation_pid,
            )?;
            crate::asks::agent_pause::pause_owner_request(store, cutex_session_id, now, Some(&pause_id), evidence)
        }
        other => Err(AskError::new("invalid_arguments", format!("unknown ask method {other}"))),
    }
}

fn close_owner_command(
    store: &AskStore, ask_id: &str, outcome: &str, stop_jobs: bool, now: chrono::DateTime<chrono::Utc>,
) -> Result<Value, crate::asks::store::AskError> {
    if crate::management::users::caller_is_explicit_owner() {
        crate::asks::tools::close_ask_as_owner(store, ask_id, outcome, stop_jobs, now)
    } else {
        crate::asks::tools::close_ask_with(store, None, ask_id, outcome, stop_jobs, now)
    }
}

/// Dispatch from `handle_cutex_request` (root credential required).
pub(super) fn dispatch_command(
    owner: Option<&crate::management::control_plane::HumanManagementPrincipal>,
    cutex_session_id: &str,
    method: &str,
    params: &Value,
) -> Result<Value, super::user_input::UserInputExecutionError> {
    if owner.is_none() && !super::access::scoped_ask_command_authorized(cutex_session_id,method,params)
        .map_err(|error|operation_error(crate::asks::store::AskError::new("asks_unavailable",format!("{error:#}"))))? {
        return Err(super::user_input::UserInputExecutionError {
            stage: "route".into(),
            code: "cutex_method_denied".into(),
            message: "asks require the Management root credential".into(),
            retryable: false,
            details: json!({}),
            outcome_unknown: false,
        });
    }
    let store = AskStore::open_default().map_err(|error| {
        operation_error(crate::asks::store::AskError::new("asks_unavailable", format!("{error:#}")))
    })?;
    let world = crate::asks::scheduler::HostWorld::load();
    let result = execute_command(&store, &world, cutex_session_id, method, params, chrono::Utc::now())
        .map_err(operation_error);
    if result.is_ok() && matches!(method, AGENT_PAUSE_METHOD | AGENT_RESUME_METHOD) {
        super::admission::changed(cutex_session_id);
    }
    publish_pending_notices(&store);
    result
}

#[cfg(test)]
#[path = "asks_receipt_read_tests.rs"]
mod receipt_read_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::asks::model::*;
    use crate::asks::store::tests::{new_ask, temp_store, REQUESTER, TARGET};

    #[test]
    fn owner_close_without_target_session_is_durable_and_replays_action() {
        let (store, dir) = temp_store("owner-close-orphan");
        let now = chrono::Utc::now();
        let id = store
            .with_state(|state| {
                state
                    .create_ask(new_ask("orphan", "pending"), now)
                    .unwrap()
                    .0
                    .ask_id
            })
            .unwrap();
        let request = OwnerCloseRequest {
            outcome: "abandoned".into(),
            action_id: "owner-dispose-1".into(),
        };
        let first = owner_close(&store, &id, &request, now).unwrap();
        assert_eq!(first["ask"]["closed"], "abandoned");
        let reopened = AskStore::at(&dir);
        assert_eq!(first, owner_close(&reopened, &id, &request, now).unwrap());
        let conflict = owner_close(
            &reopened,
            &id,
            &OwnerCloseRequest {
                outcome: "stop".into(),
                action_id: request.action_id,
            },
            now,
        )
        .unwrap_err();
        assert_eq!(conflict.code, "idempotency_conflict");
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn owner_follow_up_ended_closes_orphan_without_runtime_commands_and_replays() {
        let (store,dir)=temp_store("owner-end-orphan");let now=chrono::Utc::now();
        let id=store.with_state(|state|state.create_ask(new_ask("end-orphan","pending"),now).unwrap().0.ask_id).unwrap();
        let request=OwnerCloseRequest {outcome:"followUpEnded".into(),action_id:"owner-end-1".into()};
        let response=owner_close(&store,&id,&request,now).unwrap();
        super::super::schema_export::assert_valid("owner-dispositions","askCloseResult",&response);
        assert_eq!(response["ask"]["closed"],"stopped");assert_eq!(response["ask"]["followUpEnded"],true);
        // Ending follow-up can leave the execution state queued.
        assert_eq!(response["ask"]["execution"], "queued");
        assert_eq!(response["ask"]["queuePosition"], Value::Null);
        assert_eq!(response,owner_close(&AskStore::at(&dir),&id,&request,now).unwrap());
        assert!(store.inspect(|state|state.commands.is_empty()).unwrap());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn queue_position_tracks_numbered_order_across_an_owner_move_and_new_ask() {
        use crate::management::v2::{
            admission::AdmissionRef,
            user_input::{parse_user_input_submit_params, QueueEnqueueDecision},
        };
        let (store, dir) = temp_store("numbered-ask-position");
        // Enqueue checks the default disposal ledger even for a fixture queue.
        let _instance = crate::asks::store::tests::private_authority(&dir);
        let queue = store.queue_repository().unwrap();
        let now = chrono::Utc::now();
        let first = store.with_state(|state| {
            state.create_ask(new_ask("first", "first"), now).unwrap().0.ask_id
        }).unwrap();
        let owner = match queue.enqueue(TARGET, "thread", "request", &parse_user_input_submit_params(&json!({
            "clientUserMessageId": "owner-numbered",
            "origin": {"kind":"android","clientId":"test"},
            "strategy":"queue",
            "input":[{"type":"text","text":"owner","text_elements":[]}]
        })).unwrap()).unwrap() {
            QueueEnqueueDecision::Queued(item) => item,
            _ => panic!("expected the owner input to queue"),
        };

        let initial = queue.admission(TARGET).unwrap();
        assert_eq!(initial.items[0].id, first);
        // The receipt read runs after the route has projected the numbered rows.
        // Commit a move and a new delegation while the list request is in flight.
        let old_list = route_json_with_receipt_loader(&store, "/v2/asks", &Route::Collection, &|_| {
            std::thread::scope(|scope| {
                scope.spawn(|| {
                    let _instance = crate::asks::store::tests::private_authority(&dir);
                    queue.move_admission_item(TARGET, &owner.queue_id, initial.order_revision,
                        Some(&AdmissionRef::ask(first.clone())), true).unwrap();
                    store.with_state(|state| {
                        state.create_ask(new_ask("second", "second"), now).unwrap();
                    }).unwrap();
                }).join().unwrap();
            });
            Default::default()
        }).ok().unwrap();
        assert_eq!(old_list["asks"].as_array().unwrap().len(), 1);
        assert_eq!(old_list["asks"][0]["queuePosition"], 1);

        let current = queue.admission(TARGET).unwrap();
        // The indexed page must include off-page work when numbering the queue.
        store.prepare_project_history_indexes().unwrap();
        let list = cleanup_list(&store, "/v2/asks?limit=1").ok().unwrap();
        assert_eq!(list["asks"][0]["askId"], current.items[2].id);
        assert_eq!(list["asks"][0]["queuePosition"], 3);
        let detail = route_json_with_receipt_loader(&store, "", &Route::Ask(first), &|_| Default::default())
            .ok().unwrap();
        assert_eq!(detail["ask"]["queuePosition"], current.items[1].position);
        assert_eq!(detail["ask"]["queuePosition"], 2);
        drop(queue);
        std::fs::remove_dir_all(dir).unwrap();
    }

    fn cleanup_list(store: &AskStore, path: &str) -> Result<Value, RouteError> {
        route_json_with_receipt_loader(store, path, &Route::Collection, &|_| Default::default())
    }

    #[test]
    fn desktop_history_budget_includes_cold_rows_and_revision_chains() {
        use crate::asks::{overview::Scope,overview_cost::*};
        let (store,dir)=temp_store("history-budget");
        seed_history(&store,true);
        let (before,cpu)=baseline(&store);
        let io=io_bytes();
        let first=cpu_us();
        let (list,after)=measure(||cleanup_list(&store,"/v2/asks?limit=4").ok().unwrap());
        println!("desktop first process_read={}",io_bytes()-io);
        assert_eq!(list["asks"].as_array().unwrap().len(),4);
        assert_eq!(list["asks"][0]["revisions"].as_array().unwrap().len(),MAX_REVISIONS);
        assert!(after<1024*1024,"4-row desktop page read {after} bytes");
        for _ in 1..32 {std::hint::black_box(cleanup_list(&store,"/v2/asks?limit=4").ok().unwrap());}
        println!("desktop page 2048x20 before={before}B {cpu}us after={after}B {}us/call", (cpu_us()-first)/32);
        for scope in [Scope::Agent,Scope::Active,Scope::Admission] {
            let (state,cost)=measure(||store.overview(scope).unwrap());
            assert_eq!(state.asks.len(),1);
            assert!(cost<1024*1024,"active projection read {cost} bytes");
            println!("active projection bytes={cost}");
        }
        let (counts,cost)=measure(|| {
            let active = format!("ask-{:032x}", 2047);
            let request = store.submission_rows("target", "m", Some(&[active])).unwrap();
            let envelope = store.submission_rows("target", "m", None).unwrap();
            let pending = store.inspect_live_deliveries(|s| s.deliveries.len()).unwrap();
            let delivery = store.hot_deliveries(&["missing"]).unwrap();
            let session = store.overview_session("target").unwrap();
            (request.asks.len(), envelope.events.len(), pending, delivery.deliveries.len(), session.leases.len())
        });
        assert_eq!(counts,(1,0,0,0,0));
        assert!(cost<1024*1024,"injection checks read {cost} bytes");
        println!("injection checks bytes={cost}");
        let wanted = ["job-1", "job-1500", "second-2", "second-1501"].into_iter().map(String::from).collect();
        let (jobs,cost)=measure(||store.overview_receipts(&Default::default(), &Default::default(), &wanted).unwrap());
        assert_eq!(jobs.asks.len(),4);
        assert!(jobs.asks.values().all(|a| a.body.text.is_empty() && a.revisions.iter().all(|r| r.text.is_empty())));
        for id in wanted {assert!(jobs.asks.values().any(|ask| ask.job(&id).is_some()));}
        println!("receipt jobs from 2048 job-bearing asks miss={cost}");
        assert!(cost<1024*1024,"job overview read {cost} bytes");
        let (ids,cost)=measure(||store.overview_ids().unwrap());
        assert!(ids.len()>=1024 && cost<1024*1024,"ID view read {cost} bytes");
        let (headers,cost)=measure(||store.overview_headers(Some("absent"),false).unwrap());
        assert!(headers.is_empty());
        assert!(cost<1024*1024,"unrelated project read {cost} bytes");
        drop(store);
        let _=std::fs::remove_dir_all(dir);
    }

    #[test]
    fn indexed_collection_matches_history_across_archive_filters_and_pages() {
        use crate::management::v2::hot_store;
        let (store, dir) = temp_store("collection-window");
        let now = crate::asks::parse_time("2026-10-30T00:00:00Z").unwrap();
        store.with_state(|state| {
            let (template, _) = state.create_ask(new_ask("seed", "some work"), now).unwrap();
            state.asks.clear();
            for i in 0..256 {
                let mut a = template.clone();
                a.ask_id = format!("ask-{i:04}");
                a.seq = u64::MAX - 512 + i;
                a.execution = ExecutionState::Answered;
                if i % 3 == 0 { a.closed = Some(CloseOutcome::Completed); }
                if i % 2 == 0 { a.project_id = Some("even".into()); }
                if i == 255 {
                    a.updated_at = "2026-10-30T08:00:00+10:00".into();
                    a.answer_id = Some("answer".into());
                }
                if i == 254 {
                    a.requester = Requester::Peer { peer_id:"peer-X".into(), cutex_session_id:"remote".into(), name:None, label:"test".into() };
                }
                if i == 253 { a.requester = Requester::Owner; }
                state.asks.insert(a.ask_id.clone(), a.into());
            }
            state.answers.insert("answer".into(), AnswerRecord {
                answer_id:"answer".into(), ask_id:"ask-0255".into(), attempt:1, revision:1,
                status:AnswerStatus::Completed, artifact_id:None, bytes:17, metadata:AnswerMetadata::default(),
                created_at:"t".into(), preview:Some("cold preview".into()),
            });
            state.questions.insert("question".into(), QuestionRecord {
                question_id:"question".into(), ask_id:"ask-0254".into(), attempt:1, runtime_generation:1,
                native:NativeQuestionRef {thread_id:"t".into(),turn_id:"u".into(),item_id:"i".into(),request_id:json!(1)},
                questions:json!([]), route:QuestionRoute::Owner, routed_to_owner_at:None, state:QuestionState::Open,
                resolution:None, created_at:"t".into(),
            });
        }).unwrap();
        let db = dir.join(hot_store::DATABASE_FILE);
        let generation = hot_store::generation(&db,"asks").unwrap().unwrap();
        crate::asks::archive::move_rows(&db,generation,&[
            ("asks".into(),"ask-0255".into()), ("answers".into(),"answer".into()),
            ("asks".into(),"ask-0252".into()),
        ].into(),now,now).unwrap();
        route::pin("ask-0255", route::Pin {
            controller: Ok(Some("new-controller".into())),
            history: vec!["previous-controller".into()], questions: None,
        });
        let cleanup = "/v2/asks?updatedBefore=2026-10-30T00:00:00Z&limit=2";
        let first = cleanup_list(&store, cleanup).ok().unwrap();
        let paths = [
            "/v2/asks?limit=3".to_owned(), "/v2/asks?state=open&limit=3".into(),
            "/v2/asks?state=closed&limit=3".into(), "/v2/asks?state=answered&project=alpha&limit=5".into(),
            format!("/v2/asks?target={TARGET}&requester={REQUESTER}&limit=4"),
            "/v2/asks?requester=owner".into(), "/v2/asks?peer=peer-X".into(),
            "/v2/asks?requester=peer".into(), "/v2/asks?project=none".into(),
            "/v2/asks?involving=previous-controller&state=closed&limit=1".into(),
            "/v2/asks?involving=new-controller&limit=1".into(),
            cleanup.into(), format!("{cleanup}&cursor={}", first["nextCursor"].as_str().unwrap()),
        ];
        let expected = paths.each_ref().map(|p|cleanup_list(&store,p).ok().unwrap());
        assert_eq!(expected[0]["asks"][0]["answerPreview"], "cold preview");
        assert_eq!(expected[0]["asks"][1]["ownerQuestions"], 1);
        assert_eq!(expected[6]["asks"][0]["askId"], "ask-0254");
        assert_eq!(expected[9]["asks"][0]["askId"], "ask-0255");
        assert!(store.prepare_project_history_indexes().unwrap());
        for (p, before) in paths.iter().zip(expected) {
            assert_eq!(cleanup_list(&store,p).ok().unwrap(),before,"{p}");
        }
        let page = store.collection_window(&AskFilter::default(),None,3,None).unwrap().unwrap();
        assert_eq!(page.state.asks.len(),3);
        assert_eq!(page.state.answers.len(),1);
        assert_eq!(page.state.questions.len(),1);
        assert_eq!(hot_store::generation(&db,"asks").unwrap(),Some(generation+1));
        // An older writer updates the source rows without knowing about the
        // list indexes. SQLite must move the ask between buckets by itself.
        store.with_state(|state| {
            state.update_ask("ask-0254", now, |ask| ask.closed = Some(CloseOutcome::Completed));
        }).unwrap();
        let closed = cleanup_list(&store,"/v2/asks?state=closed&limit=2").ok().unwrap();
        assert_eq!(closed["asks"][1]["askId"],"ask-0254");
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute("UPDATE asks_archive_rows SET sha256='invalid' WHERE collection='answers' AND row_key='answer'",[]).unwrap();
        drop(conn);
        assert_eq!(cleanup_list(&store,"/v2/asks?limit=1").err().unwrap().code,"asks_unavailable");
        println!("collection limit=3, hydrated asks before=256 after={} (mixed hot/archive)",page.state.asks.len());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn cleanup_route_filters_before_limit_and_preserves_legacy_order_and_files() {
        let (store, dir) = temp_store("cleanup-route");
        let mut state = crate::asks::store::AskState::default();
        let old = crate::asks::parse_time("2026-10-29T00:00:00Z").unwrap();
        let (template, _) = state.create_ask(new_ask("route-cleanup", "old"), old).unwrap();
        state.asks.clear();
        for n in 0..1005 {
            let mut ask = template.clone();
            ask.ask_id = format!("ask-{n:04}");
            ask.seq = n;
            ask.updated_at = if n < 3 { "2026-10-29T00:00:00Z" } else { "2026-10-31T00:00:00Z" }.into();
            if n == 0 { ask.project_id = Some("excluded".into()); }
            state.asks.insert(ask.ask_id.clone(), ask.into());
        }
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("asks-v1.json");
        let bytes = serde_json::to_vec(&state).unwrap();
        std::fs::write(&file, &bytes).unwrap();
        let path = format!("/v2/asks?updatedBefore=2026-10-29T00%3A00%3A00Z&project=alpha&involving={REQUESTER}&state=open&limit=1");
        let first = cleanup_list(&store, &path).ok().unwrap();
        assert_eq!(first["asks"][0]["askId"], "ask-0001");
        assert_eq!(first["hasMore"], true);
        let second = cleanup_list(&store, &format!("{path}&cursor={}", first["nextCursor"].as_str().unwrap())).ok().unwrap();
        assert_eq!(second["asks"][0]["askId"], "ask-0002");
        assert_eq!(second["hasMore"], false);
        assert!(second["nextCursor"].is_null());
        let legacy = cleanup_list(&store, "/v2/asks?limit=1").ok().unwrap();
        assert_eq!(legacy["asks"][0]["askId"], "ask-1004");
        assert!(legacy.get("nextCursor").is_none());
        let none = cleanup_list(&store, "/v2/asks?updatedBefore=2026-11-01T00:00:00Z&involving=unrelated").ok().unwrap();
        assert!(none["asks"].as_array().unwrap().is_empty());
        assert_eq!(std::fs::read(file).unwrap(), bytes);
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 1);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn cleanup_route_rejects_invalid_and_scope_mismatched_queries() {
        let (store, dir) = temp_store("cleanup-route-invalid");
        for path in [
            "/v2/asks?cursor=abc",
            "/v2/asks?updatedBefore=",
            "/v2/asks?updatedBefore",
            "/v2/asks?updatedBefore=2026-10-30",
            "/v2/asks?updatedBefore=2026-10-30T00:00:00",
            "/v2/asks?updatedBefore=2026-10-30%2000:00:00Z",
            "/v2/asks?updatedBefore=%GG",
            "/v2/asks?updatedBefore=2026-10-30T00:00:00Z&updatedBefore=2026-10-31T00:00:00Z",
            "/v2/asks?updatedBefore=2026-10-30T00:00:00Z&cursor=bad",
            "/v2/asks?updatedBefore=2026-10-30T00:00:00Z&cursor=abc&cursor=def",
        ] {
            assert_eq!(cleanup_list(&store, path).err().unwrap().status, 400, "{path}");
        }
        assert!(!dir.exists());
        store.with_state(|state| {
            let now = crate::asks::parse_time("2026-10-29T00:00:00Z").unwrap();
            state.create_ask(new_ask("scope-a", "first"), now).unwrap();
            state.create_ask(new_ask("scope-b", "second"), now).unwrap();
        }).unwrap();
        let path = format!("/v2/asks?updatedBefore=2026-10-30T00:00:00Z&involving={REQUESTER}&limit=1");
        let first = cleanup_list(&store, &path).ok().unwrap();
        let cursor = first["nextCursor"].as_str().unwrap();
        let changed = format!("/v2/asks?updatedBefore=2026-10-30T00:00:00Z&involving=other&limit=1&cursor={cursor}");
        assert_eq!(cleanup_list(&store, &changed).err().unwrap().status, 400);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn paths_parse_strictly() {
        assert_eq!(parse_path("/v2/asks"), Some(Route::Collection));
        assert_eq!(parse_path("/v2/asks/ask-abc"), Some(Route::Ask("ask-abc".into())));
        assert_eq!(parse_path("/v2/asks/ask-abc/answer"), Some(Route::Answer("ask-abc".into())));
        assert_eq!(parse_path("/v2/artifacts/art-00"), Some(Route::Artifact("art-00".into())));
        assert_eq!(parse_path("/v2/asks/../x"), None);
        assert_eq!(parse_path("/v2/asks/ask-a/other"), None);
        assert_eq!(parse_path("/v2/artifacts/x"), None);
        assert!(is_asks_path("/v2/asks/ask-x"));
        assert_eq!(parse_path("/v2/asks/provenance"), Some(Route::Provenance));
    }

    #[test]
    fn list_detail_answer_pages_and_artifacts() {
        let (store, dir) = temp_store("v2");
        let now = chrono::Utc::now();
        let text = "a".repeat(ANSWER_PAGE_BYTES + 10);
        let artifact = store.put_artifact(text.as_bytes(), "text/plain", &[], None, now).unwrap();
        let ask_id = store
            .with_state(|state| {
                let (ask, _) = state.create_ask(new_ask("x", "Review"), now).unwrap();
                state.answers.insert(
                    "ans-1".into(),
                    AnswerRecord {
                        answer_id: "ans-1".into(),
                        ask_id: ask.ask_id.clone(),
                        attempt: 1,
                        revision: 1,
                        status: AnswerStatus::Completed,
                        artifact_id: Some(artifact.clone()),
                        bytes: text.len(),
                        metadata: AnswerMetadata::default(),
                        created_at: "t".into(),
                        preview: None,
                    },
                );
                state.update_ask(&ask.ask_id, now, |ask| {
                    ask.answer_id = Some("ans-1".into());
                    ask.execution = ExecutionState::Answered;
                });
                state.create_ask(new_ask("y", "Other"), now).unwrap();
                ask.ask_id
            })
            .unwrap();
        let list = route_json(&store, "/v2/asks?state=answered", &Route::Collection).ok().unwrap();
        assert_eq!(list["asks"].as_array().unwrap().len(), 1);
        let all = route_json(&store, &format!("/v2/asks?requester={REQUESTER}"), &Route::Collection).ok().unwrap();
        assert_eq!(all["asks"][0]["title"], "Other");
        let detail = route_json(&store, "", &Route::Ask(ask_id.clone())).ok().unwrap();
        assert_eq!(detail["ask"]["answer"]["answerId"], "ans-1");
        let first = route_json(&store, "", &Route::Answer(ask_id.clone())).ok().unwrap();
        assert_eq!(first["nextCursor"], ANSWER_PAGE_BYTES);
        let second = route_json(&store, &format!("/x?cursor={ANSWER_PAGE_BYTES}"), &Route::Answer(ask_id.clone())).ok().unwrap();
        assert_eq!(second["text"].as_str().unwrap().len(), 10);
        assert!(second["nextCursor"].is_null());
        assert_eq!(route_json(&store, "", &Route::Ask("ask-none".into())).err().unwrap().code, "ask_not_found");
        let art = route_json(&store, "", &Route::Artifact(artifact)).ok().unwrap();
        assert_eq!(art["encoding"], "utf8");
        let _ = std::fs::remove_dir_all(dir);
    }


    /// r208: `involving` matches either party; `limit` pages newest first
    /// with `hasMore`; a bad limit is a 400.
    #[test]
    fn list_involving_limit_and_has_more() {
        use crate::asks::store::tests::TARGET;
        let (store, dir) = temp_store("v2-limit");
        let now = chrono::Utc::now();
        store
            .with_state(|state| {
                for n in 0..3 {
                    state.create_ask(new_ask(&format!("a{n}"), &format!("Ask {n}")), now).unwrap();
                }
            })
            .unwrap();
        let page = route_json(&store, "/v2/asks?limit=2", &Route::Collection).ok().unwrap();
        assert_eq!(page["asks"].as_array().unwrap().len(), 2);
        assert_eq!(page["hasMore"], true);
        let all = route_json(&store, "/v2/asks", &Route::Collection).ok().unwrap();
        assert_eq!(all["asks"].as_array().unwrap().len(), 3);
        assert_eq!(all["hasMore"], false);
        for party in [REQUESTER, TARGET] {
            let found = route_json(&store, &format!("/v2/asks?involving={party}"), &Route::Collection).ok().unwrap();
            assert_eq!(found["asks"].as_array().unwrap().len(), 3, "{party}");
        }
        let none = route_json(&store, "/v2/asks?involving=cutex.00000000-0000-0000-0000-0000000000ff", &Route::Collection).ok().unwrap();
        assert!(none["asks"].as_array().unwrap().is_empty());
        for bad in ["0", "1001", "x"] {
            let error = route_json(&store, &format!("/v2/asks?limit={bad}"), &Route::Collection).err().unwrap();
            assert_eq!(error.status, 400, "{bad}");
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn short_id_search_finds_hot_and_cold_prefixes_and_suffixes() {
        let (store, dir) = temp_store("short-id-archive");
        let old = crate::asks::parse_time("2026-10-01T00:00:00Z").unwrap();
        let now = crate::asks::parse_time("2026-10-25T00:00:00Z").unwrap();
        let cold = "ask-deadbe1234567890123456789047c47e";
        let hot = "ask-47c47e12345678901234567890deadbe";
        let both = "ask-47c47e1234567890123456789047c47e";
        store.with_state(|state| {
            let mut ask = new_ask("cold-hit", "Archived delegation");
            ask.ask_id = Some(cold.into());
            state.create_ask(ask, old).unwrap();
            state.update_ask(cold, old, |ask| {
                ask.closed = Some(CloseOutcome::Abandoned);
                ask.execution = ExecutionState::Cancelled;
                ask.closed_at = Some(crate::asks::now_rfc3339(old));
            });
            state.notices.clear();
            for delivery in state.deliveries.values_mut() {
                delivery.state = DeliveryState::Acknowledged;
                delivery.settled_by = Some("read".into());
            }
            for id in [hot, both] {
                let mut ask = new_ask(id, "Active delegation");
                ask.ask_id = Some(id.into());
                state.create_ask(ask, now).unwrap();
            }
        }).unwrap();
        assert_eq!(store.archive_before(Some(now), now).unwrap().asks, 1);
        let read = |query: &str| route_json(&store, &format!("/v2/asks?{query}"), &Route::Collection).ok().unwrap();
        let all = read("idPrefix=%2347C47E");
        super::super::schema_export::assert_valid("asks", "askShortIdLookup", &all);
        let ids = |result: &Value| result["asks"].as_array().unwrap().iter()
            .map(|ask| ask["askId"].clone()).collect::<Vec<_>>();
        assert_eq!(ids(&all), [json!(both), json!(hot), json!(cold)]);
        assert_eq!(all["asks"][2]["closed"], "abandoned");
        assert_eq!(all["hasMore"], false);
        assert_eq!(ids(&read("idPrefix=%E2%80%A647c47e")), [json!(both), json!(cold)]);
        assert_eq!(ids(&read("idPrefix=...9047c47e")), [json!(both), json!(cold)]);
        assert_eq!(ids(&read("idPrefix=deadbe12")), [json!(cold)]);
        assert_eq!(ids(&read(&format!("idPrefix=%20%09{}%20", cold.to_uppercase()))), [json!(cold)]);
        assert_eq!(ids(&read("idPrefix=47c47e&project=alpha")), [json!(both), json!(hot), json!(cold)]);
        assert_eq!(ids(&read("idPrefix=47c47e&project=%61lpha")), [json!(both), json!(hot), json!(cold)]);
        assert!(ids(&read("idPrefix=47c47e&project=alp%ha")).is_empty());
        assert_eq!(ids(&read("idPrefix=47c47e&state=open")), [json!(both), json!(hot)]);
        assert_eq!(read("idPrefix=47c47e&limit=1")["hasMore"], true);
        assert!(ids(&read("idPrefix=ffffff")).is_empty());
        for query in ["idPrefix=47c47", "idPrefix=47c47z", "idPrefix",
            "idPrefix=47c47e&id%50refix=47c47e", "idPrefix=47c47e&updatedBefore=x",
            "idPrefix=47c47e&limit=21",
        ] {
            let error = route_json(&store, &format!("/v2/asks?{query}"), &Route::Collection).err().unwrap();
            assert_eq!(error.status, 400, "{query}");
        }
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// The owner as requester: create (never gated, deduplicated on
    /// actionId), stop a queued ask, answer a question, retry.
    #[test]
    fn archived_owner_create_replays_even_when_target_is_busy() {
        let (world,world_dir)=crate::asks::scheduler::tests::world("archived-create");
        world.inputs.borrow_mut().target=crate::asks::gate::tests::party(
            crate::asks::store::tests::TARGET,crate::agent_management::envelope::SandboxLevel::FullAccess,&[],"x");
        let (store,dir)=temp_store("archived-create");
        let old=crate::asks::parse_time("2026-10-23T00:00:00Z").unwrap();
        let now=crate::asks::parse_time("2026-10-25T00:00:00Z").unwrap();
        let target=crate::asks::store::tests::TARGET;
        store.with_state(|state| {state.presence.insert(target.into(),crate::asks::store::Presence {online:true,..Default::default()});}).unwrap();
        let params=json!({"text":"Review the parser","actionId":"closed-replay","ifBusy":"fail"});
        let created=execute_command(&store,&world,target,CREATE_METHOD,&params,old).unwrap();
        let id=created["ask"]["askId"].as_str().unwrap().to_owned();
        execute_command(&store,&world,target,STOP_METHOD,&json!({"askId":id}),old).unwrap();
        store.with_state(|state|state.notices.clear()).unwrap();
        assert_eq!(store.archive_before(Some(now),now).unwrap().asks,1);
        execute_command(&store,&world,target,CREATE_METHOD,&json!({"text":"Other queued work","actionId":"busy-now"}),now).unwrap();
        let replay=execute_command(&store,&world,target,CREATE_METHOD,&params,now).unwrap();
        assert_eq!(replay["created"],false);
        assert_eq!(replay["ask"]["askId"],id);
        assert_eq!(store.history_snapshot().unwrap().asks.len(),2);
        std::fs::remove_dir_all(dir).unwrap();
        if world_dir.exists() {std::fs::remove_dir_all(world_dir).unwrap();}
    }

    #[test]
    fn owner_resume_records_activity_in_the_same_revision() {
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let (world, dir) = crate::asks::scheduler::tests::world("owner-resume-activity");
        let (store, store_dir) = temp_store("owner-resume-activity");
        let now = chrono::Utc::now();
        let activity = || store.latest_pair_owner_activity(TARGET, REQUESTER).unwrap();
        let run = |method, params: Value, at| {
            execute_command(&store, &world, TARGET, method, &params, at)
        };
        run(AGENT_PAUSE_METHOD, json!({}), now).unwrap();
        run(AGENT_RESUME_METHOD, json!({}), now).unwrap();
        assert_eq!(activity(), None, "internal calls carry no owner proof");
        let _owner = crate::management::users::authenticated_owner_request(true);
        let pause = run(AGENT_PAUSE_METHOD, json!({}), now).unwrap();
        let mut expected = json!({"expectedPause": {
            "by": "owner", "requestedAt": pause["agentPause"]["requestedAt"], "pauseId": "wrong"
        }});
        assert_eq!(run(AGENT_RESUME_METHOD, expected.clone(), now).unwrap_err().code, "agent_pause_changed");
        assert_eq!(activity(), None);
        expected["expectedPause"]["pauseId"] = pause["agentPause"]["pauseId"].clone();
        for (method, params, at) in [
            (AGENT_RESUME_METHOD, expected, now),
            (AGENT_RESUME_METHOD, json!({}), now + chrono::Duration::seconds(1)),
            (RESUME_METHOD, json!({}), now + chrono::Duration::seconds(2)),
        ] {
            let before = store.shared().unwrap().revision;
            run(method, params, at).unwrap();
            store.clear_test_snapshot();
            assert_eq!(activity(), Some(at));
            assert_eq!(store.shared().unwrap().revision, before + 1);
        }
        run(AGENT_RESUME_METHOD, json!({}), now).unwrap();
        assert_eq!(activity(), Some(now + chrono::Duration::seconds(2)));
        std::fs::remove_dir_all(store_dir).unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn conditional_layer_resumes_record_only_the_authenticated_current_identity() {
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let (world, dir) = crate::asks::scheduler::tests::world("conditional-layer-resume");
        let (store, store_dir) = temp_store("conditional-layer-resume");
        let now = chrono::Utc::now();
        let run = |method, params: Value, seconds| {
            execute_command(&store, &world, TARGET, method, &params, now + chrono::Duration::seconds(seconds))
        };
        let _owner = crate::management::users::authenticated_owner_request(true);
        let owner = run(AGENT_PAUSE_METHOD, json!({}), 0).unwrap();
        let kit = run(AGENT_PAUSE_METHOD, json!({"reason":"maintenance"}), 0).unwrap();
        let asks = run(PAUSE_METHOD, json!({}), 0).unwrap();
        let exact = json!({"expectedPause": {
            "by":"owner", "requestedAt":kit["agentPause"]["requestedAt"], "pauseId":kit["agentPause"]["pauseId"]
        }});
        for (method, params, seconds) in [
            (AGENT_RESUME_METHOD, exact, 1),
            (RESUME_METHOD, json!({"pauseId":asks["asksPaused"]["pauseId"]}), 3),
        ] {
            let before = store.shared().unwrap().revision;
            assert_eq!(run(method, params.clone(), seconds).unwrap()["changed"], true);
            assert_eq!(run(method, params, seconds + 1).unwrap_err().code, "agent_pause_changed");
            store.clear_test_snapshot();
            assert_eq!(store.shared().unwrap().revision, before + 1);
            assert_eq!(store.latest_pair_owner_activity(TARGET, REQUESTER).unwrap(),
                       Some(now + chrono::Duration::seconds(seconds)));
            let saved = store.shared().unwrap();
            let current = saved.presence[TARGET].agent_pause.as_ref().unwrap();
            assert_eq!(current.pause_id.as_deref(), owner["agentPause"]["pauseId"].as_str());
        }
        std::fs::remove_dir_all(store_dir).unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn owner_commands() {
        let (world, dir) = crate::asks::scheduler::tests::world("v2cmd");
        world.inputs.borrow_mut().target = crate::asks::gate::tests::party(
            crate::asks::store::tests::TARGET,
            crate::agent_management::envelope::SandboxLevel::FullAccess,
            &[],
            "x",
        );
        let (store, store_dir) = temp_store("v2cmd");
        // Manual resume also opens the instance's incoming review store.
        let _instance = crate::asks::store::tests::private_authority(&store_dir);
        let now = chrono::Utc::now();
        let target = crate::asks::store::tests::TARGET;
        let params = json!({"text": "Review the parser", "actionId": "owner-1"});
        let created = execute_command(&store, &world, target, CREATE_METHOD, &params, now).unwrap();
        assert_eq!(created["ask"]["execution"], "queued");
        assert_eq!(created["ask"]["requester"]["kind"], "owner");
        let again = execute_command(&store, &world, target, CREATE_METHOD, &params, now).unwrap();
        assert_eq!(again["created"], false);
        // ifBusy "fail" refuses at once while the target has queued work,
        // and creates nothing.
        let fail_fast = json!({"text": "Now or never", "actionId": "owner-2", "ifBusy": "fail"});
        let busy = execute_command(&store, &world, target, CREATE_METHOD, &fail_fast, now).unwrap_err();
        assert_eq!(busy.code, "busy");
        assert!(store.snapshot().unwrap().find_by_action(&Requester::Owner, "owner-2").is_none());
        let ask_id = created["ask"]["askId"].as_str().unwrap().to_string();
        let stopped = execute_command(&store, &world, target, STOP_METHOD, &json!({"askId": ask_id}), now).unwrap();
        assert_eq!(stopped["ask"]["execution"], "cancelled");
        let missing = execute_command(&store, &world, target, RETRY_METHOD, &json!({"askId": "ask-x"}), now).unwrap_err();
        assert_eq!(missing.code, "ask_not_found");
        let bad = execute_command(&store, &world, target, CLOSE_METHOD, &json!({"askId": ask_id, "outcome": "stop"}), now).unwrap_err();
        assert_eq!(bad.code, "invalid_arguments");
        assert_eq!(operation_error(bad).code, "invalid_arguments");
        // Delegation await owner commands (cutex/ask/resume, reopen,
        // changesRequested): refused on a cancelled ask with plain codes.
        assert!(is_command(ASK_RESUME_METHOD) && is_command(REOPEN_METHOD));
        assert!(crate::management::v2::session::cutex_method_is_registered(ASK_RESUME_METHOD));
        assert_eq!(execute_command(&store, &world, target, ASK_RESUME_METHOD, &json!({"askId": ask_id}), now).unwrap_err().code, "ask_closed");
        assert_eq!(
            execute_command(&store, &world, target, REOPEN_METHOD, &json!({"askId": ask_id, "note": "more"}), now).unwrap_err().code,
            "ask_not_reopenable"
        );
        assert_eq!(
            execute_command(&store, &world, target, CLOSE_METHOD, &json!({"askId": ask_id, "outcome": "changesRequested", "note": "x"}), now)
                .unwrap_err()
                .code,
            "ask_not_reopenable"
        );
        // Owner delegation pause / resume (r208).
        let paused = execute_command(&store, &world, target, PAUSE_METHOD, &json!({}), now).unwrap();
        assert_eq!(paused["changed"], true);
        assert_eq!(paused["asksPaused"]["origin"], "ownerPause");
        assert!(store.snapshot().unwrap().pauses.contains_key(target));
        let again = execute_command(&store, &world, target, PAUSE_METHOD, &json!({}), now).unwrap();
        assert_eq!(again["changed"], false);
        assert_eq!(
            execute_command(&store, &world, target, PAUSE_METHOD, &json!({"x": 1}), now).unwrap_err().code,
            "invalid_arguments"
        );
        let resumed = execute_command(&store, &world, target, RESUME_METHOD, &json!({}), now).unwrap();
        assert_eq!(resumed, json!({"asksPaused": null, "changed": true}));
        assert!(store.snapshot().unwrap().pauses.is_empty());
        // Whole-agent pause is independent and durable.
        let agent = execute_command(&store, &world, target, AGENT_PAUSE_METHOD, &json!({}), now).unwrap();
        assert_eq!(agent["changed"], true);
        assert_eq!(agent["agentPause"]["phase"], "paused");
        assert!(store.snapshot().unwrap().pauses.is_empty());
        assert!(store.snapshot().unwrap().presence[target].agent_pause.is_some());
        let resumed = execute_command(&store, &world, target, AGENT_RESUME_METHOD, &json!({}), now).unwrap();
        assert_eq!(resumed, json!({"agentPause": null, "changed": true}));
        // The maintenance kit marks its pause: still by the owner, reserved ID.
        for bad in [json!({"reason": "upgrade"}), json!({"reason": "maintenance", "x": 1}), json!({"x": 1})] {
            assert_eq!(
                execute_command(&store, &world, target, AGENT_PAUSE_METHOD, &bad, now).unwrap_err().code,
                "invalid_arguments", "{bad}"
            );
        }
        assert!(store.snapshot().unwrap().presence[target].agent_pause.is_none());
        let kit = execute_command(&store, &world, target, AGENT_PAUSE_METHOD, &json!({"reason": "maintenance"}), now).unwrap();
        assert_eq!(kit["changed"], true);
        assert_eq!(kit["agentPause"]["by"], "owner");
        assert!(kit["agentPause"]["pauseId"].as_str().unwrap().starts_with(crate::asks::agent_pause::MAINTENANCE_PAUSE_PREFIX));
        assert!(crate::asks::agent_pause::is_maintenance_pause(
            store.snapshot().unwrap().presence[target].agent_pause.as_ref().unwrap()));
        // An existing pause is reported unchanged, never re-labelled.
        let again = execute_command(&store, &world, target, AGENT_PAUSE_METHOD, &json!({"reason": "maintenance"}), now).unwrap();
        assert_eq!(again["changed"], false);
        assert_eq!(again["agentPause"]["pauseId"], kit["agentPause"]["pauseId"]);
        let expected = json!({"expectedPause": {
            "requestedAt": kit["agentPause"]["requestedAt"], "by": "owner", "pauseId": kit["agentPause"]["pauseId"]}});
        let resumed = execute_command(&store, &world, target, AGENT_RESUME_METHOD, &expected, now).unwrap();
        assert_eq!(resumed, json!({"agentPause": null, "changed": true}));
        let _ = std::fs::remove_dir_all(dir);
        let _ = std::fs::remove_dir_all(store_dir);
    }

    #[test]
    fn layered_pause_commands_preserve_old_clients_and_reject_cross_source_replays() {
        let (world,_world_dir) = crate::asks::scheduler::tests::world("r355-owner");
        let (store,_dir) = temp_store("r355-owner");
        let target=crate::asks::store::tests::TARGET;
        let now=chrono::Utc::now();
        let call=|method:&str,params:Value| execute_command(&store,&world,target,method,&params,now);
        let op="c4080d9b-140f-4c42-b797-155fd5ea9c16";
        let kit=call(AGENT_PAUSE_METHOD,json!({"reason":"maintenance","operationId":op})).unwrap();
        assert_eq!(kit["agentPause"]["pauseId"],format!("maintenance:{op}"));
        let again=call(AGENT_PAUSE_METHOD,json!({"reason":"maintenance"})).unwrap();
        assert_eq!(again["changed"],false);
        assert_eq!(again["agentPause"],kit["agentPause"]);
        for bad in [json!({"operationId":op}),json!({"reason":"maintenance","operationId":"fake"}),
                    json!({"reason":"maintenance","operationId":null})] {
            assert_eq!(call(AGENT_PAUSE_METHOD,bad).unwrap_err().code,"invalid_arguments");
        }
        let owner=call(AGENT_PAUSE_METHOD,json!({})).unwrap();
        let asks=call(PAUSE_METHOD,json!({})).unwrap();
        let ask_id=asks["asksPaused"]["pauseId"].as_str().unwrap();
        let reasons=store.inspect(|s|crate::asks::agent_pause::reasons(s,&s.project_control,target,&mut Default::default())).unwrap();
        assert_eq!(reasons.iter().map(|v| v["source"].as_str().unwrap()).collect::<Vec<_>>(), ["owner","maintenance","asks"]);
        assert_eq!(reasons[2]["pauseId"],ask_id);
        let exact=|id:&Value| json!({"expectedPause":{"requestedAt":kit["agentPause"]["requestedAt"],"by":"owner","pauseId":id}});
        assert_eq!(call(RESUME_METHOD,json!({"pauseId":owner["agentPause"]["pauseId"]})).unwrap_err().code,"agent_pause_changed");
        assert_eq!(call(AGENT_RESUME_METHOD,exact(&asks["asksPaused"]["pauseId"])).unwrap_err().code,"agent_pause_changed");
        let remaining=call(AGENT_RESUME_METHOD,json!({})).unwrap();
        assert_eq!(remaining["agentPause"],kit["agentPause"]);
        assert_eq!(call(AGENT_RESUME_METHOD,json!({})).unwrap()["changed"],false);
        assert_eq!(call(AGENT_RESUME_METHOD,exact(&kit["agentPause"]["pauseId"])).unwrap()["changed"],true);
        assert_eq!(call(RESUME_METHOD,json!({"pauseId":ask_id})).unwrap()["changed"],true);
        let next=call(PAUSE_METHOD,json!({})).unwrap();
        assert_ne!(next["asksPaused"]["pauseId"],ask_id);
        assert_eq!(call(RESUME_METHOD,json!({"pauseId":ask_id})).unwrap_err().code,"agent_pause_changed");
        assert_eq!(call(RESUME_METHOD,json!({})).unwrap()["changed"],true);
    }

    #[test]
    fn kit_evidence_requires_a_current_receipt_and_never_releases_or_recreates_it() {
        use super::super::contract_validation::validate_cutex_request;
        let (world, _world_dir) = crate::asks::scheduler::tests::world("r355-kit");
        let (store, dir) = temp_store("r355-kit");
        let now = chrono::Utc::now();
        let call = |params: Value| execute_command(&store,&world,TARGET,AGENT_PAUSE_METHOD,&params,now);
        let valid = |params: &Value| validate_cutex_request(&json!({
            "method": AGENT_PAUSE_METHOD, "requestId":"r-1", "params":params
        })).is_ok();
        let read = || {
            let state = AskStore::at(&dir).snapshot().unwrap();
            let reasons = crate::asks::agent_pause::reasons(
                &state, &state.project_control, TARGET, &mut Default::default()
            );
            assert!(reasons.iter().filter(|r| r["kind"]!="maintenance")
                .all(|r| r.get("maintenanceActive").is_none()));
            reasons.into_iter().find(|r| r["kind"]=="maintenance")
        };
        let op = uuid::Uuid::new_v4().to_string();
        let pid = std::process::id();
        let acquire = json!({"reason":"maintenance", "operationId":op, "operationPid":pid});
        assert!(valid(&acquire));
        let owner = call(json!({})).unwrap();
        let kit = call(acquire.clone()).unwrap()["agentPause"].clone();
        assert_eq!(read().unwrap()["maintenanceActive"],true);
        assert_eq!(call(acquire.clone()).unwrap()["changed"],false);
        assert!(kit.get("maintenanceActive").is_none());
        let receipt = json!({"requestedAt":kit["requestedAt"], "by":"owner", "pauseId":kit["pauseId"]});
        let mut start = acquire.clone();
        start["expectedPause"] = receipt.clone();
        start["maintenanceActive"] = json!(true);
        let close = json!({"reason":"maintenance","operationId":op,
            "expectedPause":receipt,"maintenanceActive":false});
        assert!(valid(&start) && valid(&close));
        assert_eq!(call(start.clone()).unwrap()["changed"],false);
        for invalid in [
            json!({"reason":"maintenance","operationPid":pid}),
            json!({"reason":"maintenance","operationId":op,"operationPid":0}),
            json!({"reason":"maintenance","operationId":op,"maintenanceActive":false}),
            json!({"reason":"maintenance","operationId":op,"expectedPause":receipt}),
            json!({"reason":"maintenance","operationId":op,"expectedPause":receipt,"maintenanceActive":true}),
            json!({"reason":"maintenance","operationId":op,"expectedPause":receipt,"maintenanceActive":false,"operationPid":pid}),
        ] {
            assert!(!valid(&invalid),"{invalid}");
            assert_eq!(call(invalid).unwrap_err().code,"invalid_arguments");
        }
        for (field, wrong) in [("pauseId",owner["agentPause"]["pauseId"].clone()),
            ("by",json!("director")),("requestedAt",json!("2025-01-01T00:00:00Z"))] {
            let mut stale = close.clone();
            stale["expectedPause"][field] = wrong;
            assert_eq!(call(stale).unwrap_err().code,"agent_pause_changed");
        }
        let mut unrelated = close.clone();
        unrelated["operationId"] = json!(uuid::Uuid::new_v4().to_string());
        assert_eq!(call(unrelated).unwrap_err().code,"agent_pause_changed");
        assert_eq!(read().unwrap()["maintenanceActive"],true);
        assert_eq!(call(close.clone()).unwrap()["changed"],true);
        assert_eq!(call(close.clone()).unwrap()["changed"],false);
        assert_eq!(call(start).unwrap_err().code,"agent_pause_changed");
        assert_eq!(call(acquire).unwrap()["changed"],false);
        assert_eq!(read().unwrap()["maintenanceActive"],false);
        let resume = |params| execute_command(&store,&world,TARGET,AGENT_RESUME_METHOD,&params,now).unwrap();
        assert_eq!(resume(json!({}))["agentPause"],kit);
        assert_eq!(read().unwrap()["maintenanceActive"],false);
        assert_eq!(resume(json!({"expectedPause":receipt}))["changed"],true);
        assert_eq!(call(close).unwrap_err().code,"agent_pause_changed");
        assert!(read().is_none());
        assert!(store.snapshot().unwrap().presence[TARGET].maintenance_evidence.is_none());

        // A legacy kit can bind a receipt after the upgrade.
        let legacy = call(json!({"reason":"maintenance"})).unwrap()["agentPause"].clone();
        assert!(read().unwrap().get("maintenanceActive").is_none());
        let suffix = legacy["pauseId"].as_str().unwrap().strip_prefix("maintenance:").unwrap();
        let bind = json!({"reason":"maintenance","operationId":suffix,"operationPid":pid,"maintenanceActive":true,
            "expectedPause":{"by":"owner","pauseId":legacy["pauseId"],"requestedAt":legacy["requestedAt"]}});
        assert_eq!(call(bind).unwrap()["changed"],true);
        assert_eq!(read().unwrap()["maintenanceActive"],true);
    }

    #[test]
    fn pa_pause_contract_preserves_attribution_and_allows_exact_owner_resume() {
        use crate::asks::agent_pause;
        use super::super::contract_validation::{
            validate_cutex_event_message, validate_cutex_request, validate_cutex_response,
        };

        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let (world, _world_dir) = crate::asks::scheduler::tests::world("pa-pause-contract");
        let (store, _store_dir) = temp_store("pa-pause-contract");
        let now = chrono::Utc::now();
        let result = store.with_state(|state| {
            agent_pause::pause(state, TARGET, agent_pause::PA_ACTOR, Some(REQUESTER), now)
        }).unwrap();
        let pause = &result["agentPause"];
        validate_cutex_response(&json!({
            "contractVersion":2,"requestId":"pa-pause","cutexSessionId":TARGET,
            "cutex":{"method":AGENT_PAUSE_METHOD,"result":result},
        })).unwrap();
        validate_cutex_event_message(&json!({
            "method":agent_pause::CHANGED_EVENT,"params":{"agentPause":pause},
        })).unwrap();

        let refusal = agent_pause::resume_director_pause_in_store(&store, TARGET).unwrap_err();
        assert_eq!(refusal.code, "agent_pause_owner_only");
        assert!(refusal.detail.contains("a Personal Assistant paused this agent"));

        let params = json!({"expectedPause":{
            "by":pause["by"],"byCutexSessionId":pause["byCutexSessionId"],
            "pauseId":pause["pauseId"],"requestedAt":pause["requestedAt"],
        }});
        validate_cutex_request(&json!({
            "requestId":"pa-resume","method":AGENT_RESUME_METHOD,"params":params,
        })).unwrap();
        let _owner = crate::management::users::authenticated_owner_request(true);
        let resumed = execute_command(&store, &world, TARGET, AGENT_RESUME_METHOD, &params, now).unwrap();
        assert_eq!(resumed, json!({"agentPause":null,"changed":true}));
    }

    #[test]
    fn command_requests_and_responses_match_the_contract() {
        use super::super::contract_validation::{validate_cutex_request, validate_cutex_response};
        let request = |method: &str, params: Value| json!({"requestId": "r-1", "method": method, "params": params});
        validate_cutex_request(&request(CREATE_METHOD, json!({"text": "hi", "actionId": "a-1", "review": true}))).unwrap();
        validate_cutex_request(&request(CREATE_METHOD, json!({"text":"hi","actionId":"selected","projectId":"alpha"}))).unwrap();
        assert!(validate_cutex_request(&request(CREATE_METHOD, json!({"text":"hi","actionId":"bad","projectId":"invalid project"}))).is_err());
        validate_cutex_request(&request(STOP_METHOD, json!({"askId": "ask-1"}))).unwrap();
        validate_cutex_request(&request(RETRY_METHOD, json!({"askId": "ask-1"}))).unwrap();
        validate_cutex_request(&request(CLOSE_METHOD, json!({"askId": "ask-1", "outcome": "accepted"}))).unwrap();
        validate_cutex_request(&request(RESPOND_METHOD, json!({"questionId": "q-1", "answers": {}}))).unwrap();
        validate_cutex_request(&request(AGENT_RESUME_METHOD, json!({}))).unwrap();
        validate_cutex_request(&request(RESUME_METHOD,json!({"pauseId":"asks:one"}))).unwrap();
        assert!(validate_cutex_request(&request(RESUME_METHOD,json!({"pauseId":""}))).is_err());
        let op="c4080d9b-140f-4c42-b797-155fd5ea9c16";
        validate_cutex_request(&request(AGENT_PAUSE_METHOD,json!({"reason":"maintenance","operationId":op}))).unwrap();
        assert!(validate_cutex_request(&request(AGENT_PAUSE_METHOD,json!({"operationId":op}))).is_err());
        validate_cutex_request(&request(AGENT_RESUME_METHOD, json!({"expectedPause": {
            "requestedAt": "2026-11-28T23:00:00.000Z",
            "pausedAt": "2026-11-28T23:00:00.015Z",
            "by": "owner"
        }}))).unwrap();
        // pausedAt is optional (accepted from older kits, not compared).
        validate_cutex_request(&request(AGENT_RESUME_METHOD, json!({"expectedPause": {
            "requestedAt": "2026-11-28T23:00:00.000Z", "by": "owner", "pauseId": "maintenance:x"
        }}))).unwrap();
        assert!(validate_cutex_request(&request(AGENT_RESUME_METHOD, json!({"expectedPause": {
            "requestedAt": "2026-11-28T23:00:00.000Z"
        }}))).is_err());
        validate_cutex_request(&request(AGENT_PAUSE_METHOD, json!({"reason": "maintenance"}))).unwrap();
        assert!(validate_cutex_request(&request(AGENT_PAUSE_METHOD, json!({"reason": "upgrade"}))).is_err());
        assert!(validate_cutex_request(&request(CREATE_METHOD, json!({"text": "hi"}))).is_err());
        assert!(validate_cutex_request(&request(CLOSE_METHOD, json!({"askId": "a", "outcome": "stop"}))).is_err());
        validate_cutex_response(&json!({"contractVersion": 2, "requestId": "r-1", "cutexSessionId": "cutex.x",
            "cutex": {"method": CREATE_METHOD, "result": {"ask": {}, "created": true}}})).unwrap();
        for method in [PAUSE_METHOD, RESUME_METHOD, AGENT_PAUSE_METHOD, AGENT_RESUME_METHOD] {
            validate_cutex_request(&request(method, json!({}))).unwrap();
            assert!(validate_cutex_request(&request(method, json!({"x": 1}))).is_err());
        }
        validate_cutex_response(&json!({"contractVersion": 2, "requestId": "r-1", "cutexSessionId": "cutex.x",
            "cutex": {"method": PAUSE_METHOD, "result": {"asksPaused": {"since": "2026-10-08T00:00:00.000Z", "by": "owner", "origin": "ownerPause"}, "changed": true}}})).unwrap();
        validate_cutex_response(&json!({"contractVersion": 2, "requestId": "r-1", "cutexSessionId": "cutex.x",
            "cutex": {"method": RESUME_METHOD, "result": {"asksPaused": null, "changed": false}}})).unwrap();
        validate_cutex_response(&json!({"contractVersion": 2, "requestId": "r-1", "cutexSessionId": "cutex.x",
            "cutex": {"method": AGENT_PAUSE_METHOD, "result": {"agentPause": {"cutexSessionId":"cutex.x",
                "phase":"paused","requestedAt":"2026-10-25T00:00:00.000Z","pausedAt":"2026-10-25T00:00:00.000Z","by":"owner"}, "changed": true}}})).unwrap();
        super::super::contract_validation::validate_cutex_event_message(&json!({
            "method": crate::asks::agent_pause::CHANGED_EVENT,
            "params": {"agentPause": null},
        })).unwrap();
        super::super::contract_validation::validate_cutex_event_message(&json!({
            "method": crate::asks::control::PAUSE_CHANGED_EVENT,
            "params": {"asksPaused": null, "reason": "ownerMessage"},
        }))
        .unwrap();
        assert!(super::super::contract_validation::validate_cutex_event_message(&json!({
            "method": crate::asks::control::PAUSE_CHANGED_EVENT,
            "params": {"asksPaused": null, "reason": "stopped"},
        }))
        .is_err());
        for method in [CREATE_METHOD, STOP_METHOD, CLOSE_METHOD, RETRY_METHOD, RESPOND_METHOD, PAUSE_METHOD, RESUME_METHOD] {
            assert!(super::super::session::cutex_method_is_registered(method), "{method}");
        }
    }
}

//! Root-only `GET /v2/sessions/{id}/history?limit=&cursor=`: a session's
//! stored native thread history in the `thread/read` (`includeTurns`) shape,
//! available while the runtime is offline.
//!
//! - Runtime connected: proxied to the live app-server, so the in-memory
//!   active turn is included.
//! - Otherwise: read from the stored rollout by an isolated, read-only
//!   app-server on the session's own native home (the bin-side opener, the
//!   same launch `cutex session history` uses; for a Claude agent the
//!   adapter's read-only `cute_claude.history_reader`), kept warm for a short while
//!   so paging is cheap. Only `thread/read`, `thread/turns/list` and
//!   `thread/items/list` are sent; no thread is resumed, started or written. When the native
//!   runtime does not know `thread/turns/list`, it falls back to
//!   `thread/read includeTurns` and pages locally. The reader is stopped as
//!   soon as the runtime is seen live (or an offline submit starts it).
//!
//! Success body:
//! `{ contractVersion: 2, cutexSessionId, threadId, source: "live"|"offline",
//!    native: { method: "thread/read", result: { thread: { ..., turns } } },
//!    page: { limit, cursor, nextCursor, hasMore, firstOrdinal, turnCount },
//!    cutexState: { latestPlan, latestTokenUsage } }`
//! where `turns` are the newest `limit` turns older than `cursor`, oldest
//! first; pass `nextCursor` back as `cursor` to load older turns.
//! `cutexState.latestPlan` is the bootstrap's value (`launch::native_plan`,
//! derived from the stored rollout for live and offline sources alike;
//! Claude sessions: `claude_plan`);
//! `cutexState.latestTokenUsage` likewise (`launch::native_token_usage`;
//! Claude sessions: `claude_token_usage`).
//!
//! history-pages: `GET /v2/sessions/{id}/bootstrap?turnLimit=N` reads its
//! live snapshot with `read_history_page` too (newest N turns + `historyPage`);
//! clients then page older turns here with `cursor=<nextCursor>`.
//! `GET .../history/turns/{turnId}` reads one bounded preview; internal mutation
//! consumers must use `read_complete_turn` (per session: `read_complete_session_turn`),
//! which fails on incomplete detail.

use crate::platform::lock_accounting::checked_operation;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use serde_json::json;
use serde_json::Value;

use super::codex_config::CodexConfigHost;
use super::codex_config::CodexEndpointFactory;
use super::codex_config::SpawnedEndpoint;
use super::history_turns::TurnShaper;
use super::turn_index::{self, Key};
use crate::catalog::CatalogError;
use crate::http::server::SimpleHttpRequest;
use crate::management::server::ManagementNativeForwardError;
use crate::management::server::ManagementNativeRequestHandler;
pub use crate::management::server::OfflineHistoryEndpointOpener;

const READER_KEEP_WARM: Duration = Duration::from_secs(60);
pub const DEFAULT_LIMIT: u32 = 20;
pub const MAX_LIMIT: u32 = 200;
pub const HISTORY_READ_BUSY_CODE: i64 = -32070;
const OFFSET_CURSOR_PREFIX: &str = "cutex-offset:";
const MAX_CURSOR_BYTES: usize = 4096;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoryQuery {
    pub limit: u32,
    pub cursor: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum HistoryCallError {
    /// The native app-server answered with a JSON-RPC error object.
    Rpc(Value),
    /// No usable app-server (not started, transport failure, timeout).
    Unavailable(String),
}

#[derive(Debug, Clone, PartialEq)]
pub struct HistoryPage {
    /// Native `Thread` with `turns` set to this page (oldest first).
    pub thread: Value,
    pub next_cursor: Option<String>,
    pub first_ordinal: Option<usize>,
    pub turn_count: Option<usize>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct HistoryResponse {
    pub status: u16,
    pub reason: &'static str,
    /// Success body, or `{code, message, retryable, details}` for an error
    /// the caller wraps in the usual v2 error envelope.
    pub body: Value,
}

impl HistoryResponse {
    pub fn is_success(&self) -> bool {
        self.status == 200
    }
}

pub fn parse_query(request: &SimpleHttpRequest) -> Result<HistoryQuery, String> {
    let params = super::workspace::query_params(request);
    if let Some(key) = params
        .keys()
        .find(|key| !matches!(key.as_str(), "limit" | "cursor" | "compact" | "media"))
    {
        return Err(format!("unknown history query parameter: {key}"));
    }
    let limit = match params.get("limit") {
        None => DEFAULT_LIMIT,
        Some(value) => value
            .parse::<u32>()
            .ok()
            .filter(|limit| (1..=MAX_LIMIT).contains(limit))
            .ok_or_else(|| format!("limit must be an integer between 1 and {MAX_LIMIT}"))?,
    };
    let cursor = match params.get("cursor") {
        None => None,
        Some(cursor) if cursor.is_empty() => None,
        Some(cursor) if cursor.len() > MAX_CURSOR_BYTES => {
            return Err("cursor is too long".to_string())
        }
        Some(cursor) => Some(cursor.clone()),
    };
    Ok(HistoryQuery { limit, cursor })
}

/// `GET /v2/sessions/{id}/bootstrap?turnLimit=N` (history-pages): `None`
/// (no turnLimit) keeps the full `thread/read includeTurns` snapshot. Other
/// query parameters are ignored, as they always were on this route.
pub fn parse_bootstrap_turn_limit(request: &SimpleHttpRequest) -> Result<Option<u32>, String> {
    match super::workspace::query_params(request).get("turnLimit") {
        None => Ok(None),
        Some(value) => value
            .parse::<u32>()
            .ok()
            .filter(|limit| (1..=MAX_LIMIT).contains(limit))
            .map(Some)
            .ok_or_else(|| format!("turnLimit must be an integer between 1 and {MAX_LIMIT}")),
    }
}

/// `{limit, cursor, nextCursor, hasMore}` of one page (history body `page`,
/// bootstrap `historyPage`).
pub fn page_json(limit: u32, cursor: Option<&str>, page: &HistoryPage) -> Value {
    json!({
        "limit": limit,
        "cursor": cursor,
        "nextCursor": page.next_cursor,
        "hasMore": page.next_cursor.is_some(),
        "firstOrdinal": page.first_ordinal,
        "turnCount": page.turn_count,
    })
}

/// Adapt a raw JSON-RPC forwarder (`request -> response`, as the bootstrap
/// uses) to `read_history_page`'s `call(method, params) -> result`.
pub fn rpc_call<'a>(
    forward: &'a mut dyn FnMut(Value) -> Result<Value, String>,
) -> impl FnMut(&str, Value) -> Result<Value, HistoryCallError> + 'a {
    move |method, params| {
        let response = forward(json!({
            "id": format!("cutex-history-{}", uuid::Uuid::new_v4()),
            "method": method,
            "params": params,
        }))
        .map_err(HistoryCallError::Unavailable)?;
        take_result(response)
    }
}

/// A JSON-RPC response's `result`, moved out (a history page can be
/// hundreds of MB), or its `error`.
fn take_result(mut response: Value) -> Result<Value, HistoryCallError> {
    if let Some(error) = response.get_mut("error") {
        return Err(HistoryCallError::Rpc(error.take()));
    }
    response
        .get_mut("result")
        .map(Value::take)
        .ok_or_else(|| HistoryCallError::Unavailable("native response has no result".into()))
}

/// Read one history page with `call(method, params) -> native result`.
pub fn read_history_page(
    thread_id: &str,
    query: &HistoryQuery,
    call: &mut dyn FnMut(&str, Value) -> Result<Value, HistoryCallError>,
) -> Result<HistoryPage, HistoryCallError> {
    read_history_page_shaped(thread_id, query, None, call)
}

/// `read_history_page` whose turns come back shaped by `shaper` (`compact` /
/// `media=ref`, `history_turns`): finished turns it already holds are not
/// read in full again. Without a shaper, exactly `read_history_page`.
pub fn read_history_page_shaped(
    thread_id: &str,
    query: &HistoryQuery,
    mut shaper: Option<&mut TurnShaper>,
    call: &mut dyn FnMut(&str, Value) -> Result<Value, HistoryCallError>,
) -> Result<HistoryPage, HistoryCallError> {
    let mut metadata = call(
        "thread/read",
        json!({ "threadId": thread_id, "includeTurns": false }),
    )?;
    let mut thread = metadata
        .get_mut("thread")
        .filter(|thread| thread.is_object())
        .map(Value::take)
        .ok_or_else(|| HistoryCallError::Unavailable("thread/read returned no thread".into()))?;
    if thread.get("id").and_then(Value::as_str) != Some(thread_id) {
        return Err(HistoryCallError::Unavailable(
            "thread/read returned a different thread".into(),
        ));
    }
    let offset_cursor = match query.cursor.as_deref() {
        Some(cursor) => match cursor.strip_prefix(OFFSET_CURSOR_PREFIX) {
            Some(offset) => Some(offset.parse::<usize>().map_err(|_| {
                HistoryCallError::Rpc(
                    json!({ "code": -32602, "message": "invalid history cursor" }),
                )
            })?),
            None => None,
        },
        None => Some(0),
    };
    let native_cursor = query
        .cursor
        .as_deref()
        .filter(|cursor| !cursor.starts_with(OFFSET_CURSOR_PREFIX));
    let paginated = thread["historyMode"] == "paginated";
    let listed = if paginated && query.cursor.is_some() && offset_cursor.is_some() {
        let offset = offset_cursor.expect("offset cursor was parsed");
        let translated = translate_legacy_offset(thread_id, offset, call)?;
        match translated {
            LegacyOffset::Cursor(cursor) => {
                list_turns(thread_id, cursor.as_deref(), query.limit, shaper.as_deref_mut(), call)?
            }
            LegacyOffset::End => Some((Vec::new(), None)),
        }
    } else if query.cursor.is_none() || native_cursor.is_some() {
        list_turns(thread_id, native_cursor, query.limit, shaper.as_deref_mut(), call)?
    } else {
        None
    };
    let mut first_ordinal = None;
    let mut turn_count = None;
    let (turns, next_cursor) = match listed {
        Some((mut turns, next)) => {
            turns.reverse();
            (turns, next)
        }
        None if paginated => {
            return Err(turn_index::invalid("indexed native history requires a paging cursor and thread/turns/list"));
        }
        None => {
            let offset = offset_cursor.unwrap_or(0);
            let mut full = call(
                "thread/read",
                json!({ "threadId": thread_id, "includeTurns": true }),
            )?;
            let mut all = match full.pointer_mut("/thread/turns").map(Value::take) {
                Some(Value::Array(all)) => all,
                _ => Vec::new(),
            };
            let end = all.len().saturating_sub(offset);
            let start = end.saturating_sub(query.limit as usize);
            first_ordinal = (start < end).then_some(start + 1);
            turn_count = Some(all.len());
            let next =
                (start > 0).then(|| format!("{OFFSET_CURSOR_PREFIX}{}", offset + (end - start)));
            let mut turns: Vec<Value> = all.drain(start..end).collect();
            if let Some(shaper) = shaper.as_deref_mut() {
                turns = turns.into_iter().map(|turn| shaper.shape(turn, false)).collect();
            }
            (turns, next)
        }
    };
    if let Some(shaper) = shaper {
        shaper.finished();
    }
    thread
        .as_object_mut()
        .expect("thread is an object")
        .insert("turns".to_string(), Value::Array(turns));
    Ok(HistoryPage {
        thread,
        next_cursor,
        first_ordinal,
        turn_count,
    })
}

fn turns_list_params(thread_id: &str, cursor: Option<&str>, limit: u32, view: &str) -> Value {
    json!({
        "threadId": thread_id,
        "cursor": cursor,
        "limit": limit,
        "sortDirection": "desc",
        "itemsView": view,
    })
}

enum LegacyOffset {
    Cursor(Option<String>),
    End,
}

/// Recover an opaque Native cursor after a thread switched history modes.
/// Read metadata pages only and enforce the same maximum as the turn index.
fn translate_legacy_offset(
    thread_id: &str,
    mut remaining: usize,
    call: &mut dyn FnMut(&str, Value) -> Result<Value, HistoryCallError>,
) -> Result<LegacyOffset, HistoryCallError> {
    if remaining > turn_index::MAX_TURNS {
        return Err(turn_index::invalid("history offset exceeds the indexed range"));
    }
    let mut cursor = None;
    let mut seen = HashSet::new();
    while remaining > 0 {
        let limit = remaining.min(MAX_LIMIT as usize) as u32;
        let page = call("thread/turns/list", turns_list_params(thread_id, cursor.as_deref(), limit, "notLoaded"))?;
        let (turns, next) = turns_page(page)?;
        let Some(next) = next else { return Ok(LegacyOffset::End) };
        if turns.is_empty() || turns.len() > limit as usize || !seen.insert(next.clone()) {
            return Err(turn_index::invalid("native history cursor did not advance"));
        }
        remaining -= turns.len();
        cursor = Some(next);
    }
    Ok(LegacyOffset::Cursor(cursor))
}

/// `thread/turns/list` data (newest first) and next cursor, moved out.
fn turns_page(mut page: Value) -> Result<(Vec<Value>, Option<String>), HistoryCallError> {
    let turns = match page.get_mut("data").map(Value::take) {
        Some(Value::Array(turns)) => turns,
        _ => {
            return Err(HistoryCallError::Unavailable(
                "thread/turns/list returned no data".into(),
            ))
        }
    };
    let next = page
        .get("nextCursor")
        .and_then(Value::as_str)
        .filter(|cursor| !cursor.is_empty())
        .map(str::to_string);
    Ok((turns, next))
}

/// One `thread/turns/list` page, newest first (`None`: the runtime has no
/// `thread/turns/list`). With a caching shaper the page is listed without
/// items and only the newest turns down to the oldest one the shaper does
/// not hold are read in full; anything unexpected falls back to the plain
/// full read of the page.
fn list_turns(
    thread_id: &str,
    cursor: Option<&str>,
    limit: u32,
    mut shaper: Option<&mut TurnShaper>,
    call: &mut dyn FnMut(&str, Value) -> Result<Value, HistoryCallError>,
) -> Result<Option<(Vec<Value>, Option<String>)>, HistoryCallError> {
    let first_page = cursor.is_none();
    if let Some(shaper) = shaper.as_deref_mut().filter(|shaper| shaper.caching()) {
        match call("thread/turns/list", turns_list_params(thread_id, cursor, limit, "notLoaded")) {
            Ok(listing) => {
                let (listed, next) = turns_page(listing)?;
                let cacheable: Vec<bool> = listed
                    .iter()
                    .enumerate()
                    .map(|(index, turn)| shaper.cacheable(turn, index, first_page))
                    .collect();
                let mut hits: Vec<Option<(Value, usize)>> = listed
                    .iter()
                    .zip(&cacheable)
                    .map(|(turn, &cacheable)| shaper.hit(turn, cacheable))
                    .collect();
                let missing = hits.iter().rposition(Option::is_none).map_or(0, |last| last + 1);
                let mut fresh = Vec::new();
                let mut fresh_next = None;
                if missing > 0 {
                    let page = call(
                        "thread/turns/list",
                        turns_list_params(thread_id, cursor, missing as u32, "full"),
                    )?;
                    (fresh, fresh_next) = turns_page(page)?;
                }
                let same = fresh.len() == missing
                    && fresh.iter().zip(&listed).all(|(full, listed)| same_turn(full, listed));
                if same {
                    let next = if missing == limit as usize { fresh_next } else { next };
                    let mut turns = Vec::with_capacity(listed.len());
                    let mut fresh = fresh.into_iter();
                    for (index, hit) in hits.iter_mut().enumerate() {
                        let full = if index < missing { fresh.next() } else { None };
                        match (hit.take(), full) {
                            (Some((turn, refs)), _) => {
                                shaper.used(refs);
                                turns.push(turn);
                            }
                            (None, Some(full)) => turns.push(shaper.shape(full, cacheable[index])),
                            (None, None) => {
                                return Err(turn_index::invalid("history page changed while read"))
                            }
                        }
                    }
                    return Ok(Some((turns, next)));
                }
                if missing == limit as usize {
                    // That full read was the plain page read itself.
                    let turns = fresh
                        .into_iter()
                        .enumerate()
                        .map(|(index, turn)| {
                            let cacheable = shaper.cacheable(&turn, index, first_page);
                            shaper.shape(turn, cacheable)
                        })
                        .collect();
                    return Ok(Some((turns, fresh_next)));
                }
            }
            Err(HistoryCallError::Unavailable(diagnostic)) => {
                return Err(HistoryCallError::Unavailable(diagnostic))
            }
            Err(HistoryCallError::Rpc(error)) if error["code"] == HISTORY_READ_BUSY_CODE => {
                return Err(HistoryCallError::Rpc(error));
            }
            // A runtime without the notLoaded view (its "unknown variant"
            // error looks like a missing method) or without
            // thread/turns/list: the plain read below decides.
            Err(HistoryCallError::Rpc(_)) => {}
        }
    }
    let page = match call("thread/turns/list", turns_list_params(thread_id, cursor, limit, "full")) {
        Ok(page) => page,
        // A native cursor only comes from thread/turns/list itself, so a
        // failure there is real; without one, assume an older runtime.
        Err(error) if first_page && turn_index::unsupported(&error) => return Ok(None),
        Err(error) => return Err(error),
    };
    let (mut turns, next) = turns_page(page)?;
    if let Some(shaper) = shaper {
        turns = turns
            .into_iter()
            .enumerate()
            .map(|(index, turn)| {
                let cacheable = shaper.cacheable(&turn, index, first_page);
                shaper.shape(turn, cacheable)
            })
            .collect();
    }
    Ok(Some((turns, next)))
}

/// The same turn in both listings: everything but its items.
fn same_turn(full: &Value, listed: &Value) -> bool {
    fn rest(turn: &Value) -> Option<Vec<(&String, &Value)>> {
        turn.as_object().map(|map| {
            map.iter()
                .filter(|(key, _)| !matches!(key.as_str(), "items" | "itemsView"))
                .collect()
        })
    }
    rest(full).is_some() && rest(full) == rest(listed)
}

pub fn index_key(session_id: &str, session: &Value, source: &str) -> Key {
    Key::new(
        session_id,
        session
            .pointer("/native/threadId")
            .and_then(Value::as_str)
            .unwrap_or_default(),
        source,
        session
            .pointer("/runtime/runtimeGeneration")
            .and_then(Value::as_u64)
            .unwrap_or(0),
    )
}

/// Annotate a newest bootstrap page without any extra RPC or cold-history scan.
pub fn annotate_bootstrap(key: &Key, page: &mut HistoryPage) {
    if page.turn_count.is_some() {
        return;
    } // Legacy full-read already counted.
    if let Some(turns) = page.thread["turns"].as_array() {
        if let Ok(Some(index)) = turn_index::observe_newest(key, turns, page.next_cursor.is_some())
        {
            (page.first_ordinal, page.turn_count) = index.ordinals(turns);
        }
    }
}

/// One `/history` page with whatever ordinals are known without extra native
/// calls (PERF-10): a native `thread/turns/list` call replays the whole
/// rollout of a legacy thread, so building a cold index here cost one replay
/// per 100 turns on every first page read. The newest page reconciles the
/// cached index like the bootstrap does (exact `firstOrdinal` / `turnCount`
/// when the page reaches the start of the thread or overlaps a cached index);
/// an older page reports `firstOrdinal` from the cached index (positions
/// before a page turn only change by a rebuild) and no `turnCount`, which
/// only the newest page can confirm. Single-turn reads still build the index.
#[cfg(test)]
fn read_indexed_page(
    key: &Key,
    thread_id: &str,
    query: &HistoryQuery,
    call: &mut dyn FnMut(&str, Value) -> Result<Value, HistoryCallError>,
) -> Result<HistoryPage, HistoryCallError> {
    read_indexed_page_shaped(key, thread_id, query, None, call)
}

fn read_indexed_page_shaped(
    key: &Key,
    thread_id: &str,
    query: &HistoryQuery,
    shaper: Option<&mut TurnShaper>,
    call: &mut dyn FnMut(&str, Value) -> Result<Value, HistoryCallError>,
) -> Result<HistoryPage, HistoryCallError> {
    let mut page = read_history_page_shaped(thread_id, query, shaper, call)?;
    if page.turn_count.is_some() {
        return Ok(page); // Legacy full read already counted.
    }
    if query.cursor.is_none() {
        annotate_bootstrap(key, &mut page);
    } else if let Some(index) = turn_index::cached(key) {
        let turns = page.thread["turns"].as_array().unwrap();
        if !turns.is_empty() {
            page.first_ordinal = index.ordinals(turns).0;
        }
    }
    Ok(page)
}

pub fn parse_turn_query(request: &SimpleHttpRequest) -> Result<(), String> {
    if let Some(key) = super::workspace::query_params(request)
        .keys()
        .find(|key| !matches!(key.as_str(), "compact" | "media"))
    {
        return Err(format!("unknown history turn query parameter: {key}"));
    }
    Ok(())
}

/// HTTP previews retain at most 512 KiB of turn detail. Complete internal reads
/// allow 16 MiB and fail closed on any limit or native truncation.
pub const PREVIEW_BYTES: usize = 512 * 1024;
const COMPLETE_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug)]
pub struct CompleteHistoryTurn {
    thread: Value,
    pub ordinal: usize,
    pub turn_count: usize,
}

impl CompleteHistoryTurn {
    pub fn thread(&self) -> &Value {
        &self.thread
    }
    pub fn turn(&self) -> &Value {
        &self.thread["turns"][0]
    }
}

/// Reuse point for internal history consumers (e.g. file-revert planning).
/// Never returns a summary, compacted item or truncated prefix as complete.
/// Callers performing mutations must separately lock/revalidate the binding.
pub fn read_complete_turn(
    key: &Key,
    thread_id: &str,
    turn_id: &str,
    call: &mut dyn FnMut(&str, Value) -> Result<Value, HistoryCallError>,
) -> Result<Option<CompleteHistoryTurn>, HistoryCallError> {
    read_turn(key, thread_id, turn_id, false, call)
        .map(|result| result.map(|(turn, _)| turn))
        .map_err(|error| match error {
            HistoryCallError::Rpc(native) if native["code"] == -32001 => {
                HistoryCallError::Rpc(json!({"code": -32001,
                    "message": "complete turn history unavailable",
                    "data": {"code": "history_turn_incomplete", "native": native}}))
            }
            error => error,
        })
}

/// Newer turns listed next to a complete read. Advisory only: their items are
/// `thread/turns/list itemsView=full` pages, which a native runtime may trim.
#[derive(Debug, Default)]
pub struct LaterTurns {
    /// Oldest first.
    pub turns: Vec<Value>,
    /// Newer turns past `later_limit` that were not listed.
    pub unscanned: usize,
}

/// `read_complete_turn` for one session, choosing the source like the HTTP
/// turn route: the live runtime while connected (falling back to the offline
/// reader only when it is unavailable), else the offline reader. Also lists up
/// to `later_limit` newer turns. `Ok(None)` = the turn is not in the thread.
pub fn read_complete_session_turn(
    cutex_session_id: &str,
    session: &Value,
    turn_id: &str,
    later_limit: usize,
    forward_native: ManagementNativeRequestHandler,
    open_offline: OfflineHistoryEndpointOpener,
) -> Result<Option<(CompleteHistoryTurn, LaterTurns)>, HistoryCallError> {
    let mut offline_reader = OfflineReader::new(cutex_session_id, open_offline);
    let (result, source) = read_complete_session_turn_with(
        cutex_session_id,
        session,
        turn_id,
        later_limit,
        &mut |method, params| live_call(forward_native, cutex_session_id, method, params),
        &mut |method, params| offline_reader.call(method, params),
    )?;
    if source == "live" {
        evict_offline_reader(cutex_session_id);
    }
    Ok(result)
}

/// Browser lazy-image reads reuse the full single-turn reader, but MUST NOT
/// inherit its legacy whole-thread fallback. The guard sits immediately before
/// both native transports, including index construction and cached legacy keys.
pub fn read_complete_session_turn_paged(
    cutex_session_id: &str,
    session: &Value,
    turn_id: &str,
    forward_native: ManagementNativeRequestHandler,
    open_offline: OfflineHistoryEndpointOpener,
) -> Result<Option<CompleteHistoryTurn>, HistoryCallError> {
    let mut offline_reader = OfflineReader::new(cutex_session_id, open_offline);
    let (result, source) = read_complete_session_turn_with(cutex_session_id, session, turn_id, 0,
        &mut |method, params| paged_history_call(method, params,
            &mut |method, params| live_call(forward_native, cutex_session_id, method, params)),
        &mut |method, params| paged_history_call(method, params,
            &mut |method, params| offline_reader.call(method, params)),
    )?;
    if source == "live" { evict_offline_reader(cutex_session_id); }
    Ok(result.map(|(turn, _)| turn))
}

fn paged_history_call(
    method: &str,
    params: Value,
    call: &mut dyn FnMut(&str, Value) -> Result<Value, HistoryCallError>,
) -> Result<Value, HistoryCallError> {
    let allowed = match method {
        "thread/read" => params["includeTurns"] == false,
        "thread/turns/list" => params["itemsView"] == "notLoaded",
        "thread/items/list" => true,
        _ => false,
    };
    if !allowed {
        return Err(HistoryCallError::Rpc(json!({"code":-32601,
            "message":"paged history is required for browser image reads",
            "data":{"code":"unsupported_operation"}})));
    }
    call(method, params)
}

#[allow(clippy::type_complexity)]
pub(super) fn read_complete_session_turn_with(
    cutex_session_id: &str,
    session: &Value,
    turn_id: &str,
    later_limit: usize,
    live: &mut dyn FnMut(&str, Value) -> Result<Value, HistoryCallError>,
    offline: &mut dyn FnMut(&str, Value) -> Result<Value, HistoryCallError>,
) -> Result<(Option<(CompleteHistoryTurn, LaterTurns)>, &'static str), HistoryCallError> {
    let thread_id = session
        .pointer("/native/threadId")
        .and_then(Value::as_str)
        .filter(|thread| !thread.is_empty())
        .ok_or_else(|| turn_index::invalid("the session has no bound native thread"))?;
    let read = |source: &str,
                call: &mut dyn FnMut(&str, Value) -> Result<Value, HistoryCallError>|
     -> Result<Option<(CompleteHistoryTurn, LaterTurns)>, HistoryCallError> {
        let key = index_key(cutex_session_id, session, source);
        let Some(turn) = read_complete_turn(&key, thread_id, turn_id, call)? else {
            return Ok(None);
        };
        let later = read_later_turns(thread_id, turn_id, &turn, later_limit, call)?;
        Ok(Some((turn, later)))
    };
    let connected = session
        .pointer("/runtime/appServerConnected")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    if connected {
        match read("live", live) {
            Ok(result) => return Ok((result, "live")),
            // The runtime went away under us: read the rollout.
            Err(HistoryCallError::Unavailable(_)) => {}
            Err(error) => return Err(error),
        }
    }
    Ok((read("offline", offline)?, "offline"))
}

/// Newest-first pages down to `turn_id`, at most `limit` newer turns.
fn read_later_turns(
    thread_id: &str,
    turn_id: &str,
    target: &CompleteHistoryTurn,
    limit: usize,
    call: &mut dyn FnMut(&str, Value) -> Result<Value, HistoryCallError>,
) -> Result<LaterTurns, HistoryCallError> {
    const PAGE: usize = 50;
    let newer = target.turn_count.saturating_sub(target.ordinal);
    let wanted = newer.min(limit);
    let mut turns = Vec::new();
    let mut cursor = None;
    let mut cursors = HashSet::new();
    let mut reached = false;
    'pages: while turns.len() < wanted {
        let page = read_history_page(
            thread_id,
            &HistoryQuery {
                limit: (wanted - turns.len()).clamp(1, PAGE) as u32,
                cursor: cursor.clone(),
            },
            call,
        )?;
        let listed = page.thread["turns"].as_array().cloned().unwrap_or_default();
        for turn in listed.into_iter().rev() {
            if turn["id"].as_str() == Some(turn_id) {
                reached = true;
                break 'pages;
            }
            if turns.len() == wanted {
                break 'pages;
            }
            turns.push(turn);
        }
        cursor = page.next_cursor;
        let Some(next) = &cursor else {
            break;
        };
        if !cursors.insert(next.clone()) {
            return Err(turn_index::invalid("history cursor did not advance"));
        }
    }
    turns.reverse();
    Ok(LaterTurns {
        unscanned: if reached {
            0
        } else {
            newer.saturating_sub(turns.len())
        },
        turns,
    })
}

fn incomplete(value: &Value) -> bool {
    match value {
        Value::Object(map) => {
            map.get("truncated") == Some(&Value::Bool(true))
                || map
                    .get("itemsView")
                    .and_then(Value::as_str)
                    .is_some_and(|view| view != "full")
                || map.values().any(incomplete)
        }
        Value::Array(values) => values.iter().any(incomplete),
        _ => false,
    }
}

fn read_turn(
    key: &Key,
    thread_id: &str,
    turn_id: &str,
    preview: bool,
    call: &mut dyn FnMut(&str, Value) -> Result<Value, HistoryCallError>,
) -> Result<Option<(CompleteHistoryTurn, bool)>, HistoryCallError> {
    if !key.matches_thread(thread_id) {
        return Err(turn_index::invalid(
            "history index binding does not match requested thread",
        ));
    }
    let index = turn_index::read(key, call)?;
    let Some(ordinal) = index.ordinal(turn_id) else {
        return Ok(None);
    };
    let metadata = call(
        "thread/read",
        json!({"threadId": thread_id, "includeTurns": index.legacy}),
    )?;
    let mut thread = metadata
        .get("thread")
        .filter(|v| v.is_object())
        .cloned()
        .ok_or_else(|| turn_index::invalid("thread/read returned no thread"))?;
    if thread["id"].as_str() != Some(thread_id) {
        return Err(turn_index::invalid(
            "thread/read returned a different thread",
        ));
    }
    let mut turn = index.turns[ordinal - 1].clone();
    let budget = if preview {
        PREVIEW_BYTES
    } else {
        COMPLETE_BYTES
    };
    let mut items = Vec::new();
    let mut bytes = turn.to_string().len();
    let mut complete = true;
    if index.legacy {
        turn = thread["turns"]
            .as_array()
            .and_then(|turns| turns.iter().find(|t| t["id"] == turn_id))
            .cloned()
            .ok_or_else(|| turn_index::invalid("history changed during turn read"))?;
        complete = !incomplete(&turn);
        let mut metadata = turn.clone();
        metadata["items"] = json!([]);
        bytes = metadata.to_string().len();
        for item in turn["items"]
            .as_array()
            .ok_or_else(|| turn_index::invalid("history turn has no items"))?
        {
            bytes += item.to_string().len();
            if bytes > budget {
                complete = false;
                break;
            }
            items.push(item.clone());
        }
    } else {
        let mut cursor = None;
        let mut cursors = HashSet::new();
        let mut item_ids = HashSet::new();
        loop {
            let page = match call(
                "thread/items/list",
                json!({"threadId": thread_id, "turnId": turn_id,
                "sortDirection": "asc", "limit": 100, "cursor": cursor}),
            ) {
                Ok(page) => page,
                Err(HistoryCallError::Rpc(error)) if preview && error["code"] == -32001 => {
                    complete = false;
                    break;
                }
                Err(error) => return Err(error),
            };
            let entries = turn_index::page_data(&page)?;
            for entry in &entries {
                if entry["turnId"].as_str() != Some(turn_id) {
                    return Err(turn_index::invalid("items page returned a different turn"));
                }
                let item = entry
                    .get("item")
                    .filter(|v| v.is_object())
                    .ok_or_else(|| turn_index::invalid("history item missing"))?;
                let id = item["id"]
                    .as_str()
                    .ok_or_else(|| turn_index::invalid("history item has no id"))?;
                if !item_ids.insert(id.to_owned()) {
                    return Err(turn_index::invalid("duplicate history item id"));
                }
                bytes += item.to_string().len();
                if bytes > budget {
                    complete = false;
                    break;
                }
                complete &= !incomplete(item);
                items.push(item.clone());
            }
            if !complete {
                break;
            }
            cursor = turn_index::next_cursor(&page)?;
            let Some(next) = &cursor else {
                break;
            };
            if entries.is_empty() || !cursors.insert(next.clone()) || cursors.len() > 10_000 {
                return Err(turn_index::invalid(
                    "history item cursor did not advance or exceeded its capacity",
                ));
            }
        }
    }
    if !complete && !preview {
        return Err(HistoryCallError::Rpc(json!({"code": -32001,
            "message": "complete turn history unavailable: limit or native truncation",
            "data": {"code": "history_turn_incomplete"}})));
    }
    turn["items"] = json!(items);
    turn["itemsView"] = json!(if complete { "full" } else { "summary" });
    if !complete {
        turn["truncated"] = json!(true);
        turn["truncationReason"] = json!("history_preview_limit_or_native_truncation");
    }
    thread["turns"] = json!([turn]);
    Ok(Some((
        CompleteHistoryTurn {
            thread,
            ordinal,
            turn_count: index.turns.len(),
        },
        complete,
    )))
}

fn live_call(
    forward_native: ManagementNativeRequestHandler,
    cutex_session_id: &str,
    method: &str,
    params: Value,
) -> Result<Value, HistoryCallError> {
    let response = forward_native(
        cutex_session_id,
        json!({
            "id": format!("cutex-history-{}", uuid::Uuid::new_v4()),
            "method": method,
            "params": params,
        }),
    )
    .map_err(|error| {
        HistoryCallError::Unavailable(match error {
            ManagementNativeForwardError::BeforeForward(message)
            | ManagementNativeForwardError::NativeRequestIdInUse(message)
            | ManagementNativeForwardError::OutcomeUnknown(message) => message,
            ManagementNativeForwardError::StaleRuntimeGeneration { .. } => {
                "stale runtime generation".to_string()
            }
        })
    })?;
    take_result(response)
}

/// Spawns readers through the bin-side opener for one session.
struct SessionReaderFactory {
    cutex_session_id: String,
    open: OfflineHistoryEndpointOpener,
}

impl CodexEndpointFactory for SessionReaderFactory {
    fn spawn(&self) -> Result<SpawnedEndpoint, CatalogError> {
        // Runs under the host's state lock, so a fence taken before the
        // host is shut down is always seen here (see `fence_offline_reader`).
        if is_fenced(&self.cutex_session_id) {
            return Err(CatalogError::Launch(
                "the offline history reader is paused while the session's files change; retry shortly".into(),
            ));
        }
        let (endpoint, codex_home) = (self.open)(&self.cutex_session_id)
            .map_err(|error| CatalogError::Launch(format!("{error:#}")))?;
        Ok(SpawnedEndpoint {
            endpoint,
            codex_home,
        })
    }
}

static READERS: OnceLock<Mutex<HashMap<String, Arc<CodexConfigHost>>>> = OnceLock::new();
// Inactive sessions share two warm slots; they never repopulate the per-agent
// active cache. Entries and processes expire after the same idle timeout.
type ArchivedReader = (Arc<CodexConfigHost>, Instant, Option<u64>);
static ARCHIVED_READERS: OnceLock<Mutex<HashMap<String, ArchivedReader>>> = OnceLock::new();

fn archived_readers() -> std::sync::MutexGuard<'static, HashMap<String, ArchivedReader>> {
    ARCHIVED_READERS.get_or_init(|| Mutex::new(HashMap::new())).lock().unwrap_or_else(|e| e.into_inner())
}

fn archived_reader(session: &str, create: impl FnOnce() -> Arc<CodexConfigHost>) -> Arc<CodexConfigHost> {
    let (host, evicted) = {
        let mut pool = archived_readers();
        let now = Instant::now();
        let expired: Vec<_> = pool.iter().filter(|(_, (_, used, _))| now.duration_since(*used) >= READER_KEEP_WARM).map(|(id, _)| id.clone()).collect();
        let mut evicted = Vec::new();
        for id in expired { evicted.push(pool.remove(&id).unwrap().0); }
        if !pool.contains_key(session) && pool.len() >= 2 {
            let oldest = pool.iter().min_by_key(|(_, (_, used, _))| *used).unwrap().0.clone();
            evicted.push(pool.remove(&oldest).unwrap().0);
        }
        let selected = pool.entry(session.to_string()).or_insert_with(|| (create(), now, None));
        selected.1 = now;
        (selected.0.clone(), evicted)
    };
    for old in evicted { old.retire_when_idle(); }
    host
}

fn reap_archived_reader(session: String, host: Arc<CodexConfigHost>, generation: u64) {
    std::thread::spawn(move || loop {
        checked_operation!(RetrySleep, std::thread::sleep(Duration::from_secs(10)));
        if !reap_archived_once(&session, &host, generation, Instant::now()) { break; }
    });
}

fn reap_archived_once(session: &str, host: &Arc<CodexConfigHost>, generation: u64, now: Instant) -> bool {
    let observed_use = archived_readers().get(session).map(|entry| entry.1);
    if host.reap(generation, now) { return true; }
    let removed = {
        let mut pool = archived_readers();
        if pool.get(session).is_some_and(|(known, used, current)| Arc::ptr_eq(known, host) && *current == Some(generation) && Some(*used) == observed_use) {
            // Revoke selection handles before removing the entry. A request
            // that refreshed its use stamp while reap ran keeps its binding.
            host.retire();
            pool.remove(session)
        } else { None }
    };
    drop(removed);
    false
}

fn readers() -> std::sync::MutexGuard<'static, HashMap<String, Arc<CodexConfigHost>>> {
    READERS
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .unwrap_or_else(|error| error.into_inner())
}

/// Stop a session's warm offline reader, e.g. before its runtime starts.
/// An admitted history request may finish its remaining native pages. Idle
/// readers exit here; the last admitted request releases a retired process.
pub fn evict_offline_reader(cutex_session_id: &str) {
    for host in take_readers(cutex_session_id) { host.retire_when_idle(); }
}

pub(super) fn cached_sessions() -> Vec<String> { readers().keys().cloned().collect() }

pub(super) fn retire_cached_reader(session: &str) {
    for host in take_readers(session) { host.retire(); }
}

fn take_readers(session: &str) -> Vec<Arc<CodexConfigHost>> {
    let mut readers = readers();
    let mut hosts: Vec<_> = readers.remove(session).into_iter().collect();
    super::session_cache_lifecycle::shrink(&mut readers);
    drop(readers);
    if let Some((host, _, _)) = archived_readers().remove(session) { hosts.push(host); }
    hosts
}

// Cache retirement can detach a host while an admitted request still owns it.
// A launch/file fence must also stop those hosts. Registrations last exactly
// as long as requests; weak host references never keep an idle reader alive.
type AdmittedReaders = HashMap<String, Vec<(std::sync::Weak<()>, std::sync::Weak<CodexConfigHost>)>>;
static ADMITTED_READERS: OnceLock<Mutex<AdmittedReaders>> = OnceLock::new();

fn admitted_readers() -> std::sync::MutexGuard<'static, AdmittedReaders> {
    ADMITTED_READERS.get_or_init(|| Mutex::new(HashMap::new())).lock().unwrap_or_else(|e| e.into_inner())
}

struct ReaderRegistration {
    session: String,
    identity: Arc<()>,
}

impl ReaderRegistration {
    fn new(session: &str, host: &Arc<CodexConfigHost>) -> Self {
        let registration = Self { session: session.to_string(), identity: Arc::new(()) };
        admitted_readers().entry(session.to_string()).or_default().push((Arc::downgrade(&registration.identity), Arc::downgrade(host)));
        registration
    }
}

impl Drop for ReaderRegistration {
    fn drop(&mut self) {
        let mut readers = admitted_readers();
        if let Some(requests) = readers.get_mut(&self.session) {
            let identity = Arc::downgrade(&self.identity);
            requests.retain(|(known, _)| !known.ptr_eq(&identity));
            if requests.is_empty() { readers.remove(&self.session); }
        }
        super::session_cache_lifecycle::shrink(&mut readers);
    }
}

fn admitted_hosts(session: &str) -> Vec<Arc<CodexConfigHost>> {
    admitted_readers().get(session).into_iter().flatten().filter_map(|(_, host)| host.upgrade()).collect()
}

static FENCES: OnceLock<Mutex<HashMap<String, usize>>> = OnceLock::new();

fn fences() -> std::sync::MutexGuard<'static, HashMap<String, usize>> {
    FENCES
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .unwrap_or_else(|error| error.into_inner())
}

pub(super) fn is_fenced(cutex_session_id: &str) -> bool {
    fences().contains_key(cutex_session_id)
}

/// While alive, no offline history reader runs for the session: taken
/// before an operation that moves, renames or replaces the session's files
/// (delete, revert). A reader keeps its state directory as cwd and the
/// timeline open; Windows refuses to rename either while it runs.
#[must_use = "the fence lasts only while the guard lives"]
pub struct OfflineReaderFence {
    cutex_session_id: String,
}

impl Drop for OfflineReaderFence {
    fn drop(&mut self) {
        let mut fences = fences();
        if let Some(count) = fences.get_mut(&self.cutex_session_id) {
            *count -= 1;
            if *count == 0 {
                fences.remove(&self.cutex_session_id);
            }
        }
    }
}

/// Stop the session's warm offline reader, wait for its process to exit and
/// keep it from (re)starting until the guard is dropped. Only this session's
/// reader: no other process is touched, nothing is timed. An in-flight read
/// finishes first (`shutdown` takes the host's lock); a read that arrives
/// later is refused as unavailable instead of spawning a new reader. Unlike
/// runtime-start eviction this revokes remaining pages of an existing request.
pub fn fence_offline_reader(cutex_session_id: &str) -> OfflineReaderFence {
    *fences().entry(cutex_session_id.to_string()).or_insert(0) += 1;
    let mut hosts = take_readers(cutex_session_id);
    for host in admitted_hosts(cutex_session_id) {
        if !hosts.iter().any(|known| Arc::ptr_eq(known, &host)) { hosts.push(host); }
    }
    for host in hosts { host.close(); }
    OfflineReaderFence { cutex_session_id: cutex_session_id.to_string() }
}

/// Structural edits may also invalidate a warm native reader's own snapshot.
pub fn invalidate_session(cutex_session_id: &str) {
    turn_index::invalidate(cutex_session_id);
    super::history_turns::invalidate(cutex_session_id);
    for host in take_readers(cutex_session_id) { host.close(); }
}

// One request retains one endpoint through all of its native paging calls.
// An admitted request keeps its lease across native pages even if the runtime
// comes online. Explicit file-mutation fences still revoke that lease.
struct OfflineReader<'a> {
    session: &'a str,
    open: OfflineHistoryEndpointOpener,
    selected: Option<(Arc<CodexConfigHost>, bool, super::codex_config::HostReadLease, ReaderRegistration)>,
}

impl<'a> OfflineReader<'a> {
    fn new(session: &'a str, open: OfflineHistoryEndpointOpener) -> Self {
        Self { session, open, selected: None }
    }

    fn call(&mut self, method: &str, params: Value) -> Result<Value, HistoryCallError> {
        if self.selected.is_none() {
            let retain = super::session_cache_lifecycle::may_retain(self.session);
            let create = || Arc::new(CodexConfigHost::new(Box::new(SessionReaderFactory {
                cutex_session_id:self.session.to_string(), open:self.open,
            }), READER_KEEP_WARM));
            let host = if retain { readers().entry(self.session.to_string()).or_insert_with(create).clone() } else { archived_reader(self.session, create) };
            // Register before checking the fence: a concurrent fence either
            // sees this request or prevents it from admitting a new lease.
            let registration = ReaderRegistration::new(self.session, &host);
            if is_fenced(self.session) { return Err(HistoryCallError::Unavailable("the offline history reader is paused while the session's files change; retry shortly".into())); }
            let lease = host.read_lease().map_err(|error| HistoryCallError::Unavailable(error.to_string()))?;
            self.selected = Some((host, retain, lease, registration));
        }
        let (host, retain, lease, _) = self.selected.as_ref().unwrap();
        let called = lease.call(method, params);
        let (outcome, started) = called.map_err(|error| HistoryCallError::Unavailable(error.to_string()))?;
        if let Some(generation) = started {
            if *retain { super::codex_config::spawn_reaper(host.clone(), generation); }
            else {
                if let Some((known, _, current)) = archived_readers().get_mut(self.session) {
                    if Arc::ptr_eq(known, host) { *current = Some(generation); }
                }
                reap_archived_reader(self.session.to_string(), host.clone(), generation);
            }
        }
        match outcome.result {
            Ok(value) => Ok(value),
            Err(CatalogError::Rpc { error, .. }) => Err(HistoryCallError::Rpc(json!({
                "code":error.code,"message":error.message,"data":error.data,
            }))),
            Err(error) => Err(HistoryCallError::Unavailable(error.to_string())),
        }
    }
}

#[derive(Clone, Copy, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) enum HistorySearchSource { Live, Offline }

/// One summary page. Old runtimes without summary pagination report incomplete
/// coverage to the search caller. Never fall back to a full thread/read here.
pub(super) fn search_turn_page(
    session: &str,
    thread: &str,
    connected: bool,
    limit: u32,
    resume: Option<(HistorySearchSource, &str)>,
    forward_native: ManagementNativeRequestHandler,
    open_offline: OfflineHistoryEndpointOpener,
) -> Result<(Vec<Value>, Option<String>, HistorySearchSource), HistoryCallError> {
    use HistorySearchSource::{Live, Offline};
    let read = |source, cursor| {
        let params = turns_list_params(thread, cursor, limit, "summary");
        let native = match source {
            Live => live_call(forward_native, session, "thread/turns/list", params),
            Offline => OfflineReader::new(session, open_offline).call("thread/turns/list", params),
        }?;
        let (turns, next) = turns_page(native)?;
        if turns.len() > limit as usize || (turns.is_empty() && next.is_some()) {
            return Err(HistoryCallError::Unavailable("unusable search history page".into()));
        }
        Ok((turns, next, source))
    };
    match resume {
        Some((Live, _)) if !connected => Err(HistoryCallError::Unavailable("live history reader changed".into())),
        Some((source, cursor)) => read(source, Some(cursor)),
        None if connected => match read(Live, None) {
            Err(HistoryCallError::Unavailable(_)) => read(Offline, None),
            result => result,
        },
        None => read(Offline, None),
    }
}

#[cfg(test)]
fn offline_call(session: &str, open: OfflineHistoryEndpointOpener, method: &str, params: Value) -> Result<Value, HistoryCallError> {
    OfflineReader::new(session, open).call(method, params)
}

fn error(
    status: u16,
    reason: &'static str,
    code: &str,
    message: &str,
    retryable: bool,
    details: Value,
) -> HistoryResponse {
    HistoryResponse {
        status,
        reason,
        body: json!({
            "code": code,
            "message": message,
            "retryable": retryable,
            "details": details,
        }),
    }
}

/// Build the HTTP response for one session.
pub fn respond(
    cutex_session_id: &str,
    session: &Value,
    query: &HistoryQuery,
    forward_native: ManagementNativeRequestHandler,
    open_offline: OfflineHistoryEndpointOpener,
) -> HistoryResponse {
    respond_shaped(cutex_session_id, session, query, None, forward_native, open_offline)
}

/// `respond` with the page's turns shaped by `shaper` (`history_turns`);
/// finish a success body with `TurnShaper::finish_body`.
pub fn respond_shaped(
    cutex_session_id: &str,
    session: &Value,
    query: &HistoryQuery,
    shaper: Option<&mut TurnShaper>,
    forward_native: ManagementNativeRequestHandler,
    open_offline: OfflineHistoryEndpointOpener,
) -> HistoryResponse {
    let mut offline_reader = OfflineReader::new(cutex_session_id, open_offline);
    let response = respond_read_shaped_with(
        cutex_session_id,
        session,
        Some(query),
        None,
        shaper,
        &mut |method, params| live_call(forward_native, cutex_session_id, method, params),
        &mut |method, params| offline_reader.call(method, params),
    );
    if response.body.get("source").and_then(Value::as_str) == Some("live") {
        // The runtime owns the home again; never keep a second process on it.
        evict_offline_reader(cutex_session_id);
    }
    response
}

#[cfg(test)]
fn respond_with(
    cutex_session_id: &str,
    session: &Value,
    query: &HistoryQuery,
    live: &mut dyn FnMut(&str, Value) -> Result<Value, HistoryCallError>,
    offline: &mut dyn FnMut(&str, Value) -> Result<Value, HistoryCallError>,
) -> HistoryResponse {
    respond_read_with(cutex_session_id, session, Some(query), None, live, offline)
}

pub fn respond_turn(
    cutex_session_id: &str,
    session: &Value,
    turn_id: &str,
    forward_native: ManagementNativeRequestHandler,
    open_offline: OfflineHistoryEndpointOpener,
) -> HistoryResponse {
    let mut offline_reader = OfflineReader::new(cutex_session_id, open_offline);
    let response = respond_read_with(
        cutex_session_id,
        session,
        None,
        Some(turn_id),
        &mut |method, params| live_call(forward_native, cutex_session_id, method, params),
        &mut |method, params| offline_reader.call(method, params),
    );
    if response.body.get("source").and_then(Value::as_str) == Some("live") {
        evict_offline_reader(cutex_session_id);
    }
    response
}

pub(super) fn respond_read_with(
    cutex_session_id: &str,
    session: &Value,
    query: Option<&HistoryQuery>,
    turn_id: Option<&str>,
    live: &mut dyn FnMut(&str, Value) -> Result<Value, HistoryCallError>,
    offline: &mut dyn FnMut(&str, Value) -> Result<Value, HistoryCallError>,
) -> HistoryResponse {
    respond_read_shaped_with(cutex_session_id, session, query, turn_id, None, live, offline)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn respond_read_shaped_with(
    cutex_session_id: &str,
    session: &Value,
    query: Option<&HistoryQuery>,
    turn_id: Option<&str>,
    mut shaper: Option<&mut TurnShaper>,
    live: &mut dyn FnMut(&str, Value) -> Result<Value, HistoryCallError>,
    offline: &mut dyn FnMut(&str, Value) -> Result<Value, HistoryCallError>,
) -> HistoryResponse {
    // Claude sessions take the same paths: the live adapter answers while
    // connected, the offline reader is the adapter's read-only history reader.
    let Some(thread_id) = session
        .pointer("/native/threadId")
        .and_then(Value::as_str)
        .filter(|thread_id| !thread_id.is_empty())
    else {
        return error(
            409,
            "Conflict",
            "thread_unbound",
            "the cutex session has no bound native thread yet",
            false,
            json!({ "cutexSessionId": cutex_session_id }),
        );
    };
    let connected = session
        .pointer("/runtime/appServerConnected")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let mut result = None;
    let mut read = |source: &str,
                    call: &mut dyn FnMut(&str, Value) -> Result<Value, HistoryCallError>|
     -> Result<Option<Value>, HistoryCallError> {
        let key = index_key(cutex_session_id, session, source);
        if let Some(shaper) = shaper.as_deref_mut() {
            shaper.begin(&key, source == "live");
        }
        let mut body = json!({"contractVersion": 2, "cutexSessionId": cutex_session_id, "threadId": thread_id, "source": source});
        if let Some(turn_id) = turn_id {
            let Some((turn, complete)) = read_turn(&key, thread_id, turn_id, true, call)? else {
                return Ok(None);
            };
            body["turnId"] = json!(turn_id);
            body["ordinal"] = json!(turn.ordinal);
            body["turnCount"] = json!(turn.turn_count);
            body["complete"] = json!(complete);
            body["native"] = json!({"method": "thread/read", "result": {"thread": turn.thread}});
        } else {
            let query = query.expect("page query");
            let page = read_indexed_page_shaped(&key, thread_id, query, shaper.as_deref_mut(), call)?;
            body["page"] = page_json(query.limit, query.cursor.as_deref(), &page);
            body["native"] = json!({"method": "thread/read", "result": {"thread": page.thread}});
        }
        Ok(Some(body))
    };
    if connected {
        match read("live", live) {
            Ok(page) => result = Some(("live", page)),
            // The runtime went away under us: answer from the rollout.
            Err(HistoryCallError::Unavailable(_)) => {}
            Err(HistoryCallError::Rpc(native)) => return native_error(thread_id, native),
        }
    }
    let (_source, body) = match result {
        Some(result) => result,
        None => match read("offline", offline) {
            Ok(page) => ("offline", page),
            Err(HistoryCallError::Rpc(native)) => return native_error(thread_id, native),
            Err(HistoryCallError::Unavailable(diagnostic)) => {
                return error(
                    503,
                    "Service Unavailable",
                    "codex_app_server_unavailable",
                    "the native history reader could not be started",
                    true,
                    json!({ "diagnostic": diagnostic }),
                )
            }
        },
    };
    let Some(body) = body else {
        return error(
            404,
            "Not Found",
            "turn_not_found",
            "the turn does not exist in the current thread",
            false,
            json!({"cutexSessionId": cutex_session_id, "threadId": thread_id, "turnId": turn_id}),
        );
    };
    HistoryResponse {
        status: 200,
        reason: "OK",
        body,
    }
}

/// Adds `cutexState.{latestPlan, latestTokenUsage}` to a success body.
pub fn attach_cutex_state(body: &mut Value, latest_plan: Value, latest_token_usage: Value) {
    if let Some(body) = body.as_object_mut() {
        body.insert(
            "cutexState".to_string(),
            json!({ "latestPlan": latest_plan, "latestTokenUsage": latest_token_usage }),
        );
    }
}

fn native_error(thread_id: &str, native: Value) -> HistoryResponse {
    if native["code"] == HISTORY_READ_BUSY_CODE {
        return error(
            503,
            "Service Unavailable",
            "heavy_read_capacity_exceeded",
            "native history reads are busy",
            true,
            json!({ "retryAfterMs": 250, "threadId": thread_id }),
        );
    }
    error(
        502,
        "Bad Gateway",
        "native_history_unavailable",
        "the native app-server could not read this thread's history",
        false,
        json!({ "threadId": thread_id, "native": native }),
    )
}

/// A stand-in offline reader that behaves like the real ones on the
/// session's files: a child process with the state directory as cwd and the
/// timeline open (`sh` exec'ing `sleep`), reaped when its endpoint drops.
/// Linux only (`/proc`); the Windows rename refusal it models is not run here.
#[cfg(all(test, target_os = "linux"))]
pub(super) mod reader_probe {
    use super::*;
    use std::path::{Path, PathBuf};

    struct ProcessEndpoint(std::process::Child);
    impl crate::catalog::CatalogEndpoint for ProcessEndpoint {
        fn request(&mut self, _: &str, _: Value) -> Result<Value, CatalogError> {
            Ok(json!({}))
        }
        fn notify(&mut self, _: &str, _: Option<Value>) -> Result<(), CatalogError> {
            Ok(())
        }
    }
    impl Drop for ProcessEndpoint {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    static DIRS: Mutex<Vec<(String, PathBuf, usize)>> = Mutex::new(Vec::new());

    pub(super) fn open(id: &str) -> anyhow::Result<(Box<dyn crate::catalog::CatalogEndpoint>, PathBuf)> {
        let mut dirs = DIRS.lock().unwrap();
        let entry = dirs.iter_mut().find(|(known, _, _)| known == id).expect("probe session registered");
        entry.2 += 1;
        let child = std::process::Command::new("sh")
            .args(["-c", "exec 3<timeline.sqlite; exec sleep 600"])
            .current_dir(&entry.1)
            .stdin(std::process::Stdio::null())
            .spawn()?;
        Ok((Box::new(ProcessEndpoint(child)), entry.1.clone()))
    }

    /// A state directory with a timeline, registered for `id`.
    pub fn session(id: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("cutex-reader-probe-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("timeline.sqlite"), b"timeline").unwrap();
        let dir = dir.canonicalize().unwrap();
        DIRS.lock().unwrap().push((id.to_string(), dir.clone(), 0));
        dir
    }

    pub fn dir(id: &str) -> PathBuf {
        DIRS.lock().unwrap().iter().find(|(known, _, _)| known == id).unwrap().1.clone()
    }

    /// How many reader processes were started for `id`.
    pub fn spawns(id: &str) -> usize {
        DIRS.lock().unwrap().iter().find(|(known, _, _)| known == id).unwrap().2
    }

    /// One offline history read through the production reader cache.
    pub fn read(id: &str) -> Result<Value, HistoryCallError> {
        super::offline_call(id, open, "thread/read", json!({}))
    }

    pub fn read_pair(id: &str) -> Result<(), HistoryCallError> {
        let mut reader = super::OfflineReader::new(id, open);
        reader.call("thread/read", json!({}))?;
        reader.call("thread/turns/list", json!({}))?;
        Ok(())
    }

    pub fn page_across(id: &str, action: impl FnOnce()) -> Result<Value, HistoryCallError> {
        let mut reader = super::OfflineReader::new(id, open);
        reader.call("thread/read", json!({}))?;
        action();
        reader.call("thread/turns/list", json!({}))
    }

    pub fn admitted_count(id: &str) -> usize {
        super::admitted_readers().get(id).map_or(0, Vec::len)
    }

    /// Processes whose cwd or an open file is inside `dir`.
    pub fn holders(dir: &Path) -> Vec<u32> {
        let mut found = Vec::new();
        for entry in std::fs::read_dir("/proc").unwrap().flatten() {
            let Some(pid) = entry.file_name().to_str().and_then(|name| name.parse::<u32>().ok()) else { continue };
            let inside = |link: PathBuf| std::fs::read_link(link).is_ok_and(|target| target.starts_with(dir));
            let fds = std::fs::read_dir(entry.path().join("fd")).into_iter().flatten().flatten();
            if inside(entry.path().join("cwd")) || fds.into_iter().any(|fd| inside(fd.path())) {
                found.push(pid);
            }
        }
        found
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(target_os = "linux")]
    #[test]
    fn archived_reader_pool_keeps_at_most_two_sessions() {
        let ids: Vec<_> = (0..3).map(|_| format!("cutex.archive-pool-{}", uuid::Uuid::new_v4())).collect();
        let dirs: Vec<_> = ids.iter().map(|id| reader_probe::session(id)).collect();
        let mut hosts = Vec::new();
        for id in &ids {
            let host = archived_reader(id, || Arc::new(CodexConfigHost::new(Box::new(SessionReaderFactory {
                cutex_session_id: id.clone(), open: reader_probe::open,
            }), READER_KEEP_WARM)));
            host.call("thread/read", json!({})).unwrap();
            hosts.push(host);
            assert!(archived_readers().len() <= 2);
        }
        assert!(!hosts[0].is_warm());
        assert!(reader_probe::holders(&dirs[0]).is_empty());
        for id in &ids { evict_offline_reader(id); }
        for dir in dirs { std::fs::remove_dir_all(dir).unwrap(); }
    }

    /// The fence stops this session's reader and waits for its process; while
    /// it lives no read restarts one; afterwards reads work again.
    #[cfg(target_os = "linux")]
    #[test]
    fn offline_reader_fence_waits_for_the_reader_and_blocks_restarts() {
        let id = format!("cutex.fence-{}", uuid::Uuid::new_v4());
        let other = format!("cutex.fence-other-{}", uuid::Uuid::new_v4());
        let (dir, other_dir) = (reader_probe::session(&id), reader_probe::session(&other));
        reader_probe::read(&id).unwrap();
        reader_probe::read(&other).unwrap();
        assert!(!reader_probe::holders(&dir).is_empty(), "a warm reader holds the state");
        let fence = fence_offline_reader(&id);
        assert!(reader_probe::holders(&dir).is_empty(), "the reader exited before the fence returned");
        assert!(matches!(reader_probe::read(&id), Err(HistoryCallError::Unavailable(_))));
        assert!(reader_probe::holders(&dir).is_empty());
        assert_eq!(reader_probe::spawns(&id), 1, "no reader started while fenced");
        assert!(!reader_probe::holders(&other_dir).is_empty(), "other sessions keep their reader");
        drop(fence);
        reader_probe::read(&id).unwrap();
        assert_eq!(reader_probe::spawns(&id), 2);
        evict_offline_reader(&id);
        evict_offline_reader(&other);
        assert!(reader_probe::holders(&dir).is_empty() && reader_probe::holders(&other_dir).is_empty());
        let _ = std::fs::remove_dir_all(dir);
        let _ = std::fs::remove_dir_all(other_dir);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn evicted_reader_handle_cannot_restart_after_its_lifecycle_barrier() {
        let id = format!("cutex.evicted-{}", uuid::Uuid::new_v4());
        let dir = reader_probe::session(&id);
        reader_probe::read(&id).unwrap();
        let old = readers().get(&id).unwrap().clone();
        evict_offline_reader(&id);
        assert!(reader_probe::holders(&dir).is_empty());
        assert!(old.call("thread/read", json!({})).is_err());
        assert_eq!(reader_probe::spawns(&id), 1);
        assert!(!cached_sessions().contains(&id));
        reader_probe::read(&id).unwrap();
        assert_eq!(reader_probe::spawns(&id), 2);
        evict_offline_reader(&id);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn retired_session_history_reuses_one_of_two_warm_readers_until_idle() {
        let id = format!("cutex.retired-reader-{}", uuid::Uuid::new_v4());
        let dir = reader_probe::session(&id);
        // may_retain resolves the catalog again on every request. Keep the
        // durable row and both lookups on this fixture's private instance.
        let _instance = crate::config::instance::scoped_test_selection(
            crate::config::instance::Selection::Custom(dir.join("instance")),
        );
        let path = crate::session::store::cutex_sessions_path().unwrap();
        let record = crate::session::model::CutexSessionRecord::new(id.clone(), Some("thread".into()),
            crate::platform::host::current_host_name(), dir.display().to_string(), None).unwrap();
        crate::session::store::with_locked_session_rows(&path, |rows| {
            rows.insert_session(id.clone(), record);
            rows.commit()?;
            Ok(())
        }).unwrap();
        reader_probe::read(&id).unwrap();
        assert!(cached_sessions().contains(&id));
        crate::session::store::update_session_row(&path, &id, |record| {
            let revision = record.durable_revision();
            let generation = record.runtime_generation;
            crate::session::archive::commit_retire(record, revision, generation, true, "2026-11-11T10:00:00Z".into())?;
            Ok(())
        }).unwrap();
        assert!(!crate::session::store::shared_session_row(&id).unwrap().unwrap().is_active());
        evict_offline_reader(&id);
        reader_probe::read_pair(&id).unwrap();
        assert_eq!(reader_probe::spawns(&id), 2, "one request must reuse its uncached reader for native paging");
        assert!(!cached_sessions().contains(&id));
        reader_probe::read_pair(&id).unwrap();
        assert_eq!(reader_probe::spawns(&id), 2, "a second HTTP page must reuse the archived reader");
        let (host, _, generation) = archived_readers().get(&id).unwrap().clone();
        assert!(!reap_archived_once(&id, &host, generation.unwrap(), Instant::now() + READER_KEEP_WARM + Duration::from_secs(1)));
        assert!(!archived_readers().contains_key(&id));
        assert!(reader_probe::holders(&dir).is_empty());
        crate::session::store::with_locked_session_rows(&path, |rows| {
            rows.remove_session(&id);
            rows.commit()?;
            Ok(())
        }).unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn after_the_fact_live_source_eviction_allows_an_admitted_read_to_finish() {
        let id = format!("cutex.paged-retire-{}", uuid::Uuid::new_v4());
        let dir = reader_probe::session(&id);
        let mut request = OfflineReader::new(&id, reader_probe::open);
        request.call("thread/read", json!({})).unwrap();
        evict_offline_reader(&id);
        assert!(!cached_sessions().contains(&id));
        request.call("thread/turns/list", json!({})).unwrap();
        assert_eq!(reader_probe::spawns(&id), 1);
        drop(request);
        assert!(reader_probe::holders(&dir).is_empty());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn explicit_file_fence_still_revokes_an_admitted_history_request() {
        let id = format!("cutex.paged-fence-{}", uuid::Uuid::new_v4());
        let dir = reader_probe::session(&id);
        let mut request = OfflineReader::new(&id, reader_probe::open);
        request.call("thread/read", json!({})).unwrap();
        let fence = fence_offline_reader(&id);
        assert!(reader_probe::holders(&dir).is_empty());
        assert!(request.call("thread/turns/list", json!({})).is_err());
        drop((request, fence));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn browser_history_paged_reader_never_dispatches_legacy_whole_thread_reads() {
        for connected in [false, true] {
            let mut called = Vec::new();
            let mut old = |method: &str, params: Value| {
                called.push((method.to_owned(), params));
                Err(HistoryCallError::Rpc(json!({"code":-32601,"message":"unknown method"})))
            };
            let mut guarded = |method: &str, params: Value| paged_history_call(method, params, &mut old);
            let mut unused = |_: &str, _: Value| panic!("unsupported history must not change runtime source");
            let result = if connected {
                read_complete_session_turn_with(&uuid::Uuid::new_v4().to_string(), &session(true), "turn-0", 0, &mut guarded, &mut unused)
            } else {
                read_complete_session_turn_with(&uuid::Uuid::new_v4().to_string(), &session(false), "turn-0", 0, &mut unused, &mut guarded)
            };
            assert!(matches!(result, Err(HistoryCallError::Rpc(ref error)) if error.pointer("/data/code") == Some(&json!("unsupported_operation"))));
            assert!(called.iter().all(|(method, _)| method != "thread/read"));
        }
    }

    #[test]
    fn browser_history_paged_reader_retains_exact_turn_and_item_paging() {
        let mut fake = native(3, true);
        let mut calls = Vec::new();
        let mut guarded = |method: &str, params: Value| paged_history_call(method, params, &mut |method, params| {
            calls.push((method.to_owned(), params.clone())); fake(method, params)
        });
        let result = read_complete_session_turn_with(&uuid::Uuid::new_v4().to_string(), &session(true), "turn-1", 0,
            &mut guarded, &mut |_, _| panic!("live reader is available")).unwrap().0.unwrap().0;
        assert_eq!(result.turn()["id"], "turn-1");
        assert!(calls.iter().any(|(method, params)| method == "thread/items/list" && params["turnId"] == "turn-1"));
        assert!(calls.iter().all(|(method, params)| method != "thread/read" || params["includeTurns"] == false));
    }

    fn turn(id: usize) -> Value {
        json!({ "id": format!("turn-{id}"), "status": "completed", "items": [], "startedAt": id, "completedAt": id })
    }

    fn session(connected: bool) -> Value {
        json!({
            "native": { "threadId": "thread-1" },
            "runtime": { "backend": "host", "appServerConnected": connected },
        })
    }

    /// Native fake: `turns` total turns, newest last, paging like thread/turns/list.
    fn native(
        turns: usize,
        supports_list: bool,
    ) -> impl FnMut(&str, Value) -> Result<Value, HistoryCallError> {
        move |method, params| match method {
            "thread/read" => {
                let include = params["includeTurns"].as_bool().unwrap();
                let all: Vec<Value> = if include {
                    (0..turns).map(turn).collect()
                } else {
                    Vec::new()
                };
                Ok(json!({ "thread": { "id": "thread-1", "preview": "p", "turns": all } }))
            }
            "thread/turns/list" if supports_list => {
                assert_eq!(params["sortDirection"], "desc");
                assert!(["full", "notLoaded"].contains(&params["itemsView"].as_str().unwrap()));
                let limit = params["limit"].as_u64().unwrap() as usize;
                let skip: usize = params["cursor"]
                    .as_str()
                    .map(|c| c.parse().unwrap())
                    .unwrap_or(0);
                let data: Vec<Value> = (0..turns).rev().skip(skip).take(limit).map(turn).collect();
                let next = (skip + data.len() < turns).then(|| (skip + data.len()).to_string());
                Ok(json!({ "data": data, "nextCursor": next, "backwardsCursor": null }))
            }
            "thread/items/list" if supports_list => Ok(json!({"data": [], "nextCursor": null})),
            _ => Err(HistoryCallError::Rpc(
                json!({ "code": -32600, "message": "unknown method" }),
            )),
        }
    }

    fn ids(page: &HistoryPage) -> Vec<String> {
        page.thread["turns"]
            .as_array()
            .unwrap()
            .iter()
            .map(|turn| turn["id"].as_str().unwrap().to_string())
            .collect()
    }

    #[test]
    fn query_defaults_and_bounds() {
        let mut request = SimpleHttpRequest {
            method: "GET".into(),
            path: "/v2/sessions/s/history".into(),
            headers: Default::default(),
            body: Vec::new(),
        };
        assert_eq!(
            parse_query(&request).unwrap(),
            HistoryQuery {
                limit: DEFAULT_LIMIT,
                cursor: None
            }
        );
        request.path = "/v2/sessions/s/history?limit=5&cursor=abc".into();
        assert_eq!(
            parse_query(&request).unwrap(),
            HistoryQuery {
                limit: 5,
                cursor: Some("abc".into())
            }
        );
        for bad in ["limit=0", "limit=201", "limit=x", "other=1"] {
            request.path = format!("/v2/sessions/s/history?{bad}");
            assert!(parse_query(&request).is_err(), "{bad}");
        }
    }

    #[test]
    fn bootstrap_turn_limit_is_optional_and_bounded() {
        let mut request = SimpleHttpRequest {
            method: "GET".into(),
            path: "/v2/sessions/s/bootstrap".into(),
            headers: Default::default(),
            body: Vec::new(),
        };
        assert_eq!(parse_bootstrap_turn_limit(&request).unwrap(), None);
        request.path = "/v2/sessions/s/bootstrap?turnLimit=20&other=x".into();
        assert_eq!(parse_bootstrap_turn_limit(&request).unwrap(), Some(20));
        for bad in ["turnLimit=0", "turnLimit=201", "turnLimit=x"] {
            request.path = format!("/v2/sessions/s/bootstrap?{bad}");
            assert!(parse_bootstrap_turn_limit(&request).is_err(), "{bad}");
        }
    }

    #[test]
    fn rpc_call_maps_native_errors_and_transport_failures() {
        let mut ok =
            |request: Value| Ok(json!({ "id": request["id"].clone(), "result": { "x": 1 } }));
        assert_eq!(
            rpc_call(&mut ok)("m", json!({})).unwrap(),
            json!({ "x": 1 })
        );
        let mut rpc = |_: Value| Ok(json!({ "id": "1", "error": { "code": -32601 } }));
        assert_eq!(
            rpc_call(&mut rpc)("m", json!({})),
            Err(HistoryCallError::Rpc(json!({ "code": -32601 })))
        );
        let mut down = |_: Value| Err("gone".to_string());
        assert_eq!(
            rpc_call(&mut down)("m", json!({})),
            Err(HistoryCallError::Unavailable("gone".into()))
        );
    }

    #[test]
    fn paginated_history_never_falls_back_to_a_full_snapshot() {
        let query = HistoryQuery { limit: 20, cursor: None };
        let mut calls = Vec::new();
        let result = read_history_page("thread-1", &query, &mut |method, params| {
            calls.push(method.to_owned());
            if method == "thread/read" {
                assert_eq!(params["includeTurns"], false);
                return Ok(json!({"thread":{"id":"thread-1", "historyMode":"paginated"}}));
            }
            Err(HistoryCallError::Rpc(json!({"code": -32601, "message":"unknown method"})))
        });
        assert!(result.is_err());
        assert_eq!(calls, ["thread/read", "thread/turns/list"]);
    }

    #[test]
    fn indexed_history_translates_old_offset_and_returns_native_cursor() {
        let query = HistoryQuery { limit: 2, cursor: Some("cutex-offset:202".into()) };
        let mut operations = Vec::new();
        let page = read_history_page("thread-1", &query, &mut |method, params| {
            if method == "thread/read" {
                assert_eq!(params["includeTurns"], false);
                return Ok(json!({"thread":{"id":"thread-1", "historyMode":"paginated"}}));
            }
            let offset = params["cursor"].as_str().map_or(0, |value| value.parse::<usize>().unwrap());
            let limit = params["limit"].as_u64().unwrap() as usize;
            operations.push((offset, limit, params["itemsView"].as_str().unwrap().to_owned()));
            let turns: Vec<_> = (0..300).rev().skip(offset).take(limit).map(turn).collect();
            Ok(json!({"data":turns, "nextCursor":(offset + limit).to_string()}))
        }).unwrap();
        assert_eq!(operations, [(0, 200, "notLoaded".into()), (200, 2, "notLoaded".into()), (202, 2, "full".into())]);
        assert_eq!(page.next_cursor.as_deref(), Some("204"));
        assert_eq!(page.thread["turns"], json!([turn(96), turn(97)]));
    }

    #[test]
    fn busy_history_metadata_probe_never_retries_full_page() {
        let store = super::super::media_refs::MediaStore::at(std::path::PathBuf::new(), 0);
        let session = json!({"native":{"threadId":"thread-1"}});
        let session_id = uuid::Uuid::new_v4().to_string();
        let mut shaper = TurnShaper::new(&session_id, &store, false);
        shaper.begin(&index_key(&session_id, &session, "live"), true);
        let error = json!({"code": HISTORY_READ_BUSY_CODE});
        let result = list_turns("thread-1", None, 20, Some(&mut shaper), &mut |method, params| {
            assert_eq!(method, "thread/turns/list");
            assert_eq!(params["itemsView"], "notLoaded");
            Err(HistoryCallError::Rpc(error.clone()))
        });
        assert_eq!(result, Err(HistoryCallError::Rpc(error)));
    }

    #[test]
    fn pages_newest_turns_oldest_first_with_native_cursor() {
        let mut call = native(5, true);
        let first = read_history_page(
            "thread-1",
            &HistoryQuery {
                limit: 2,
                cursor: None,
            },
            &mut call,
        )
        .unwrap();
        assert_eq!(ids(&first), ["turn-3", "turn-4"]);
        assert_eq!(first.thread["preview"], "p");
        let second = read_history_page(
            "thread-1",
            &HistoryQuery {
                limit: 2,
                cursor: first.next_cursor.clone(),
            },
            &mut call,
        )
        .unwrap();
        assert_eq!(ids(&second), ["turn-1", "turn-2"]);
        let third = read_history_page(
            "thread-1",
            &HistoryQuery {
                limit: 2,
                cursor: second.next_cursor.clone(),
            },
            &mut call,
        )
        .unwrap();
        assert_eq!(ids(&third), ["turn-0"]);
        assert_eq!(third.next_cursor, None);
    }

    #[test]
    fn falls_back_to_full_thread_read_when_turn_listing_is_unknown() {
        let mut call = native(5, false);
        let first = read_history_page(
            "thread-1",
            &HistoryQuery {
                limit: 2,
                cursor: None,
            },
            &mut call,
        )
        .unwrap();
        assert_eq!(ids(&first), ["turn-3", "turn-4"]);
        assert_eq!(first.next_cursor.as_deref(), Some("cutex-offset:2"));
        let second = read_history_page(
            "thread-1",
            &HistoryQuery {
                limit: 3,
                cursor: first.next_cursor.clone(),
            },
            &mut call,
        )
        .unwrap();
        assert_eq!(ids(&second), ["turn-0", "turn-1", "turn-2"]);
        assert_eq!(second.next_cursor, None);
    }

    #[test]
    fn offline_session_reads_the_rollout_without_the_live_runtime() {
        let mut live = |_: &str, _: Value| -> Result<Value, HistoryCallError> {
            panic!("offline sessions must not touch the live runtime")
        };
        let mut reader = native(3, true);
        let mut offline = |method: &str, params: Value| reader(method, params);
        let response = respond_with(
            "s",
            &session(false),
            &HistoryQuery {
                limit: 20,
                cursor: None,
            },
            &mut live,
            &mut offline,
        );
        assert_eq!(response.status, 200);
        assert_eq!(response.body["source"], "offline");
        assert_eq!(response.body["native"]["method"], "thread/read");
        assert_eq!(
            response.body["native"]["result"]["thread"]["turns"]
                .as_array()
                .unwrap()
                .len(),
            3
        );
        assert_eq!(response.body["page"]["hasMore"], false);

        let mut body = response.body.clone();
        attach_cutex_state(&mut body, Value::Null, Value::Null);
        assert_eq!(
            body["cutexState"],
            json!({ "latestPlan": null, "latestTokenUsage": null })
        );
        let plan = json!({ "threadId": "thread-1", "turnId": "turn-2", "explanation": "e",
                           "plan": [{ "step": "a", "status": "completed" }],
                           "updatedAt": "2026-10-07T00:00:00.000Z" });
        let usage = json!({ "threadId": "thread-1", "turnId": "turn-2",
                            "tokenUsage": { "total": {}, "last": {}, "modelContextWindow": null },
                            "updatedAt": "2026-10-07T00:00:00.000Z" });
        attach_cutex_state(&mut body, plan.clone(), usage.clone());
        assert_eq!(body["cutexState"]["latestPlan"], plan);
        assert_eq!(body["cutexState"]["latestTokenUsage"], usage);
        assert_eq!(body["source"], "offline");
    }

    #[test]
    fn live_session_proxies_and_falls_back_when_the_runtime_vanishes() {
        let mut live = native(2, true);
        let mut offline = |_: &str, _: Value| -> Result<Value, HistoryCallError> {
            panic!("a live runtime answers directly")
        };
        let response = respond_with(
            "s",
            &session(true),
            &HistoryQuery {
                limit: 20,
                cursor: None,
            },
            &mut live,
            &mut offline,
        );
        assert_eq!(response.body["source"], "live");

        let mut gone = |_: &str, _: Value| Err(HistoryCallError::Unavailable("gone".into()));
        let mut reader = native(1, true);
        let mut offline = |method: &str, params: Value| reader(method, params);
        let response = respond_with(
            "s",
            &session(true),
            &HistoryQuery {
                limit: 20,
                cursor: None,
            },
            &mut gone,
            &mut offline,
        );
        assert_eq!(response.body["source"], "offline");
    }

    #[test]
    fn unbound_sessions_are_typed_conflicts() {
        let mut never = |_: &str, _: Value| -> Result<Value, HistoryCallError> { panic!() };
        let mut never_offline = |_: &str, _: Value| -> Result<Value, HistoryCallError> { panic!() };
        let unbound = json!({ "native": { "threadId": null }, "runtime": { "backend": "host" } });
        let response = respond_with(
            "s",
            &unbound,
            &HistoryQuery {
                limit: 1,
                cursor: None,
            },
            &mut never,
            &mut never_offline,
        );
        assert_eq!(response.body["code"], "thread_unbound");
    }

    #[test]
    fn claude_sessions_read_live_or_from_the_offline_reader() {
        let mut claude = session(true);
        claude["runtime"]["backend"] = json!("claude_subscription");
        let mut live = native(2, true);
        let mut never = |_: &str, _: Value| -> Result<Value, HistoryCallError> { panic!() };
        let response = respond_with(
            "s",
            &claude,
            &HistoryQuery {
                limit: 20,
                cursor: None,
            },
            &mut live,
            &mut never,
        );
        assert_eq!(response.body["source"], "live");
        claude["runtime"]["appServerConnected"] = json!(false);
        let mut never = |_: &str, _: Value| -> Result<Value, HistoryCallError> { panic!() };
        let mut reader = native(3, true);
        let mut offline = |method: &str, params: Value| reader(method, params);
        let response = respond_with(
            "s",
            &claude,
            &HistoryQuery {
                limit: 2,
                cursor: None,
            },
            &mut never,
            &mut offline,
        );
        assert_eq!(response.body["source"], "offline");
        assert_eq!(response.body["page"]["hasMore"], true);
    }

    fn unique_key() -> Key {
        Key::new(&uuid::Uuid::new_v4().to_string(), "thread-1", "live", 0)
    }

    #[test]
    fn turn_read_live_offline_claude_fallback_not_found_and_unbound() {
        for backend in ["host", "claude_subscription"] {
            for connected in [false, true] {
                let mut session = session(connected);
                session["runtime"]["backend"] = json!(backend);
                for id in ["turn-0", "turn-2", "turn-5", "absent"] {
                    let response = respond_read_with(
                        &uuid::Uuid::new_v4().to_string(),
                        &session,
                        None,
                        Some(id),
                        &mut native(6, true),
                        &mut native(6, true),
                    );
                    if id == "absent" {
                        assert_eq!(response.status, 404);
                        assert_eq!(response.body["code"], "turn_not_found");
                        assert_eq!(response.body["details"]["turnId"], id);
                    } else {
                        assert_eq!(response.status, 200);
                        assert_eq!(
                            response.body["source"],
                            if connected { "live" } else { "offline" }
                        );
                        assert_eq!(response.body["turnCount"], 6);
                        assert_eq!(
                            response.body["ordinal"],
                            id[5..].parse::<usize>().unwrap() + 1
                        );
                        assert_eq!(
                            response.body["native"]["result"]["thread"]["turns"]
                                .as_array()
                                .unwrap()
                                .len(),
                            1
                        );
                        assert_eq!(response.body["complete"], true);
                        assert!(response.body.get("cutexState").is_none());
                        super::super::schema_export::assert_valid(
                            "bootstrap",
                            "historyTurn",
                            &response.body,
                        );
                    }
                }
            }
        }
        let response = respond_read_with(
            "turn-fallback",
            &session(true),
            None,
            Some("turn-1"),
            &mut |_, _| Err(HistoryCallError::Unavailable("gone".into())),
            &mut native(2, true),
        );
        assert_eq!(response.body["source"], "offline");
        let response = respond_read_with(
            "unbound",
            &json!({}),
            None,
            Some("turn"),
            &mut native(0, true),
            &mut native(0, true),
        );
        assert_eq!(response.status, 409);
    }

    fn item_native(
        count: usize,
        item_bytes: usize,
    ) -> impl FnMut(&str, Value) -> Result<Value, HistoryCallError> {
        let mut base = native(1, true);
        move |method, params| {
            if method != "thread/items/list" {
                return base(method, params);
            }
            assert_eq!(params["turnId"], "turn-0");
            assert_eq!(params["sortDirection"], "asc");
            let offset = params["cursor"]
                .as_str()
                .map(|s| s.parse::<usize>().unwrap())
                .unwrap_or(0);
            let end = (offset + 2).min(count);
            let data: Vec<_> = (offset..end).map(|n| json!({"turnId":"turn-0", "item": {
                "id":format!("item-{n}"), "type":"fileChange", "changes":[{"path":"fixture.txt", "diff":"x".repeat(item_bytes)}]
            }})).collect();
            Ok(json!({"data":data, "nextCursor":(end < count).then(|| end.to_string())}))
        }
    }

    #[test]
    fn large_turn_pages_items_preview_limits_and_complete_read_fails_closed() {
        let key = unique_key();
        let (turn, complete) = read_turn(
            &key,
            "thread-1",
            "turn-0",
            true,
            &mut item_native(9, 80_000),
        )
        .unwrap()
        .unwrap();
        assert!(!complete);
        assert_eq!(turn.turn()["itemsView"], "summary");
        assert_eq!(turn.turn()["truncated"], true);
        assert!(turn.turn().to_string().len() < PREVIEW_BYTES);
        let complete = read_complete_turn(&key, "thread-1", "turn-0", &mut item_native(9, 80_000))
            .unwrap()
            .unwrap();
        assert_eq!(complete.turn()["items"].as_array().unwrap().len(), 9);
        assert_eq!(complete.turn()["itemsView"], "full");
        let error = read_complete_turn(
            &key,
            "thread-1",
            "turn-0",
            &mut item_native(2, COMPLETE_BYTES),
        )
        .unwrap_err();
        assert!(matches!(error, HistoryCallError::Rpc(ref value)
            if value["code"] == -32001 && value["data"]["code"] == "history_turn_incomplete"));
        let mut base = item_native(1, 20);
        let mut truncated = |method: &str, params: Value| {
            let mut page = base(method, params)?;
            if method == "thread/items/list" {
                page["data"][0]["item"]["truncated"] = json!(true);
            }
            Ok(page)
        };
        assert!(read_complete_turn(&key, "thread-1", "turn-0", &mut truncated).is_err());
    }

    #[test]
    fn item_cursor_duplicate_and_foreign_turn_are_errors() {
        for mode in 0..5 {
            let mut base = native(1, true);
            let mut page_n = 0;
            let result = read_complete_turn(
                &unique_key(),
                "thread-1",
                "turn-0",
                &mut |method, params| {
                    if method != "thread/items/list" {
                        return base(method, params);
                    }
                    page_n += 1;
                    let mut page = json!({"data":[{"turnId":if mode == 2 {"foreign"} else {"turn-0"},
                    "item":{"id":if mode == 0 {"duplicate".to_string()} else {format!("i{page_n}")}}}],
                    "nextCursor":"stuck"});
                    if mode == 3 {
                        page.as_object_mut().unwrap().remove("nextCursor");
                    }
                    if mode == 4 {
                        page["nextCursor"] = json!(42);
                    }
                    Ok(page)
                },
            );
            assert!(result.is_err());
            assert!(page_n <= 2);
        }
    }

    #[test]
    fn page_ordinals_first_middle_last_empty_and_reverted_turn() {
        let key = unique_key();
        let mut native = native(5, true);
        let query = |cursor: Option<String>| HistoryQuery { limit: 2, cursor };
        // Cold: the newest page alone cannot number a longer thread and the
        // page read adds no native calls for an index.
        let mut calls = 0;
        let page = read_indexed_page(&key, "thread-1", &query(None), &mut |method, params| {
            calls += 1;
            native(method, params)
        })
        .unwrap();
        assert_eq!(calls, 2);
        assert_eq!((page.first_ordinal, page.turn_count), (None, None));
        let mut cursor = page.next_cursor;
        let page =
            read_indexed_page(&key, "thread-1", &query(cursor.clone()), &mut native).unwrap();
        assert_eq!((page.first_ordinal, page.turn_count), (None, None));
        // A single-turn read builds the index; pages use it from then on.
        read_complete_turn(&key, "thread-1", "turn-1", &mut native)
            .unwrap()
            .unwrap();
        cursor = None;
        for (first, size, count) in [(4, 2, Some(5)), (2, 2, None), (1, 1, None)] {
            let page =
                read_indexed_page(&key, "thread-1", &query(cursor.clone()), &mut native).unwrap();
            assert_eq!(page.first_ordinal, Some(first));
            assert_eq!(page.turn_count, count);
            super::super::schema_export::assert_valid(
                "bootstrap",
                "historyPage",
                &page_json(2, cursor.as_deref(), &page),
            );
            for (i, t) in page.thread["turns"].as_array().unwrap().iter().enumerate() {
                assert_eq!(t["id"], format!("turn-{}", first + i - 1));
            }
            assert_eq!(page.thread["turns"].as_array().unwrap().len(), size);
            cursor = page.next_cursor;
        }
        let page =
            read_indexed_page(&key, "thread-1", &query(Some("5".into())), &mut native).unwrap();
        assert_eq!((page.first_ordinal, page.turn_count), (None, None));
        // Appended turns: the newest page reconciles with the cached index.
        let mut grown = self::native(6, true);
        let page = read_indexed_page(&key, "thread-1", &query(None), &mut grown).unwrap();
        assert_eq!((page.first_ordinal, page.turn_count), (Some(5), Some(6)));
        // A thread that fits in the newest page is numbered cold.
        let short = unique_key();
        let page = read_indexed_page(
            &short,
            "thread-1",
            &HistoryQuery {
                limit: 10,
                cursor: None,
            },
            &mut self::native(3, true),
        )
        .unwrap();
        assert_eq!((page.first_ordinal, page.turn_count), (Some(1), Some(3)));
        assert!(
            read_complete_turn(&key, "thread-1", "turn-4", &mut self::native(4, true))
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn single_turn_old_native_and_compact_query() {
        let turn = read_complete_turn(&unique_key(), "thread-1", "turn-2", &mut native(5, false))
            .unwrap()
            .unwrap();
        assert_eq!(turn.ordinal, 3);
        assert_eq!(turn.turn_count, 5);
        let mut body = respond_read_with(
            "compact-turn",
            &session(true),
            None,
            Some("turn-0"),
            &mut item_native(1, 5000),
            &mut native(0, true),
        )
        .body;
        assert_eq!(super::super::compact::compact_items(&mut body), 1);
        assert_eq!(
            body["native"]["result"]["thread"]["turns"][0]["items"][0]["truncated"],
            true
        );
        for (query, valid) in [("compact=1", true), ("limit=1", false), ("cursor=x", false)] {
            let request = SimpleHttpRequest {
                method: "GET".into(),
                path: format!("/v2/sessions/s/history/turns/t?{query}"),
                headers: Default::default(),
                body: vec![],
            };
            assert_eq!(parse_turn_query(&request).is_ok(), valid);
        }
    }

    #[test]
    fn synthetic_1500_turn_cold_hot_and_bootstrap_timings() {
        let key = unique_key();
        let mut calls = 0;
        let mut base = native(1500, true);
        let mut call = |method: &str, params: Value| {
            calls += 1;
            std::thread::sleep(Duration::from_millis(1));
            base(method, params)
        };
        let query = HistoryQuery {
            limit: 20,
            cursor: None,
        };
        let start = std::time::Instant::now();
        let mut page = read_history_page("thread-1", &query, &mut call).unwrap();
        let before = start.elapsed();
        let start = std::time::Instant::now();
        annotate_bootstrap(&key, &mut page);
        let annotation = start.elapsed();
        assert_eq!(page.turn_count, None);
        let start = std::time::Instant::now();
        let cold_page = read_indexed_page(&key, "thread-1", &query, &mut call).unwrap();
        let cold = start.elapsed();
        assert_eq!(cold_page.turn_count, None);
        let start = std::time::Instant::now();
        read_complete_turn(&key, "thread-1", "turn-1499", &mut call)
            .unwrap()
            .unwrap();
        let index_build = start.elapsed();
        let start = std::time::Instant::now();
        let hot = read_indexed_page(&key, "thread-1", &query, &mut call).unwrap();
        let hot_time = start.elapsed();
        assert_eq!(hot.first_ordinal, Some(1481));
        assert_eq!(hot.turn_count, Some(1500));
        eprintln!("TURN_READ_BENCH synthetic=1500 rpc_delay_ms=1 bootstrap_before_us={} bootstrap_after_us={} cold_page_us={} turn_read_index_build_us={} hot_us={} calls={calls}",
            before.as_micros(), (before + annotation).as_micros(), cold.as_micros(), index_build.as_micros(), hot_time.as_micros());
    }
}

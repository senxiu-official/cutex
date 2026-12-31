//! Runtime safety checks the owner may grant once (capability
//! `claude-safety-grants`, docs/safety-grants.md).
//!
//! Under full access Claude Code still asks about a few commands it never
//! lets permission rules skip (an `rm` on a possibly empty variable, an `rm`
//! inside an unparsable `sh -c`). The Claude adapter declines them at once
//! (the turn never waits) and reports a *safety block*
//! (`thread/safetyCheck/blocked`). cutex keeps it as an owner notice
//! (`origin: system`, `systemKind: safetyBlock`, field `safetyBlock`;
//! notification event `system.safetyBlock`, 需要你 by default), so it reaches
//! the desktop's 需要你, the phone list and the live
//! `cutex/ownerNotify/created|updated` events like every other notice.
//!
//! The owner decides with two session cutex methods (owner only: the
//! Management root credential; non-owner users are refused by the access
//! gate, agents have no Management credential):
//!
//! - `cutex/safetyCheck/grant {blockId}`: the adapter stores a grant for
//!   exactly that (thread, tool, input), used once, valid 30 minutes; cutex
//!   then hands the agent one owner input
//!   with the code `safety_grant_once` (`auto`: a busy
//!   agent reads it at its running turn's next step).
//! - `cutex/safetyCheck/dismiss {blockId}`: closes the item, no grant.
//!
//! `GET /v2/safety-checks?state=open|all&agentId=&limit=` lists the notices
//! that carry a block (owner only). Later block states from the runtime
//! (`thread/safetyCheck/updated`: granted, used) update the record.

use std::net::TcpStream;

use chrono::{DateTime, Utc};
use serde_json::{json, Value};

use super::server::ValidatedCutexRequest;
use crate::agent_bus::alarms::{self, Alarm};
use crate::app_server::external_input::view::StructuredView;
use super::user_input::UserInputExecutionError;
use crate::http::server::{write_json_response, SimpleHttpRequest};
use crate::management::control_plane::HumanManagementPrincipal;
use crate::management::server::ManagementRequestContext;
use crate::notification_levels::Evaluator;
use crate::config::owner_notify::OwnerNotifySettings;
use crate::owner_notify::store::{OwnerError, OwnerNotification, OwnerNotifyState, OwnerNotifyStore, SafetyBlock, SafetyStaleReason};

/// Capability name (`GET /v2/capabilities`).
pub const CAPABILITY: &str = "claude-safety-grants";
pub const PATH: &str = "/v2/safety-checks";
pub const GRANT_METHOD: &str = "cutex/safetyCheck/grant";
pub const DISMISS_METHOD: &str = "cutex/safetyCheck/dismiss";
pub const METHODS: &[&str] = &[GRANT_METHOD, DISMISS_METHOD];
/// Runtime (app-server) notifications.
pub const BLOCKED_NOTIFICATION: &str = "thread/safetyCheck/blocked";
pub const UPDATED_NOTIFICATION: &str = "thread/safetyCheck/updated";
const RUNTIME_GRANT: &str = "thread/safetyCheck/grant";
const RUNTIME_DISMISS: &str = "thread/safetyCheck/dismiss";
const CLIENT_ID: &str = "cutex-safety-grants";
const DEFAULT_LIMIT: usize = 100;
const MAX_LIMIT: usize = 500;
const MAX_BLOCK_ID: usize = 128;

pub fn is_path(path: &str) -> bool {
    path.split('?').next() == Some(PATH)
}

pub fn is_command(method: &str) -> bool {
    METHODS.contains(&method)
}

fn error(code: &str, message: impl Into<String>, details: Value) -> UserInputExecutionError {
    UserInputExecutionError {
        stage: "route".into(),
        code: code.into(),
        message: message.into(),
        retryable: matches!(code, "session_offline" | "owner_notify_unavailable" | "app_server_unavailable"),
        details,
        outcome_unknown: false,
    }
}

fn owner_error(value: OwnerError) -> UserInputExecutionError {
    error(value.code, value.message, json!({}))
}

fn unavailable(e: anyhow::Error) -> UserInputExecutionError {
    error("owner_notify_unavailable", format!("owner notify store: {e:#}"), json!({}))
}

/// Keep the command verbatim and on its own line, including embedded newlines.
pub fn grant_text(block: &SafetyBlock) -> String {
    let minutes = (block.grant_seconds / 60).max(1);
    let deadline = match &block.hard_expires_at {
        Some(at) => format!(" of reading this notice and no later than {at}"),
        None => String::new(),
    };
    let mut header = format!("[safety_grant_once] The owner approved this command for one use within {minutes} minutes{deadline}.");
    if let Some(cwd) = &block.hook_cwd {
        let directory = format!("\nRetry from the recorded working directory: {}.", json!(cwd));
        if header.len() + directory.len() + 1 + block.command.len() <= 65536 {
            header.push_str(&directory);
        }
    }
    if header.len() + 1 + block.command.len() > 65536 {
        // Near the existing alarm byte limit, preserve the full authorized command.
        return match &block.hard_expires_at {
            Some(at) => format!("[safety_grant_once] Owner approved once: {minutes}m from read, by {at}\n{}", block.command),
            None => format!("[safety_grant_once] Owner approved once: {minutes}m\n{}", block.command),
        };
    }
    format!("{header}\n{}", block.command)
}

fn grant_data(block: &SafetyBlock) -> Option<Value> {
    let mut view = StructuredView {
        schema: alarms::ALARM_VIEW_SCHEMA.into(),
        data: json!({
            "kind": "safetyGrant", "code": "safety_grant_once", "blockId": block.block_id,
            "sourceName": alarms::ALARM_SYSTEM_SENDER,
            "grantSeconds": block.grant_seconds, "validMinutes": (block.grant_seconds / 60).max(1),
            "startsOnRead": block.hard_expires_at.is_some(), "hardExpiresAt": block.hard_expires_at,
            "command": "", "commandTruncated": true,
        }),
    };
    if let Some(cwd) = &block.hook_cwd {
        let base = view.canonical_json().ok()?.len();
        let (directory, truncated) = crate::agent_bus::projection::fit_json_string(cwd, 4096usize.min(16384usize.saturating_sub(base + 32)));
        if !truncated {
            view.data["hookCwd"] = json!(directory);
        }
    }
    let base = view.canonical_json().ok()?.len();
    let (command, truncated) = crate::agent_bus::projection::fit_json_string(&block.command, 16384usize.saturating_sub(base));
    view.data["command"] = json!(command);
    if !truncated {
        view.data.as_object_mut()?.remove("commandTruncated");
    }
    Some(view.data)
}

/// Only called after durable alarm authentication. Never infer approval from text.
pub fn grant_view(alarm: &Alarm) -> Option<StructuredView> {
    if alarm.owner != alarms::APPROVAL_NOTICE_OWNER {
        return None;
    }
    let data = alarm.system_notice_data.as_ref()?;
    let key = alarms::safety_notice_key(data["blockId"].as_str()?);
    if data["kind"] != "safetyGrant" || data["code"] != "safety_grant_once"
        || alarm.alarm_id != key || alarm.message_id != alarms::safety_notice_message_id(&alarm.to, &key) {
        return None;
    }
    let view = StructuredView { schema: alarms::ALARM_VIEW_SCHEMA.into(), data: data.clone() };
    view.canonical_json().ok()?;
    Some(view)
}

/// Used only for exact comparison with an existing pre-upgrade alarm.
fn legacy_grant_text(block: &SafetyBlock) -> String {
    let minutes = (block.grant_seconds / 60).max(1);
    if block.hard_expires_at.is_some() {
        format!("主人已批准一次：{}（读到后 {minutes} 分钟内有效，且不晚于 {}；仅此一次）", block.command, block.hard_expires_at.as_deref().unwrap())
    } else { format!("主人已批准一次：{}（{minutes} 分钟内有效，仅此一次）", block.command) }
}

/// A block as the runtime reports it (`block` of the notification or the
/// method result). `runtime` names the runtime family.
pub fn block_from_wire(runtime: &str, value: &Value) -> Option<SafetyBlock> {
    let text = |key: &str| value.get(key).and_then(Value::as_str).map(str::to_string);
    let block_id = text("blockId").filter(|id| !id.is_empty() && id.len() <= MAX_BLOCK_ID)?;
    let stale_reason = value.get("staleReason").and_then(|reason| serde_json::from_value(reason.clone()).ok());
    let stale_at = text("staleAt").filter(|at| crate::asks::parse_time(at).is_some());
    let (stale_reason, stale_at) = if stale_reason.is_some() && stale_at.is_some() {
        (stale_reason, stale_at)
    } else {
        (None, None)
    };
    Some(SafetyBlock {
        block_id,
        runtime: runtime.to_string(),
        thread_id: text("threadId")?,
        turn_id: text("turnId"),
        item_id: text("itemId"),
        tool_name: text("toolName")?,
        tool_input: value.get("toolInput").cloned().unwrap_or(Value::Null),
        hook_cwd: text("hookCwd"),
        command: text("command")?,
        reason: text("reason").unwrap_or_default(),
        state: text("state").filter(|state| {
            matches!(state.as_str(), "blocked" | "granted" | "used" | "dismissed" | "expired")
        })?,
        blocked_at: text("blockedAt").unwrap_or_default(),
        decided_at: text("decidedAt"),
        expires_at: text("expiresAt"),
        used_at: text("usedAt"),
        grant_seconds: value.get("grantSeconds").and_then(Value::as_u64).unwrap_or(1800),
        notice_input_id: text("noticeInputId"), notice_read_at: text("noticeReadAt"), hard_expires_at: text("hardExpiresAt"),
        stale_at, stale_reason,
    })
}

/// Fold one runtime notification into the store. Returns whether anything
/// changed (a notice was queued).
#[allow(clippy::too_many_arguments)]
pub fn apply_notification(
    state: &mut OwnerNotifyState,
    agent_id: &str,
    agent_name: Option<String>,
    project: Option<Option<&str>>,
    method: &str,
    params: &Value,
    settings: &OwnerNotifySettings,
    evaluator: &Evaluator,
    now: DateTime<Utc>,
) -> bool {
    let Some(block) = params.get("block").and_then(|block| block_from_wire("claude", block)) else {
        return false;
    };
    match method {
        BLOCKED_NOTIFICATION => {
            let created = state.record_safety_block(agent_id, agent_name, block, settings, evaluator, project, now).1;
            if created {
                state.refresh_safety_blocks(evaluator, now, true);
            }
            created
        }
        UPDATED_NOTIFICATION => {
            let Some(previous) = state.safety_record(agent_id, &block.block_id) else {
                return false;
            };
            // A local owner dismissal is final for this block occurrence. A
            // late observer snapshot must not resurrect the same open block.
            if previous.safety_block.as_ref().is_some_and(|old| old.state == "dismissed") {
                return false;
            }
            state.update_safety_block(agent_id, block, now).map(|(_, changed)| changed).unwrap_or(false)
        }
        _ => false,
    }
}

/// Fold a runtime's block list (`thread/safetyCheck/list`, newest first)
/// into the store: an unknown block that is still `blocked` is recorded,
/// a known one takes the runtime's state. Returns whether anything changed.
#[allow(clippy::too_many_arguments)]
pub fn apply_snapshot(
    state: &mut OwnerNotifyState,
    agent_id: &str,
    agent_name: Option<String>,
    thread_id: &str,
    blocks: &[Value],
    settings: &OwnerNotifySettings,
    evaluator: &Evaluator,
    now: DateTime<Utc>,
) -> bool {
    let mut changed = false;
    for block in blocks.iter().rev() {
        let Some(parsed) = block_from_wire("claude", block).filter(|b| b.thread_id == thread_id) else {
            continue;
        };
        let known = state.safety_record(agent_id, &parsed.block_id).is_some();
        let method = if known { UPDATED_NOTIFICATION } else if parsed.is_open() { BLOCKED_NOTIFICATION } else { continue };
        changed |= apply_notification(state, agent_id, agent_name.clone(), None, method,
            &json!({ "threadId": thread_id, "block": block }), settings, evaluator, now);
    }
    changed
}

/// After an observer (re)connects: blocks the runtime reported while no
/// cutex process was connected still reach the owner.
pub fn reconcile(cutex_session_id: &str, thread_id: &str) {
    if cfg!(test) {
        return;
    }
    let blocks = match crate::runtime::claude::safety_blocks(cutex_session_id) {
        Ok(blocks) if !blocks.is_empty() => blocks,
        Ok(_) => return,
        Err(error) => {
            eprintln!("safety checks: could not list blocks of {cutex_session_id}: {error:#}");
            return;
        }
    };
    let Ok(store) = OwnerNotifyStore::open_default() else {
        return;
    };
    let agent_name = agent_name(cutex_session_id);
    let (settings, evaluator) = Evaluator::current_with_owner();
    match store.edit_safety(cutex_session_id, &blocks.iter().filter_map(|b| b.get("blockId").and_then(Value::as_str).map(str::to_string)).collect::<Vec<_>>(), |state| apply_snapshot(state, cutex_session_id, agent_name, thread_id, &blocks, &settings, &evaluator, Utc::now())) {
        Ok(true) if crate::app_server::single_writer::owner_role() => super::owner_notify::publish_pending_notices(&store),
        Ok(_) => {}
        Err(error) => eprintln!("safety checks: could not reconcile {cutex_session_id}: {error:#}"),
    }
}

fn agent_name(cutex_session_id: &str) -> Option<String> {
    crate::session::store::with_cutex_session_store(|sessions| {
        sessions.sessions.get(cutex_session_id).and_then(|record| {
            record.display_name_override.clone().or_else(|| record.display_name_hint.clone())
        })
    })
    .ok()
    .flatten()
}

/// Runtime observer hook (any process observing a Claude adapter). The
/// management process publishes the events at once; another process leaves
/// them queued for management's next tick (as the `owner_notify` tool does).
pub fn on_runtime_notification(cutex_session_id: &str, thread_id: &str, method: &str, params: &Value) {
    if cfg!(test) || !matches!(method, BLOCKED_NOTIFICATION | UPDATED_NOTIFICATION) {
        return;
    }
    if params.get("threadId").and_then(Value::as_str) != Some(thread_id) {
        return;
    }
    if params.pointer("/block/threadId").and_then(Value::as_str) != Some(thread_id) {
        return;
    }
    let Ok(store) = OwnerNotifyStore::open_default() else {
        return;
    };
    let agent_name = agent_name(cutex_session_id);
    let (settings, evaluator) = Evaluator::current_with_owner();
    let changed = store.edit_safety(cutex_session_id, &params.get("block").and_then(|b| b.get("blockId")).and_then(Value::as_str).map(str::to_string).into_iter().collect::<Vec<_>>(), |state| {
        apply_notification(state, cutex_session_id, agent_name, None, method, params, &settings, &evaluator, Utc::now())
    });
    match changed {
        Ok(true) if crate::app_server::single_writer::owner_role() => super::owner_notify::publish_pending_notices(&store),
        Ok(_) => {}
        Err(error) => eprintln!("safety checks: could not record {method} for {cutex_session_id}: {error:#}"),
    }
}

fn refresh_open(store: &OwnerNotifyStore, deduplicate: bool) -> anyhow::Result<bool> {
    // Do not apply default delivery when a saved configuration is temporarily unreadable.
    let config = crate::config::store::load_codez_config_checked()?;
    let owner = config.owner_notify.effective();
    let evaluator = Evaluator::new(crate::notification_levels::registry(), &config.notification_levels, &owner);
    let predicate = if deduplicate { "safety_id IS NOT NULL" } else { "safety_id IS NOT NULL AND safety_open=1" };
    store.edit_selected(predicate, &[], None, |state| state.refresh_safety_blocks(&evaluator, Utc::now(), deduplicate))
}

/// Immediately recalculate open records after a notification settings write.
pub(super) fn refresh_open_current() {
    if cfg!(test) { return; }
    let result = OwnerNotifyStore::open_default().and_then(|store| {
        if refresh_open(&store, false)? {
            super::owner_notify::publish_pending_notices(&store);
        }
        Ok(())
    });
    if let Err(error) = result {
        eprintln!("safety checks: could not apply notification settings: {error:#}");
    }
}

/// First pass backfills old duplicates and age. Later passes catch timed expiry
/// and direct config edits even while every agent is offline.
pub(super) fn maintain(store: &OwnerNotifyStore) {
    static LAST: std::sync::Mutex<Option<std::time::Instant>> = std::sync::Mutex::new(None);
    let Ok(mut last) = LAST.try_lock() else { return };
    if last.is_some_and(|at| at.elapsed() < std::time::Duration::from_secs(60)) {
        return;
    }
    match refresh_open(store, last.is_none()) {
        Ok(_) => *last = Some(std::time::Instant::now()),
        Err(error) => eprintln!("safety checks: stale notification maintenance: {error:#}"),
    }
}

/// `GET /v2/safety-checks`.
pub fn handle(stream: &mut TcpStream, request: &SimpleHttpRequest) -> anyhow::Result<()> {
    if request.method != "GET" {
        return super::server::write_v2_error(stream, 405, "Method Not Allowed", "method_not_allowed",
            "use GET for /v2/safety-checks; decide with cutex/safetyCheck/grant|dismiss", false, json!({}));
    }
    let bad = |stream: &mut TcpStream, message: &str| {
        super::server::write_v2_error(stream, 400, "Bad Request", "invalid_request", message, false, json!({}))
    };
    let filter = crate::http::query::query_value(&request.path, "state").unwrap_or_else(|| "open".into());
    if !matches!(filter.as_str(), "open" | "all") {
        return bad(stream, "state: open or all");
    }
    let limit = match crate::http::query::query_value(&request.path, "limit") {
        None => DEFAULT_LIMIT,
        Some(text) => match text.parse::<usize>() {
            Ok(limit) if (1..=MAX_LIMIT).contains(&limit) => limit,
            _ => return bad(stream, "limit: 1-500"),
        },
    };
    let agent = crate::http::query::query_value(&request.path, "agentId").filter(|id| !id.is_empty());
    let cursor=crate::http::query::query_value(&request.path,"cursor");
    match OwnerNotifyStore::open_default().and_then(|store| store.notification_page(&filter, agent.as_deref(), true, cursor.as_deref(), crate::store::PageBudget {max_rows:limit,max_bytes:256*1024})) {
        Ok((blocks,next)) => {let mut response=json!({"blocks":blocks});
            if let Some(next)=next {response["nextCursor"]=json!(next);}
            write_json_response(stream, 200, "OK", &response)},
        Err(error) => super::owner_notify::page_error(stream,&error),
    }
}

/// Notices with a safety block, newest first.
pub fn list(state: &OwnerNotifyState, filter: &str, agent: Option<&str>, limit: usize) -> Vec<OwnerNotification> {
    state
        .list("all", agent, usize::MAX)
        .into_iter()
        .filter(|record| record.safety_block.as_ref().is_some_and(|block| filter == "all" || block.is_open()))
        .take(limit)
        .collect()
}

fn block_id(params: &Value) -> Result<String, UserInputExecutionError> {
    let object = params
        .as_object()
        .ok_or_else(|| super::server::invalid_user_input_error("params must be an object"))?;
    if let Some(key) = object.keys().find(|key| key.as_str() != "blockId") {
        return Err(super::server::invalid_user_input_error(&format!("unsupported field: {key}")));
    }
    object
        .get("blockId")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty() && id.len() <= MAX_BLOCK_ID)
        .map(str::to_string)
        .ok_or_else(|| super::server::invalid_user_input_error("blockId is required"))
}

/// Why the runtime call failed, for [`dispatch_with`].
#[derive(Debug)]
pub enum RuntimeCallError {
    Offline,
    Unsupported,
    Refused { code: String, message: String, data: Value },
    Failed(String),
}

fn runtime_call(cutex_session_id: &str, block: &SafetyBlock, method: &str, params: Value) -> Result<Value, RuntimeCallError> {
    let lane = if method == RUNTIME_GRANT {
        Some(super::session_coordination::session_lane(cutex_session_id)
            .map_err(|error| RuntimeCallError::Failed(format!("{error:#}")))?)
    } else { None };
    // Recheck lifecycle after admission, and retain that occurrence's lane
    // through the runtime decision. Never grant into a retired replacement.
    let _reservation = lane.as_ref().map(|lane| grant_reservation(lane)).transpose()
        .map_err(|error| RuntimeCallError::Failed(format!("{error:#}")))?;
    if method == RUNTIME_GRANT {
        let record = crate::session::store::shared_session_row(cutex_session_id)
            .map_err(|error| RuntimeCallError::Failed(format!("{error:#}")))?;
        grantable(record.as_deref())?;
    }
    if block.runtime != "claude" {
        return Err(RuntimeCallError::Unsupported);
    }
    use crate::runtime::claude::SafetyDecisionError as E;
    crate::runtime::claude::safety_check_decision(cutex_session_id, method, params).map_err(|error| match error {
        E::Offline => RuntimeCallError::Offline,
        E::Unsupported => RuntimeCallError::Unsupported,
        E::Refused { code, message, data } => RuntimeCallError::Refused { code, message, data },
        E::Failed(error) => RuntimeCallError::Failed(format!("{error:#}")),
    })
}

fn grant_reservation(
    lane: &super::session_coordination::OperationLane,
) -> Result<super::session_coordination::OperationReservation<'_>, super::session_coordination::ReservationError> {
    // The ordinary owner mutation route already owns this exact session lane.
    // Nest its capability; try_lock deliberately does not support nesting.
    if lane.held_by_current_thread() { lane.reserve() } else { lane.try_lock() }
}

fn grantable(record: Option<&crate::session::model::CutexSessionRecord>) -> Result<(), RuntimeCallError> {
    if record.is_none_or(|record| record.is_retired()) {
        return Err(RuntimeCallError::Refused {
            code: "runtime_gone".into(),
            message: "the agent was retired or deleted; a new grant cannot be delivered".into(),
            data: json!({"code":"runtime_gone"}),
        });
    }
    Ok(())
}

/// Owner-only notice disposal. It needs no session record or running adapter.
/// The direct route provides its usual action receipt/idempotency envelope.
pub fn dismiss_owner_notification(
    owner: Option<HumanManagementPrincipal>,
    notification_id: &str,
) -> Result<Value, UserInputExecutionError> {
    if owner.is_none() {
        return Err(error("cutex_method_denied", "safety check decisions are the owner's", json!({})));
    }
    let store = OwnerNotifyStore::open_default().map_err(unavailable)?;
    let result = dismiss_notification_with(&store, notification_id, Utc::now())?;
    super::owner_notify::publish_pending_notices(&store);
    Ok(result)
}

fn dismiss_notification_with(
    store: &OwnerNotifyStore,
    notification_id: &str,
    now: DateTime<Utc>,
) -> Result<Value, UserInputExecutionError> {
    store.edit_record(notification_id, |state| {
        let record = state.notifications.get(notification_id).cloned()
            .ok_or_else(|| error("safety_block_not_found", "safety notification not found", json!({})))?;
        let mut block = record.safety_block.clone()
            .ok_or_else(|| error("safety_block_not_found", "notification is not a safety block", json!({})))?;
        if block.state == "dismissed" {
            return Ok(json!({"notification":record,"block":block}));
        }
        if !block.is_open() {
            return Err(error("safety_block_closed", "safety block was already decided", json!({"notification":record})));
        }
        block.state = "dismissed".into();
        block.decided_at = Some(crate::asks::now_rfc3339(now));
        let notification = state.update_safety_block(&record.agent_id, block.clone(), now)
            .map_err(owner_error)?.0;
        Ok(json!({"notification":notification,"block":block}))
    }).map_err(unavailable)?
}

/// Session cutex methods (`cutex/safetyCheck/*`).
pub(super) fn dispatch(
    _event_repository: &super::repository::EventRepository,
    _context: ManagementRequestContext,
    owner: Option<HumanManagementPrincipal>,
    cutex_session_id: &str,
    session: &Value,
    request: &ValidatedCutexRequest,
) -> Result<Value, UserInputExecutionError> {
    let store = OwnerNotifyStore::open_default().map_err(unavailable)?;
    dispatch_with(
        owner.is_some(),
        &store,
        cutex_session_id,
        session,
        request,
        |block, method, params| runtime_call(cutex_session_id, block, method, params),
        |block| {
            let alarm = alarms::set_safety_notice(
                &block.block_id, cutex_session_id, &grant_text(block), grant_data(block).as_ref(), &legacy_grant_text(block))
                .map_err(|e| error("approval_notice_unavailable", format!("{e:#}"), json!({})))?;
            Ok(json!({"inputId":alarm.message_id,"messageId":alarm.message_id}))
        },
    )
}

pub(super) fn dispatch_with(
    root: bool,
    store: &OwnerNotifyStore,
    cutex_session_id: &str,
    // The session no longer decides the strategy (busy or idle: `auto`).
    _session: &Value,
    request: &ValidatedCutexRequest,
    call_runtime: impl FnOnce(&SafetyBlock, &str, Value) -> Result<Value, RuntimeCallError>,
    notice: impl FnOnce(&SafetyBlock) -> Result<Value, UserInputExecutionError>,
) -> Result<Value, UserInputExecutionError> {
    if !root {
        return Err(error("cutex_method_denied", "safety check decisions are the owner's (Management root credential)", json!({})));
    }
    let grant = match request.method.as_str() {
        GRANT_METHOD => true,
        DISMISS_METHOD => false,
        _ => return Err(super::server::invalid_user_input_error("unknown safety check method")),
    };
    let id = block_id(&request.params)?;
    let record = store
        .safety_record(cutex_session_id, &id)
        .map_err(unavailable)?
        .ok_or_else(|| error("safety_block_not_found", format!("no safety block {id} for this agent"), json!({ "blockId": id })))?;
    let current = record.safety_block.clone().expect("safety record has a block");
    if !current.is_open() {
        return Err(error("safety_block_closed", format!("safety block {id} was already {}", current.state),
            json!({ "notification": record })));
    }
    if grant && current.stale_reason.is_some_and(SafetyStaleReason::prevents_grant) {
        return Err(error("safety_block_stale", "a later attempt made this safety block stale", json!({ "notification": record })));
    }
    let now = Utc::now();
    let mut params = json!({ "threadId": current.thread_id, "blockId": id, "decidedBy": { "kind": "owner" } });
    if grant {
        params["noticeInputId"] = json!(crate::agent_bus::alarms::safety_notice_message_id(
            cutex_session_id, &crate::agent_bus::alarms::safety_notice_key(&id)));
    }
    let mut decided = match call_runtime(&current, if grant { RUNTIME_GRANT } else { RUNTIME_DISMISS }, params.clone()) {
        Ok(result) => result
            .get("block")
            .and_then(|block| block_from_wire(&current.runtime, block))
            .filter(|block| block.block_id == id && block.thread_id == current.thread_id)
            .ok_or_else(|| error("app_server_unavailable", "the runtime answered without the block", json!({})))?,
        Err(RuntimeCallError::Refused { code, message, data }) => {
            // Someone else decided first (the attached TUI): take the runtime's state.
            if let Some(block) = data.get("block").and_then(|block| block_from_wire(&current.runtime, block))
                .filter(|block| block.block_id == id && block.thread_id == current.thread_id) {
                let notification = store
                    .edit_record(&record.notification_id, |state| state.update_safety_block(cutex_session_id, block, now))
                    .map_err(unavailable)?
                    .map_err(owner_error)?
                    .0;
                super::owner_notify::publish_pending_notices(store);
                return Err(error(match code.as_str() {
                    "safety_block_closed" => "safety_block_closed",
                    "safety_block_stale" => "safety_block_stale",
                    _ => "runtime_refused",
                },
                    message, json!({ "notification": notification })));
            }
            return Err(error("runtime_refused", message, json!({ "runtimeCode": code })));
        }
        // Dismissing needs no runtime: the item just closes.
        Err(_) if !grant => SafetyBlock {
            state: "dismissed".into(),
            decided_at: Some(crate::asks::now_rfc3339(now)),
            ..current.clone()
        },
        Err(RuntimeCallError::Offline) => {
            return Err(error("session_offline", "the agent's runtime is not running; start the agent, then approve again",
                json!({ "blockId": id })));
        }
        Err(RuntimeCallError::Unsupported) => {
            return Err(error("safety_grants_unsupported",
                "this agent's runtime cannot take a one-time grant (update its Claude runtime)", json!({ "blockId": id })));
        }
        Err(RuntimeCallError::Failed(message)) => return Err(error("app_server_unavailable", message, json!({}))),
    };
    if grant && decided.notice_input_id.is_none() {
        decided.notice_input_id = params["noticeInputId"].as_str().map(str::to_string);
    }
    let notification = store
        .edit_record(&record.notification_id, |state| state.update_safety_block(cutex_session_id, decided.clone(), now))
        .map_err(unavailable)?
        .map_err(owner_error)?
        .0;
    let mut result = json!({ "notification": notification, "block": notification.safety_block });
    if grant {
        // An authenticated system notice can join an active Ask turn. The grant
        // stands even if queueing fails; never retry the runtime grant implicitly.
        match notice(&decided) {
            Ok(queued) => result["notice"] = queued,
            Err(failure) => result["noticeError"] = json!({"code":failure.code,"message":failure.message,"retryable":failure.retryable}),
        }
    }
    super::owner_notify::publish_pending_notices(store);
    Ok(result)
}

#[cfg(test)]
#[path = "safety_checks_tests.rs"]
mod tests;

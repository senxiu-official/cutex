//! Owner approvals for agent actions (root credential only).
//!
//! - `GET  /v2/approvals?state=pending|all` (default `pending`) →
//!   `{hostId, approvals: [ApprovalRecord]}`, newest first
//! - `POST /v2/approvals/{id}/approve` body `{note?, client?}` → `{approval}`
//! - `POST /v2/approvals/{id}/deny` body `{note?, client?}` → `{approval}`;
//!   404 `approval_not_found`, 409 `approval_not_pending` (`details.state`)
//! - `client` (`approval-decided-by`): what the deciding client says about
//!   itself (`app`, `version`, `device`, `surface`, `input`); stored with the
//!   connection kind as the record's `decidedBy` and logged as one
//!   `cutex-approval-decided` line, so a decision can be traced afterwards.
//!
//! New requests and decisions are published as `cutex/approvals/changed`
//! `{reason: requested|approved|denied|consumed|expired, approval}` on the
//! host event stream (`cutexSessionId` = [`super::services::HOST_EVENT_SESSION_ID`]).
//! The agent retries its call after a decision; see `crate::approvals`.
//!
//! Most approvals are requested in the Agent Bus process (services, agent
//! profiles), whose event appends never reach Management's live
//! subscribers. Management serve therefore watches the store
//! ([`start_watcher`], a bounded SQL change cursor every 2 s, capability
//! `approvals-live`) and publishes every change it did not publish itself.
//!
//! A tool call may hold for the decision (approval-wait,
//! `crate::approvals::gate_with_wait`): the watcher then also reports
//! `waiting` / `wait_ended` for a pending record, Management ends holds of a
//! turn that completed ([`on_turn_completed`]) and a decision made while a
//! hold is active gets no notice (the holding call returns it).
//!
//! After the owner approves or denies a request the agent has to retry
//! itself ([`crate::approvals::decision_needs_retry`]), the requester gets a
//! short cutex message through the alarm scheduler (`after_turn`, busy-aware;
//! capability `approval-decision-notice`).

use crate::platform::lock_accounting::checked_operation;
use std::collections::BTreeMap;
use std::net::TcpStream;
use std::path::Path;
use std::sync::Mutex;
use std::time::Duration;

use serde_json::{json, Value};

use crate::approvals::{ApprovalRecord, ApprovalState, ApprovalStore, DecideError};
use crate::http::server::{write_json_response, SimpleHttpRequest};

const WATCH_INTERVAL: Duration = Duration::from_secs(2);

pub const PATH: &str = "/v2/approvals";
pub const APPROVALS_CHANGED_EVENT: &str = "cutex/approvals/changed";
const MAX_NOTE_CHARS: usize = 1000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Decision {
    Approve,
    Deny,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Route {
    Collection,
    Decide(String, Decision),
}

pub fn parse_path(path: &str) -> Option<Route> {
    if path == PATH {
        return Some(Route::Collection);
    }
    let rest = path.strip_prefix("/v2/approvals/")?;
    let (id, action) = rest.split_once('/')?;
    let valid_id = id.starts_with("apr-")
        && id.len() <= 64
        && id.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'-');
    if !valid_id {
        return None;
    }
    let decision = match action {
        "approve" => Decision::Approve,
        "deny" => Decision::Deny,
        _ => return None,
    };
    Some(Route::Decide(id.to_string(), decision))
}

pub fn is_approvals_path(path: &str) -> bool {
    path == PATH || path.starts_with("/v2/approvals/")
}

/// Publish an approval change for clients. Best effort: the store is the
/// source of truth and `GET /v2/approvals` always reflects it. In
/// Management serve the watcher then skips this state (no second event).
pub fn publish_changed(record: &ApprovalRecord, reason: &str) {
    if let Ok(mut guard) = WATCH.lock() {
        if let Some(watch) = guard.as_mut() {
            watch.known.insert(record.approval_id.clone(), Seen::of(record));
            while watch.known.len() > 1024 {
                watch.known.pop_first();
            }
        }
    }
    append_changed(record, reason);
}

fn append_changed(record: &ApprovalRecord, reason: &str) {
    let Ok(repository) = super::repository::management_v2_repository() else {
        return;
    };
    if let Err(error) = super::server::append_cutex_event(
        repository,
        super::services::HOST_EVENT_SESSION_ID,
        super::model::EventCorrelation::default(),
        APPROVALS_CHANGED_EVENT,
        json!({ "reason": reason, "approval": record }),
    ) {
        eprintln!("approvals: could not publish event: {error:#}");
    }
}

#[derive(Default)]
struct Watch {
    store: Option<ApprovalStore>,
    cursor: Option<crate::store::ChangeCursor>,
    resyncing: bool,
    resync_page: Option<String>,
    // Only local publications awaiting the next SQL page, never history.
    known: BTreeMap<String, Seen>,
    orphans: Vec<(i64, ApprovalRecord)>,
}

/// `None` outside Management serve (the Agent Bus, the CLI, tests): then
/// [`publish_changed`] only appends.
static WATCH: Mutex<Option<Watch>> = Mutex::new(None);

use crate::approvals::ApprovalSeen as Seen;

fn reason_of(state: ApprovalState) -> &'static str {
    match state {
        ApprovalState::Pending => "requested",
        ApprovalState::Approved => "approved",
        ApprovalState::Denied => "denied",
        ApprovalState::Consumed => "consumed",
        ApprovalState::Expired => "expired",
    }
}

/// A hold this far past its end without ending counts as orphaned.
const ORPHAN_GRACE_SECS: i64 = 30;

fn step(watch: &mut Watch, path: &Path, _force: bool) -> anyhow::Result<Vec<(ApprovalRecord, &'static str)>> {
    if watch.store.as_ref().is_none_or(|store| store.path() != path) {
        watch.store = Some(ApprovalStore::at(path));
        watch.cursor = None;
        watch.resyncing = false;
        watch.resync_page = None;
        watch.known.clear();
    }
    let store = watch.store.as_ref().expect("watch store initialized").clone();
    let observed = store.observe(watch.cursor.as_ref());
    let (cursor, records) = match observed {
        Ok(page) => page,
        Err(error) if matches!(error.downcast_ref::<crate::store::StoreError>(), Some(crate::store::StoreError::Resync(_))) => {
            watch.known.clear();
            watch.resyncing = true;
            watch.resync_page = None;
            store.observe(None)?
        }
        Err(error) => return Err(error),
    };
    let mut changes = Vec::new();
    for (key, record, previous) in records {
        let Some(record)=record else {watch.known.remove(&key);continue;};
        let seen = Seen::of(&record);
        if watch.known.get(&record.approval_id) == Some(&seen) || previous.as_ref() == Some(&seen) {
            continue;
        }
        let reason = match previous {
            Some(previous) if previous.state == seen.state => {
                if record.state != ApprovalState::Pending { continue; }
                if record.wait.as_ref().is_some_and(|w| w.end.is_none()) { "waiting" } else { "wait_ended" }
            }
            _ => reason_of(record.state),
        };
        watch.known.insert(record.approval_id.clone(),seen);
        while watch.known.len()>1024 {watch.known.pop_first();}
        changes.push((record, reason));
    }
    watch.cursor = Some(cursor);
    if watch.resyncing {
        // One budgeted resource reconciliation page per tick. These are UI
        // state hints; they never replay an action or start an agent turn.
        let (rows,next)=store.list_page(true,watch.resync_page.as_deref(),crate::store::PageBudget{max_rows:100,max_bytes:256*1024},chrono::Utc::now())?;
        for record in rows {
            let seen=Seen::of(&record);
            if watch.known.get(&record.approval_id)!=Some(&seen) {
                let reason=reason_of(record.state);
                watch.known.insert(record.approval_id.clone(),seen);
                changes.push((record,reason));
            }
        }
        while watch.known.len()>1024 {watch.known.pop_first();}
        watch.resyncing=next.is_some();watch.resync_page=next;
    }
    watch.orphans.extend(store.claim_orphans(chrono::Utc::now()-chrono::Duration::seconds(ORPHAN_GRACE_SECS))?);
    Ok(changes)
}

fn poll(force: bool) -> anyhow::Result<()> {
    let path = crate::approvals::store_path()?;
    let (changes, orphans) = {
        let mut guard = WATCH.lock().unwrap_or_else(|e| e.into_inner());
        let watch = guard.get_or_insert_with(Watch::default);
        let changes = step(watch, &path, force)?;
        (changes, std::mem::take(&mut watch.orphans))
    };
    for (record, reason) in changes {
        append_changed(&record, reason);
    }
    let store = ApprovalStore::open_default()?;
    for (id, record) in orphans {
        let result = try_queue_decision_notice(&record);
        store.finish_orphan(id, result.is_ok())?;
        if let Err(error) = result { eprintln!("approvals: orphan notice could not be queued: {error:#}"); }
    }
    Ok(())
}

/// Management serve: watch the approval store for `cutex/approvals/changed`
/// (requests of the Agent Bus process, consumption by a retried call).
pub fn start_watcher() -> anyhow::Result<()> {
    // Prime now, so a change right after start is reported.
    if let Err(error) = poll(false) {
        eprintln!("approvals watcher: {error:#}");
    }
    std::thread::Builder::new()
        .name("cutex-approvals-watch".into())
        .spawn(|| {
            let mut failing = false;
            loop {
                checked_operation!(RetrySleep, std::thread::sleep(WATCH_INTERVAL));
                match poll(false) {
                    Ok(()) => failing = false,
                    Err(error) => {
                        if !failing {
                            eprintln!("approvals watcher: {error:#}");
                        }
                        failing = true;
                    }
                }
            }
        })?;
    Ok(())
}

/// Management, `turn/completed` of a session's thread: holds of that turn
/// end (approval-wait), so a later approval is not used by a call whose
/// turn the agent no longer sees (Codex does not cancel MCP calls on an
/// interrupt). The watcher publishes the change. Best effort.
pub fn on_turn_completed(cutex_session_id: &str, params: &Value) {
    let thread = params.get("threadId").and_then(Value::as_str);
    let turn = params.pointer("/turn/id").and_then(Value::as_str);
    let result = ApprovalStore::open_default().and_then(|store| {
        store.end_waits_for_turn(cutex_session_id, thread, turn, chrono::Utc::now())
    });
    if let Err(error) = result {
        eprintln!("approvals: could not end holds of {cutex_session_id}: {error:#}");
    }
}

/// The message the requester gets after the owner's decision (None when
/// the agent does not retry itself or the requester is not a local agent).
pub fn decision_notice(record: &ApprovalRecord) -> Option<String> {
    decision_content(record).map(|(message, _)| message)
}

fn decision_content(record: &ApprovalRecord) -> Option<(String, Value)> {
    if !crate::approvals::decision_needs_retry(record.kind)
        || !crate::agent_bus::routing::is_full_durable_cutex_session_id(&record.requester_cutex_session_id)
    {
        return None;
    }
    let summary: String = record.summary.chars().take(300).collect();
    let same_action = record.state == ApprovalState::Approved
        && matches!(record.kind, crate::approvals::ApprovalKind::AgentProfile
            | crate::approvals::ApprovalKind::PersonalAssistantPermanentDelete);
    let note = record.note.as_deref().filter(|_| record.state == ApprovalState::Denied)
        .map(|s| s.chars().take(500).collect::<String>());
    let message = match record.state {
        ApprovalState::Approved => Some(format!(
            "[cutex approvals] The owner approved {} ({summary}). Retry the same tool call now with the same arguments{}; it proceeds once. The approval lapses after 24 h.",
            record.approval_id,
            if same_action { " and the same action_id" } else { "" },
        )),
        ApprovalState::Denied => Some(format!(
            "[cutex approvals] The owner denied {} ({summary}).{} Do not retry the same call; choose another way or ask the owner.",
            record.approval_id,
            note.as_deref()
                .map(|note| format!(" Owner's note: {note}"))
                .unwrap_or_default(),
        )),
        _ => None,
    }?;
    Some((message, json!({
        "kind":"approvalDecision", "code":"approval_decision", "state":reason_of(record.state),
        "approvalId":record.approval_id, "summary":summary, "note":note, "sameActionId":same_action,
    })))
}

/// Queue [`decision_notice`] for the requester. Best effort: the decision
/// stands and `GET /v2/approvals` shows it even if the notice fails. Also
/// called by the Agent Bus when a holding call could not deliver a decision
/// made during its hold (approval-wait). Notice ids are per approval and
/// decision, so a second queue of the same notice is a no-op.
pub fn queue_decision_notice(record: &ApprovalRecord) {
    if let Err(error) = try_queue_decision_notice(record) {
        eprintln!("approvals: decision notice for {} not queued: {error:#}", record.approval_id);
    }
}

fn try_queue_decision_notice(record: &ApprovalRecord) -> anyhow::Result<()> {
    let Some((message, data)) = decision_content(record) else { return Ok(()); };
    let notice_id = format!("{}:{}", record.approval_id, reason_of(record.state));
    crate::agent_bus::alarms::set_system_notice_with_data(
        crate::agent_bus::alarms::APPROVAL_NOTICE_OWNER, &notice_id, &record.requester_cutex_session_id, &message, Some(&data),
    ).map(|_| ())
}

/// Client facts a decision may carry (`approval-decided-by`): `{app, version,
/// device, surface, input}`, each a short single-line string.
const CLIENT_FIELDS: &[&str] = &["app", "version", "device", "surface", "input"];
const MAX_CLIENT_FIELD_CHARS: usize = 80;

/// Decision body `{note?, client?}`.
#[derive(Debug, Default, PartialEq, Eq)]
struct DecisionBody {
    note: Option<String>,
    client: BTreeMap<String, String>,
}

fn parse_decision_body(body: &[u8]) -> Result<DecisionBody, String> {
    if body.iter().all(u8::is_ascii_whitespace) {
        return Ok(DecisionBody::default());
    }
    let value: Value =
        serde_json::from_slice(body).map_err(|error| format!("JSON object body required: {error}"))?;
    parse_decision_fields(&value)
}

fn parse_project_creation_decision(
    body: &[u8],
) -> Result<(DecisionBody, crate::personal_assistants::project_admin::creation::OwnerSelection), String> {
    let mut value: Value =
        serde_json::from_slice(body).map_err(|error| format!("JSON object body required: {error}"))?;
    let choice = value.as_object_mut().ok_or("JSON object body required")?
        .remove("projectCreation").ok_or("projectCreation decision required")?;
    let common = parse_decision_fields(&value)?;
    let choice: crate::personal_assistants::project_admin::creation::OwnerSelection =
        serde_json::from_value(choice).map_err(|error| error.to_string())?;
    choice.validate().map_err(|error| error.to_string())?;
    Ok((common, choice))
}

fn parse_decision_fields(value: &Value) -> Result<DecisionBody, String> {
    let object = value.as_object().ok_or("JSON object body required")?;
    if let Some(key) = object.keys().find(|key| *key != "note" && *key != "client") {
        return Err(format!("unsupported field: {key}"));
    }
    let note = match object.get("note") {
        None | Some(Value::Null) => None,
        Some(Value::String(note)) => {
            let note = note.trim();
            if note.chars().count() > MAX_NOTE_CHARS
                || note.chars().any(|c| c.is_control() && c != '\n')
            {
                return Err(format!("note: at most {MAX_NOTE_CHARS} characters"));
            }
            (!note.is_empty()).then(|| note.to_string())
        }
        Some(_) => return Err("note: must be a string or null".into()),
    };
    let mut client = BTreeMap::new();
    match object.get("client") {
        None | Some(Value::Null) => {}
        Some(Value::Object(fields)) => {
            for (key, value) in fields {
                if !CLIENT_FIELDS.contains(&key.as_str()) {
                    return Err(format!("client: unsupported field {key}"));
                }
                let Value::String(text) = value else {
                    return Err(format!("client.{key}: must be a string"));
                };
                let text = text.trim();
                if text.chars().count() > MAX_CLIENT_FIELD_CHARS || text.chars().any(char::is_control) {
                    return Err(format!("client.{key}: one line, at most {MAX_CLIENT_FIELD_CHARS} characters"));
                }
                if !text.is_empty() {
                    client.insert(key.clone(), text.to_string());
                }
            }
        }
        Some(_) => return Err("client: must be an object or null".into()),
    }
    Ok(DecisionBody { note, client })
}

/// The decider of a request on this connection: the owner (root credential,
/// checked by the server before [`handle`]) plus how it connected.
fn decider(client: BTreeMap<String, String>) -> crate::approvals::ApprovalDecider {
    let connection = crate::management::listeners::current_connection();
    let remote = connection.as_ref().is_some_and(|info| info.remote);
    crate::approvals::ApprovalDecider {
        by: "owner".into(),
        connection: connection.as_ref().map(|_| if crate::management::relay::current_peer().is_some() {"relay"} else if remote { "remote" } else { "loopback" }.to_string()),
        peer: if crate::management::relay::current_peer().is_some() {Some("relay".into())} else {connection.filter(|info| info.remote).map(|info| info.peer.ip().to_string())},
        client,
    }
}

fn complete_pa_reset(stream: &mut TcpStream, card: &ApprovalRecord) -> anyhow::Result<()> {
    match crate::personal_assistants::profile_access::consume_approved(card) {
        Ok(result) => {
            queue_decision_notice(card);
            write_json_response(stream,200,"OK",&json!({"approval":card,"resetCreditResult":result}))
        }
        Err(error) => {
            let (status, code) = crate::personal_assistants::error_status(&error);
            super::server::write_v2_error(stream,status,super::server::http_reason_for(status),code,
                crate::personal_assistants::error_message(code),
                matches!(code, "reset_credit_consume_in_progress" | "reset_credit_consume_unverified"),json!({"approvalId":card.approval_id}))
        }
    }
}

// A pre-268 route rejection could leave a real approval without an ask.
// An unavailable store is not evidence that the delegation is missing.
fn delivery_exists(store: &crate::asks::store::AskStore, card: &ApprovalRecord) -> anyhow::Result<bool> {
    let Some(id) = card.details.get("askId").and_then(Value::as_str) else { return Ok(false) };
    Ok(store.lookup_ask(id)?.is_some())
}

pub fn handle(
    stream: &mut TcpStream,
    request: &SimpleHttpRequest,
    context: crate::management::server::ManagementRequestContext,
) -> anyhow::Result<()> {
    let path = request.path.split('?').next().unwrap_or(&request.path);
    let store = match ApprovalStore::open_default() {
        Ok(store) => store,
        Err(error) => return unavailable(stream, &error),
    };
    let now = chrono::Utc::now();
    match (request.method.as_str(), parse_path(path)) {
        ("GET", Some(Route::Collection)) => {
            let include_decided = match crate::http::query::query_value(&request.path, "state")
                .as_deref()
            {
                None | Some("pending") => false,
                Some("all") => true,
                Some(_) => {
                    return super::server::write_v2_error(
                        stream,
                        400,
                        "Bad Request",
                        "invalid_request",
                        "state must be pending or all",
                        false,
                        json!({}),
                    )
                }
            };
            let cursor = crate::http::query::query_value(&request.path, "cursor");
            let limit = crate::http::query::query_value(&request.path, "limit");
            let page = if cursor.is_some() || limit.is_some() {
                let limit = match limit.as_deref().unwrap_or("100").parse::<usize>() {
                    Ok(limit) if (1..=500).contains(&limit) => limit,
                    _ => return super::server::write_v2_error(stream,400,"Bad Request","invalid_request","limit: 1-500",false,json!({})),
                };
                store.list_page(include_decided,cursor.as_deref(),crate::store::PageBudget{max_rows:limit,max_bytes:256*1024},now)
            } else {
                store.list(include_decided,now).map(|rows|(rows,None))
            };
            match page {
                Ok((approvals,next)) => write_json_response(
                    stream,
                    200,
                    "OK",
                    &json!({
                        "hostId": crate::platform::host::current_host_name(),
                        "approvals": approvals,
                        "nextCursor": next,
                    }),
                ),
                Err(error) => page_error(stream, &error),
            }
        }
        ("POST", Some(Route::Decide(id, decision))) => {
            let mut standalone = None;
            if let Some(card)=store.get(&id,now)? {
                use crate::approvals::ApprovalKind;
                if card.kind == ApprovalKind::AskDelivery && decision == Decision::Approve {
                    match crate::asks::store::AskStore::open_default().and_then(|asks| delivery_exists(&asks, &card)) {
                        Ok(true) => {}
                        Ok(false) => return super::server::write_v2_error(stream,409,"Conflict",
                            "delegation_missing", "The delegation was not created. This approval cannot start it. Ask the requester to submit a new delegation.", false, json!({"approvalId":id})),
                        Err(error) => return unavailable(stream, &error),
                    }
                }
                if card.kind == ApprovalKind::PersonalAssistantResetCredit {
                    if !crate::management::users::caller_is_explicit_owner() {
                        return super::server::write_v2_error(stream,403,"Forbidden","owner_required",
                            "Only the owner can decide this reset credit.",false,json!({}));
                    }
                    crate::personal_assistants::profile_access::ResetPlan::from_card(&card)?;
                    if decision == Decision::Approve && card.state == ApprovalState::Approved {
                        if let Err(message) = parse_decision_body(&request.body) {
                            return super::server::write_v2_error(stream,400,"Bad Request","invalid_request",&message,false,json!({}));
                        }
                        return complete_pa_reset(stream, &card);
                    }
                }
                if card.kind == ApprovalKind::PersonalAssistantProjectCreation {
                    return decide_pa_project_creation(stream, request, &store, &card, decision, now, context.plan_pa_project_director);
                }
                if card.kind == ApprovalKind::PersonalAssistantStandaloneBatch {
                    if !crate::management::users::caller_is_explicit_owner() {
                        return super::server::write_v2_error(stream,403,"Forbidden","owner_required",
                            "Only the owner can decide this standalone agent batch.",false,json!({}));
                    }
                    let plan = crate::personal_assistants::standalone::BatchPlan::from_card(&card)?;
                    standalone = Some((card.clone(), plan));
                }
                if matches!(card.kind, ApprovalKind::PersonalAssistantDirectorRuntime | ApprovalKind::PersonalAssistantProjectRoles)
                    && !crate::management::users::caller_is_explicit_owner()
                {
                    let message = if card.kind == ApprovalKind::PersonalAssistantProjectRoles {
                        "Only the owner can decide this Personal Assistant project action."
                    } else {
                        "Only the owner can decide this Director runtime action."
                    };
                    return super::server::write_v2_error(stream,403,"Forbidden","owner_required",
                        message,false,json!({}));
                }
                if card.kind==ApprovalKind::PersonalAssistantSelfExpansion {
                    if !crate::management::users::caller_is_owner() {
                        return super::server::write_v2_error(stream,403,"Forbidden","owner_required","Only the owner can decide this Personal Assistant settings change.",false,json!({}));
                    }
                    if decision==Decision::Approve && matches!(card.state,ApprovalState::Approved|ApprovalState::Consumed) {
                        return admit_pa_card(stream,&store,&id,now);
                    }
                }
            }
            let body = match parse_decision_body(&request.body) {
                Ok(body) => body,
                Err(message) => {
                    return super::server::write_v2_error(
                        stream,
                        400,
                        "Bad Request",
                        "invalid_request",
                        &message,
                        false,
                        json!({}),
                    )
                }
            };
            if let Some((card, plan)) = standalone.as_ref() {
                if decision == Decision::Approve {
                    if let Some(phrase) = plan.confirmation_phrase() {
                        if body.note.as_deref() != Some(phrase.as_str()) {
                            return super::server::write_v2_error(stream,400,"Bad Request","confirmation_required",
                                "The owner must type the frozen deletion confirmation.",false,json!({"confirmationPhrase":phrase}));
                        }
                        if card.state == ApprovalState::Approved {
                            let card = card.clone();
                            let (_, plan) = standalone.take().expect("checked standalone approval");
                            let result = super::archive::batch::delete_standalone_for_owner(context, &card, plan)?;
                            return write_json_response(stream,200,"OK",&json!({"approval":card,"standaloneResult":result}));
                        }
                    }
                }
            }
            let decided_by = decider(body.client);
            eprintln!(
                "cutex-approval-decided {}",
                json!({ "approvalId": id, "decision": if decision == Decision::Approve { "approve" } else { "deny" }, "decidedBy": decided_by })
            );
            match store.decide_as(&id, decision == Decision::Approve, body.note, Some(decided_by), now) {
                Ok(record) => {
                    record_owner_decision(&record, now);
                    publish_changed(
                        &record,
                        if decision == Decision::Approve { "approved" } else { "denied" },
                    );
                    if record.kind==crate::approvals::ApprovalKind::PersonalAssistantSelfExpansion && decision==Decision::Approve {
                        return admit_pa_card(stream,&store,&id,now);
                    }
                    if record.kind == crate::approvals::ApprovalKind::PersonalAssistantResetCredit && decision == Decision::Approve {
                        return complete_pa_reset(stream, &record);
                    }
                    if let Some((_, plan)) = standalone {
                        if decision == Decision::Approve && plan.confirmation_phrase().is_some() {
                            let result = super::archive::batch::delete_standalone_for_owner(context, &record, plan)?;
                            queue_decision_notice(&record);
                            return write_json_response(stream,200,"OK",&json!({"approval":record,"standaloneResult":result}));
                        }
                    }
                    // A call holding for this decision gets it as its tool
                    // result (approval-wait): no notice. If the hold ends
                    // without delivering it, the Agent Bus queues the notice.
                    if !record.wait.as_ref().is_some_and(|wait| wait.active(now)) {
                        queue_decision_notice(&record);
                    }
                    write_json_response(stream, 200, "OK", &json!({ "approval": record }))
                }
                Err(DecideError::OwnerRequired) => super::server::write_v2_error(
                    stream, 403, "Forbidden", "owner_required",
                    "Only the owner can decide this permanent deletion.", false, json!({}),
                ),
                Err(DecideError::NotFound) => super::server::write_v2_error(
                    stream,
                    404,
                    "Not Found",
                    "approval_not_found",
                    "no approval has this id",
                    false,
                    json!({ "approvalId": id }),
                ),
                Err(DecideError::NotPending(state)) => super::server::write_v2_error(
                    stream,
                    409,
                    "Conflict",
                    "approval_not_pending",
                    "the approval was already decided or expired",
                    false,
                    json!({ "approvalId": id, "state": state }),
                ),
                Err(error @ (DecideError::ProjectCreationDecisionRequired | DecideError::ProjectCreationProposalChanged)) =>
                    super::server::write_v2_error(stream, 409, "Conflict", "project_creation_approval_changed",
                        &error.to_string(), false, json!({"approvalId":id})),
                Err(DecideError::Store(error)) => super::server::write_v2_error(
                    stream,
                    503,
                    "Service Unavailable",
                    "approvals_unavailable",
                    "the approval store could not be updated",
                    true,
                    json!({ "diagnostic": error }),
                ),
            }
        }
        _ => super::server::write_v2_error(
            stream,
            405,
            "Method Not Allowed",
            "method_not_allowed",
            "GET /v2/approvals or POST /v2/approvals/{id}/approve|deny",
            false,
            json!({}),
        ),
    }
}

fn decide_pa_project_creation(
    stream: &mut TcpStream,
    request: &SimpleHttpRequest,
    approvals: &ApprovalStore,
    card: &ApprovalRecord,
    decision: Decision,
    now: chrono::DateTime<chrono::Utc>,
    planner: crate::personal_assistants::project_admin::ProjectDirectorPlanner,
) -> anyhow::Result<()> {
    use crate::personal_assistants::{self as pa, project_admin::creation};

    if !crate::management::users::caller_is_explicit_owner() {
        return super::server::write_v2_error(stream, 403, "Forbidden", "owner_required",
            "Only the owner can decide this project creation.", false, json!({}));
    }
    let parsed = if decision == Decision::Approve {
        parse_project_creation_decision(&request.body).map(|(common, selection)| (common, Some(selection)))
    } else {
        parse_decision_body(&request.body).map(|common| (common, None))
    };
    let (body, selection) = match parsed {
        Ok(value) => value,
        Err(error) => return super::server::write_v2_error(stream, 400, "Bad Request", "invalid_request",
            &error, false, json!({"approvalId":card.approval_id})),
    };
    let record = (|| -> anyhow::Result<ApprovalRecord> {
        let pa_store = pa::Store::open_default()?;
        let proposal = creation::find_for_approval(&pa_store, &card.approval_id)?;
        pa::require(proposal.card_digest()? == card.request_sha256, "project_creation_approval_changed")?;
        let plan = match selection.as_ref() {
            Some(selection) if matches!(card.state, ApprovalState::Approved | ApprovalState::Consumed) => {
                pa::require(card.details.get("ownerSelection") == Some(&serde_json::to_value(selection)?),
                    "project_creation_approval_changed")?;
                return Ok(card.clone());
            }
            Some(selection) if card.state == ApprovalState::Pending => Some(proposal.plan_owner_decision(&pa_store, selection, planner)?),
            Some(_) => return Err(pa::fault("project_creation_approval_changed")),
            None => None,
        };
        approvals.decide_pa_project_creation(&proposal, plan.as_ref(), selection.as_ref(), body.note, decider(body.client), now)
            .map_err(|error| match error {
                DecideError::Store(_) => anyhow::Error::new(error),
                _ => pa::fault("project_creation_approval_changed"),
            })
    })();
    match record {
        Ok(record) => {
            if card.state == ApprovalState::Pending {
                record_owner_decision(&record, now);
                publish_changed(&record, if decision == Decision::Approve { "approved" } else { "denied" });
            }
            write_json_response(stream, 200, "OK", &json!({"approval": record}))
        }
        Err(error) => {
            let (status, code) = pa::error_status(&error);
            super::server::write_v2_error(stream, status, match status {
                400 => "Bad Request", 403 => "Forbidden", 404 => "Not Found", 409 => "Conflict", _ => "Service Unavailable",
            }, code, &error.to_string(), status == 503, json!({"approvalId":card.approval_id}))
        }
    }
}

fn record_owner_decision(record: &ApprovalRecord, now: chrono::DateTime<chrono::Utc>) {
    if record.decided_by.as_ref().is_some_and(|decider| decider.by == "owner")
        && crate::agent_bus::routing::is_full_durable_cutex_session_id(&record.requester_cutex_session_id)
        && record.decided_at.as_deref().and_then(crate::asks::parse_time) == Some(now)
    {
        crate::asks::wake::note_owner_activity_at(&record.requester_cutex_session_id, now);
    }
}

fn admit_pa_card(stream:&mut TcpStream,approvals:&ApprovalStore,id:&str,now:chrono::DateTime<chrono::Utc>)->anyhow::Result<()> {
    let result=(|| {
        let pa=crate::personal_assistants::Store::open_default()?;
        let owner=crate::management::control_plane::HumanManagementPrincipal::authenticated();
        crate::personal_assistants::self_confirmation::admit_approved(&pa,approvals,&owner,id,now)
    })();
    match result {
        Ok((approval,outcome))=>{
            publish_changed(&approval,"consumed");
            write_json_response(stream,200,"OK",&json!({"approval":approval,"selfAction":outcome}))
        },
        Err(error)=>{
            let (status,code)=crate::personal_assistants::error_status(&error);
            super::server::write_v2_error(stream,status,"Personal Assistant settings refused",code,&crate::personal_assistants::error_message(code),status>=500,json!({"approvalId":id}))
        }
    }
}

fn unavailable(stream: &mut TcpStream, error: &anyhow::Error) -> anyhow::Result<()> {
    super::server::write_v2_error(
        stream,
        503,
        "Service Unavailable",
        "approvals_unavailable",
        "the approval store could not be read",
        true,
        json!({ "diagnostic": format!("{error:#}") }),
    )
}

pub(super) fn page_error(stream:&mut TcpStream,error:&anyhow::Error)->anyhow::Result<()> {
    match error.downcast_ref::<crate::store::StoreError>() {
        Some(crate::store::StoreError::Invalid(_))=>super::server::write_v2_error(stream,400,"Bad Request","invalid_cursor","approval cursor is invalid",false,json!({})),
        Some(crate::store::StoreError::Resync(reason))=>super::server::write_v2_error(stream,409,"Conflict","resync_required","approval cursor needs a fresh page",true,json!({"reason":format!("{reason:?}")})),
        _=>unavailable(stream,error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn watcher_reconciles_an_epoch_gap_in_bounded_resource_pages() {
        let dir=std::env::temp_dir().join(format!("approvals-watch-gap-{}",uuid::Uuid::new_v4()));
        let path=dir.join("approvals.json");
        let rows:Vec<_>=(0..230).map(|i|record(&format!("apr-gap-{i:04}"),crate::approvals::ApprovalKind::ManagedService,ApprovalState::Pending)).collect();
        write(&path,&rows);let mut watch=Watch::default();
        assert!(step(&mut watch,&path,false).unwrap().is_empty());
        let store=ApprovalStore::at(&path);
        store.database().unwrap().write(|tx|{tx.reset_epoch(crate::store::spec("approvals"))?;Ok(())}).unwrap();
        let mut ids=std::collections::BTreeSet::new();
        for _ in 0..3 {
            let changes=step(&mut watch,&path,false).unwrap();assert!(changes.len()<=100);
            for (row,_) in changes {assert!(ids.insert(row.approval_id));}
        }
        assert_eq!(ids.len(),230);assert!(!watch.resyncing);
        assert!(step(&mut watch,&path,false).unwrap().is_empty());
        drop(watch);drop(store);std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn routes_parse_exact_ids_and_actions() {
        assert_eq!(parse_path("/v2/approvals"), Some(Route::Collection));
        assert_eq!(
            parse_path("/v2/approvals/apr-0123abcd/approve"),
            Some(Route::Decide("apr-0123abcd".into(), Decision::Approve))
        );
        assert_eq!(
            parse_path("/v2/approvals/apr-0123abcd/deny"),
            Some(Route::Decide("apr-0123abcd".into(), Decision::Deny))
        );
        for bad in [
            "/v2/approvals/",
            "/v2/approvals/apr-1",
            "/v2/approvals/x-1/approve",
            "/v2/approvals/apr-1/cancel",
            "/v2/approvals/apr-1/approve/extra",
            "/v2/approvals/apr-../approve",
        ] {
            assert_eq!(parse_path(bad), None, "{bad}");
        }
        assert!(is_approvals_path("/v2/approvals/apr-1/approve"));
    }

    #[test]
    fn route268_legacy_orphan_has_no_delivery() {
        let (store, root) = crate::asks::store::tests::temp_store("orphan-review");
        let mut orphan = record("apr-old", crate::approvals::ApprovalKind::AskDelivery, ApprovalState::Approved);
        orphan.details = json!({"askId":"ask-not-created"});
        assert!(!delivery_exists(&store, &orphan).unwrap());
        let _ = std::fs::remove_dir_all(root);
    }

    fn record(id: &str, kind: crate::approvals::ApprovalKind, state: ApprovalState) -> ApprovalRecord {
        ApprovalRecord {
            approval_id: id.into(),
            kind,
            reason: "outside_caller_envelope".into(),
            requester_cutex_session_id: "cutex.00000000-0000-0000-0000-000000000001".into(),
            requester_name: None,
            project_id: None,
            summary: "Keep service web persistently".into(),
            details: json!({}),
            request_sha256: "d".into(),
            state,
            created_at: chrono::Utc::now().to_rfc3339(),
            decided_at: None,
            note: None,
            decided_by: None,
            consumed_at: None,
            wait: None,
            risk: None,
            matched_rule_id: None,
            auto_decision: false,
            rule_revision: None,
        }
    }

    fn write(path: &Path, records: &[ApprovalRecord]) {
        ApprovalStore::at(path).with_store(|state| state.approvals = records.to_vec()).unwrap();
    }

    #[test]
    fn watcher_primes_then_reports_unseen_states_once() {
        use crate::approvals::ApprovalKind::*;
        let dir = std::env::temp_dir().join(format!("approvals-watch-{}", uuid::Uuid::new_v4()));
        let path = dir.join("approvals.json");
        let mut watch = Watch::default();
        write(&path, &[record("apr-old", ManagedService, ApprovalState::Pending)]);
        assert!(step(&mut watch, &path, false).unwrap().is_empty(), "first read primes");
        write(&path, &[record("apr-old", ManagedService, ApprovalState::Pending), record("apr-new", ServiceLifetime, ApprovalState::Pending)]);
        let changes = step(&mut watch, &path, true).unwrap();
        assert_eq!(changes.iter().map(|(r, why)| (r.approval_id.as_str(), *why)).collect::<Vec<_>>(), [("apr-new", "requested")]);
        assert!(step(&mut watch, &path, true).unwrap().is_empty(), "reported once");
        // A decision published in this process is not reported again.
        watch.known.insert("apr-new".into(), Seen { state: ApprovalState::Approved, wait: None });
        write(&path, &[record("apr-old", ManagedService, ApprovalState::Consumed), record("apr-new", ServiceLifetime, ApprovalState::Approved)]);
        let changes = step(&mut watch, &path, true).unwrap();
        assert_eq!(changes.iter().map(|(r, why)| (r.approval_id.as_str(), *why)).collect::<Vec<_>>(), [("apr-old", "consumed")]);
        write(&path, &[]);
        assert!(step(&mut watch, &path, true).unwrap().is_empty(), "pruned records are forgotten");
        assert!(watch.known.is_empty());
        std::fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn watcher_reports_holds_starting_and_ending() {
        use crate::approvals::ApprovalKind::*;
        let dir = std::env::temp_dir().join(format!("approvals-watch-wait-{}", uuid::Uuid::new_v4()));
        let path = dir.join("approvals.json");
        let mut watch = Watch::default();
        let mut row = record("apr-w", ManagedService, ApprovalState::Pending);
        write(&path, std::slice::from_ref(&row));
        step(&mut watch, &path, false).unwrap();
        let wait = crate::approvals::ApprovalWait {
            id: "w1".into(),
            started_at: chrono::Utc::now().to_rfc3339(),
            until: (chrono::Utc::now() + chrono::Duration::seconds(120)).to_rfc3339(),
            thread_id: Some("t".into()),
            turn_id: None,
            ended_at: None,
            end: None,
        };
        row.wait = Some(wait.clone());
        write(&path, std::slice::from_ref(&row));
        let reasons = |changes: Vec<(ApprovalRecord, &'static str)>| changes.into_iter().map(|(_, why)| why).collect::<Vec<_>>();
        assert_eq!(reasons(step(&mut watch, &path, true).unwrap()), ["waiting"]);
        row.wait = Some(crate::approvals::ApprovalWait { end: Some("timeout".into()), ..wait });
        write(&path, std::slice::from_ref(&row));
        assert_eq!(reasons(step(&mut watch, &path, true).unwrap()), ["wait_ended"]);
        // Consumed with its hold ending in the same write: one consumed event.
        row.state = ApprovalState::Consumed;
        row.wait.as_mut().unwrap().end = Some("approved".into());
        write(&path, std::slice::from_ref(&row));
        assert_eq!(reasons(step(&mut watch, &path, true).unwrap()), ["consumed"]);
        std::fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn watcher_hands_over_decisions_of_orphaned_holds_once() {
        use crate::approvals::ApprovalKind::*;
        let dir = std::env::temp_dir().join(format!("approvals-watch-orphan-{}", uuid::Uuid::new_v4()));
        let path = dir.join("approvals.json");
        let mut watch = Watch::default();
        let hold = |until: chrono::DateTime<chrono::Utc>| crate::approvals::ApprovalWait {
            id: "w1".into(),
            started_at: (until - chrono::Duration::seconds(120)).to_rfc3339(),
            until: until.to_rfc3339(),
            thread_id: None,
            turn_id: None,
            ended_at: None,
            end: None,
        };
        // Approved during a hold still running: the holding call delivers it.
        let mut row = record("apr-o", ManagedService, ApprovalState::Approved);
        row.wait = Some(hold(chrono::Utc::now() + chrono::Duration::seconds(60)));
        write(&path, std::slice::from_ref(&row));
        step(&mut watch, &path, false).unwrap();
        assert!(watch.orphans.is_empty());
        // The hold is long overdue and never ended: the Bus went away.
        row.wait = Some(hold(chrono::Utc::now() - chrono::Duration::seconds(90)));
        write(&path, std::slice::from_ref(&row));
        step(&mut watch, &path, true).unwrap();
        assert_eq!(std::mem::take(&mut watch.orphans).len(), 1);
        step(&mut watch, &path, true).unwrap();
        assert!(watch.orphans.is_empty(), "handed over once");
        std::fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn decision_notice_only_for_retrying_local_requesters() {
        use crate::approvals::ApprovalKind::*;
        let approved = decision_notice(&record("apr-1", ServiceLifetime, ApprovalState::Approved)).unwrap();
        assert!(approved.contains("apr-1") && approved.contains("Retry the same tool call now") && approved.contains("Keep service web"), "{approved}");
        assert!(!approved.contains("action_id"));
        assert!(decision_notice(&record("apr-2", AgentProfile, ApprovalState::Approved)).unwrap().contains("same action_id"));
        let mut denied = record("apr-3", ManagedService, ApprovalState::Denied);
        denied.note = Some("use port 3000".into());
        let text = decision_notice(&denied).unwrap();
        let (model, fields) = decision_content(&denied).unwrap();
        assert_eq!(model, text);
        assert_eq!(fields["kind"], "approvalDecision");
        assert_eq!(fields["code"], "approval_decision");
        assert_eq!(fields["state"], "denied");
        assert_eq!(fields["approvalId"], "apr-3");
        assert_eq!(fields["note"], "use port 3000");
        assert_eq!(fields["sameActionId"], false);
        denied.summary = "x".repeat(310);
        denied.note = Some("y".repeat(510));
        let (_, fields) = decision_content(&denied).unwrap();
        assert_eq!(fields["summary"], "x".repeat(300));
        assert_eq!(fields["note"], "y".repeat(500));
        let (_, fields) = decision_content(&record("apr-2", AgentProfile, ApprovalState::Approved)).unwrap();
        assert_eq!(fields["sameActionId"], true);
        assert_eq!(fields["state"], "approved");
        assert!(fields["note"].is_null());
        assert!(text.contains("denied apr-3") && text.contains("use port 3000") && text.contains("Do not retry"), "{text}");
        assert!(decision_notice(&record("apr-9", StaticRoot, ApprovalState::Approved)).unwrap().contains("Retry the same tool call now"));
        assert!(decision_notice(&record("apr-4", AskDelivery, ApprovalState::Approved)).is_none(), "the scheduler acts itself");
        assert!(decision_notice(&record("apr-5", WorkflowRun, ApprovalState::Approved)).is_none());
        assert!(decision_notice(&record("apr-6", BrowserClaim, ApprovalState::Approved)).is_none());
        assert!(decision_notice(&record("apr-7", BrowserOpen, ApprovalState::Pending)).is_none());
        let mut peer = record("apr-8", ManagedService, ApprovalState::Approved);
        peer.requester_cutex_session_id = "peer:ci-0123:cutex.x".into();
        assert!(decision_notice(&peer).is_none());
    }

    #[test]
    fn notes_are_optional_and_bounded() {
        let note = |body: &[u8]| parse_decision_body(body).map(|body| body.note);
        assert_eq!(note(b""), Ok(None));
        assert_eq!(note(br#"{"note":" ok "}"#), Ok(Some("ok".into())));
        assert_eq!(note(br#"{"note":null}"#), Ok(None));
        assert!(note(br#"{"reason":"x"}"#).is_err());
        assert!(note(br#"{"note":1}"#).is_err());
        let long = format!(r#"{{"note":"{}"}}"#, "x".repeat(MAX_NOTE_CHARS + 1));
        assert!(note(long.as_bytes()).is_err());
    }

    #[test]
    fn only_project_creation_decisions_accept_owner_edits() {
        let edited = json!({
            "client": {"app": "cutex-desktop"},
            "projectCreation": {
                "expectedProposalDigest": "a".repeat(64),
                "projectName": "Revised project",
                "workspace": {"kind": "new", "directoryName": "notes"},
                "director": {"profile": "standard", "reasoning": "high"},
                "firstTask": "Line one\nLine two"
            }
        });
        let bytes = serde_json::to_vec(&edited).unwrap();
        assert!(parse_decision_body(&bytes).is_err());
        let (common, choice) = parse_project_creation_decision(&bytes).unwrap();
        assert_eq!(common.client["app"], "cutex-desktop");
        assert_eq!(choice.first_task.as_deref(), Some("Line one\nLine two"));
        for (input, expected) in [(None, None), (Some(Value::Null), Some("")), (Some(json!("")), Some(""))] {
            let mut decision = edited.clone();
            let selection = decision["projectCreation"].as_object_mut().unwrap();
            if let Some(input) = input {
                selection.insert("firstTask".into(), input);
            } else {
                selection.remove("firstTask");
            }
            let (_, choice) = parse_project_creation_decision(&serde_json::to_vec(&decision).unwrap()).unwrap();
            assert_eq!(choice.first_task.as_deref(), expected);
            assert_eq!(serde_json::to_value(choice).unwrap()["firstTask"], json!(expected));
        }
        let mut invalid = edited;
        invalid["projectCreation"]["workspace"]["directoryName"] = json!("../outside");
        assert!(parse_project_creation_decision(&serde_json::to_vec(&invalid).unwrap()).is_err());
    }

    #[test]
    fn decision_body_client_facts_are_bounded_and_recorded() {
        let body = parse_decision_body(
            br#"{"client":{"app":"cutex-desktop","device":"laptop-01","surface":"inline","input":"keyboard","version":" 0.1.3 "}}"#,
        )
        .unwrap();
        assert_eq!(body.note, None);
        assert_eq!(body.client.get("version").map(String::as_str), Some("0.1.3"));
        assert_eq!(body.client.len(), 5);
        assert!(parse_decision_body(br#"{"client":{"token":"x"}}"#).is_err());
        assert!(parse_decision_body(br#"{"client":{"app":1}}"#).is_err());
        assert!(parse_decision_body(br#"{"client":"desktop"}"#).is_err());
        assert!(parse_decision_body(br#"{"client":{"app":"a\nb"}}"#).is_err());
        let long = format!(r#"{{"client":{{"device":"{}"}}}}"#, "x".repeat(MAX_CLIENT_FIELD_CHARS + 1));
        assert!(parse_decision_body(long.as_bytes()).is_err());
        assert_eq!(parse_decision_body(br#"{"client":null}"#).unwrap(), DecisionBody::default());

        // Outside a listener (no connection): owner, connection unknown.
        let local = decider(body.client.clone());
        assert_eq!(local.by, "owner");
        assert_eq!(local.connection, None);
        crate::management::listeners::set_current_connection(Some(crate::management::listeners::ConnectionInfo {
            remote: true,
            peer: "100.64.0.9:5000".parse().unwrap(),
        }));
        let remote = decider(BTreeMap::new());
        crate::management::listeners::set_current_connection(None);
        assert_eq!((remote.connection.as_deref(), remote.peer.as_deref()), (Some("remote"), Some("100.64.0.9")));
        let json = serde_json::to_value(&remote).unwrap();
        assert_eq!(json, json!({ "by": "owner", "connection": "remote", "peer": "100.64.0.9" }));
    }

    #[test]
    fn decide_as_records_the_decider_and_old_records_still_read() {
        let dir = std::env::temp_dir().join(format!("approvals-decider-{}", uuid::Uuid::new_v4()));
        let path = dir.join("approvals.json");
        // A record written before approval-decided-by (no decidedBy) reads and decides.
        let old = record("apr-d", crate::approvals::ApprovalKind::ServiceLifetime, ApprovalState::Pending);
        let mut raw = serde_json::to_value(&old).unwrap();
        assert!(raw.get("decidedBy").is_none());
        raw.as_object_mut().unwrap().remove("decidedBy");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(&path, serde_json::to_vec(&json!({ "approvals": [raw] })).unwrap()).unwrap();
        let store = ApprovalStore::at(&path);
        let mut client = BTreeMap::new();
        client.insert("surface".to_string(), "inline".to_string());
        let decided = store
            .decide_as("apr-d", false, None, Some(decider(client)), chrono::Utc::now())
            .unwrap();
        assert_eq!(decided.state, ApprovalState::Denied);
        let stored = crate::approvals::read_all_at(&path).unwrap();
        let by = stored[0].decided_by.as_ref().unwrap();
        assert_eq!((by.by.as_str(), by.client.get("surface").map(String::as_str)), ("owner", Some("inline")));
        std::fs::remove_dir_all(dir).ok();
    }
}

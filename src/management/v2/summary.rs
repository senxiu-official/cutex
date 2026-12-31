//! Host summary (capability `host-summary`, cutex-desktop
//! docs/research/cutex-mobile-api.md §4–5):
//!
//! - `GET /v2/summary` → every agent's status, what it needs from the owner,
//!   a preview, the last turn and unread turns, plus projects and the summary
//!   event cursor this snapshot reflects.
//! - `GET /v2/summary/events` (SSE, `id:` = cursor, `Last-Event-ID` /
//!   `?after=`, 25 s heartbeat): `cutex/summary/agentChanged {agent}`,
//!   `agentRemoved {id}`, `turnEnded {id, turnId, status, preview}`,
//!   `approvalsChanged {count}`, `asksChanged {count}`, `resync {reason}`;
//!   `messageToOwner {id, notificationId, preview, level, needsReply}` for
//!   owner-notify records whose channels include the phone.
//!
//! The daemon's summary thread ([`start`]) consumes the Management v2 event
//! log (turn ends, last agent message, owner input) into per-agent
//! projections and diffs the synthesised rows every few seconds; events go to
//! a journal (`<cutex home>/summary/summary.sqlite3`) kept for 7 days.

use crate::platform::lock_accounting::checked_operation;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::io::Write;
use std::net::TcpStream;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::attention;
use super::model::{EventEnvelope, NativeMessageKind};
use super::repository::{EventRepository, ReplayError, ReplayQuery};
use crate::http::server::{write_json_response, SimpleHttpRequest};
use crate::management::server::ManagementRequestContext;

pub const SUMMARY_PATH: &str = "/v2/summary";
pub const SUMMARY_EVENTS_PATH: &str = "/v2/summary/events";
pub const SUMMARY_READ_PATH: &str = "/v2/summary/read";

const PREVIEW_CHARS: usize = 120;
const TITLE_CHARS: usize = 160;
const RETENTION_SECONDS: i64 = 7 * 24 * 3600;
const MAX_JOURNAL_ROWS: i64 = 100_000;
const HEARTBEAT: Duration = Duration::from_secs(25);
const SUBSCRIBER_CAPACITY: usize = 1024;
const TICK: Duration = Duration::from_secs(1);
/// Rows are re-synthesised at least this often (approvals, asks and the
/// session store also change without a consumed native event).
const FULL_REFRESH: Duration = Duration::from_secs(5);
const PAGE_LIMIT: usize = 500;

// ---------------------------------------------------------------- projections

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LastTurn {
    pub turn_id: String,
    pub status: String,
    pub ended_at: String,
}

/// What the event log tells about one agent beyond the session resource.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentProjection {
    // r290 P6: trusted native goal observation; missing means unknown.
    #[serde(default,skip_serializing_if="Option::is_none")]
    pub board_goal:Option<BoardGoal>,
    #[serde(default,skip_serializing_if="Option::is_none")]
    pub board_plan:Option<BoardPlan>,
    #[serde(default)]
    pub last_turn: Option<LastTurn>,
    #[serde(default)]
    pub unread_turns: u64,
    #[serde(default)]
    pub preview: Option<String>,
    /// When the owner last read the agent (notification ack): turns that
    /// ended at or before it are not unread, whenever they are consumed.
    #[serde(default)]
    pub read_at: Option<String>,
}

// r290 P6
#[derive(Clone,Debug,PartialEq,Serialize,Deserialize)]
#[serde(rename_all="camelCase")]
pub struct BoardGoal {
    pub thread_id:String,
    pub runtime_generation:u64,
    pub goal:Option<Value>,
    pub updated_at:String,
}

#[derive(Clone,Debug,PartialEq,Serialize,Deserialize)]
#[serde(rename_all="camelCase")]
pub struct BoardPlan {
    pub thread_id:String,
    pub runtime_generation:u64,
    pub turn_id:Option<String>,
    pub progress:Value,
    pub updated_at:String,
}

pub(super) fn board_projections()->anyhow::Result<Option<ProjectionSnapshot>> {
    let Some(hub)=hub() else {return Ok(None);};
    Ok(Some(hub.lock().projection_view()?.0))
}

fn timestamp(value: &str) -> Option<chrono::DateTime<chrono::FixedOffset>> {
    chrono::DateTime::parse_from_rfc3339(value).ok()
}

impl AgentProjection {
    /// The owner read the agent at `at` (RFC 3339).
    pub fn mark_read(&mut self, at: &str) {
        let newer = match (self.read_at.as_deref().and_then(timestamp), timestamp(at)) {
            (Some(current), Some(new)) => new > current,
            _ => true,
        };
        if newer {
            self.read_at = Some(at.to_string());
        }
        self.unread_turns = 0;
    }

    fn read_covers(&self, ended_at: &str) -> bool {
        match (self.read_at.as_deref().and_then(timestamp), timestamp(ended_at)) {
            (Some(read), Some(ended)) => ended <= read,
            _ => false,
        }
    }
}

/// A summary event before it is journaled: (name, data).
pub type PendingSummaryEvent = (String, Value);

/// Collapse whitespace and cut to `max` characters (with `…`).
pub fn preview_text(text: &str, max: usize) -> Option<String> {
    let collapsed = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.is_empty() {
        return None;
    }
    if collapsed.chars().count() <= max {
        return Some(collapsed);
    }
    let mut cut: String = collapsed.chars().take(max.saturating_sub(1)).collect();
    cut.push('…');
    Some(cut)
}

type ProjectionSnapshot = imbl::HashMap<String, Arc<AgentProjection>>;

/// The reducer only observes and mutates the event's own session. Seed that
/// entry once per tick, so several events see each other's provisional writes.
struct ProjectionChanges<'a> {
    base: &'a ProjectionSnapshot,
    edits: HashMap<String, AgentProjection>,
}

impl<'a> ProjectionChanges<'a> {
    fn new(base: &'a ProjectionSnapshot) -> Self {
        Self { base, edits: HashMap::new() }
    }

    fn get(&self, id: &str) -> Option<&AgentProjection> {
        self.edits.get(id).or_else(|| self.base.get(id).map(Arc::as_ref))
    }

    fn seed(&mut self, id: &str) {
        if !self.edits.contains_key(id) {
            if let Some(previous) = self.base.get(id) {
                self.edits.insert(id.into(), previous.as_ref().clone());
            }
        }
    }

    fn mark_read(&mut self, id: &str, at: &str) {
        self.seed(id);
        self.edits.entry(id.into()).or_default().mark_read(at);
    }

    fn apply(&mut self, event: &EventEnvelope) -> Option<PendingSummaryEvent> {
        if event.cutex_session_id == super::services::HOST_EVENT_SESSION_ID {
            return None;
        }
        self.seed(&event.cutex_session_id);
        reduce(&mut self.edits, event)
    }

    fn clear_unread(&mut self) {
        for (id, projection) in self.base.iter() {
            if projection.unread_turns != 0 {
                self.edits.entry(id.clone()).or_insert_with(|| projection.as_ref().clone());
            }
        }
        for projection in self.edits.values_mut() {
            projection.unread_turns = 0;
        }
    }

    fn into_changes(mut self) -> HashMap<String, AgentProjection> {
        self.edits.retain(|id, next| self.base.get(id).map(Arc::as_ref) != Some(next));
        self.edits
    }
}

/// Apply one event; returns the summary event it causes (turn ends).
pub fn reduce(
    projections: &mut HashMap<String, AgentProjection>,
    event: &EventEnvelope,
) -> Option<PendingSummaryEvent> {
    if event.cutex_session_id == super::services::HOST_EVENT_SESSION_ID {
        return None;
    }
    let id = event.cutex_session_id.clone();
    if let Some(native) = &event.native {
        if native.kind != NativeMessageKind::Notification {
            return None;
        }
        let method = native.message["method"].as_str().unwrap_or_default();
        let params = &native.message["params"];
        // r290 P6: a confirmed history change invalidates the display cache.
        if matches!(method,"thread/reverted"|"thread/rolledBack") && event.source==super::model::EventSource::AppServer {
            if let Some(projection)=projections.get_mut(&id) {
                if projection.board_plan.as_ref().is_some_and(|plan|params["threadId"]==plan.thread_id
                    && event.correlation.runtime_generation.is_none_or(|g|g>=plan.runtime_generation)) {projection.board_plan=None;}
            }
            return None;
        }
        // r290 P6: persist only compact counts/current step, not an entire plan timeline.
        if method=="turn/plan/updated" && event.source==super::model::EventSource::AppServer {
            if let (Some(thread),Some(generation))=(params["threadId"].as_str(),event.correlation.runtime_generation) {
                if event.correlation.thread_id.as_deref().is_some_and(|id|id!=thread){return None;}
                if projections.get(&id).and_then(|p|p.board_plan.as_ref()).is_some_and(|p|p.runtime_generation>generation){return None;}
                let mut plan=params.clone();plan["updatedAt"]=json!(event.received_at);
                if let Some(progress)=crate::asks::board_progress::plan_progress(&plan) {
                    projections.entry(id).or_default().board_plan=Some(BoardPlan {thread_id:thread.into(),runtime_generation:generation,
                        turn_id:params["turnId"].as_str().map(str::to_string),progress,updated_at:event.received_at.clone()});
                }
            }
            return None;
        }
        // r290 P6: cache only bound, trusted native goal notifications.
        if matches!(method,"thread/goal/updated"|"thread/goal/cleared") {
            if event.source!=super::model::EventSource::AppServer {return None;}
            if let (Some(thread),Some(generation))=(params["threadId"].as_str(),event.correlation.runtime_generation) {
                if event.correlation.thread_id.as_deref().is_some_and(|id|id!=thread) {return None;}
                if projections.get(&id).and_then(|p|p.board_goal.as_ref()).is_some_and(|p|p.runtime_generation>generation){return None;}
                let goal=if method=="thread/goal/cleared" {None} else {
                    let objective=params.pointer("/goal/objective").and_then(Value::as_str)?;
                    Some(json!({"objective":objective.chars().take(1000).collect::<String>(),"status":params.pointer("/goal/status").and_then(Value::as_str).map(|s|s.chars().take(64).collect::<String>())}))
                };
                projections.entry(id.clone()).or_default().board_goal=Some(BoardGoal {thread_id:thread.into(),runtime_generation:generation,goal:goal.clone(),updated_at:event.received_at.clone()});
                return None; // Existing native host feed remains the refresh hint.
            }
            return None;
        }
        match method {
            "item/completed" if params.pointer("/item/type").and_then(Value::as_str) == Some("agentMessage") => {
                if let Some(text) = params.pointer("/item/text").and_then(Value::as_str) {
                    if let Some(preview) = preview_text(text, PREVIEW_CHARS) {
                        projections.entry(id).or_default().preview = Some(preview);
                    }
                }
                None
            }
            "turn/completed" => {
                let status = params
                    .pointer("/turn/status")
                    .and_then(Value::as_str)
                    .filter(|status| matches!(*status, "completed" | "failed" | "interrupted"))?
                    .to_string();
                let turn_id = params
                    .pointer("/turn/id")
                    .and_then(Value::as_str)
                    .map(str::to_string)
                    .or_else(|| event.correlation.turn_id.clone())
                    .unwrap_or_default();
                let projection = projections.entry(id.clone()).or_default();
                projection.last_turn = Some(LastTurn {
                    turn_id: turn_id.clone(),
                    status: status.clone(),
                    ended_at: crate::management::instance::normalize_utc(&event.received_at),
                });
                if !projection.read_covers(&event.received_at) {
                    projection.unread_turns = projection.unread_turns.saturating_add(1);
                }
                Some((
                    "cutex/summary/turnEnded".to_string(),
                    json!({
                        "id": id,
                        "turnId": turn_id,
                        "status": status,
                        "preview": projection.preview,
                    }),
                ))
            }
            _ => None,
        }
    } else if let Some(cutex) = &event.cutex {
        // r290 P6: use the bounded current-rollout fallback after a revert.
        if cutex.method==super::history_revert::EVENT {
            if let Some(projection)=projections.get_mut(&id){projection.board_plan=None;}
            return None;
        }
        if cutex.method == crate::owner_notify::CREATED_EVENT {
            return message_to_owner(&id, &cutex.params["notification"]);
        }
        if cutex.method == "cutex/userInput/submitted" {
            projections.entry(id).or_default().mark_read(&event.received_at);
        }
        None
    } else {
        None
    }
}

/// `cutex/summary/messageToOwner` for an owner-notify record whose channels
/// include the phone (contract owner-notify §5).
pub fn message_to_owner(agent_id: &str, record: &Value) -> Option<PendingSummaryEvent> {
    let phone = record["channels"].as_array()?.iter().any(|channel| channel == "phone");
    // Cutex's own notices reach the phone only when notification levels
    // decided it (`actions` present); older ones may still list the phone.
    if !phone || (record["origin"] == "system" && record.get("actions").is_none()) {
        return None;
    }
    Some((
        "cutex/summary/messageToOwner".to_string(),
        json!({
            "id": agent_id,
            "notificationId": record["notificationId"],
            "preview": preview_text(record["text"].as_str().unwrap_or_default(), PREVIEW_CHARS),
            "level": record["level"],
            "needsReply": record["needsReply"].as_bool().unwrap_or(false),
        }),
    ))
}

// ---------------------------------------------------------------- needs

fn title(text: &str) -> String {
    preview_text(text, TITLE_CHARS).unwrap_or_default()
}

/// Characters of a command approval title.
pub const COMMAND_TITLE_CHARS: usize = 80;

/// Shell-like tokens of `text` with their byte ranges (quotes removed in the
/// value; `"…"` and `'…'` group, backslashes are literal as on Windows).
fn shell_tokens(text: &str) -> Vec<(String, usize, usize)> {
    let mut tokens = Vec::new();
    let mut chars = text.char_indices().peekable();
    while let Some(&(start, c)) = chars.peek() {
        if c.is_whitespace() {
            chars.next();
            continue;
        }
        let mut value = String::new();
        let mut end = start;
        while let Some(&(at, c)) = chars.peek() {
            if c.is_whitespace() {
                break;
            }
            chars.next();
            end = at + c.len_utf8();
            if c == '"' || c == '\'' {
                let quote = c;
                for (at, inner) in chars.by_ref() {
                    end = at + inner.len_utf8();
                    if inner == quote {
                        break;
                    }
                    value.push(inner);
                }
            } else {
                value.push(c);
            }
        }
        tokens.push((value, start, end));
    }
    tokens
}

/// The command a shell wrapper runs, or None when `text` is not a wrapper:
/// `pwsh|powershell [-flags] -Command|-c X`, `cmd [/flags] /c|/k X`,
/// `bash|sh|zsh|dash [-flags] -c|-lc|-ic X`.
fn unwrap_shell(text: &str) -> Option<String> {
    let tokens = shell_tokens(text);
    let (program, _, _) = tokens.first()?;
    let name = program
        .rsplit(['/', '\\'])
        .next()
        .unwrap_or(program)
        .to_ascii_lowercase();
    let name = name.strip_suffix(".exe").unwrap_or(&name);
    let is_command_flag = |flag: &str| -> bool {
        let flag = flag.to_ascii_lowercase();
        match name {
            "pwsh" | "powershell" => matches!(flag.as_str(), "-command" | "-c" | "/command" | "/c" | "-commandwithargs" | "-cwa"),
            "cmd" => matches!(flag.as_str(), "/c" | "/k" | "/s/c" | "/d/c"),
            "bash" | "sh" | "zsh" | "dash" => {
                flag.starts_with('-') && !flag.starts_with("--") && flag.ends_with('c') && flag.len() <= 4
            }
            _ => false,
        }
    };
    let index = tokens.iter().skip(1).position(|(token, _, _)| is_command_flag(token))? + 1;
    let rest = &tokens[index + 1..];
    match rest {
        [] => None,
        [(single, _, _)] => Some(single.clone()),
        [(_, start, _), ..] => Some(text[*start..].trim().to_string()),
    }
}

/// A readable approval title for a command line: shell wrappers removed
/// (also nested), whitespace collapsed, cut to [`COMMAND_TITLE_CHARS`].
pub fn command_title(command: &str) -> String {
    let mut current = command.trim().to_string();
    for _ in 0..3 {
        match unwrap_shell(&current) {
            Some(inner) if !inner.trim().is_empty() => current = inner.trim().to_string(),
            _ => break,
        }
    }
    preview_text(&current, COMMAND_TITLE_CHARS).unwrap_or_else(|| title(command))
}

/// A pending native server request as a need: (kind, title).
pub fn native_need(native: &Value) -> Option<(&'static str, String)> {
    let method = native["method"].as_str()?;
    let params = &native["params"];
    Some(match method {
        "item/commandExecution/requestApproval" => {
            let command = match &params["command"] {
                Value::String(command) => command.clone(),
                Value::Array(parts) => parts
                    .iter()
                    .filter_map(Value::as_str)
                    .collect::<Vec<_>>()
                    .join(" "),
                _ => params["reason"].as_str().unwrap_or("Run a command").to_string(),
            };
            ("approval", command_title(&command))
        }
        "item/fileChange/requestApproval" => (
            "approval",
            title(params["reason"].as_str().unwrap_or("Apply file changes")),
        ),
        "item/permissions/requestApproval" => (
            "approval",
            title(params["reason"].as_str().unwrap_or("Grant permissions")),
        ),
        "item/tool/requestUserInput" => (
            "question",
            title(
                params
                    .pointer("/questions/0/question")
                    .and_then(Value::as_str)
                    .unwrap_or("Answer a question"),
            ),
        ),
        "mcpServer/elicitation/request" => (
            "question",
            title(params["message"].as_str().unwrap_or("Answer a question")),
        ),
        _ => ("approval", title(method)),
    })
}

/// The notification events an ask summary matches, each with the 需要你
/// kind it shows as (highest level wins, ties: the first). Closed asks match
/// none.
pub fn ask_events(ask: &Value) -> Vec<(&'static str, &'static str)> {
    if !ask["closed"].is_null() {
        return Vec::new();
    }
    let owner = ask.pointer("/requester/kind").and_then(Value::as_str) == Some("owner");
    let execution = ask["execution"].as_str().unwrap_or_default();
    if matches!(execution, "failed" | "rejected" | "cancelled") {
        let event = if owner { "delegation.failed.owner" } else { "delegation.failed.agent" };
        return vec![(event, "delegationFailed")];
    }
    let mut events = Vec::new();
    if ask["ownerQuestions"].as_u64().unwrap_or(0) > 0 {
        events.push(("delegation.ownerQuestion", "question"));
    }
    if ask["_continuationDecision"].is_object() {
        events.push(("delegation.continuationPaused", "continuationPaused"));
    }
    match execution {
        "pendingReview" => events.push(("delegation.pendingReview", "delegationReview")),
        "interrupted"
            if ask.pointer("/attempt/interruptReason").and_then(Value::as_str) == Some("outcomeUnknown") =>
        {
            let event = if owner { "delegation.outcomeUnknown.owner" } else { "delegation.outcomeUnknown.agent" };
            events.push((event, "delegationReview"));
        }
        "answered" if ask["review"].as_str() == Some("awaitingAcceptance") => {
            let event =
                if owner { "delegation.awaitingAcceptance.owner" } else { "delegation.awaitingAcceptance.agent" };
            events.push((event, "acceptance"));
        }
        _ => {}
    }
    events
}

/// The 需要你 kind and decision of an ask, or None when it does not wait on
/// the owner under `evaluator`.
pub fn ask_need(
    ask: &Value,
    evaluator: &crate::notification_levels::Evaluator,
    scope: crate::notification_levels::Scope<'_>,
) -> Option<(&'static str, crate::notification_levels::Decision)> {
    let events = ask_events(ask);
    if events.is_empty() {
        return None;
    }
    let ids: Vec<&str> = events.iter().map(|(event, _)| *event).collect();
    let decision = evaluator.decide(&ids, scope);
    let kind = events.iter().find(|(event, _)| *event == decision.event).map(|(_, kind)| *kind)?;
    decision.needs_you().then_some((kind, decision))
}

/// The 需要你 kind of an ask summary under the default tables (same buckets
/// as the desktop's `delegationBucket`).
pub fn ask_need_kind(ask: &Value) -> Option<&'static str> {
    ask_need(ask, &crate::notification_levels::Evaluator::default(), Default::default()).map(|(kind, _)| kind)
}

/// The notification event of a native server request need kind.
pub fn native_event(kind: &str) -> &'static str {
    if kind == "question" {
        "native.question"
    } else {
        "native.approval"
    }
}

/// Owner-facing sources merged into needs per agent id.
#[derive(Default)]
pub struct NeedSources {
    /// (cutexSessionId, native message, createdAt) of current-generation requests.
    pub native: Vec<(String, Value, String)>,
    pub workflow_steps: HashMap<String, (crate::workflows::store::StepSource, u64)>,
    /// Pending owner approvals (`ApprovalRecord` JSON).
    pub approvals: Vec<Value>,
    /// PA Director requests the owner can confirm. Self grants use the approval store.
    pub personal_assistant_requests: Vec<crate::personal_assistants::owner_views::PendingOwnerRequest>,
    /// Ask summaries (`/v2/asks` rows).
    pub asks: Vec<Value>,
    /// Agent → owner messages (owner-notify records).
    pub owner_notifications: Vec<crate::owner_notify::store::OwnerNotification>,
    /// The owner's notification level tables (default: the `default` presets).
    pub evaluator: crate::notification_levels::Evaluator,
    /// cutexSessionId → project id (agents in a project; project mutes).
    /// Empty = projects unknown (no project mute applies).
    pub agent_projects: HashMap<String, String>,
    /// `agent_projects` is complete: an agent missing from it is independent.
    pub projects_known: bool,
}

impl NeedSources {
    fn scope<'a>(&'a self, agent: &'a str) -> crate::notification_levels::Scope<'a> {
        let project = if self.projects_known {
            Some(self.agent_projects.get(agent).map(String::as_str))
        } else {
            self.agent_projects.get(agent).map(|project| Some(project.as_str()))
        };
        crate::notification_levels::Scope { agent: Some(agent), project }
    }

    /// Asks that count as 需要你 (target agent's scope).
    pub fn ask_need(&self, ask: &Value) -> Option<(&'static str, crate::notification_levels::Decision)> {
        let scope = match ask["target"].as_str() {
            Some(target) => self.scope(target),
            None => Default::default(),
        };
        ask_need(ask, &self.evaluator, scope)
    }
}

pub fn needs_by_agent(sources: &NeedSources) -> BTreeMap<String, Vec<Value>> {
    let mut needs: BTreeMap<String, Vec<Value>> = BTreeMap::new();
    for (id, native, at) in &sources.native {
        if let Some((kind, title)) = native_need(native) {
            let decision = sources.evaluator.decide(&[native_event(kind)], sources.scope(id));
            if !decision.needs_you() {
                continue;
            }
            let mut need = json!({
                "kind": kind,
                "id": format!("native:{}", native["id"]),
                "activityLink": {
                    "blocker": kind,
                    "next": "openNativeRequest",
                    "target": {"kind": "nativeRequest", "sessionId": id, "requestId": native["id"]},
                },
                "title": title,
                "at": crate::management::instance::normalize_utc(at),
                "_attentionOccurrence": at,
                "level": decision.level,
            });
            if let Some((source, generation)) = sources.workflow_steps.get(id) {
                need["workflowStep"] = json!(source);
                need["workflowStep"]["runtimeGeneration"] = json!(generation);
                need["_attentionOccurrence"] = json!([generation, at]);
                let label = source.label.as_deref().filter(|label| !label.trim().is_empty())
                    .map(|label| preview_text(label, 48).unwrap_or_default())
                    .unwrap_or_else(|| format!("Step {}", source.call_index + 1));
                let name = preview_text(&source.name, 48).unwrap_or_default();
                need["title"] = json!(format!("Workflow {name} · {label}: {title}"));
            }
            needs.entry(id.clone()).or_default().push(need);
        }
    }
    for approval in &sources.approvals {
        let Some(id) = approval["requesterCutexSessionId"].as_str() else {
            continue;
        };
        let decision = sources.evaluator.decide(&["ownerApproval.pending"], sources.scope(id));
        if !decision.needs_you() {
            continue;
        }
        needs.entry(id.to_string()).or_default().push(json!({
            "kind": "ownerApproval",
            "id": approval["approvalId"],
            "activityLink": {
                "blocker": "approval",
                "next": "openApproval",
                "target": {"kind":"ownerApproval", "approvalId":approval["approvalId"]},
            },
            "title": title(approval["summary"].as_str().unwrap_or_default()),
            "at": approval["createdAt"].as_str().map(crate::management::instance::normalize_utc),
            "level": decision.level,
        }));
    }
    for request in &sources.personal_assistant_requests {
        let decision = sources.evaluator.decide(
            &["personalAssistant.requestPending"], sources.scope(&request.session_id),
        );
        if !decision.needs_you() {
            continue;
        }
        needs.entry(request.session_id.clone()).or_default().push(json!({
            "kind": "personalAssistantRequest",
            "id": request.request_id,
            "assistantId": request.assistant_id,
            "title": "Personal assistant request",
            "at": crate::management::instance::normalize_utc(&request.updated_at),
            "_attentionOccurrence": request.revision,
            "level": decision.level,
        }));
    }
    let mut asks: Vec<(&Value, &'static str, crate::notification_levels::Level)> = sources
        .asks
        .iter()
        .filter_map(|ask| sources.ask_need(ask).map(|(kind, decision)| (ask, kind, decision.level)))
        .collect();
    asks.sort_by(|a, b| a.0["createdAt"].as_str().cmp(&b.0["createdAt"].as_str()));
    for (ask, kind, level) in asks {
        let Some(target) = ask["target"].as_str() else {
            continue;
        };
        let decision = &ask["_continuationDecision"];
        let at = if kind == "continuationPaused" { &decision["requestedAt"] } else { &ask["createdAt"] };
        let mut need = json!({
            "kind": kind,
            "id": ask["askId"],
            "_attentionOccurrence": ask["_attentionOccurrence"],
            "activityLink": ask.get("activityLink"),
            "title": title(ask["title"].as_str().unwrap_or_default()),
            "at": at.as_str().map(crate::management::instance::normalize_utc),
            "level": level,
        });
        if kind == "continuationPaused" {
            need["_attentionOccurrence"] = decision["id"].clone();
            need["pauseReason"] = decision["reason"].clone();
            need["projectId"] = ask["projectId"].clone();
        }
        needs.entry(target.to_string()).or_default().push(need);
    }
    for record in sources.owner_notifications.iter().filter(|record| record.pending()) {
        needs.entry(record.agent_id.clone()).or_default().push(json!({
            "kind": if record.needs_reply { "ownerReply" } else { "ownerMessage" },
            "id": record.notification_id,
            "title": title(&record.text),
            "at": crate::management::instance::normalize_utc(&record.created_at),
            "level": record.effective_notification_level(),
        }));
    }
    for list in needs.values_mut() {
        list.sort_by(|a, b| a["at"].as_str().cmp(&b["at"].as_str()));
    }
    needs
}

// ---------------------------------------------------------------- rows

/// Per-agent facts from the session store / agent management.
#[derive(Clone, Debug, Default)]
pub struct AgentMeta {
    pub kind: &'static str,
    pub provider: &'static str,
    pub project_id: Option<String>,
}

fn later(a: Option<&str>, b: Option<&str>) -> Option<String> {
    let parse = |value: Option<&str>| {
        value.and_then(|v| chrono::DateTime::parse_from_rfc3339(v).ok())
    };
    match (parse(a), parse(b)) {
        (Some(x), Some(y)) => Some(if x >= y { a } else { b }.unwrap().to_string()),
        (Some(_), None) => a.map(str::to_string),
        (None, Some(_)) => b.map(str::to_string),
        (None, None) => None,
    }
}

/// One `agents[]` row from a `/v2/sessions` resource.
pub fn agent_row(
    session: &Value,
    meta: Option<&AgentMeta>,
    needs: &[Value],
    projection: Option<&AgentProjection>,
) -> Option<Value> {
    let id = session["cutexSessionId"].as_str()?;
    if matches!(session["lifecycle"].as_str(), Some("retired" | "archived")) {
        return None;
    }
    let runtime = &session["runtime"];
    // A stale turn or an idle work flag cannot override an explicit disconnect.
    // A legacy input may carry only the runtime status.
    let online = runtime["status"] == "online"
        && runtime.get("appServerConnected").is_none_or(|connected| connected == true)
        && runtime["connectionReason"].is_null();
    let runtime_status = match runtime["status"].as_str() {
        _ if online => "online",
        Some("error") => "error",
        Some("closing") => "closing",
        _ => "offline",
    };
    let work = runtime["workState"].as_str().filter(|_| online).unwrap_or("unknown");
    let busy = matches!(work, "generating" | "toolExecuting");
    // Attention identifies one observed open turn, independently of whether
    // the provider is producing a delta or executing a call at this instant.
    let observed_gap = online && work == "unknown"
        && runtime["observedForegroundTurn"] == true
        && runtime["activeTurnId"].as_str().is_some_and(|id| !id.is_empty());
    let status = if !needs.is_empty() {
        "needsInput"
    } else if !online {
        "offline"
    } else if busy || (observed_gap && runtime["legacyWorkingGap"] == true) {
        "working"
    } else if matches!(work, "idle" | "held") {
        "idle"
    } else {
        "unknown"
    };
    let preview = projection
        .and_then(|p| p.preview.clone())
        .or_else(|| {
            session
                .pointer("/activity/lastOutput/displayText")
                .and_then(Value::as_str)
                .and_then(|text| preview_text(text, PREVIEW_CHARS))
        });
    // Conversation activity only (turns, output, tools): never the runtime's
    // last event (a restart / reconnect) nor `updatedAt` (metadata, profile,
    // lifecycle), nor an interrupted turn's end (a resumed runtime interrupts
    // the turn a restart left in progress). Without any: the creation time.
    let last_activity = later(
        session.pointer("/activity/lastConversationAt").and_then(Value::as_str),
        projection
            .and_then(|p| p.last_turn.as_ref())
            .filter(|turn| turn.status != "interrupted")
            .map(|turn| turn.ended_at.as_str()),
    )
    .or_else(|| session["createdAt"].as_str().map(str::to_string))
    .map(|at| crate::management::instance::normalize_utc(&at));
    let running = runtime["activeTurnId"].as_str().filter(|_| busy || observed_gap).map(|turn_id| {
        json!({
            "turnId": turn_id,
            "observedAt": runtime["activeTurnObservedAt"].as_str()
                .map(crate::management::instance::normalize_utc),
        })
    });
    let runtime_error = (runtime["status"] == "error").then(|| {
        let need = json!({
            "kind": "runtimeError", "id": "runtime-error", "title": "Runtime error",
            "at": runtime["lastEventAt"].as_str().map(crate::management::instance::normalize_utc),
            "level": "needsYou",
            "_attentionOccurrence": [runtime["runtimeGeneration"], runtime["lastError"]],
        });
        attention::stamp_needs(id, &[need], None).into_iter().next()
    }).flatten();
    Some(json!({
        "id": id,
        "name": session["displayName"].as_str().unwrap_or(id),
        "kind": meta.map(|m| m.kind).unwrap_or("agent"),
        "projectId": meta.and_then(|m| m.project_id.clone()),
        "provider": meta.map(|m| m.provider).unwrap_or("codex"),
        "status": status,
        "needs": attention::stamp_needs(id, needs, runtime["runtimeGeneration"].as_u64()),
        "attentionRuntimeError": runtime_error,
        "runtimeStatus": runtime_status,
        "runtimeGeneration": runtime["runtimeGeneration"],
        "appServerConnected": online,
        "connectionReason": runtime["connectionReason"],
        "workState": work,
        "attentionRunning": running,
        "attentionLastTurnStartedAt": session["activity"]["lastTurnStartedAt"].as_str()
            .map(crate::management::instance::normalize_utc),
        "preview": preview,
        "lastActivityAt": last_activity,
        "lastTurn": projection.and_then(|p| p.last_turn.clone()).map(|mut turn| {
            turn.ended_at = crate::management::instance::normalize_utc(&turn.ended_at);
            turn
        }),
        "unreadTurns": projection.map(|p| p.unread_turns).unwrap_or(0),
    }))
}

/// Rows equal apart from fields that change on every event (used for
/// diffs; compares in place instead of copying both rows).
fn same_apart_from_activity(left: &Value, right: &Value) -> bool {
    match (left.as_object(), right.as_object()) {
        // serde_json maps are ordered by key, so equal rows iterate alike.
        (Some(left), Some(right)) => {
            let kept = |(key, _): &(&String, &Value)| key.as_str() != "lastActivityAt";
            left.iter().filter(kept).eq(right.iter().filter(kept))
        }
        _ => left == right,
    }
}

/// A synthesised summary (without cursor / capabilities).
#[derive(Clone, Debug, Default)]
pub struct Synthesis {
    pub agents: Vec<Value>,
    pub projects: Vec<Value>,
    pub approvals_count: usize,
    pub asks_count: usize,
    pub needs_you_count: usize,
    attention_unlisted: Vec<Value>,
}

pub fn synthesize(
    sessions: &[Value],
    meta: &HashMap<String, AgentMeta>,
    projects: &BTreeMap<String, Value>,
    sources: &NeedSources,
    projections: &HashMap<String, AgentProjection>,
) -> Synthesis {
    synthesize_with(sessions, meta, projects, sources, |id| projections.get(id))
}

fn synthesize_with<'a>(
    sessions: &[Value],
    meta: &HashMap<String, AgentMeta>,
    projects: &BTreeMap<String, Value>,
    sources: &NeedSources,
    projection: impl Fn(&str) -> Option<&'a AgentProjection>,
) -> Synthesis {
    let needs = needs_by_agent(sources);
    let mut agents = Vec::new();
    let mut listed = HashSet::new();
    for session in sessions {
        let Some(id) = session["cutexSessionId"].as_str() else {
            continue;
        };
        let agent_needs = needs.get(id).map(Vec::as_slice).unwrap_or(&[]);
        if let Some(row) = agent_row(session, meta.get(id), agent_needs, projection(id)) {
            listed.insert(id.to_string());
            agents.push(row);
        }
    }
    let mut used_projects = BTreeMap::new();
    for row in &agents {
        if let Some(project) = row["projectId"].as_str().and_then(|id| projects.get(id)) {
            used_projects.insert(project["id"].as_str().unwrap_or_default().to_string(), project.clone());
        }
    }
    let memberships = agents.iter().filter_map(|row| Some((row["id"].as_str()?.to_owned(), row["projectId"].as_str()?.to_owned()))).collect();
    let table_stats = super::project_table::from_sessions(&memberships, sessions);
    for (id, project) in &mut used_projects {
        table_stats.get(id).cloned().unwrap_or_default().apply(project);
    }
    let unlisted_needs = needs
        .iter()
        .filter(|(id, list)| !listed.contains(*id) && !list.is_empty())
        .map(|(id, list)| json!({"agentId": id, "needs": attention::stamp_needs(id, list, None)}))
        .collect::<Vec<_>>();
    let needs_you_count = agents
        .iter()
        .filter(|row| row["needs"].as_array().is_some_and(|n| !n.is_empty()))
        .count()
        + unlisted_needs.len();
    Synthesis {
        agents,
        projects: used_projects.into_values().collect(),
        approvals_count: sources.approvals.len(),
        asks_count: sources.asks.iter().filter(|ask| sources.ask_need(ask).is_some()).count(),
        needs_you_count,
        attention_unlisted: unlisted_needs,
    }
}

/// Summary events that turn the last emitted rows `previous` into `next`,
/// and the rows to remember as emitted. A row whose only change is
/// `lastActivityAt` is announced only when `activity_due(id)` (throttle);
/// otherwise its previously emitted row is kept so the change shows later.
pub fn diff_rows(
    previous: &BTreeMap<String, Value>,
    next: &[Value],
    activity_due: &dyn Fn(&str) -> bool,
) -> (Vec<PendingSummaryEvent>, BTreeMap<String, Value>) {
    let mut events = Vec::new();
    let mut emitted = BTreeMap::new();
    for row in next {
        let id = row["id"].as_str().unwrap_or_default().to_string();
        let changed = match previous.get(&id) {
            None => true,
            Some(old) if !same_apart_from_activity(old, row) => true,
            Some(old) if old == row => false,
            Some(_) => activity_due(&id),
        };
        if changed {
            events.push(("cutex/summary/agentChanged".to_string(), json!({ "agent": row })));
            emitted.insert(id, row.clone());
        } else {
            emitted.insert(id.clone(), previous.get(&id).cloned().unwrap_or_else(|| row.clone()));
        }
    }
    for id in previous.keys() {
        if !emitted.contains_key(id) {
            events.push(("cutex/summary/agentRemoved".to_string(), json!({ "id": id })));
        }
    }
    (events, emitted)
}

/// Activity-only changes of one agent are pushed at most this often.
pub const ACTIVITY_PUSH_INTERVAL: Duration = Duration::from_secs(30);

// ---------------------------------------------------------------- sources (host)

fn collect_meta_and_projects() -> (HashMap<String, AgentMeta>, BTreeMap<String, Value>) {
    let mut meta = HashMap::new();
    let mut projects = BTreeMap::new();
    // Borrow the cached store: this runs on every summary tick.
    let _ = crate::session::store::with_cutex_session_store(|store| {
        for record in store.sessions.values() {
            meta.insert(
                record.cutex_session_id.clone(),
                AgentMeta {
                    kind: if record.is_owned_session() { "chat" } else { "agent" },
                    provider: if let Some(session) = &record.dsh_session { session.flavor.runtime_name() } else if record.claude_session.is_some() { "claude" } else { "codex" },
                    project_id: None,
                },
            );
        }
    });
    if let Ok(snapshot) = crate::agent_management::AgentManagementStore::open_default()
        .and_then(|store| store.directory_snapshot_shared().map_err(anyhow::Error::new))
    {
        for (session_id, agent) in &snapshot.agents {
            if let Some(project_id) = crate::agent_management::current_project_id(&snapshot, agent) {
                let presentation = crate::agent_management::effective_presentation(
                    &project_id,
                    snapshot.project_presentations.get(&project_id),
                );
                let mut project = json!({
                    "id": project_id.as_str(),
                    "name": presentation.display_name,
                    "color": presentation.color,
                });
                if let Some(picture) = presentation.icon_picture {
                    project["presentation"] = json!({ "icon_picture": picture });
                }
                projects.insert(project_id.as_str().to_string(), project);
                if let Some(entry) = meta.get_mut(session_id.as_str()) {
                    entry.project_id = Some(project_id.as_str().to_string());
                }
            }
        }
    }
    (meta, projects)
}

/// Pending native requests the owner can still answer: the session's runtime
/// is online and the request belongs to its current runtime generation.
/// Requests of an offline / errored runtime cannot be answered (the native
/// process that asked is gone) and never count as needs.
pub fn answerable_native_requests(
    sessions: &[Value],
    pending: Vec<(String, u64, Value, String)>,
) -> Vec<(String, Value, String)> {
    let live: HashMap<&str, u64> = sessions
        .iter()
        .filter(|s| s.pointer("/runtime/status").and_then(Value::as_str) == Some("online"))
        .filter_map(|s| {
            Some((
                s["cutexSessionId"].as_str()?,
                s.pointer("/runtime/runtimeGeneration")?.as_u64()?,
            ))
        })
        .collect();
    pending
        .into_iter()
        .filter(|(id, generation, _, _)| live.get(id.as_str()) == Some(generation))
        .map(|(id, _, native, at)| (id, native, at))
        .collect()
}

fn collect_native_needs(
    sources: &mut NeedSources,
    sessions: &[Value],
    pending: Vec<(String, u64, Value, String)>,
    mut hidden_step: impl FnMut(&str) -> Option<(crate::workflows::store::StepSource, u64)>,
) {
    let listed: HashSet<_> = sessions.iter().filter_map(|row| row["cutexSessionId"].as_str()).collect();
    let (visible, hidden): (Vec<_>, Vec<_>) = pending.into_iter()
        .partition(|(id, ..)| listed.contains(id.as_str()));
    sources.native = answerable_native_requests(sessions, visible);
    let mut resolved = HashMap::new();
    for (id, generation, native, at) in hidden {
        if !matches!(native_need(&native), Some(("approval", _))) { continue; }
        let Some((step, current)) = resolved.entry(id.clone()).or_insert_with(|| hidden_step(&id)).as_ref() else { continue };
        if generation != *current { continue; }
        if let Some(project) = &step.project_id {
            sources.agent_projects.insert(id.clone(), project.clone());
        }
        sources.workflow_steps.insert(id.clone(), (step.clone(), generation));
        sources.native.push((id, native, at));
    }
}

fn collect_need_sources(meta: &HashMap<String, AgentMeta>) -> NeedSources {
    let approvals = crate::approvals::ApprovalStore::open_default()
        .and_then(|store| store.list(false, chrono::Utc::now()))
        .map(|records| {
            records
                .into_iter()
                .filter(|r| r.state == crate::approvals::ApprovalState::Pending)
                .filter_map(|r| serde_json::to_value(r).ok())
                .collect()
        })
        .unwrap_or_default();
    let asks = crate::asks::store::AskStore::open_default()
        .and_then(|store| store.overview(crate::asks::overview::Scope::Active))
        .map(|state| {
            let mut owner_questions = BTreeMap::<&str, BTreeSet<_>>::new();
            for question in state.questions.values().filter(|question| {
                question.state == crate::asks::model::QuestionState::Open
                    && (question.route == crate::asks::model::QuestionRoute::Owner
                        || question.routed_to_owner_at.is_some())
            }) {
                owner_questions.entry(&question.ask_id).or_default().insert(&question.question_id);
            }
            state
                .asks
                .values()
                .filter(|ask| ask.closed.is_none())
                .map(|ask| {
                    let mut summary = crate::asks::view::attention_summary(&state, ask);
                    if let Some(card) = crate::asks::continuation::approval::pending(ask) {
                        summary["_continuationDecision"] = json!({
                            "id": card.id, "requestedAt": card.requested_at, "reason": card.reason,
                        });
                    }
                    let questions = owner_questions.remove(ask.ask_id.as_str()).unwrap_or_default();
                    summary["_attentionOccurrence"] = json!([
                        ask.admission_occurrence, summary["attempts"], summary["holdSince"],
                        summary["review"], questions,
                    ]);
                    summary
                })
                .collect()
        })
        .unwrap_or_default();
    NeedSources {
        native: Vec::new(),
        workflow_steps: HashMap::new(),
        approvals,
        asks,
        personal_assistant_requests: crate::personal_assistants::owner_views::pending_owner_requests()
            .unwrap_or_else(|error| {
                eprintln!("host summary: personal assistant requests unavailable: {error:#}");
                Vec::new()
            }),
        owner_notifications: super::owner_notify::pending_records(),
        evaluator: crate::notification_levels::Evaluator::current(),
        agent_projects: meta
            .iter()
            .filter_map(|(id, meta)| Some((id.clone(), meta.project_id.clone()?)))
            .collect(),
        projects_known: !meta.is_empty(),
    }
}

fn collect<'a>(
    context: ManagementRequestContext,
    projection: impl Fn(&str) -> Option<&'a AgentProjection>,
) -> anyhow::Result<Synthesis> {
    let registry = (context.load_registry)()?;
    let sessions = super::session::summary_inputs(&registry, context.load_runtime_status)?;
    let (meta, projects) = collect_meta_and_projects();
    let mut sources = collect_need_sources(&meta);
    let pending = super::server_requests::pending_all().unwrap_or_default();
    let service = crate::workflows::engine::service();
    collect_native_needs(&mut sources, &sessions, pending, |id| {
        let step = service.as_ref()?.store().active_step_source(id).ok()??;
        let generation = super::session::hidden_runtime_generation(id, &registry, context.load_runtime_status).ok()??;
        Some((step, generation))
    });
    Ok(synthesize_with(&sessions, &meta, &projects, &sources, projection))
}

// ---------------------------------------------------------------- journal

#[derive(Clone, Debug)]
pub struct JournalEvent {
    pub seq: i64,
    pub name: String,
    pub data: Value,
}

pub struct Journal {
    db: Connection,
    // Only committed values. The hub's journal mutex serializes publication
    // with cursor reads, and readers keep immutable, structurally shared maps.
    published: std::cell::RefCell<Option<(i64, ProjectionSnapshot)>>,
}

impl Journal {
    pub fn open(path: &Path) -> anyhow::Result<Self> {
        if let Some(parent) = path.parent() {
            crate::management::client_tokens::ensure_private_dir(parent)?;
        }
        let db = Connection::open(path)?;
        db.busy_timeout(Duration::from_secs(2))?;
        db.execute_batch(
            "PRAGMA journal_mode=DELETE;
             CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
             CREATE TABLE IF NOT EXISTS agents(id TEXT PRIMARY KEY, projection TEXT, row TEXT);
             CREATE TABLE IF NOT EXISTS events(seq INTEGER PRIMARY KEY AUTOINCREMENT, at INTEGER NOT NULL, name TEXT NOT NULL, data TEXT NOT NULL);",
        )?;
        attention::initialize(&db)?;
        let journal = Self { db, published: Default::default() };
        if journal.meta("streamId")?.is_none() {
            journal.put_meta("streamId", &uuid::Uuid::new_v4().to_string())?;
        }
        Ok(journal)
    }

    fn meta(&self, key: &str) -> anyhow::Result<Option<String>> {
        Ok(self
            .db
            .query_row("SELECT value FROM meta WHERE key=?", [key], |r| r.get(0))
            .optional()?)
    }

    fn put_meta(&self, key: &str, value: &str) -> anyhow::Result<()> {
        self.db.execute(
            "INSERT INTO meta VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            params![key, value],
        )?;
        Ok(())
    }

    pub fn stream_id(&self) -> String {
        self.meta("streamId").ok().flatten().unwrap_or_default()
    }

    pub fn latest_seq(&self) -> anyhow::Result<Option<i64>> {
        Ok(self.db.query_row("SELECT MAX(seq) FROM events", [], |r| r.get(0))?)
    }

    pub fn earliest_seq(&self) -> anyhow::Result<Option<i64>> {
        Ok(self.db.query_row("SELECT MIN(seq) FROM events", [], |r| r.get(0))?)
    }

    /// Highest sequence ever assigned (survives pruning).
    fn assigned_seq(&self) -> anyhow::Result<i64> {
        Ok(self
            .db
            .query_row("SELECT seq FROM sqlite_sequence WHERE name='events'", [], |r| r.get(0))
            .optional()?
            .unwrap_or(0))
    }

    /// The sequence to replay after, or the 409 `cursor_expired` details.
    /// No cursor = live only. A cursor must be a sequence this journal
    /// assigned whose successors are all still retained.
    pub fn resolve_cursor(
        &self,
        after: Option<&str>,
        wanted_stream: Option<&str>,
    ) -> anyhow::Result<Result<i64, Value>> {
        let stream_id = self.stream_id();
        let latest = self.assigned_seq()?;
        let earliest = self.earliest_seq()?.unwrap_or(latest + 1);
        let Some(text) = after.map(str::trim).filter(|v| !v.is_empty()) else {
            return Ok(Ok(latest));
        };
        Ok(match text.parse::<i64>() {
            Ok(seq)
                if seq >= 0
                    && seq <= latest
                    && seq + 1 >= earliest
                    && wanted_stream.is_none_or(|s| s == stream_id) =>
            {
                Ok(seq)
            }
            _ => Err(json!({
                "streamId": stream_id,
                "earliestCursor": (earliest - 1).max(0).to_string(),
                "latestCursor": latest.to_string(),
            })),
        })
    }

    pub fn page_after(&self, after: i64, limit: usize) -> anyhow::Result<Vec<JournalEvent>> {
        let mut statement = self
            .db
            .prepare("SELECT seq, name, data FROM events WHERE seq > ? ORDER BY seq LIMIT ?")?;
        let rows = statement
            .query_map(params![after, limit as i64], |r| {
                Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows
            .into_iter()
            .map(|(seq, name, data)| JournalEvent {
                seq,
                name,
                data: serde_json::from_str(&data).unwrap_or(Value::Null),
            })
            .collect())
    }

    fn projection_view(&self) -> anyhow::Result<(ProjectionSnapshot, String, Option<i64>)> {
        // Pin the stream, cursor and data_version to one read transaction.
        // External repairs invalidate the map even when no events were added.
        let tx = self.db.unchecked_transaction()?;
        let stream = self.meta("streamId")?.unwrap_or_default();
        let latest = self.assigned_seq().ok().filter(|seq| *seq > 0);
        let version: i64 = tx.query_row("PRAGMA data_version", [], |row| row.get(0))?;
        let mut published = self.published.borrow_mut();
        if published.as_ref().is_none_or(|(v, _)| *v != version) {
            let mut snapshot = ProjectionSnapshot::new();
            let mut stmt = tx.prepare("SELECT id, projection FROM agents WHERE projection IS NOT NULL")?;
            let mut rows = stmt.query([])?;
            while let Some(row) = rows.next()? {
                let text: String = row.get(1)?;
                if let Ok(value) = serde_json::from_str(&text) {
                    snapshot.insert(row.get::<_, String>(0)?, Arc::new(value));
                }
            }
            *published = Some((version, snapshot));
        }
        let snapshot = published.as_ref().expect("loaded snapshot").1.clone();
        tx.commit()?;
        Ok((snapshot, stream, latest))
    }

    pub fn load_projections(&self) -> anyhow::Result<HashMap<String, AgentProjection>> {
        let mut statement = self.db.prepare("SELECT id, projection FROM agents WHERE projection IS NOT NULL")?;
        let rows = statement
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows
            .into_iter()
            .filter_map(|(id, text)| Some((id, serde_json::from_str(&text).ok()?)))
            .collect())
    }

    fn load_rows(&self) -> anyhow::Result<BTreeMap<String, Value>> {
        let mut statement = self.db.prepare("SELECT id, row FROM agents WHERE row IS NOT NULL")?;
        let rows = statement
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows
            .into_iter()
            .filter_map(|(id, text)| Some((id, serde_json::from_str(&text).ok()?)))
            .collect())
    }

    /// Persist the changed `projections`, the rows (when given: the
    /// persisted rows and their replacement; only the difference is
    /// written), the source checkpoint and append `events`; returns the
    /// journaled events.
    fn commit(
        &mut self,
        projections: &HashMap<String, AgentProjection>,
        rows: Option<RowsUpdate<'_>>,
        meta: &[(&str, String)],
        events: &[PendingSummaryEvent],
    ) -> anyhow::Result<Vec<JournalEvent>> {
        self.commit_tick(projections, rows, meta, events, AttentionTick::default())
    }

    fn commit_tick(
        &mut self,
        projections: &HashMap<String, AgentProjection>,
        rows: Option<RowsUpdate<'_>>,
        meta: &[(&str, String)],
        events: &[PendingSummaryEvent],
        attention_tick: AttentionTick<'_>,
    ) -> anyhow::Result<Vec<JournalEvent>> {
        let tx = self.db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        for (id, projection) in projections {
            tx.execute(
                "INSERT INTO agents(id, projection) VALUES(?,?) ON CONFLICT(id) DO UPDATE SET projection=excluded.projection",
                params![id, serde_json::to_string(projection)?],
            )?;
        }
        if let Some(RowsUpdate { previous, next }) = rows {
            for id in previous.keys().filter(|id| !next.contains_key(*id)) {
                tx.execute("UPDATE agents SET row=NULL WHERE id=?", [id])?;
            }
            for (id, row) in next.iter().filter(|(id, row)| previous.get(*id) != Some(*row)) {
                tx.execute(
                    "INSERT INTO agents(id, row) VALUES(?,?) ON CONFLICT(id) DO UPDATE SET row=excluded.row",
                    params![id, serde_json::to_string(row)?],
                )?;
            }
        }
        for (key, value) in meta {
            tx.execute(
                "INSERT INTO meta VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                params![key, value],
            )?;
        }
        let mut affected = attention::project(&tx, attention_tick.changes)?;
        if let Some(rows) = rows {
            let changed = |old: &Value, new: &Value| {
                old["needs"] != new["needs"]
                    || old["attentionRuntimeError"] != new["attentionRuntimeError"]
                    || old["attentionRunning"]["turnId"] != new["attentionRunning"]["turnId"]
                    || old["attentionLastTurnStartedAt"] != new["attentionLastTurnStartedAt"]
            };
            affected.extend(rows.previous.iter().filter(|(id, old)| {
                rows.next.get(*id).is_none_or(|new| changed(old, new))
            }).map(|(id, _)| id.clone()));
            affected.extend(rows.next.keys().filter(|id| !rows.previous.contains_key(*id)).cloned());
        }
        if let Some(sessions) = attention_tick.retained_sessions {
            attention::prune_removed_sessions(&tx, sessions)?;
        }
        if attention_tick.retained_sessions.is_some() || attention_tick.unlisted_changed || !affected.is_empty() {
            attention::settle_dismissals(&tx, chrono::Utc::now().timestamp())?;
        }
        let change = if attention_tick.unlisted_changed {
            Some((attention::CHANGED.into(), json!({"resync": true})))
        } else {
            (!affected.is_empty()).then(|| attention::event(&affected, None))
        };
        let journaled = Self::journal_events(&tx, events.iter().chain(change.iter()))?;
        tx.commit()?;
        if let Some((_, snapshot)) = self.published.get_mut() {
            for (id, projection) in projections {
                snapshot.insert(id.clone(), Arc::new(projection.clone()));
            }
        }
        Ok(journaled)
    }

    fn attention_ready(&self) -> anyhow::Result<bool> {
        Ok(self.meta(attention::FENCE)?.is_some())
    }

    fn unlisted_attention(&self) -> anyhow::Result<Vec<Value>> {
        self.meta(attention::UNLISTED)?
            .map(|text| serde_json::from_str(&text).map_err(Into::into))
            .unwrap_or_else(|| Ok(Vec::new()))
    }

    fn attention_snapshot(&self, person: &str) -> anyhow::Result<Value> {
        let (agents, unlisted, count) = attention::visible_needs(
            &self.db, person, &self.load_rows()?, &self.unlisted_attention()?
        )?;
        Ok(json!({
            "instanceId": crate::management::instance::instance_id(),
            "personKey": person,
            "cursor": {"streamId": self.stream_id(), "after": self.assigned_seq()?.to_string()},
            "agents": agents,
            "unlistedNeeds": unlisted,
            "needsYouCount": count,
        }))
    }

    fn attention_mutation(
        &mut self, person: &str, mutation: &attention::Mutation,
    ) -> Result<(usize, Vec<JournalEvent>), attention::MutationError> {
        use attention::MutationError::Database;
        let rows = self.load_rows().map_err(Database)?;
        let unlisted = self.unlisted_attention().map_err(Database)?;
        let tx = self.db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let (changed, affected) = mutation.apply(&tx, person, &rows, &unlisted)?;
        let events = if changed == 0 {
            Vec::new()
        } else {
            Self::journal_events(&tx, [&attention::event(&affected, Some(person))]).map_err(Database)?
        };
        tx.commit()?;
        Ok((changed, events))
    }

    fn journal_events<'a>(
        tx: &rusqlite::Transaction<'_>,
        events: impl IntoIterator<Item = &'a PendingSummaryEvent>,
    ) -> anyhow::Result<Vec<JournalEvent>> {
        let now = chrono::Utc::now().timestamp();
        let mut journaled = Vec::new();
        for (name, data) in events {
            tx.execute(
                "INSERT INTO events(at, name, data) VALUES(?,?,?)",
                params![now, name, serde_json::to_string(data)?],
            )?;
            journaled.push(JournalEvent {
                seq: tx.last_insert_rowid(),
                name: name.clone(),
                data: data.clone(),
            });
        }
        tx.execute("DELETE FROM events WHERE at < ?", [now - RETENTION_SECONDS])?;
        tx.execute(
            "DELETE FROM events WHERE seq <= (SELECT MAX(seq) FROM events) - ?",
            [MAX_JOURNAL_ROWS],
        )?;
        Ok(journaled)
    }
}

#[derive(Default)]
struct AttentionTick<'a> {
    changes: &'a [attention::SourceChange],
    unlisted_changed: bool,
    retained_sessions: Option<&'a crate::session::model::CutexSessionStore>,
}

/// New summary rows against the rows the journal holds (`previous`).
#[derive(Clone, Copy)]
pub struct RowsUpdate<'a> {
    pub previous: &'a BTreeMap<String, Value>,
    pub next: &'a BTreeMap<String, Value>,
}

// ---------------------------------------------------------------- hub

type Subscriber = (mpsc::SyncSender<JournalEvent>, Arc<AtomicBool>);

/// Journal + live subscribers of this daemon.
pub struct Hub {
    journal: Mutex<Journal>,
    subscribers: Mutex<Vec<Subscriber>>,
    dirty: AtomicBool,
    stopping: AtomicBool,
    wake: OnceLock<mpsc::SyncSender<()>>,
    /// Owner reads waiting for the summary thread: (cutexSessionId, at).
    reads: Mutex<Vec<(String, String)>>,
}

impl Hub {
    pub fn new(journal: Journal) -> Self {
        Self {
            journal: Mutex::new(journal),
            subscribers: Mutex::new(Vec::new()),
            dirty: AtomicBool::new(true),
            stopping: AtomicBool::new(false),
            wake: OnceLock::new(),
            reads: Mutex::new(Vec::new()),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Journal> {
        self.journal.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn publish(&self, events: &[JournalEvent]) {
        let mut subscribers = self
            .subscribers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for event in events {
            subscribers.retain(|(sender, lagged)| match sender.try_send(event.clone()) {
                Ok(()) => true,
                Err(mpsc::TrySendError::Full(_)) => {
                    lagged.store(true, Ordering::SeqCst);
                    false
                }
                Err(mpsc::TrySendError::Disconnected(_)) => false,
            });
        }
    }

    /// Queue an owner read; applied by the summary thread on its next tick.
    pub fn queue_read(&self, cutex_session_id: String, at: String) {
        self.reads
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push((cutex_session_id, at));
        if !self.dirty.swap(true, Ordering::SeqCst) { self.signal(); }
    }

    fn signal(&self) {
        // Reads and stop live in the hub. A single pending wake covers both.
        if let Some(sender) = self.wake.get() { let _ = sender.try_send(()); }
    }

    fn take_reads(&self) -> Vec<(String, String)> {
        std::mem::take(&mut *self.reads.lock().unwrap_or_else(std::sync::PoisonError::into_inner))
    }

    /// Journal events and publish them (single writer: the caller holds no lock).
    pub fn append(
        &self,
        projections: &HashMap<String, AgentProjection>,
        rows: Option<RowsUpdate<'_>>,
        meta: &[(&str, String)],
        events: &[PendingSummaryEvent],
    ) -> anyhow::Result<Vec<JournalEvent>> {
        let mut journal = self.lock();
        let journaled = journal.commit(projections, rows, meta, events)?;
        // Publish while holding the journal lock so a subscriber registered
        // under the same lock sees each event exactly once.
        self.publish(&journaled);
        Ok(journaled)
    }
}

static HUB: OnceLock<Arc<Hub>> = OnceLock::new();

fn hub() -> Option<&'static Arc<Hub>> {
    HUB.get()
}

/// Publish only the locator. Owner devices fetch notification content from its bounded store.
pub(super) fn service_notification_ready(entry: &crate::services::notifications::Entry) {
    let Some(hub) = hub() else { return };
    let notice = &entry.notice;
    if hub.append(&HashMap::new(), None, &[], &[(
        "cutex/summary/serviceNotification".into(),
        json!({"id": notice.id, "slug": notice.slug, "desktop": notice.desktop, "phone": notice.phone}),
    )]).is_err() {
        eprintln!("service notification summary receipt could not be journaled");
    }
}

/// Owner read the session (`/v2/notifications/ack` on its thread). Only
/// queued: the summary thread is the single writer of projections, so a
/// read cannot be overwritten by a tick that loaded them earlier.
pub fn mark_read_thread(thread_id: &str) {
    let Some(hub) = hub() else { return };
    let Ok(store) = crate::session::store::load_cutex_session_store_shared() else {
        return;
    };
    let Some(id) = store
        .sessions
        .values()
        .find(|r| r.app_server_thread_id() == Some(thread_id))
        .map(|r| r.cutex_session_id.clone())
    else {
        return;
    };
    hub.queue_read(
        id,
        crate::management::instance::now_utc(),
    );
}

/// `POST /v2/summary/read {agentId}` (capability `summary-read`): the owner
/// read this agent. Clears `unreadTurns` (applied by the summary thread
/// within a tick, then announced as `agentChanged`) and acknowledges the
/// session's notification reminder whatever its id.
pub fn handle_read(stream: &mut TcpStream, request: &SimpleHttpRequest) -> anyhow::Result<()> {
    let bad = |stream: &mut TcpStream, message: &str| {
        super::server::write_v2_error(stream, 400, "Bad Request", "invalid_request", message, false, json!({}))
    };
    let body: Value = match serde_json::from_slice(&request.body) {
        Ok(body) => body,
        Err(_) => return bad(stream, "JSON body {agentId} required"),
    };
    let Some(agent_id) = body["agentId"].as_str().filter(|id| !id.is_empty() && id.len() <= 200) else {
        return bad(stream, "agentId (a cutexSessionId) required");
    };
    if let Some(key) = body.as_object().and_then(|o| o.keys().find(|k| *k != "agentId")) {
        return bad(stream, &format!("unsupported field: {key}"));
    }
    let store = crate::session::store::load_cutex_session_store_shared()?;
    let Some(record) = store.sessions.get(agent_id) else {
        return super::server::write_v2_error(
            stream,
            404,
            "Not Found",
            "session_not_found",
            "no cutex session has this id",
            false,
            json!({ "agentId": agent_id }),
        );
    };
    let at = crate::management::instance::now_utc();
    let summary = match hub() {
        Some(hub) => {
            hub.queue_read(agent_id.to_string(), at.clone());
            true
        }
        None => false,
    };
    let notification = match record.app_server_thread_id() {
        Some(thread) => crate::notify::state::mark_thread_read(thread).unwrap_or_else(|error| {
            eprintln!("summary read: notification state: {error:#}");
            false
        }),
        None => false,
    };
    // Owner-notify messages of this agent count as seen (alerts close).
    let owner_messages = super::owner_notify::mark_agent_read(agent_id);
    write_json_response(
        stream,
        200,
        "OK",
        &json!({
            "agentId": agent_id,
            "readAt": at,
            "summaryQueued": summary,
            "notificationAcknowledged": notification,
            "ownerMessagesAcknowledged": owner_messages,
        }),
    )
}

const RELAY_ENROLLMENTS_CHANGED: &str = "cutex/summary/relayEnrollmentsChanged";

fn publish_relay_enrollments(hub: &Hub, last_revision: &mut u64, revision: u64) -> anyhow::Result<()> {
    if revision == *last_revision {
        return Ok(());
    }
    hub.append(&HashMap::new(), None, &[], &[
        (RELAY_ENROLLMENTS_CHANGED.into(), json!({"changed": true})),
    ])?;
    *last_revision = revision;
    Ok(())
}

/// Cancels an idle worker without waiting for database IO on shutdown.
#[must_use = "keep the worker until the management listeners return"]
pub struct SummaryWorker(Arc<Hub>);

impl Drop for SummaryWorker {
    fn drop(&mut self) {
        self.0.stopping.store(true, Ordering::Release);
        self.0.signal();
    }
}

fn wait_for_tick(hub: &Hub, wake: &mpsc::Receiver<()>, timeout: Duration) -> bool {
    if hub.stopping.load(Ordering::Acquire) { return false; }
    let received = checked_operation!(ThreadWait, wake.recv_timeout(timeout));
    !matches!(received, Err(mpsc::RecvTimeoutError::Disconnected))
        && !hub.stopping.load(Ordering::Acquire)
}

/// Start the summary thread (daemon only; once).
pub fn start(context: ManagementRequestContext) -> anyhow::Result<Option<SummaryWorker>> {
    let path = crate::config::paths::config_dir()?.join("summary").join("summary.sqlite3");
    let journal = Journal::open(&path)?;
    let hub = Arc::new(Hub::new(journal));
    let (sender, wake) = mpsc::sync_channel(1);
    let _ = hub.wake.set(sender);
    if HUB.set(hub.clone()).is_err() {
        return Ok(None);
    }
    let worker = SummaryWorker(hub.clone());
    std::thread::Builder::new()
        .name("cutex-summary".into())
        .spawn(move || {
            let mut state = TickState::default();
            let mut last_error: Option<String> = None;
            let mut relay_revision = 0;
            while !hub.stopping.load(Ordering::Acquire) && !crate::app_server::runtime::acp_daemon_stopping() {
                let relay_update = crate::management::relay::credentials::enrollment_change_revision()
                    .map_or(Ok(()), |revision| publish_relay_enrollments(&hub, &mut relay_revision, revision));
                match relay_update.and(tick(&hub, context, &mut state)) {
                    Ok(()) => last_error = None,
                    Err(error) => {
                        let text = format!("{error:#}");
                        if last_error.as_deref() != Some(text.as_str()) {
                            eprintln!("host summary warning: {text}");
                            last_error = Some(text);
                        }
                    }
                }
                if !wait_for_tick(&hub, &wake, TICK) { break; }
            }
        })?;
    Ok(Some(worker))
}

/// In-memory state of the summary thread between ticks.
#[derive(Default)]
struct TickState {
    last_full: Option<Instant>,
    /// Captured before a replay that reached the tail. Never hide a racing
    /// append, a partial page budget, a pending backfill or a failed tick.
    caught_up: Option<super::journal_watch::Stamp>,
    #[cfg(test)]
    replay_pages: usize,
    last_attention_gc: Option<Instant>,
    owner_backfill_done: bool,
    /// Last `agentChanged` per agent (activity-only throttle).
    last_pushed: HashMap<String, Instant>,
    /// What the journal holds after the last successful commit (the summary
    /// thread is its only writer). `None` = read it from the journal: at
    /// start and after a failed tick.
    persisted: Option<Persisted>,
}

/// The summary thread's view of the journal's agents table and meta.
struct Persisted {
    projections: ProjectionSnapshot,
    rows: BTreeMap<String, Value>,
    checkpoint: Option<(String, String)>,
    initialized: bool,
    approvals_count: Option<usize>,
    asks_count: Option<usize>,
    attention_fence: Option<(String, u64)>,
    attention_unlisted: Vec<Value>,
}

impl Persisted {
    fn load(journal: &Journal) -> anyhow::Result<Self> {
        let count = |key: &str| -> anyhow::Result<Option<usize>> {
            Ok(journal.meta(key)?.and_then(|v| v.parse::<usize>().ok()))
        };
        Ok(Self {
            projections: journal.projection_view()?.0,
            rows: journal.load_rows()?,
            checkpoint: journal
                .meta("sourceCheckpoint")?
                .and_then(|text| serde_json::from_str::<(String, String)>(&text).ok()),
            initialized: journal.meta("initialized")?.is_some(),
            approvals_count: count("approvalsCount")?,
            asks_count: count("asksCount")?,
            attention_fence: journal.meta(attention::FENCE)?
                .map(|value| serde_json::from_str(&value)).transpose()?,
            attention_unlisted: journal.unlisted_attention()?,
        })
    }
}

#[cfg(test)]
static JOURNAL_STATE_LOADS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

// These fragments carry neither projection changes nor attention changes.
// Advance both replay cursors, but let periodic synthesis pick up unrelated
// activity. Lifecycle, completion, owner action and unknown events stay eager.
fn streaming_fragment(event: &EventEnvelope) -> bool {
    event.source == super::model::EventSource::AppServer
        && event.cutex.is_none()
        && event.native.as_ref().is_some_and(|native| {
            native.kind == NativeMessageKind::Notification
                && matches!(
                    native.message["method"].as_str(),
                    Some(
                        "item/agentMessage/delta"
                            | "item/reasoning/textDelta"
                            | "item/reasoning/summaryTextDelta"
                            | "item/commandExecution/outputDelta"
                            | "item/fileChange/outputDelta"
                            | "thread/tokenUsage/updated"
                    )
                )
        })
}

fn tick(hub: &Hub, context: ManagementRequestContext, state: &mut TickState) -> anyhow::Result<()> {
    let last_full = &mut state.last_full;
    let first_synthesis = last_full.is_none();
    let repository = super::repository::management_v2_repository()?;
    let stamp = super::journal_watch::stamp(repository.root());
    if state.persisted.is_some() && state.owner_backfill_done
        && state.caught_up.as_ref() == Some(&stamp)
        && stamp.iter().all(Option::is_some)
        && state.last_attention_gc.is_some_and(|at| at.elapsed() < Duration::from_secs(3600))
        && !hub.dirty.load(Ordering::SeqCst)
        && last_full.is_some_and(|at| at.elapsed() < FULL_REFRESH) {
        return Ok(());
    }
    state.caught_up = None;
    // Reuse the state of the last commit instead of re-reading (and
    // re-parsing) every projection and row each second. Taken out, so an
    // error below leaves it unset and the next tick reloads.
    let persisted = match state.persisted.take() {
        Some(persisted) => persisted,
        None => {
            #[cfg(test)]
            JOURNAL_STATE_LOADS.fetch_add(1, Ordering::Relaxed);
            Persisted::load(&hub.lock())?
        }
    };
    let Persisted {
        projections: persisted_projections,
        rows: previous_rows,
        checkpoint,
        initialized,
        approvals_count: counts_approvals,
        asks_count: counts_asks,
        attention_fence,
        attention_unlisted: mut unlisted,
    } = persisted;
    let source_head = || -> anyhow::Result<_> {
        let head = repository.checkpoint()?;
        Ok((head.stream_id, head.sequence))
    };
    let mut fence = match &attention_fence {
        Some(previous) => previous.clone(),
        None => source_head()?,
    };
    let mut attention_changes = Vec::new();
    let mut owner_evidence = attention::OwnerEvidence::default();
    let mut unlisted_changed = false;
    let mut projections = ProjectionChanges::new(&persisted_projections);
    let dirty = hub.dirty.swap(false, Ordering::SeqCst);
    let reads = hub.take_reads();
    for (id, at) in &reads {
        projections.mark_read(id, at);
    }
    let mut events: Vec<PendingSummaryEvent> = Vec::new();
    // First run: replay the native log and establish rows without announcing.
    let silent = !initialized;
    let mut position = checkpoint.clone();
    let mut consumed = 0usize;
    let mut needs_synthesis = false;
    let mut resync = false;
    for _ in 0..20 {
        let query = ReplayQuery {
            stream_id: position.as_ref().map(|(stream, _)| stream.clone()),
            after: position.as_ref().map(|(_, cursor)| cursor.clone()),
            limit: PAGE_LIMIT,
            cutex_session_id: None,
        };
        #[cfg(test)]
        { state.replay_pages += 1; }
        let page = match repository.page(query) {
            Ok(page) => page,
            Err(ReplayError::CursorExpired { .. } | ReplayError::StreamChanged { .. }) => {
                // The native log moved on: restart from its beginning, silently.
                position = None;
                resync = true;
                continue;
            }
            Err(error) => return Err(error.into()),
        };
        if page.stream_id != fence.0 {
            fence = source_head()?;
            if fence.0 != page.stream_id {
                anyhow::bail!("summary source stream changed while capturing attention fence");
            }
        }
        for event in &page.events {
            let fragment = streaming_fragment(event);
            if event.sequence > fence.1 {
                fence.1 = event.sequence;
                if !fragment {
                    owner_evidence.lease(event);
                    if let Some(change) = attention::source_change(event) {
                        if let attention::SourceChange::Ended { agent, turn, .. } = &change {
                            owner_evidence.turn(agent, turn);
                        }
                        attention_changes.push(change);
                    }
                }
            }
            if !fragment {
                needs_synthesis = true;
                if let Some(summary_event) = projections.apply(event) {
                    if !silent && !resync {
                        events.push(summary_event);
                    }
                }
            }
            position = Some((event.stream_id.clone(), event.cursor.clone()));
        }
        consumed += page.events.len();
        if position.is_none() {
            position = page.checkpoint.cursor.clone().map(|cursor| (page.stream_id.clone(), cursor));
        }
        if !page.has_more {
            state.caught_up = Some(stamp);
            break;
        }
    }
    if silent || resync {
        // A replayed log says nothing about what the owner has read.
        projections.clear_unread();
    }
    let full_due = last_full.is_none_or(|at| at.elapsed() >= FULL_REFRESH)
        || needs_synthesis || dirty || !reads.is_empty() || silent || resync;
    let attention_gc_due = state.last_attention_gc.is_none_or(|at| at.elapsed() >= Duration::from_secs(3600));
    let mut rows_to_store = None;
    let mut counts = (counts_approvals, counts_asks);
    let mut meta: Vec<(&str, String)> = Vec::new();
    let backfill = if state.owner_backfill_done {
        None
    } else {
        let journal = hub.lock();
        let cursor = journal.meta(attention::OWNER_BACKFILL)?.unwrap_or_default();
        Some(attention::owner_backfill_page(&journal.db, cursor.parse().unwrap_or(0))?)
    };
    if let Some(page) = &backfill {
        for (_, agent, turn) in page {
            owner_evidence.turn(agent, turn);
        }
    }
    if let Some(position) = &position {
        meta.push(("sourceCheckpoint", serde_json::to_string(position)?));
    }
    let fence_changed = attention_fence.as_ref() != Some(&fence);
    if fence_changed {
        meta.push((attention::FENCE, serde_json::to_string(&fence)?));
    }
    if full_due {
        *last_full = Some(Instant::now());
        let synthesis = collect(context, |id| projections.get(id))?;
        for row in &synthesis.agents {
            let Some(agent) = row["id"].as_str() else { continue };
            let running = &row["attentionRunning"]["turnId"];
            if first_synthesis || previous_rows.get(agent).is_none_or(|old| old["attentionRunning"]["turnId"] != *running) {
                if let Some(turn) = running.as_str() {
                    owner_evidence.turn(agent, turn);
                }
            }
        }
        if synthesis.attention_unlisted != unlisted {
            if workflow_needs(&synthesis.attention_unlisted) != workflow_needs(&unlisted) {
                resync = true;
            }
            unlisted = synthesis.attention_unlisted.clone();
            meta.push((attention::UNLISTED, serde_json::to_string(&unlisted)?));
            unlisted_changed = true;
        }
        let now = Instant::now();
        let last_pushed = &state.last_pushed;
        let activity_due = |id: &str| {
            last_pushed
                .get(id)
                .is_none_or(|at| now.duration_since(*at) >= ACTIVITY_PUSH_INTERVAL)
        };
        let (changes, emitted) = diff_rows(&previous_rows, &synthesis.agents, &activity_due);
        if resync {
            events.push(("cutex/summary/resync".to_string(), json!({ "reason": "sourceReset" })));
        } else {
            for (_, data) in &changes {
                if let Some(id) = data.pointer("/agent/id").and_then(Value::as_str) {
                    state.last_pushed.insert(id.to_string(), now);
                }
            }
            events.extend(changes);
        }
        state.last_pushed.retain(|id, _| emitted.contains_key(id));
        if counts_approvals != Some(synthesis.approvals_count) {
            events.push((
                "cutex/summary/approvalsChanged".to_string(),
                json!({ "count": synthesis.approvals_count }),
            ));
        }
        if counts_asks != Some(synthesis.asks_count) {
            events.push((
                "cutex/summary/asksChanged".to_string(),
                json!({ "count": synthesis.asks_count }),
            ));
        }
        meta.push(("approvalsCount", synthesis.approvals_count.to_string()));
        meta.push(("asksCount", synthesis.asks_count.to_string()));
        counts = (Some(synthesis.approvals_count), Some(synthesis.asks_count));
        rows_to_store = Some(emitted);
    }
    if silent {
        events.clear();
        meta.push(("initialized", chrono::Utc::now().to_rfc3339()));
    }
    let mut backfill_completed = false;
    match owner_evidence.resolve() {
        Ok(observations) => {
            let reverted: BTreeSet<_> = attention_changes.iter().filter_map(|change| {
                if let attention::SourceChange::Reverted { agent, removed, .. } = change {
                    return Some(removed.iter().map(move |turn| (agent.as_str(), turn.as_str())));
                }
                None
            }).flatten().collect();
            let observations: Vec<_> = observations.into_iter().filter(|observation| {
                let attention::SourceChange::OwnerInput { agent, turn } = observation else { return true };
                !reverted.contains(&(agent.as_str(), turn.as_str()))
            }).collect();
            attention_changes.extend(observations);
            if let Some(page) = &backfill {
                backfill_completed = page.is_empty();
                if let Some((seq, _, _)) = page.last() {
                    meta.push((attention::OWNER_BACKFILL, seq.to_string()));
                }
            }
        }
        Err(error) => eprintln!("attention owner evidence deferred: {error:#}"),
    }
    let rows_changed = rows_to_store.as_ref().is_some_and(|rows| *rows != previous_rows);
    // The journal keeps its checkpoint when no position was found.
    let next_checkpoint = position.clone().or(checkpoint.clone());
    if !silent && consumed == 0 && reads.is_empty() && !rows_changed && events.is_empty() && position == checkpoint && !fence_changed && !unlisted_changed && !attention_gc_due
        && backfill.is_none() && attention_changes.is_empty() {
        // Nothing is written: keep exactly what the journal holds.
        state.persisted = Some(Persisted {
            projections: persisted_projections,
            rows: previous_rows,
            checkpoint: next_checkpoint,
            initialized,
            approvals_count: counts.0,
            asks_count: counts.1,
            attention_fence: Some(fence),
            attention_unlisted: unlisted,
        });
        return Ok(());
    }
    if !rows_changed {
        rows_to_store = None;
    }
    // Only projections that differ from the journal's are written.
    let changed_projections = projections.into_changes();
    let retained_sessions = if attention_gc_due {
        Some(crate::session::store::load_cutex_session_store_shared()?)
    } else {
        None
    };
    let mut journal = hub.lock();
    let journaled = journal.commit_tick(
        &changed_projections,
        rows_to_store.as_ref().map(|next| RowsUpdate {
            previous: &previous_rows,
            next,
        }),
        &meta,
        &events,
        AttentionTick {
            changes: &attention_changes,
            unlisted_changed,
            retained_sessions: retained_sessions.as_deref(),
        },
    )?;
    if backfill_completed { state.owner_backfill_done = true; }
    hub.publish(&journaled);
    if attention_gc_due { state.last_attention_gc = Some(Instant::now()); }
    // Persisted::load initialized the journal view. Reuse the exact map
    // updated above, including changes published while this tick ran.
    let projections = journal.published.get_mut().as_ref()
        .ok_or_else(|| anyhow::anyhow!("missing committed projections"))?.1.clone();
    state.persisted = Some(Persisted {
        projections,
        rows: rows_to_store.unwrap_or(previous_rows),
        checkpoint: next_checkpoint,
        initialized: initialized || silent,
        approvals_count: counts.0,
        asks_count: counts.1,
        attention_fence: Some(fence),
        attention_unlisted: unlisted,
    });
    Ok(())
}

// ---------------------------------------------------------------- HTTP

fn attention_person() -> Result<String, crate::management::users::UserError> {
    use crate::management::users::{UserError, UserStore};
    let store = UserStore::open_default().map_err(|_| {
        UserError::new(503, "attention_unavailable", "owner person registry is unavailable")
    })?;
    crate::management::user_layout::attention_person_key(&store)
}

pub(super) fn handle_attention(
    stream: &mut TcpStream, request: &SimpleHttpRequest, path: &str,
) -> anyhow::Result<()> {
    use attention::MutationError;
    use super::server::write_v2_error;
    let unavailable = |stream: &mut TcpStream| write_v2_error(
        stream, 503, "Service Unavailable", "attention_unavailable",
        "the host attention projection is unavailable", true, json!({}),
    );
    let invalid = |stream: &mut TcpStream| write_v2_error(
        stream, 400, "Bad Request", "invalid_request",
        "invalid attention request", false, json!({}),
    );
    if request.path.contains('?') {
        return invalid(stream);
    }
    let Some(hub) = hub() else { return unavailable(stream) };
    let person = match attention_person() {
        Ok(person) => person,
        Err(error) => return write_v2_error(
            stream, error.status, crate::management::users::reason_phrase(error.status),
            error.code, &error.message, error.status == 503, error.details,
        ),
    };
    let mut journal = hub.lock();
    if !journal.attention_ready().unwrap_or(false) {
        drop(journal);
        return unavailable(stream);
    }
    if path == attention::SNAPSHOT_PATH {
        let snapshot = journal.attention_snapshot(&person);
        drop(journal);
        return match snapshot {
            Ok(snapshot) => write_json_response(stream, 200, "OK", &snapshot),
            Err(error) => {
                eprintln!("host attention projection could not be read: {error:#}");
                unavailable(stream)
            }
        };
    }
    let Some(mutation) = attention::Mutation::parse(path, &request.body) else {
        drop(journal);
        return invalid(stream);
    };
    let result = journal.attention_mutation(&person, &mutation);
    if let Ok((_, events)) = &result {
        hub.publish(events);
    }
    drop(journal);
    match result {
        Ok((changed, _)) => write_json_response(stream, 200, "OK", &json!({"changed": changed})),
        Err(MutationError::Stale) => write_v2_error(
            stream, 409, "Conflict", "attention_stale",
            "refresh attention before marking a reply read", false, json!({}),
        ),
        Err(MutationError::Limit) => write_v2_error(
            stream, 409, "Conflict", "attention_dismissal_limit",
            "the owner person has reached the dismissal limit", false, json!({}),
        ),
        Err(MutationError::Database(error)) => {
            eprintln!("host attention projection could not be updated: {error:#}");
            unavailable(stream)
        }
    }
}

/// `GET /v2/summary`.
pub fn handle_summary(
    stream: &mut TcpStream,
    request: &SimpleHttpRequest,
    context: ManagementRequestContext,
    repository: &EventRepository,
) -> anyhow::Result<()> {
    let value = if super::project_table::enabled(&request.path) {
        summary_resource_with_table(context, repository, true)?
    } else { summary_resource(context, repository)? };
    write_json_response(stream, 200, "OK", &value)
}

fn workflow_needs(unlisted: &[Value]) -> Vec<Value> {
    unlisted.iter().flat_map(|group| group["needs"].as_array().into_iter().flatten())
        .filter(|need| need["workflowStep"].is_object()).cloned().collect()
}

/// The `GET /v2/summary` body.
pub(super) fn summary_resource(
    context: ManagementRequestContext,
    repository: &EventRepository,
) -> anyhow::Result<Value> {
    summary_resource_with_table(context, repository, false)
}

pub(super) fn summary_resource_with_table(
    context: ManagementRequestContext,
    _repository: &EventRepository,
    include_table: bool,
) -> anyhow::Result<Value> {
    let (projections, stream_id, latest) = match hub() {
        Some(hub) => hub.lock().projection_view()?,
        None => (ProjectionSnapshot::new(), String::new(), None),
    };
    let mut synthesis = collect(context, |id| projections.get(id).map(Arc::as_ref))?;
    if !include_table {
        for project in &mut synthesis.projects {
            if let Some(row) = project.as_object_mut() { row.remove("last_activity_at"); row.remove("online_member_count"); }
        }
    }
    let host = crate::platform::host::current_host_name();
    let capabilities = super::capabilities::capabilities_resource()["featureList"].clone();
    Ok(json!({
            "hostId": host,
            "hostName": host,
            "instanceId": crate::management::instance::instance_id(),
            "capabilities": capabilities,
            "cursor": { "streamId": stream_id, "after": latest.unwrap_or(0).to_string() },
            "generatedAt": crate::management::instance::now_utc(),
            "projects": synthesis.projects,
            "agents": synthesis.agents,
            "workflowNeeds": workflow_needs(&synthesis.attention_unlisted),
            "needsYouCount": synthesis.needs_you_count,
        }))
}

fn write_summary_event(stream: &mut impl Write, event: &JournalEvent) -> anyhow::Result<()> {
    let _push = super::control_timing::http::push();
    let mut data = std::borrow::Cow::Borrowed(&event.data);
    if event.name == attention::CHANGED {
        if let Some(data) = data.to_mut().as_object_mut() {
            data.remove("_attentionAudience");
        }
    }
    write!(
        stream,
        "id: {}\nevent: {}\ndata: {}\n\n",
        event.seq,
        event.name,
        serde_json::to_string(data.as_ref())?
    )?;
    stream.flush()?;
    Ok(())
}

/// `GET /v2/summary/events`.
pub fn handle_events(stream: &mut TcpStream, request: &SimpleHttpRequest) -> anyhow::Result<()> {
    let token = crate::management::listeners::current_client_token();
    let full_device = token.as_ref().is_none_or(|token| token.scope.is_full());
    let attention_device = full_device || token.as_ref().is_some_and(attention::allows_narrowed_device);
    let person = attention_device.then(|| attention_person().ok()).flatten();
    handle_events_filtered(stream, request, &mut |event| {
        if event.name == attention::CHANGED {
            return attention::visible(&event.data, person.as_deref());
        }
        full_device || event.name != "cutex/summary/serviceNotification"
    })
}

fn relay_enrollments_event_visible(name: &str, owner_local: bool) -> bool {
    name != RELAY_ENROLLMENTS_CHANGED || owner_local
}

/// `handle_events` writing only the journal events `visible` accepts (a
/// non-owner user's scope, P1 users).
pub(super) fn handle_events_filtered(
    stream: &mut TcpStream,
    request: &SimpleHttpRequest,
    visible: &mut dyn FnMut(&JournalEvent) -> bool,
) -> anyhow::Result<()> {
    let Some(hub) = hub() else {
        return super::server::write_v2_error(
            stream,
            503,
            "Service Unavailable",
            "summary_unavailable",
            "the host summary is not running in this process",
            true,
            json!({}),
        );
    };
    let after_text = crate::http::query::query_value(&request.path, "after")
        .or_else(|| request.headers.get("last-event-id").cloned());
    let wanted_stream = crate::http::query::query_value(&request.path, "streamId");
    let (receiver, lagged, backlog) = {
        let journal = hub.lock();
        let after = match journal.resolve_cursor(after_text.as_deref(), wanted_stream.as_deref())? {
            Ok(after) => after,
            Err(details) => {
                drop(journal);
                return super::server::write_v2_error(
                    stream,
                    409,
                    "Conflict",
                    "cursor_expired",
                    "the summary cursor is outside the retained journal; re-read /v2/summary",
                    false,
                    details,
                )
            }
        };
        let (sender, receiver) = mpsc::sync_channel(SUBSCRIBER_CAPACITY);
        let lagged = Arc::new(AtomicBool::new(false));
        hub.subscribers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push((sender, lagged.clone()));
        let backlog = journal.page_after(after, 10_000)?;
        (receiver, lagged, backlog)
    };
    if super::service_notification_receivers::advertises_to_summary_caller() {
        let headers = crate::http::server::extra_response_headers();
        crate::http::server::set_extra_response_headers(format!("{headers}X-Cutex-Service-Receiver: 1\r\n"));
    }
    super::server::write_sse_headers(stream)?;
    let watch = crate::management::listeners::RevocationWatch::for_stream(stream)?;
    let owner_local = crate::management::users::request_has_owner_local_secret_access();
    stream_summary_filtered(
        stream,
        backlog,
        receiver,
        lagged,
        watch,
        &mut |event| relay_enrollments_event_visible(&event.name, owner_local) && visible(event),
    )
}

/// Body of the summary stream after the headers (testable without a socket).
pub fn stream_summary(
    stream: &mut impl Write,
    backlog: Vec<JournalEvent>,
    receiver: mpsc::Receiver<JournalEvent>,
    lagged: Arc<AtomicBool>,
    watch: crate::management::listeners::RevocationWatch,
) -> anyhow::Result<()> {
    stream_summary_filtered(stream, backlog, receiver, lagged, watch, &mut |event| {
        event.name != attention::CHANGED || event.data["_attentionAudience"].is_null()
    })
}

pub fn stream_summary_filtered(
    stream: &mut impl Write,
    backlog: Vec<JournalEvent>,
    receiver: mpsc::Receiver<JournalEvent>,
    lagged: Arc<AtomicBool>,
    mut watch: crate::management::listeners::RevocationWatch,
    visible: &mut dyn FnMut(&JournalEvent) -> bool,
) -> anyhow::Result<()> {
    let replay = super::control_timing::http::replay();
    let mut last = None;
    for event in &backlog {
        if visible(event) {
            write_summary_event(stream, event)?;
        }
        last = Some(event.seq);
    }
    drop(replay);
    let mut last_write = Instant::now();
    loop {
        if !watch.continue_stream(stream)? { return Ok(()); }
        match checked_operation!(ThreadWait, receiver.recv_timeout(crate::management::listeners::STREAM_TICK)) {
            Ok(event) => {
                if last.is_some_and(|seq| event.seq <= seq) {
                    continue;
                }
                if !visible(&event) {
                    last = Some(event.seq);
                    continue;
                }
                write_summary_event(stream, &event)?;
                last = Some(event.seq);
                last_write = Instant::now();
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {
                if last_write.elapsed() >= HEARTBEAT {
                    stream.write_all(b": keepalive\n\n")?;
                    stream.flush()?;
                    last_write = Instant::now();
                }
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                if lagged.load(Ordering::SeqCst) {
                    super::server::write_sse_lagged(stream, last.map(|seq| seq.to_string()).as_deref())?;
                }
                return Ok(());
            }
        }
    }
}

#[cfg(test)]
#[path = "summary_tests.rs"]
mod tests;

#[cfg(test)]
pub(crate) fn cold_resource(label: &str, repository: &EventRepository) -> Value {
    use crate::management::control_plane::{HumanManagementProjectCollection, HumanManagementProjectSchema};
    let mut context = tests::bench_context();
    context.list_management_projects = |_| Ok(HumanManagementProjectCollection {
        schema: HumanManagementProjectSchema::V1,
        projects: vec![], archived_projects: vec![], available_agents: vec![],
    });
    match label {
        "scoped" => {
            use std::{io::Read, net::{TcpListener, TcpStream}};
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
            let (mut server, _) = listener.accept().unwrap();
            let req = crate::http::server::SimpleHttpRequest {
                method: "GET".into(), path: "/v2/asks?limit=4".into(),
                headers: Default::default(), body: vec![],
            };
            let user = crate::management::users::Principal::User {
                id: "test".into(), name: "Test".into(), grant: Default::default(),
            };
            match super::access::gate(&mut server, &req, &user, context) {
                super::access::Gate::Handled(result) => result.unwrap(),
                _ => panic!("scoped list reached owner handler"),
            }
            drop(server);
            let mut response = String::new();
            client.read_to_string(&mut response).unwrap();
            assert!(response.starts_with("HTTP/1.1 200"), "{response}");
            serde_json::from_str(response.split_once("\r\n\r\n").unwrap().1).unwrap()
        }
        "board" => super::board::cold_board(context, repository),
        "sidebar-inputs" => Value::Array(super::session::summary_inputs(
            &(context.load_registry)().unwrap(), context.load_runtime_status).unwrap()),
        "sidebar" => summary_resource(context, repository).unwrap(),
        "sidebar-table" => summary_resource_with_table(context, repository, true).unwrap(),
        _ => unreachable!(),
    }
}

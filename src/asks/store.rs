//! The ask store: one private, file-locked JSON document under
//! `<cutex runtime dir>/asks/`, shared by the Agent Bus process and the
//! management process (same pattern as `crate::approvals`), plus a
//! content-addressed artifact directory next to it (§8.6).
//!
//! Every mutation goes through [`AskStore::with_state`], which holds an
//! exclusive lock across read-modify-write and bumps `revision` when
//! anything changed (cheap change detection for waits). Operations on
//! [`AskState`] are pure and unit-tested without files.

use std::collections::BTreeMap;
use std::fs::OpenOptions;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use anyhow::Context;
use chrono::{DateTime, Utc};
use fs2::FileExt;
use serde::{Deserialize, Serialize};
use serde::de::DeserializeOwned;
use serde_json::{json, Value};

use super::model::*;
use super::{new_id, now_rfc3339, parse_time};

/// Closed asks (and their answers, questions, deliveries and unreferenced
/// artifacts) are pruned after this long.
const CLOSED_RETENTION_DAYS: i64 = 30;
/// Idempotency records of finished tool actions are kept this long.
const ACTION_RETENTION_DAYS: i64 = 7;
/// Bound on queued Management v2 notices when the management process is
/// down (oldest dropped; clients re-read resources on reconnect).
const MAX_NOTICES: usize = 2000;

/// Sanitized observer state shared between the management and Bus processes.
/// Diagnostic only. Never used as an admission gate.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeliveryBackoff {
    pub generation: u64,
    pub stage: String,
    pub consecutive_failures: u32,
    pub retry_delay_seconds: u64,
}

/// Runtime presence of one agent (§5.5: idle, busy, paused or offline,
/// with queue length).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Presence {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery_backoff: Option<DeliveryBackoff>,
    /// Capability observed for this exact runtime generation, never inferred
    /// from a daemon feature flag or inherited across a runtime restart.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_answer_generation: Option<u64>,
    pub online: bool,
    pub busy: bool,
    pub paused: bool,
    /// Owner queued items (asks are counted from the store).
    pub owner_queue: usize,
    /// Online but not offering native exclusive admission (asks wait).
    #[serde(default)]
    pub asks_unsupported: bool,
    /// The running native turn (agent_tell wake loop guard, sender turn).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    /// Runtime generation a lifecycle action in another process (Agent Bus:
    /// `member_runtime` / `agent_create`) proved online. The management
    /// process keeps the agent online for that generation while its live
    /// durable binding remains, even before it holds its own connection.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifecycle_generation: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime_generation: Option<u64>,
    /// Durable whole-agent admission gate. Older releases ignore this
    /// additive field while still decoding the known `presence` row.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_pause: Option<AgentPause>,
    /// Additional maintenance identity while an ordinary whole-agent
    /// pause owns the single runtime gate and its live telemetry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub maintenance_pause: Option<super::agent_pause::MaintenancePause>,
    /// Optional kit attestation bound to a single maintenance receipt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub maintenance_evidence: Option<super::agent_pause::MaintenanceEvidence>,
    /// Pin a review adoption atomically with its AskStore mutation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_pause_id: Option<String>,
    /// Last exact runtime and pause intents acknowledged by the gate worker.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub automatic_gate: Option<super::automatic_gate::Receipt>,
    /// A disconnected observer is not proof that a bound Native has exited.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disconnected_gate_generation: Option<u64>,
    /// Automatic startup's durable budget slot, before online presence.
    /// Additive within a known row so previous builds can still decode it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wake_pending: Option<String>,
    /// Last accepted owner action, retained across runtime observations.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_owner_activity_at: Option<DateTime<Utc>>,
}

/// Durable whole-agent admission gate. Unlike [`AdmissionPause`], this
/// blocks every source of a new native turn, not only delegations.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum AgentPausePhase {
    Pausing,
    Paused,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentPause {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub automatic_turn_gate: Option<super::automatic_gate::Status>,
    pub cutex_session_id: String,
    pub phase: AgentPausePhase,
    pub requested_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub paused_at: Option<String>,
    /// Older builds did not issue an opaque ID for a whole-agent pause.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pause_id: Option<String>,
    pub by: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by_cutex_session_id: Option<String>,
    /// r276: where the pause takes effect, once the live runtime was told:
    /// `toolBoundary` (its next tool call waits) or `turnEnd` (no tool gate).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub at: Option<AgentPauseAt>,
    /// r276: whether the live runtime offers the tool gate (absent: not known,
    /// e.g. the agent is offline).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_gate: Option<bool>,
    /// r276: tool calls the runtime holds right now, oldest first (bounded).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub held: Vec<HeldToolCall>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum AgentPauseAt {
    ToolBoundary,
    TurnEnd,
}

/// One tool call a paused agent's runtime holds before it starts.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HeldToolCall {
    pub call_id: String,
    pub tool: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    /// A subagent's call (its agent id); absent for the agent itself.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    pub since: String,
}

impl Presence {
    pub fn status(&self) -> &'static str {
        match (self.online, self.paused, self.busy) {
            (false, _, _) => "offline",
            (true, true, _) => "paused",
            (true, false, true) => "busy",
            (true, false, false) => "idle",
        }
    }
}

/// An in-flight `agent_wait` (the wait registry, §5.8). Durable so the
/// deadlock guard and owner-steer cancellation work across processes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WaitRecord {
    pub wait_id: String,
    pub cutex_session_id: String,
    pub action_id: String,
    pub asks: Vec<String>,
    pub all: bool,
    pub started_at: String,
    pub deadline: String,
    /// The session's cancel epoch when the wait started.
    pub cancel_epoch: u64,
}

/// Work only the management process can do (it holds the runtime
/// connections). Drained by the scheduler driver.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", tag = "kind")]
pub enum RuntimeCommand {
    ProjectPauseInterrupt { project_id: String, pause_id: String, cutex_session_id: String, runtime_generation: u64, turn_id: String },
    /// Gate-preserving interrupt of a running attempt (N2).
    StopAttempt { ask_id: String, attempt: u32 },
    /// Send the resolution of a question to the native pending request.
    RespondQuestion {
        question_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        human_actor: Option<crate::management::v2::interaction_history::Actor>,
    },
    /// N2: reopen the native external-input gate after an owner resume.
    ResumeGate { cutex_session_id: String },
    /// `delegation_stop(stop_jobs)`: cancel the delegation's bound jobs
    /// through the handler's runtime (`mcpServer/tool/call` on `cutex_job`,
    /// delegation-await contract §5).
    CancelJobs { ask_id: String, cutex_session_id: String, jobs: Vec<String> },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QueuedCommand {
    pub command_id: String,
    pub command: RuntimeCommand,
    pub created_at: String,
}

/// A Management v2 event to publish on each listed session stream.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Notice {
    pub method: String,
    pub sessions: Vec<String>,
    pub params: Value,
}

/// Idempotency record of one mutating tool call (`action_id`, §6.1).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ActionRecord {
    pub tool: String,
    pub request_sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    pub at: String,
}

/// What an `action_id` lookup found.
#[derive(Clone, Debug, PartialEq)]
pub enum ActionLookup {
    New,
    /// The same request already finished; return its result again.
    Replay(Value),
    /// The same request is in flight in another call.
    InFlight,
    /// The id was used for a different request.
    Conflict,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AskState {
    /// Security-sensitive routing state is a separate SQLite singleton.
    /// Old readers reject its unknown row instead of dropping restrictions.
    #[serde(default)]
    pub routing: super::routing_policy::RoutingState,
    #[serde(default)]
    pub project_control: super::project_control::ProjectControlState,
    #[serde(default)]
    pub lineage: super::shared::Shared<super::lineage::LineageState>,
    /// Close may overtake an unacknowledged PUT. Keep its receipt under the same lock.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub peer_cancellations: BTreeMap<String, (String, crate::peers::model::Op)>,
    #[serde(default)]
    pub revision: u64,
    #[serde(default)]
    pub next_seq: u64,
    #[serde(default)]
    pub asks: super::shared::Shared<crate::agent_management::roster_map::RosterMap<String, super::shared::Shared<AskRecord>>>,
    #[serde(default)]
    pub answers: super::shared::Shared<BTreeMap<String, AnswerRecord>>,
    #[serde(default)]
    pub questions: super::shared::Shared<BTreeMap<String, QuestionRecord>>,
    #[serde(default)]
    pub deliveries: super::shared::Shared<BTreeMap<String, DeliveryRecord>>,
    #[serde(default)]
    pub events: super::shared::Shared<BTreeMap<String, EventOutboxRecord>>,
    /// Admission lease per target session.
    #[serde(default)]
    pub leases: BTreeMap<String, AdmissionLease>,
    /// Next-step results events in flight while `leases` is held by the
    /// requester's running turn (a delegation-event or ask turn): session →
    /// the record a next-step lease would be (holder `Event`, no turn). At
    /// most one per session; moved into `leases` as soon as that slot is
    /// free ([`super::returns::promote_next_step_leases`]). Additive: older
    /// releases ignore (and drop) it.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub next_step_leases: BTreeMap<String, AdmissionLease>,
    #[serde(default)]
    pub pauses: BTreeMap<String, AdmissionPause>,
    #[serde(default)]
    pub artifacts: super::shared::Shared<crate::agent_management::roster_map::RosterMap<String, ArtifactRecord>>,
    #[serde(default)]
    pub waits: super::shared::Shared<BTreeMap<String, WaitRecord>>,
    /// Session → wait cancel epoch (owner steer / interrupt / input).
    #[serde(default)]
    pub wait_cancel: BTreeMap<String, u64>,
    /// `<caller>\u{1f}<action_id>` → idempotency record.
    #[serde(default)]
    pub actions: super::shared::Shared<crate::agent_management::roster_map::RosterMap<String, ActionRecord>>,
    #[serde(default)]
    pub commands: Vec<QueuedCommand>,
    #[serde(default)]
    pub notices: Vec<Notice>,
    /// Budget key (domain) → auto-started turn times in the last hour.
    #[serde(default)]
    pub auto_turns: BTreeMap<String, Vec<String>>,
    /// Runtime presence of agents for `agent_list` (written by the
    /// management process, which holds the runtime connections).
    #[serde(default)]
    pub presence: super::shared::Shared<BTreeMap<String, Presence>>,
    /// Agents the owner took offline on purpose (never auto-woken, §8.4).
    #[serde(default)]
    pub owner_offline: std::collections::BTreeSet<String>,
    /// Agents auto-woken for asks: session → (budget domain, when).
    #[serde(default)]
    pub woken: BTreeMap<String, (String, String)>,
    /// Offline targets cutex can't bring online (r208): target → the asks
    /// whose requester and the owner were told (`blockedOwnerAction`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub owner_action: BTreeMap<String, Vec<String>>,
    /// `<requester>\u{1f}<target>` → the reason the requester was given an
    /// actionable `blockedOwnerAction` item for (one per pair and reason
    /// while the target stays blocked). Unknown to r232 and older (ignored,
    /// dropped on their save: at most one extra item).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub owner_action_told: BTreeMap<String, String>,
    /// The delegation tool level of each session's facade, as last seen on
    /// a tool call (`X-Cutex-Facade`, delegation-await contract §6). Absent:
    /// a facade from before the header (hints name no optional tools).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub facades: BTreeMap<String, FacadeSeen>,
}

/// Compare persisted values without encoding the complete history. Only peer
/// ask records contain normalizing/custom serializers (including nested wire
/// snapshots); their changed records still use exact serialized equality.
fn persisted_state_equal(before: &AskState, after: &AskState) -> anyhow::Result<bool> {
    // Exhaustive destructuring makes every new store field require an explicit
    // choice here. These fields use derived serialization; optional/empty skips
    // do not collapse distinct values of their Rust types.
    let AskState {
        peer_cancellations, revision, next_seq, asks, answers, questions,
        deliveries, events, leases, next_step_leases, pauses, artifacts, waits,
        wait_cancel, actions, commands, notices, auto_turns, presence,
        owner_offline, woken, owner_action, owner_action_told, facades,
        routing, project_control, lineage,
    } = before;
    if lineage != &after.lineage || project_control != &after.project_control || routing != &after.routing || peer_cancellations != &after.peer_cancellations
        || revision != &after.revision || next_seq != &after.next_seq
        || answers != &after.answers || questions != &after.questions
        || deliveries != &after.deliveries || events != &after.events
        || leases != &after.leases || next_step_leases != &after.next_step_leases
        || pauses != &after.pauses || !after.artifacts.diff(artifacts).is_empty()
        || waits != &after.waits || wait_cancel != &after.wait_cancel
        || !after.actions.diff(actions).is_empty() || commands != &after.commands
        || notices != &after.notices || auto_turns != &after.auto_turns
        || presence != &after.presence || owner_offline != &after.owner_offline
        || woken != &after.woken || owner_action != &after.owner_action
        || owner_action_told != &after.owner_action_told
        || facades != &after.facades || asks.len() != after.asks.len()
    {
        return Ok(false);
    }
    use crate::agent_management::roster_map::Delta;
    for delta in after.asks.diff(asks) {
        let Delta::Put(id, current) = delta else { return Ok(false); };
        let Some(previous) = asks.get(id) else { return Ok(false); };
        let has_peer = |ask: &AskRecord| ask.remote.is_some() || ask.peer_inbound.is_some();
        if (!has_peer(previous) && !has_peer(current))
            || serde_json::to_vec(previous)? != serde_json::to_vec(current)?
        {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Make changed peer asks match the bytes their custom serializers persist.
///
/// Peer diagnostics and nested wire snapshots deliberately normalize remote
/// prose while serializing.  The SQLite writer caches the post-commit Rust
/// state, so caching the caller's unnormalized value would make an immediate
/// read disagree with the durable row.  Only structurally changed peer rows
/// take this bounded round trip; ordinary local asks and untouched history do
/// not.
fn canonicalize_changed_peer_asks(
    before: &AskState,
    after: &mut AskState,
) -> anyhow::Result<()> {
    use crate::agent_management::roster_map::Delta;
    let changed = after.asks.diff(&before.asks).into_iter().filter_map(|delta| match delta {
        Delta::Put(id, ask) if ask.remote.is_some() || ask.peer_inbound.is_some() => Some((id, ask)),
        _ => None,
    })
        .map(|(id, ask)| Ok((id.clone(), serde_json::to_vec(ask)?)))
        .collect::<anyhow::Result<Vec<_>>>()?;
    for (id, bytes) in changed {
        after.asks.insert(id, serde_json::from_slice(&bytes)?);
    }
    Ok(())
}

/// A facade level seen on a tool call.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FacadeSeen {
    pub level: u32,
    pub at: String,
}

/// A refusal that changed nothing (`no_write` with a code).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AskError {
    pub code: &'static str,
    pub detail: String,
    pub extra: Value,
}

impl AskError {
    pub fn new(code: &'static str, detail: impl Into<String>) -> Self {
        Self { code, detail: detail.into(), extra: Value::Null }
    }

    pub fn with(mut self, extra: Value) -> Self {
        self.extra = extra;
        self
    }

    pub fn to_json(&self) -> Value {
        let mut value = json!({
            "ok": false,
            "status": "no_write",
            "code": self.code,
            "detail": self.detail,
        });
        if let (Some(object), Some(extra)) = (value.as_object_mut(), self.extra.as_object()) {
            for (key, item) in extra {
                object.insert(key.clone(), item.clone());
            }
        }
        value
    }
}

impl std::fmt::Display for AskError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}: {}", self.code, self.detail)
    }
}

/// Everything needed to create an ask; validated by the caller (tools or
/// Management v2) except for store-level rules (dedupe, overload).
#[derive(Clone, Debug)]
pub struct NewAsk {
    /// Explicit project chosen by the owner at creation, independent of target routing.
    pub owner_project: Option<crate::agent_management::ProjectId>,
    /// Pre-chosen id (the gate binds the snapshot before creation).
    pub ask_id: Option<String>,
    pub action_id: String,
    pub requester: Requester,
    pub target_cutex_session_id: String,
    pub target_name: Option<String>,
    pub project_id: Option<String>,
    pub body: AskBody,
    /// Short label from the requester (`agent_delegate title`); default the
    /// brief's first line.
    pub title: Option<String>,
    pub options: AskOptions,
    pub follow_up_of: Option<String>,
    pub parent_ask: Option<String>,
    pub gate: Option<GateRecord>,
}

impl NewAsk {
    /// Digest of the immutable request.
    pub fn request_sha256(&self) -> String {
        let mut request = json!({
            "target": self.target_cutex_session_id,
            "textSha256": self.body.text_sha256,
            "attachments": self.body.attachments,
            "options": self.options,
            "followUpOf": self.follow_up_of,
        });
        // Keep historical request digests replayable when no project was selected.
        if let Some(project) = &self.owner_project {
            request["ownerProjectId"] = json!(project);
        }
        crate::approvals::request_digest(&request)
    }
}

/// Filter for listings (`GET /v2/asks`, `agent_list`).
#[derive(Clone, Debug, Default)]
pub struct AskFilter {
    pub project: Option<String>,
    /// Session id, or `owner`.
    pub requester: Option<String>,
    pub target: Option<String>,
    /// `open`, `closed`, or an execution state name.
    pub state: Option<String>,
    /// Requester or target.
    pub involving: Option<String>,
}

fn execution_name(state: ExecutionState) -> String {
    serde_json::to_value(state)
        .ok()
        .and_then(|value| value.as_str().map(str::to_string))
        .unwrap_or_default()
}

impl AskFilter {
    pub fn matches(&self, ask: &AskRecord) -> bool {
        let requester_key = ask.requester.session().unwrap_or(if ask.requester.is_owner(){"owner"}else{"peer"});
        self.project.as_deref().is_none_or(|project| ask.project_id.as_deref() == Some(project))
            && self.requester.as_deref().is_none_or(|requester| requester == requester_key)
            && self.target.as_deref().is_none_or(|target| target == ask.target_cutex_session_id)
            && self.involving.as_deref().is_none_or(|session| {
                session == requester_key || session == ask.target_cutex_session_id || ask.readable_by(session)
            })
            && self.state.as_deref().is_none_or(|state| match state {
                "open" => ask.is_open(),
                "closed" => !ask.is_open(),
                other => execution_name(ask.execution) == other,
            })
    }
}

/// Queue position (1-based) of an ask among the target's queued asks.
pub fn queue_position(state: &AskState, ask: &AskRecord) -> Option<usize> {
    if ask.remote.is_some() || ask.execution != ExecutionState::Queued {
        return None;
    }
    let ahead = state
        .asks
        .values()
        .filter(|other| {
            other.remote.is_none() && other.target_cutex_session_id == ask.target_cutex_session_id
                && other.execution == ExecutionState::Queued
                && other.seq < ask.seq
        })
        .count();
    Some(ahead + 1)
}

impl AskState {
    fn action_key(caller: &str, action_id: &str) -> String {
        format!("{caller}\u{1f}{action_id}")
    }

    /// Look up (and on `New`, reserve) an action id for a mutating tool.
    pub fn begin_action(&mut self, caller: &str, action_id: &str, tool: &str, request_sha256: &str, now: DateTime<Utc>) -> ActionLookup {
        let key = Self::action_key(caller, action_id);
        match self.actions.get(&key) {
            Some(record) if record.tool != tool || record.request_sha256 != request_sha256 => ActionLookup::Conflict,
            Some(ActionRecord { result: Some(result), .. }) => ActionLookup::Replay(result.clone()),
            Some(_) => ActionLookup::InFlight,
            None => {
                self.actions.insert(
                    key,
                    ActionRecord {
                        tool: tool.into(),
                        request_sha256: request_sha256.into(),
                        result: None,
                        at: now_rfc3339(now),
                    },
                );
                ActionLookup::New
            }
        }
    }

    /// Record the result of a reserved action (replayed on retry).
    pub fn finish_action(&mut self, caller: &str, action_id: &str, result: &Value) {
        if let Some(record) = self.actions.get_mut(&Self::action_key(caller, action_id)) {
            record.result = Some(result.clone());
        }
    }

    /// Release a reservation whose action did nothing (a retry may proceed).
    pub fn release_action(&mut self, caller: &str, action_id: &str) {
        let key = Self::action_key(caller, action_id);
        if self.actions.get(&key).is_some_and(|record| record.result.is_none()) {
            self.actions.remove(&key);
        }
    }

    pub fn notice(&mut self, method: &str, sessions: Vec<String>, params: Value) {
        let mut sessions = sessions;
        sessions.sort();
        sessions.dedup();
        self.notices.push(Notice { method: method.into(), sessions, params });
        if self.notices.len() > MAX_NOTICES {
            let excess = self.notices.len() - MAX_NOTICES;
            self.notices.drain(..excess);
        }
    }

    /// Sessions whose streams carry events about this ask, and the readers of
    /// its artifacts: the target, the original requester and (design 044) the
    /// current controller when a handover moved it. Never a question-only
    /// recipient (`questions: director`): it sees the brief nowhere.
    pub fn ask_sessions(ask: &AskRecord) -> Vec<String> {
        let mut sessions = if ask.remote.is_none() { vec![ask.target_cutex_session_id.clone()] } else { vec![] };
        if let Some(requester) = ask.requester.session() {
            sessions.push(requester.to_string());
        }
        if let Some(controller) = ask.controller().ok().flatten() {
            if !sessions.contains(&controller) {
                sessions.push(controller);
            }
        }
        sessions
    }

    /// The audience of the ask's question notices: [`Self::ask_sessions`] and
    /// the current question recipient (only the question, never the brief).
    pub fn question_sessions(ask: &AskRecord) -> Vec<String> {
        let mut sessions = Self::ask_sessions(ask);
        if let Some(recipient) = super::model::route::question_recipient(ask).ok().flatten() {
            if !sessions.contains(&recipient) {
                sessions.push(recipient);
            }
        }
        sessions
    }

    /// The ask with this requester-scoped action id.
    pub fn find_by_action(&self, requester: &Requester, action_id: &str) -> Option<&AskRecord> {
        self.asks
            .values()
            .map(|ask| &**ask)
            .find(|ask| crate::peers::asks::same_requester(&ask.requester,requester) && ask.action_id == action_id)
    }

    /// Queued (or under review) asks to a target, in FIFO order.
    pub fn waiting_for_target(&self, target: &str) -> Vec<&AskRecord> {
        let mut asks: Vec<&AskRecord> = self
            .asks
            .values()
            .map(|ask| &**ask)
            .filter(|ask| {
                (ask.remote.is_none() && ask.target_cutex_session_id == target)
                    && ask.remote.is_none()
                    && matches!(ask.execution, ExecutionState::Queued | ExecutionState::PendingReview)
            })
            .collect();
        asks.sort_by_key(|ask| ask.seq);
        asks
    }

    /// The record `create_ask` would write (no side effects; `seq` 0).
    pub fn inherited_hops(&self, parent: Option<&str>) -> u32 {
        let mut seen = std::collections::BTreeSet::new();
        let mut cursor = parent;
        let mut hops = 0;
        while let Some(id) = cursor {
            if !seen.insert(id) { break; }
            let Some(a) = self.asks.get(id) else { break; };
            hops = hops.max(a.hops).max(a.peer_inbound.as_ref().map_or(0, |i| i.request.hops));
            cursor = a.parent_ask.as_deref();
        }
        hops
    }
    pub fn provisional(new: &NewAsk, now: DateTime<Utc>) -> AskRecord {
        let gated = !new.requester.is_owner() && new.gate.as_ref().is_some_and(|gate| gate.required);
        let now_text = now_rfc3339(now);
        AskRecord {
            workflow_origin: None,
            assistant_project_route: false,
            member_request_policy: false,
            requester_project_id: None,
            admission_occurrence: 0,
            routing_approval_id: None,
            routing_request: None,
            routing_grant_id: None,
            source_lineage: None,
            bounded_continuation: Default::default(),
            hops: 0,
            remote: None,
            peer_inbound: None,
            ask_id: new.ask_id.clone().unwrap_or_else(|| new_id("ask")),
            action_id: new.action_id.clone(),
            request_sha256: new.request_sha256(),
            requester: new.requester.clone(),
            target_cutex_session_id: new.target_cutex_session_id.clone(),
            target_name: new.target_name.clone(),
            project_id: new.project_id.clone(),
            title: new.title.clone().unwrap_or_else(|| super::title_of(&new.body.text)),
            body: new.body.clone(),
            options: new.options.clone(),
            follow_up_of: new.follow_up_of.clone(),
            parent_ask: new.parent_ask.clone(),
            seq: 0,
            execution: if gated { ExecutionState::PendingReview } else { ExecutionState::Queued },
            admission_failure: None,
            hold: None,
            hold_since: None,
            review: None,
            gate: new.gate.clone(),
            attempts: Vec::new(),
            answer_id: None,
            target_reverted: false,
            closed: None,
            follow_up_ended: false,
            closed_at: None,
            terminal_cause: None,
            terminal_notices: Vec::new(),
            created_at: now_text.clone(),
            updated_at: now_text,
            revision: 1,
            jobs: Vec::new(),
            awaiting: None,
            resume: None,
            revisions: Vec::new(),
            superseded_by: None,
            submit_retry: None,
            idle_reminded_at: None,
            quota_requeues: 0,
        }
    }

    /// Create an ask, or return the existing one for a retried `action_id`.
    /// `Ok((ask, created))`.
    pub fn create_ask(&mut self, new: NewAsk, now: DateTime<Utc>) -> Result<(AskRecord, bool), AskError> {
        let request_sha256 = new.request_sha256();
        if let Some(existing) = self.find_by_action(&new.requester, &new.action_id) {
            if existing.request_sha256 != request_sha256 {
                return Err(AskError::new(
                    "idempotency_conflict",
                    "this action_id was already used for a different delegation; use a new action_id",
                )
                .with(json!({"askId": existing.ask_id})));
            }
            return Ok((existing.clone(), false));
        }
        if self.waiting_for_target(&new.target_cutex_session_id).len() >= super::MAX_QUEUED_PER_TARGET {
            return Err(AskError::new(
                "target_overloaded",
                format!(
                    "the target already has {} waiting delegations; delegate to another agent or try later",
                    super::MAX_QUEUED_PER_TARGET
                ),
            ));
        }
        if let Some(previous) = new.follow_up_of.as_deref() {
            let Some(previous_ask) = self.asks.get(previous) else {
                return Err(AskError::new("ask_not_found", "the follow-up names no delegation"));
            };
            if previous_ask.requester.session() != new.requester.session()
                || previous_ask.target_cutex_session_id != new.target_cutex_session_id
                || (previous_ask.assistant_project_route && previous_ask.project_id != new.project_id)
            {
                return Err(AskError::new(
                    "invalid_arguments",
                    "a follow-up goes from the same requester to the same target as the delegation it continues",
                ));
            }
        }
        let mut ask = Self::provisional(&new, now);
        if ask.parent_ask.is_none() {
            ask.parent_ask=ask.requester.session().and_then(|caller|self.leases.get(caller))
                .and_then(|lease|match &lease.holder{LeaseHolder::Ask{ask_id,..}=>Some(ask_id.clone()),_=>None});
        }
        let lineage=super::lineage::capture_new(self,&ask,&super::routing_policy::integration::local_host_id())?;
        self.lineage.record(lineage.record)?;
        ask.source_lineage=lineage.source_lineage;
        self.next_seq += 1;
        ask.hops = self.inherited_hops(ask.parent_ask.as_deref());
        ask.seq = self.next_seq;
        // A follow-up supersedes a finished, still open predecessor (answered
        // and awaiting acceptance, or interrupted): it is closed
        // `superseded` with notices (delegation-await contract §4). A
        // running or waiting predecessor is left alone.
        if let Some(previous) = ask.follow_up_of.clone() {
            let supersede = self
                .asks
                .get(&previous)
                .is_some_and(|previous_ask| previous_ask.is_open() && previous_ask.execution.is_terminal());
            if supersede {
                let by = ask.ask_id.clone();
                let actor=match &ask.requester {
                    Requester::Owner=>super::terminal_notices::Actor::Owner,
                    Requester::Agent{cutex_session_id,..}=>super::terminal_notices::Actor::Agent{session_id:cutex_session_id.clone()},
                    Requester::Peer{..}=>super::terminal_notices::Actor::Unknown,
                };
                super::terminal_notices::set_cause(self,&previous,actor,"superseded by follow-up");
                self.update_ask(&previous, now, |previous_ask| {
                    if previous_ask.review == Some(ReviewState::AwaitingAcceptance) {
                        previous_ask.review = Some(ReviewState::ChangesRequested);
                    }
                    previous_ask.closed = Some(CloseOutcome::Superseded);
                    previous_ask.closed_at = Some(now_rfc3339(now));
                    previous_ask.superseded_by = Some(by);
                    previous_ask.awaiting = None;
                    previous_ask.resume = None;
                });
            }
        }
        for artifact in ask.body.attachments.iter().chain(ask.body.text_artifact.iter()) {
            if let Some(record) = self.artifacts.get_mut(artifact) {
                if !record.asks.contains(&ask.ask_id) {
                    record.asks.push(ask.ask_id.clone());
                }
                if !record.readers.contains(&ask.target_cutex_session_id) {
                    record.readers.push(ask.target_cutex_session_id.clone());
                }
            }
        }
        self.asks.insert(ask.ask_id.clone(), ask.clone().into());
        let sessions = Self::ask_sessions(&ask);
        self.notice("cutex/delegation/lineageChanged", sessions.clone(),
            json!({"projectId":ask.project_id,"resourceId":ask.ask_id,"revision":self.lineage.revision}));
        let mut created = serde_json::to_value(&ask).unwrap_or(Value::Null);
        if let Some(object) = created.as_object_mut() {
            object.insert("requester".into(), super::view::requester_value(&ask.requester));
        }
        self.notice("cutex/ask/created", sessions, json!({ "ask": created }));
        Ok((ask, true))
    }

    /// Mutate one ask; bumps its revision and records a `stateChanged`
    /// notice when execution, hold or review changed.
    pub fn update_ask<T>(
        &mut self,
        ask_id: &str,
        now: DateTime<Utc>,
        mutate: impl FnOnce(&mut AskRecord) -> T,
    ) -> Option<T> {
        let ask = self.asks.get_mut(ask_id)?;
        let before = (ask.execution, ask.hold.clone(), ask.review, ask.closed);
        let attempt_before = ask.current_attempt().map(|attempt| (attempt.n, attempt.turn_id.clone(), attempt.state));
        let stop_before = ask.current_attempt().map(|a| (a.stop_intent.clone(), a.stop_deadline.clone(), a.stop_unconfirmed));
        let extras_before = (ask.jobs.clone(), ask.awaiting.clone(), ask.resume.clone(), ask.revisions.clone());
        let before_value = serde_json::to_value(&*ask).ok();
        let wait_before = super::view::continuation_wait(ask); // r290 P14
        let result = mutate(ask);
        // Source admission intent, never a projection/retry callback. Busy
        // native requeue (Admitted -> Queued) retains the same occurrence.
        if (before.0.is_terminal() && ask.execution==ExecutionState::Queued)
            || (extras_before.2.is_none() && ask.resume.is_some()) {
            ask.admission_occurrence=ask.admission_occurrence.checked_add(1).expect("admission occurrence exhausted");
        }

        if serde_json::to_value(&*ask).ok() == before_value {
            return Some(result);
        }
        ask.revision += 1;
        ask.updated_at = now_rfc3339(now);
        if before.1 != ask.hold {
            ask.hold_since = ask.hold.as_ref().map(|_| now_rfc3339(now));
        }
        let after = (ask.execution, ask.hold.clone(), ask.review, ask.closed);
        let attempt_after = ask.current_attempt().map(|attempt| (attempt.n, attempt.turn_id.clone(), attempt.state));
        let snapshot = ask.clone();
        if snapshot.bounded_continuation.stall_delivery_id.is_some() {
            super::continuation::stall::retire_obsolete(self, &snapshot, now);
        }
        // delegation-await §7: jobs, wait, resume and revisions changes
        // without a state change get `cutex/ask/updated` (clients refetch).
        let mut changed = Vec::new();
        // r290 P14: existing clients already refetch for cutex/ask/*.
        if wait_before != super::view::continuation_wait(&snapshot) {
            changed.push("continuationWait");
        }
        if stop_before != snapshot.current_attempt().map(|a| (a.stop_intent.clone(), a.stop_deadline.clone(), a.stop_unconfirmed)) {
            changed.push("stop");
        }
        if extras_before.0 != snapshot.jobs {
            changed.push("jobs");
        }
        if extras_before.1 != snapshot.awaiting {
            changed.push("await");
        }
        if extras_before.2 != snapshot.resume {
            changed.push("resume");
        }
        if extras_before.3 != snapshot.revisions {
            changed.push("revisions");
        }
        // r208: an attempt change (new attempt, turn bound, state) is a state
        // change too, so clients learn the turn to jump to.
        let state_changed = before.0 != after.0 || before.1 != after.1 || before.2 != after.2 || attempt_before != attempt_after;
        if !changed.is_empty() {
            self.notice(
                "cutex/ask/updated",
                Self::ask_sessions(&snapshot),
                json!({"askId": snapshot.ask_id, "revision": snapshot.revision, "changed": changed}),
            );
        }
        if state_changed {
            self.notice(
                "cutex/ask/stateChanged",
                Self::ask_sessions(&snapshot),
                json!({
                    "askId": snapshot.ask_id,
                    "execution": snapshot.execution,
                    "hold": snapshot.hold,
                    "review": snapshot.review,
                    "revision": snapshot.revision,
                    // r290 P7: attach the diagnostic to the existing state event.
                    "handlerFailure": snapshot.current_attempt().filter(|r| attempt_before != attempt_after
                        && matches!(r.state, AttemptState::Failed | AttemptState::Interrupted))
                        .and_then(|r| r.handler_failure.as_ref()),
                    "attempt": snapshot.current_attempt().map(|attempt| json!({"n": attempt.n, "turnId": attempt.turn_id, "state": attempt.state})),
                    "continuationWait": super::view::continuation_wait(&snapshot), // r290 P14
                }),
            );
        }
        if before.3.is_none() && after.3.is_some() {
            super::terminal_notices::capture_closed(self,&snapshot,now);
            self.notice(
                "cutex/ask/closed",
                Self::ask_sessions(&snapshot),
                json!({"askId": snapshot.ask_id, "outcome": snapshot.closed, "revision": snapshot.revision}),
            );
        }
        // Record the closure outcome in this transaction, including a revision
        // whose send won transport admission but lost the race with closure.
        // No scheduler scan or archive/restart recovery window is needed.
        if snapshot.closed.is_some() && (before.3.is_none() || extras_before.3 != snapshot.revisions) {
            for revision in snapshot.revisions.iter()
                .filter(|revision| revision.report_closed && revision.level != RevisionLevel::Acknowledged) {
                super::delivery::record_revision_closed(self, &snapshot, &revision.id, now);
            }
        }
        if (before.0 == ExecutionState::Queued && after.0 != ExecutionState::Queued)
            || (before.3.is_none() && after.3.is_some()) {
            super::delivery::supersede_blocked_owner_action(self, ask_id, now);
        }
        Some(result)
    }

    /// Remove closed records past retention and expired idempotency
    /// records. Returns artifact ids that are no longer referenced.
    pub fn prune(&mut self, now: DateTime<Utc>) -> Vec<String> {
        self.prune_with(Some(CLOSED_RETENTION_DAYS), now)
    }

    /// Closed asks past `closed_retention_days` (archive them first).
    pub fn closed_before(&self, closed_retention_days: i64, now: DateTime<Utc>) -> Vec<String> {
        let closed_cutoff = now - chrono::Duration::days(closed_retention_days);
        self.asks
            .values()
            .filter(|ask| {
                if ask.remote.as_ref().is_some_and(|r| !r.sync.pending_ops.is_empty()) || ask.peer_inbound.as_ref().is_some_and(|i| !i.peer_deliveries.is_empty()) { return false; }
                ask.closed_at
                    .as_deref()
                    .and_then(parse_time)
                    .is_some_and(|closed| closed < closed_cutoff)
            })
            .map(|ask| ask.ask_id.clone())
            .collect()
    }

    /// [`Self::prune`] with the closed-ask retention of the settings;
    /// `None` keeps every ask (housekeeping only: the retention sweep
    /// archives closed asks before it removes them).
    pub fn prune_with(&mut self, closed_retention_days: Option<i64>, now: DateTime<Utc>) -> Vec<String> {
        let expired: Vec<String> = match closed_retention_days {
            Some(days) => self.closed_before(days, now),
            None => Vec::new(),
        };
        for ask_id in &expired {
            self.asks.remove(ask_id);
        }
        self.answers.retain(|_, answer| self.asks.contains_key(&answer.ask_id));
        self.questions.retain(|_, question| self.asks.contains_key(&question.ask_id));
        self.deliveries.retain(|_, delivery| self.asks.contains_key(&delivery.ask_id));
        let action_cutoff = now - chrono::Duration::days(ACTION_RETENTION_DAYS);
        self.actions
            .retain(|_, action| action.tool.starts_with(super::operations::PREFIX)
                || parse_time(&action.at).is_none_or(|at| at >= action_cutoff));
        let hour_ago = now - chrono::Duration::hours(1);
        for times in self.auto_turns.values_mut() {
            times.retain(|time| parse_time(time).is_some_and(|time| time >= hour_ago));
        }
        self.auto_turns.retain(|_, times| !times.is_empty());
        self.waits
            .retain(|_, wait| parse_time(&wait.deadline).is_none_or(|deadline| deadline + chrono::Duration::minutes(5) >= now));
        let mut orphaned = Vec::new();
        let asks = &self.asks;
        let answers = &self.answers;
        let attempt_artifacts: std::collections::HashSet<&str> = asks.values()
            .flat_map(|ask| ask.attempts.iter().filter_map(|attempt| attempt.event_artifact.as_deref()))
            .collect();
        self.artifacts.for_each_value_mut(|artifact_id, record| {
            record.asks.retain(|ask| asks.contains_key(ask));
            let referenced = !record.asks.is_empty()
                || attempt_artifacts.contains(artifact_id.as_str())
                || answers.values().any(|answer| answer.artifact_id.as_deref() == Some(artifact_id));
            // Fresh unattached uploads get a day to be attached.
            let fresh = parse_time(&record.created_at).is_some_and(|created| created + chrono::Duration::days(1) > now);
            if !referenced && !fresh { orphaned.push(artifact_id.clone()); }
        });
        for id in &orphaned { self.artifacts.remove(id); }
        orphaned
    }
}

fn selected_edit_available(db: &rusqlite::Connection, independent_of_admission: bool) -> anyhow::Result<bool> {
    let (has_next_step, has_routing): (bool, bool) = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM hot_store_rows WHERE store='asks' AND collection='next_step_leases'),
                EXISTS(SELECT 1 FROM hot_store_rows WHERE store='asks' AND collection='state' AND row_key='routing')",
        [], |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    Ok(has_routing && (independent_of_admission || !has_next_step))
}

fn read_ask_row(
    db: &rusqlite::Connection,
    rows: &mut crate::management::v2::hot_store::Rows,
    collection: &str,
    key: &str,
) -> anyhow::Result<()> {
    if let Some(bytes) = crate::management::v2::hot_store::verified_row(db, "asks", collection, key)? {
        rows.insert((collection.to_owned(), key.to_owned()), bytes);
    }
    Ok(())
}

fn encode_row<T: Serialize>(value: &T) -> anyhow::Result<Vec<u8>> {
    serde_json::to_vec(value).context("serialize ask SQLite row")
}

fn map_rows<'a, T: Serialize + 'a>(
    rows: &mut crate::management::v2::hot_store::Rows,
    collection: &str,
    values: impl IntoIterator<Item = (&'a String, &'a T)>,
) -> anyhow::Result<()> {
    for (key, value) in values {
        rows.insert((collection.into(), key.clone()), encode_row(value)?);
    }
    Ok(())
}

fn decode_map<T: DeserializeOwned>(
    rows: &mut crate::management::v2::hot_store::Rows,
    collection: &str,
) -> anyhow::Result<BTreeMap<String, T>> {
    let keys = rows
        .keys()
        .filter(|(kind, _)| kind == collection)
        .cloned()
        .collect::<Vec<_>>();
    keys.into_iter()
        .map(|key| {
            let bytes = rows.remove(&key).expect("selected row exists");
            let value = serde_json::from_slice(&bytes)
                .with_context(|| format!("decode ask SQLite row {}/{}", key.0, key.1))?;
            Ok((key.1, value))
        })
        .collect()
}

fn singleton<T: DeserializeOwned + Default>(
    rows: &mut crate::management::v2::hot_store::Rows,
    key: &str,
) -> anyhow::Result<T> {
    rows.remove(&("state".into(), key.into()))
        .map(|bytes| serde_json::from_slice(&bytes).with_context(|| format!("decode ask SQLite singleton {key}")))
        .transpose()
        .map(|value| value.unwrap_or_default())
}

pub(crate) fn ask_state_rows(state: &AskState) -> anyhow::Result<crate::management::v2::hot_store::Rows> {
    ask_state_rows_with_history_indexes(state, true)
}

/// These history indexes never supply outgoing archive dependency edges.
pub(super) fn ask_state_archive_graph_rows(state: &AskState) -> anyhow::Result<crate::management::v2::hot_store::Rows> {
    ask_state_rows_with_history_indexes(state, false)
}

fn ask_state_rows_with_history_indexes(state: &AskState, include_history_indexes: bool) -> anyhow::Result<crate::management::v2::hot_store::Rows> {
    let mut rows = crate::management::v2::hot_store::Rows::new();
    macro_rules! maps {
        ($($field:ident),+ $(,)?) => { $(map_rows(&mut rows, stringify!($field), &state.$field)?;)+ };
    }
    maps!(
        peer_cancellations, asks, answers, questions, deliveries, events, leases,
        next_step_leases, pauses, waits, wait_cancel,
        auto_turns, presence, woken, owner_action, owner_action_told, facades,
    );
    for value in &state.owner_offline {
        rows.insert(("owner_offline".into(), value.clone()), b"true".to_vec());
    }
    if include_history_indexes {
        maps!(artifacts, actions);
        rows.insert(("state".into(), "routing".into()), encode_row(&state.routing)?);
        rows.insert(("state".into(), "lineage".into()), encode_row(&state.lineage)?);
    }
    for (key, value) in [
        ("revision", encode_row(&state.revision)?),
        ("next_seq", encode_row(&state.next_seq)?),
        ("commands", encode_row(&state.commands)?),
        ("notices", encode_row(&state.notices)?),
        ("project_control", encode_row(&state.project_control)?),
    ] {
        rows.insert(("state".into(), key.into()), value);
    }
    Ok(rows)
}

/// Add permanent cold rows to a copy of the decoded hot generation. Equal to
/// decoding hot and cold rows together (an identity in both is refused, as
/// before), but decodes only the cold rows; with copy-on-write collections
/// only the collections that receive cold records are copied (r273 stab).
fn merge_cold_rows(state: &mut AskState, rows: crate::management::v2::hot_store::Rows) -> anyhow::Result<()> {
    if rows.is_empty() {
        return Ok(());
    }
    anyhow::ensure!(rows.keys().all(|(collection, _)| collection != "state"), "hot/archive identity conflict");
    let cold = ask_state_from_owned_rows(rows)?;
    macro_rules! merge {
        ($($field:ident),+ $(,)?) => { $(
            for (key, value) in cold.$field {
                anyhow::ensure!(!state.$field.contains_key(&key), "hot/archive identity conflict");
                state.$field.insert(key, value);
            }
        )+ };
    }
    merge!(
        peer_cancellations, asks, answers, questions, deliveries, events, leases,
        next_step_leases, pauses, artifacts, waits, wait_cancel, actions,
        auto_turns, presence, woken, owner_action, owner_action_told, facades,
    );
    for key in cold.owner_offline {
        anyhow::ensure!(state.owner_offline.insert(key), "hot/archive identity conflict");
    }
    Ok(())
}

pub(crate) fn ask_state_from_rows(source: &crate::management::v2::hot_store::Rows) -> anyhow::Result<AskState> {
    ask_state_from_owned_rows(source.clone())
}

pub(crate) fn ask_state_from_owned_rows(mut rows: crate::management::v2::hot_store::Rows) -> anyhow::Result<AskState> {
    macro_rules! take_maps {
        ($($field:ident),+ $(,)?) => { $(let $field = decode_map(&mut rows, stringify!($field))?;)+ };
    }
    take_maps!(
        peer_cancellations, asks, answers, questions, deliveries, events, leases,
        next_step_leases, pauses, artifacts, waits, wait_cancel, actions,
        auto_turns, presence, woken, owner_action, owner_action_told, facades,
    );
    let owner_keys = rows
        .keys()
        .filter(|(kind, _)| kind == "owner_offline")
        .cloned()
        .collect::<Vec<_>>();
    let mut owner_offline = std::collections::BTreeSet::new();
    for key in owner_keys {
        let value: bool = serde_json::from_slice(&rows.remove(&key).expect("selected row exists"))?;
        anyhow::ensure!(value, "invalid false owner-offline ask row");
        owner_offline.insert(key.1);
    }
    let revision = singleton(&mut rows, "revision")?;
    let next_seq = singleton(&mut rows, "next_seq")?;
    let commands = singleton(&mut rows, "commands")?;
    let notices = singleton(&mut rows, "notices")?;
    let routing = singleton(&mut rows, "routing")?;
    let project_control = singleton(&mut rows, "project_control")?;
    let lineage = singleton::<super::lineage::LineageState>(&mut rows, "lineage")?.into();
    anyhow::ensure!(rows.is_empty(), "unknown ask SQLite row collection");
    Ok(AskState {
        routing, project_control, lineage,
        peer_cancellations, revision, next_seq, asks: asks.into_iter().collect(), answers: answers.into(),
        questions: questions.into(), deliveries: deliveries.into(), events: events.into(),
        leases, next_step_leases, pauses, artifacts: artifacts.into_iter().collect(), waits: waits.into(),
        wait_cancel, actions: actions.into_iter().collect(), commands, notices, auto_turns, presence: presence.into(),
        owner_offline, woken, owner_action, owner_action_told, facades,
    })
}

fn diff_map<T: Serialize + PartialEq>(
    changes: &mut Vec<crate::management::v2::hot_store::RowChange>,
    collection: &str,
    before: &BTreeMap<String, T>,
    after: &BTreeMap<String, T>,
) -> anyhow::Result<()> {
    // A copy-on-write collection the write never touched is still the very
    // same allocation as the committed one: nothing to diff.
    if std::ptr::eq(before, after) {
        return Ok(());
    }
    let keys = before.keys().chain(after.keys()).collect::<std::collections::BTreeSet<_>>();
    for key in keys {
        match (before.get(key), after.get(key)) {
            (Some(old), Some(new)) if old == new => {}
            (_, Some(value)) => changes.push(crate::management::v2::hot_store::RowChange::Put {
                collection: collection.into(),
                key: key.clone(),
                value: encode_row(value)?,
            }),
            (Some(_), None) => changes.push(crate::management::v2::hot_store::RowChange::Delete {
                collection: collection.into(),
                key: key.clone(),
            }),
            (None, None) => unreachable!(),
        }
    }
    Ok(())
}

fn diff_persistent_map<T: Clone + Serialize + PartialEq>(
    changes: &mut Vec<crate::management::v2::hot_store::RowChange>,
    collection: &str,
    before: &crate::agent_management::roster_map::RosterMap<String, T>,
    after: &crate::agent_management::roster_map::RosterMap<String, T>,
) -> anyhow::Result<()> {
    use crate::agent_management::roster_map::Delta;
    use crate::management::v2::hot_store::RowChange;
    for delta in after.diff(before) {
        changes.push(match delta {
            Delta::Put(key, value) => RowChange::Put { collection: collection.into(), key: key.clone(), value: encode_row(value)? },
            Delta::Delete(key) => RowChange::Delete { collection: collection.into(), key: key.clone() },
        });
    }
    Ok(())
}

fn diff_singleton<T: Serialize + PartialEq>(
    changes: &mut Vec<crate::management::v2::hot_store::RowChange>,
    key: &str,
    before: &T,
    after: &T,
) -> anyhow::Result<()> {
    if before != after {
        changes.push(crate::management::v2::hot_store::RowChange::Put {
            collection: "state".into(),
            key: key.into(),
            value: encode_row(after)?,
        });
    }
    Ok(())
}

pub(crate) fn ask_state_changes(
    before: &AskState,
    after: &AskState,
) -> anyhow::Result<Vec<crate::management::v2::hot_store::RowChange>> {
    let mut changes = Vec::new();
    macro_rules! maps {
        ($($field:ident),+ $(,)?) => { $(diff_map(&mut changes, stringify!($field), &before.$field, &after.$field)?;)+ };
    }
    maps!(peer_cancellations);
    diff_persistent_map(&mut changes, "asks", &before.asks, &after.asks)?;
    maps!(answers, questions, deliveries, events, leases, next_step_leases, pauses);
    diff_persistent_map(&mut changes, "artifacts", &before.artifacts, &after.artifacts)?;
    maps!(waits, wait_cancel);
    diff_persistent_map(&mut changes, "actions", &before.actions, &after.actions)?;
    maps!(auto_turns, presence, woken, owner_action, owner_action_told, facades);
    let keys = before.owner_offline.iter().chain(after.owner_offline.iter()).collect::<std::collections::BTreeSet<_>>();
    for key in keys {
        match (before.owner_offline.contains(key), after.owner_offline.contains(key)) {
            (false, true) => changes.push(crate::management::v2::hot_store::RowChange::Put {
                collection: "owner_offline".into(), key: key.clone(), value: b"true".to_vec(),
            }),
            (true, false) => changes.push(crate::management::v2::hot_store::RowChange::Delete {
                collection: "owner_offline".into(), key: key.clone(),
            }),
            _ => {}
        }
    }
    diff_singleton(&mut changes, "revision", &before.revision, &after.revision)?;
    diff_singleton(&mut changes, "next_seq", &before.next_seq, &after.next_seq)?;
    diff_singleton(&mut changes, "commands", &before.commands, &after.commands)?;
    diff_singleton(&mut changes, "notices", &before.notices, &after.notices)?;
    diff_singleton(&mut changes, "routing", &before.routing, &after.routing)?;
    diff_singleton(&mut changes, "project_control", &before.project_control, &after.project_control)?;
    diff_singleton(&mut changes, "lineage", &before.lineage, &after.lineage)?;
    Ok(changes)
}

/// At most this many full-history decodes (hot + cold rows) run at once.
/// Each materializes every retained ask; before r273 up to 256 management
/// connection threads could do so concurrently (host-a, 2026-11-01).
const HISTORY_DECODE_LIMIT: usize = 2;
static HISTORY_DECODES: (std::sync::Mutex<usize>, std::sync::Condvar) = (std::sync::Mutex::new(0), std::sync::Condvar::new());

type HistoryKey = (PathBuf, u64);
type VerifiedHistory = (u64, Arc<AskState>);
type HistoryFlight = Arc<OnceLock<Result<VerifiedHistory, String>>>;

struct HistoryCache {
    ready: Option<(HistoryKey, Arc<AskState>)>,
    flights: BTreeMap<PathBuf, HistoryFlight>,
}

// This presentation cache never publishes into the live Ask/admission cache.
// Every hot/cold move and business write advances the hot generation.
static HISTORY_CACHE: Mutex<HistoryCache> = Mutex::new(HistoryCache {
    ready: None,
    flights: BTreeMap::new(),
});
static HISTORY_COLD_MERGE_DISCARDED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

pub(crate) fn history_cold_merge_discarded() -> u64 {
    HISTORY_COLD_MERGE_DISCARDED.load(std::sync::atomic::Ordering::Relaxed)
}

#[derive(Default)]
pub(crate) struct HistoryReadTiming {
    pub generation: Duration,
    pub wait: Duration,
    pub decode: Duration,
    pub cold_merge: Option<Duration>,
    pub discarded_cold_merge: Option<Duration>,
    pub full_decode: Option<Duration>,
}

struct HistoryDecodePermit;

fn history_decode_permit() -> HistoryDecodePermit {
    let (count, freed) = &HISTORY_DECODES;
    let mut running = count.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    while *running >= HISTORY_DECODE_LIMIT {
        running = freed.wait(running).unwrap_or_else(std::sync::PoisonError::into_inner);
    }
    *running += 1;
    HistoryDecodePermit
}

impl Drop for HistoryDecodePermit {
    fn drop(&mut self) {
        let (count, freed) = &HISTORY_DECODES;
        *count.lock().unwrap_or_else(std::sync::PoisonError::into_inner) -= 1;
        freed.notify_one();
    }
}

fn refresh_sessions<'a>(before: Option<&AskState>, after: &AskState,
    keys: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> std::collections::BTreeSet<String> {
    let mut sessions = std::collections::BTreeSet::new();
    for (collection, key) in keys {
        match collection {
            "asks" => {
                let old = before.and_then(|s| s.asks.get(key));
                let new = after.asks.get(key);
                if old != new {
                    for ask in old.into_iter().chain(new) { sessions.insert(ask.target_cutex_session_id.clone()); }
                }
            }
            "deliveries" => {
                let old = before.and_then(|s| s.deliveries.get(key));
                let new = after.deliveries.get(key);
                if old != new {
                    for delivery in old.into_iter().chain(new) {
                        sessions.insert(delivery.requester_cutex_session_id.clone());
                        sessions.extend(delivery.routed_to.clone());
                    }
                }
            }
            "pauses" if before.and_then(|s| s.pauses.get(key)) != after.pauses.get(key) => { sessions.insert(key.into()); }
            "presence" if before.and_then(|s| s.presence.get(key)).and_then(|p| p.agent_pause.as_ref())
                != after.presence.get(key).and_then(|p| p.agent_pause.as_ref()) => { sessions.insert(key.into()); }
            "leases" if before.and_then(|s| s.leases.get(key)) != after.leases.get(key) => { sessions.insert(key.into()); }
            _ => {}
        }
    }
    sessions
}

/// The store on disk.
static WHOLE_STATE_COPIES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
// One verified store with its committed incremental position.
type AskStateCache = Option<(PathBuf, u64, std::sync::Arc<AskState>, Option<crate::management::v2::hot_store::ask_changes::Position>)>;
type CachedHotState = (Arc<AskState>, Option<crate::management::v2::hot_store::ask_changes::Position>);

enum SnapshotRead {
    Immutable,
    Enqueue,
    WithArchive,
}

#[path = "store_diagnostics.rs"]
pub mod diagnostics;

// Declared before the OS lock guard in with_selection, so error/unwind paths
// also close the file before reclaiming the draft and old cached generation.
#[derive(Default)]
struct WriteReclaim {
    before: Option<std::sync::Arc<AskState>>,
    draft: Option<AskState>,
    replaced: AskStateCache,
}

#[cfg(test)]
impl Drop for WriteReclaim {
    fn drop(&mut self) { diagnostics::test_reclaim(self.draft.as_ref()); }
}
enum CommitWriter<'a> {
    Ordinary(Option<&'a mut rusqlite::Connection>, Option<&'a owner_pause::Prepared>),
    Pinned(control_write::TimedTransaction<'a>, Option<&'a crate::management::v2::user_input::UserInputRepository>,
        Option<crate::store::db::WriterTurn<'a>>),
}

enum DraftWait {
    Management,
    Owner(crate::management::v2::user_input::AskSyncWait),
}

#[derive(Clone, Copy)]
enum OrdinaryWrite<'a> {
    Blocking,
    Try,
    Admission(&'a crate::management::v2::user_input::UserInputRepository),
    OwnerPause,
}

static ASK_STATE_CACHE: std::sync::Mutex<AskStateCache> = std::sync::Mutex::new(None);
#[path = "store/row_reuse.rs"]
pub(super) mod row_reuse;
#[cfg(test)]
#[path = "store/read_perf_tests.rs"]
mod read_perf_tests;
#[cfg(test)]
#[path = "store/cow_tests.rs"]
mod cow_tests;
pub(super) mod pause_probe;
mod maintenance_pause;
pub use maintenance_pause::MaintenancePauseProbe;
mod presence_refresh;
mod owner_pause;
mod control_write;
pub(super) use control_write::PauseAttempt;
use crate::management::v2::control_timing::admission as admission_metrics;
// The cache mutex protects publication, not IO. Serialize cold refreshes
// separately: otherwise every reader seeing a new generation decodes all
// retained asks while holding a shared file lock, starving the next writer.
// Callers acquire the file lock before this guard, and this guard before the
// cache mutex. Hot cache hits do not acquire it.
use crate::management::v2::control_timing::http::input::refresh::Site as RefreshSite;
static ASK_STATE_REFRESH: std::sync::Mutex<()> = std::sync::Mutex::new(());

// A verified store with another reader decoding its snapshot needs no
// migration. In particular, do not compete for the exclusive Ask lock.
enum PositionedSnapshot {
    Ready(crate::management::v2::hot_store::ask_changes::Position, Arc<AskState>),
    Uninitialized,
    RefreshBusy,
}

#[cfg(test)]
#[path = "store_contention_tests.rs"]
mod contention_tests;
#[cfg(test)]
#[path = "store/reader_safety_tests.rs"]
mod reader_safety_tests;

#[cfg(test)]
thread_local! {
    static THREAD_WHOLE_STATE_COPIES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

fn note_whole_state_copy() {
    WHOLE_STATE_COPIES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    #[cfg(test)]
    THREAD_WHOLE_STATE_COPIES.with(|count| count.set(count.get() + 1));
}

/// Owned whole-state copies ([`AskStore::snapshot`], [`AskStore::peek`],
/// [`AskStore::with_state`]) made on the calling thread (tests run in
/// parallel, so assertions use this instead of the process-wide count).
#[cfg(test)]
pub(crate) fn whole_state_copies_on_this_thread() -> u64 {
    THREAD_WHOLE_STATE_COPIES.with(|count| count.get())
}

/// How many owned whole-state copies of the ask store this process made so
/// far. A cheap diagnostic counter for performance tests: the idle scheduler
/// pass must read the shared cached state ([`AskStore::inspect`],
/// [`AskStore::shared`]) and leave it unchanged.
pub fn whole_state_copy_count() -> u64 {
    WHOLE_STATE_COPIES.load(std::sync::atomic::Ordering::Relaxed)
}

#[derive(Clone)]
pub struct AskStore {
    dir: PathBuf,
    queue_root: PathBuf,
    host_queue: bool,
    cache_generation: bool,
}

/// Only a valid SQLite metadata row with verified=0 produces this error.
/// It is retryable by the admission worker, never proof of an empty store.
#[derive(Debug)]
pub(crate) struct UnverifiedAskOverview;

impl std::fmt::Display for UnverifiedAskOverview {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("refusing unverified ask rows")
    }
}

impl std::error::Error for UnverifiedAskOverview {}

/// One [`AskStore::rolling_archive_pass`].
#[derive(Debug)]
pub struct ArchiveBatchContended;

impl std::fmt::Display for ArchiveBatchContended {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ask archive changed or its commit locks are busy; a later batch will retry")
    }
}

impl std::error::Error for ArchiveBatchContended {}

#[cfg(test)]
thread_local! {
    pub(super) static BEFORE_FIXED_ARCHIVE_COMMIT: std::cell::RefCell<Option<Box<dyn FnMut()>>> =
        const { std::cell::RefCell::new(None) };
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RollingArchiveReport {
    pub moved: super::archive::MoveReport,
    /// Movable delegations left for the next pass (batch bound).
    pub deferred_asks: usize,
    pub attempts: usize,
    /// Plans discarded because a write landed before the move.
    pub replans: usize,
    /// Stable diagnostic for this pass, without row identities or contents.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub defer_reason: Option<String>,
    /// Attempts skipped because the host authority fence was busy.
    pub fence_busy: usize,
}

#[cfg(test)]
thread_local! {pub(super) static TEST_SHARED_READS:std::cell::Cell<usize>=const{std::cell::Cell::new(0)};}

impl AskStore {
    /// Permanent deletion is scoped to a project. The caller fences new
    /// admissions first; the archive promotion and edit use one ask lock.
    pub(crate) fn remove_deleted_project(&self, project: &str) -> anyhow::Result<()> {
        use std::collections::BTreeSet;
        let rows = self.readonly_history_snapshot()?;
        let ids = rows.asks.values()
            .filter(|ask| ask.project_id.as_deref() == Some(project))
            .map(|ask| ask.ask_id.as_str())
            .collect::<Vec<_>>();
        if ids.is_empty() && self.store_generation()?.is_none() && !self.state_path().exists() {
            return Ok(());
        }
        self.with_records(&ids, |state| -> anyhow::Result<()> {
            let mut removed = BTreeSet::new();
            for ask in state.asks.values().filter(|ask| ask.project_id.as_deref() == Some(project)) {
                anyhow::ensure!(
                    !ask.is_open()
                        && ask.remote.as_ref().is_none_or(|remote| remote.sync.pending_ops.is_empty())
                        && ask.peer_inbound.as_ref().is_none_or(|inbound| inbound.peer_deliveries.is_empty()),
                    "delegation {} is still active or syncing",
                    ask.ask_id
                );
                removed.insert(ask.ask_id.clone());
            }
            let deliveries = state.deliveries.iter()
                .filter(|(_, row)| removed.contains(&row.ask_id))
                .map(|(id, _)| id.clone())
                .collect::<BTreeSet<_>>();
            let questions = state.questions.iter()
                .filter(|(_, row)| removed.contains(&row.ask_id))
                .map(|(id, _)| id.clone())
                .collect::<BTreeSet<_>>();
            state.answers.retain(|_, row| !removed.contains(&row.ask_id));
            state.questions.retain(|id, _| !questions.contains(id));
            state.deliveries.retain(|id, _| !deliveries.contains(id));
            state.events.retain(|_, event| {
                event.delivery_ids.is_empty() || !event.delivery_ids.iter().all(|id| deliveries.contains(id))
            });
            state.asks.retain(|id, _| !removed.contains(id));
            state.commands.retain(|row| match &row.command {
                RuntimeCommand::ProjectPauseInterrupt { project_id, .. } => project_id != project,
                RuntimeCommand::StopAttempt { ask_id, .. }
                | RuntimeCommand::CancelJobs { ask_id, .. } => !removed.contains(ask_id),
                RuntimeCommand::RespondQuestion { question_id, .. } => !questions.contains(question_id),
                RuntimeCommand::ResumeGate { .. } => true,
            });
            state.waits.retain(|_, wait| {
                wait.asks.retain(|ask| !removed.contains(ask));
                !wait.asks.is_empty()
            });
            state.owner_action.retain(|_, asks| {
                asks.retain(|ask| !removed.contains(ask));
                !asks.is_empty()
            });
            state.artifacts.for_each_value_mut(|_, artifact| {
                artifact.asks.retain(|id| !removed.contains(id));
            });
            state.routing.policies.remove(project);
            state.routing.grants.retain(|_, record| record.project_id != project);
            state.routing.approvals.retain(|_, record| record.project_id != project);
            state.project_control.projects.remove(project);
            Ok(())
        })?
    }

    pub fn open_default() -> anyhow::Result<Self> {
        let runtime = crate::config::paths::runtime_dir()?;
        let mut store = Self::with_queue(runtime.join("asks"), runtime.join("management-v2"), true);
        // Unit tests replace the process HOME repeatedly and remove each
        // fixture on Windows; keeping that fixture DB open would pin it.
        // The benchmark below enables this explicitly for one scoped store.
        store.cache_generation = !cfg!(test);
        Ok(store)
    }

    pub fn at(dir: impl Into<PathBuf>) -> Self {
        let dir = dir.into();
        let queue_root = dir.join("owner-input");
        Self::with_queue(dir, queue_root, false)
    }

    /// Open the host-wide store rooted at an arbitrary runtime directory.
    /// Offline discovery/rollback tools use this instead of resolving the
    /// current process home.
    pub(crate) fn at_runtime(runtime: impl Into<PathBuf>) -> Self {
        let runtime = runtime.into();
        Self::with_queue(runtime.join("asks"), runtime.join("management-v2"), true)
    }

    pub(crate) fn with_queue(dir: PathBuf, queue_root: PathBuf, host_queue: bool) -> Self {
        Self { dir, queue_root, host_queue, cache_generation: false }
    }

    pub fn queue_repository(&self) -> anyhow::Result<crate::management::v2::user_input::UserInputRepository> {
        crate::management::v2::user_input::UserInputRepository::open_with_asks(self.queue_root.clone(), self.dir.clone(), self.host_queue)
    }

    pub(crate) fn readonly_admission_positions(
        &self, state: &AskState, sessions: &std::collections::BTreeSet<&str>,
    ) -> anyhow::Result<std::collections::HashMap<String, u64>> {
        crate::management::v2::user_input::readonly_admission_positions(&self.queue_root, state, sessions)
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    #[cfg(test)]
    pub(crate) fn clear_test_snapshot(&self) {
        let mut cache=ASK_STATE_CACHE.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if cache.as_ref().is_some_and(|(p,_,_,_)| p==&self.database_path()) {
            *cache=None;
        }
    }

    fn state_path(&self) -> PathBuf {
        self.dir.join("asks-v1.json")
    }

    pub(super) fn database_path(&self) -> PathBuf {
        if self.host_queue {
            self.queue_root.join(crate::management::v2::hot_store::DATABASE_FILE)
        } else {
            self.dir.join(crate::management::v2::hot_store::DATABASE_FILE)
        }
    }

    pub(crate) fn lookup_short_id(&self, hex: &str, suffix_only: bool) -> anyhow::Result<super::short_id_lookup::ShortIdMatches> {
        super::short_id_lookup::lookup(&self.database_path(), &self.state_path(), hex, suffix_only, || {
            self.prepare_short_id_indexes()
        })
    }

    /// A lookup miss can wait for the writer lock before preparing the indexes.
    pub fn prepare_short_id_indexes(&self) -> anyhow::Result<()> {
        use crate::management::v2::hot_store;

        let database = self.database_path();
        if hot_store::generation(&database, "asks")?.is_none() {
            return Ok(());
        }
        std::fs::create_dir_all(&self.dir)?;
        let lock = self.lock_file()?;
        let _lock = diagnostics::LockGuard::acquire(lock, diagnostics::Operation::Write, diagnostics::Mode::Exclusive)
            .context("ask short-ID index preparation lock")?;
        Self::prepare_short_id_indexes_locked(&database)
    }

    /// Startup warming is opportunistic. A reader or writer holding the Ask
    /// lock can leave preparation to the next warm-up or lookup miss.
    pub fn try_prepare_short_id_indexes(&self) -> anyhow::Result<()> {
        let database = self.database_path();
        if !database.try_exists()? {
            return Ok(());
        }
        let Some(_lock) = diagnostics::LockGuard::try_acquire_exclusive(
            self.lock_file()?, diagnostics::Operation::Write,
        ).context("ask short-ID index preparation lock")? else {
            return Ok(());
        };
        Self::prepare_short_id_indexes_locked(&database)
    }

    fn prepare_short_id_indexes_locked(database: &Path) -> anyhow::Result<()> {
        use crate::management::v2::hot_store;

        // A migration or rollback may have changed verification before locking.
        if hot_store::generation(database, "asks")?.is_some() {
            hot_store::prepare_ask_short_id_indexes(database)?;
        }
        Ok(())
    }

    pub(crate) fn short_id_lookup_ready(&self) -> bool {
        crate::management::v2::hot_store::generation(&self.database_path(), "asks")
            .is_ok_and(|generation| generation.is_some())
    }

    // r290 P6: indexed day counts also include permanent cold asks.
    pub fn board_closed_counts(&self,start:DateTime<Utc>,end:DateTime<Utc>)->anyhow::Result<BTreeMap<String,u64>> {
        if let Some(counts)=super::archive::board_closed_counts(&self.database_path(),start,end)? {return Ok(counts);}
        anyhow::ensure!(!crate::management::v2::hot_store::has_store(&self.database_path(),"asks")?,"board refuses unverified ask rows");
        let state=self.shared()?;let mut counts=BTreeMap::new();
        for ask in state.asks.values() {
            if ask.closed.is_some() && ask.closed_at.as_deref().and_then(super::parse_time).is_some_and(|at|at>=start && at<end) {
                if let Some(project)=&ask.project_id {*counts.entry(project.clone()).or_insert(0)+=1;}
            }
        }
        Ok(counts)
    }

    /// Explicit history access. Scheduler, admission and summary must use
    /// hot snapshots; only history/detail/search combine permanent cold rows.
    pub fn history_snapshot(&self) -> anyhow::Result<AskState> {
        let database = self.database_path();
        if crate::management::v2::hot_store::generation(&database, "asks")?.is_none() {
            // Preserve lazy recovery for legacy callers. Modern history uses
            // SQLite's read transaction, with no Ask writer exclusion.
            std::fs::create_dir_all(&self.dir)?;
            let lock = self.lock_file()?;
            let _lock = diagnostics::LockGuard::acquire(lock, diagnostics::Operation::History, diagnostics::Mode::Shared)
                .context("ask history initialization lock")?;
            let (hot, generation) = self.read_state_shared()?;
            if generation == 0 {
                return Ok((*hot).clone());
            }
        }
        self.readonly_history_snapshot()
    }

    /// Presentation-only history read. Never migrate/recover, create a lock or
    /// directory, publish admission changes, or drain notices. JSON files
    /// are atomically replaced by writers; SQLite readers see committed rows.
    /// Mutations must revalidate under their normal write guard.
    pub fn readonly_history_snapshot(&self) -> anyhow::Result<AskState> {
        self.readonly_history_shared(&mut HistoryReadTiming::default()).map(|state| (*state).clone())
    }

    pub fn prepare_project_history_indexes(&self) -> anyhow::Result<bool> {
        match super::project_history::prepare(&self.database_path()) {
            Err(error) if crate::store::sqlite_contention::describe(&error).is_some() => Ok(false),
            result => result,
        }
    }

    pub(crate) fn readonly_project_history(
        &self, project: &str, host: &str, root: Option<&str>,
    ) -> anyhow::Result<Option<AskState>> {
        super::project_history::load(&self.database_path(), project, host, root)
    }

    pub(crate) fn collection_window(
        &self, filter: &AskFilter, peer: Option<&str>, limit: usize,
        cleanup: Option<&super::view::CleanupBounds>,
    ) -> anyhow::Result<Option<super::collection_window::Page>> {
        super::collection_window::load(&self.database_path(), filter, peer, limit, cleanup)
    }

    pub(crate) fn readonly_history_shared(&self, timing: &mut HistoryReadTiming) -> anyhow::Result<Arc<AskState>> {
        #[cfg(test)]
        super::overview_cost::no_full_load();
        use crate::management::v2::hot_store;
        let database = self.database_path();
        let started = Instant::now();
        let generation = hot_store::generation(&database, "asks")?;
        timing.generation = started.elapsed();
        let Some(generation) = generation else {
            let started = Instant::now();
            let _permit = history_decode_permit();
            timing.wait = started.elapsed();
            let started = Instant::now();
            let result = self.load_readonly_history(&database, timing);
            timing.decode = started.elapsed();
            return result.map(|(_, state)| state);
        };
        let started = Instant::now();
        loop {
            let flight = {
                let mut cache = HISTORY_CACHE.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                if let Some(((path, cached_generation), state)) = &cache.ready {
                    if path == &database && *cached_generation >= generation {
                        timing.wait = started.elapsed();
                        return Ok(Arc::clone(state));
                    }
                }
                Arc::clone(cache.flights.entry(database.clone()).or_default())
            };
            let mut initialized_here = false;
            let result = flight.get_or_init(|| {
                initialized_here = true;
                let _permit = history_decode_permit();
                timing.wait = started.elapsed();
                let decode = Instant::now();
                let result = self.load_readonly_history(&database, timing)
                    .and_then(|(generation, state)| Ok((generation.context("verified ask history went away")?, state)))
                    .map_err(|error| format!("{error:#}"));
                timing.decode += decode.elapsed();
                if let Ok((generation, state)) = &result {
                    let mut cache = HISTORY_CACHE.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                    let old = cache.ready.replace(((database.clone(), *generation), Arc::clone(state)));
                    drop(cache);
                    drop(old);
                }
                result
            });
            if !initialized_here { timing.wait = started.elapsed(); }
            {
                let mut cache = HISTORY_CACHE.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                if cache.flights.get(&database).is_some_and(|active| Arc::ptr_eq(active, &flight)) {
                    cache.flights.remove(&database);
                }
            }
            let (decoded_generation, state) = result.as_ref().map_err(|error| anyhow::anyhow!("{error}"))?;
            // A writer may have committed after this flight opened its read
            // transaction but before this request probed the generation.
            if *decoded_generation >= generation {
                return Ok(Arc::clone(state));
            }
            anyhow::ensure!(!initialized_here, "verified ask generation changed while reading history");
        }
    }

    fn load_readonly_history(&self, database: &Path, timing: &mut HistoryReadTiming) -> anyhow::Result<(Option<u64>, Arc<AskState>)> {
        if let Some((generation, state)) = self.readonly_cached_history(database, timing)? {
            return Ok((Some(generation), Arc::new(state)));
        }
        let started = Instant::now();
        let result = self.load_full_readonly_history(database);
        timing.full_decode = Some(started.elapsed());
        result
    }

    fn load_full_readonly_history(&self, database: &Path) -> anyhow::Result<(Option<u64>, Arc<AskState>)> {
        let loaded = super::archive::verified_history_rows(database)?;
        anyhow::ensure!(
            loaded.is_some() || !crate::management::v2::hot_store::has_store(database, "asks")?,
            "ask store migration is unverified; read-only listing cannot recover it"
        );
        if let Some(loaded) = loaded {
            return Ok((Some(loaded.generation), Arc::new(ask_state_from_rows(&loaded.rows)?)));
        }
        let legacy = match std::fs::read(self.state_path()) {
            Ok(bytes) => serde_json::from_slice(&bytes).context("ask store is corrupt"),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(AskState::default()),
            Err(error) => Err(error).context("read ask store"),
        }?;
        Ok((None, Arc::new(legacy)))
    }

    /// r273 stab: the hot generation this process already decoded (only a
    /// verified load or a committed write is ever cached) plus the cold rows,
    /// without a lock, a migration or a cache publication. `None` when the
    /// cache holds another generation or a hot/cold move raced the read;
    /// the caller then decodes everything as before.
    fn readonly_cached_history(&self, database: &Path, timing: &mut HistoryReadTiming) -> anyhow::Result<Option<(u64, AskState)>> {
        let Some(generation) = crate::management::v2::hot_store::generation(database, "asks")? else {
            return Ok(None);
        };
        let cached = {
            let cache = ASK_STATE_CACHE.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            match cache.as_ref() {
                Some((path, cached_generation, state, _)) if path == database && *cached_generation == generation =>
                    std::sync::Arc::clone(state),
                _ => return Ok(None),
            }
        };
        let mut state = (*cached).clone(); // copy-on-write: no deep copy
        drop(cached);
        if super::archive::persisted_cutoff(database)?.is_some() {
            let started = Instant::now();
            let merged = merge_cold_rows(&mut state, super::archive::archived_rows(database)?);
            // Moves between hot and cold commit a new hot generation.
            let discard = merged.is_err() || crate::management::v2::hot_store::generation(database, "asks")? != Some(generation);
            let elapsed = started.elapsed();
            timing.cold_merge = Some(elapsed);
            if discard {
                timing.discarded_cold_merge = Some(elapsed);
                HISTORY_COLD_MERGE_DISCARDED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                return Ok(None);
            }
        }
        Ok(Some((generation, state)))
    }

    pub fn archived_identities(&self) -> anyhow::Result<Vec<crate::management::v2::hot_store::RowKey>> {
        if !self.archive_configured()? {return Ok(vec![]);}
        super::archive::identities(&self.database_path())
    }

    pub fn archived_by_action(&self,requester:&Requester,action:&str) -> anyhow::Result<Option<AskRecord>> {
        if !self.archive_configured()? {return Ok(None);}
        let lock=self.lock_file()?;
        let _lock = diagnostics::LockGuard::acquire(lock, diagnostics::Operation::History, diagnostics::Mode::Shared).context("archived ask action lookup lock")?;
        super::archive::find_by_action(&self.database_path(),requester,action)
    }

    pub fn archived_at(&self,id:&str) -> anyhow::Result<Option<String>> {
        if !self.archive_configured()? {return Ok(None);}
        super::archive::archived_at(&self.database_path(),id)
    }

    /// Projectors need one ask's metadata, never all of its answers or every
    /// archived owner sharing an artifact. Return an immutable owned record.
    pub fn lookup_ask(&self,id:&str) -> anyhow::Result<Option<AskRecord>> {
        std::fs::create_dir_all(&self.dir)?;
        let lock=self.lock_file()?;
        let _lock = diagnostics::LockGuard::acquire(lock, diagnostics::Operation::Lookup, diagnostics::Mode::Shared).context("ask record read lock")?;
        let (hot,_)=self.read_state_shared()?;
        if let Some(ask)=hot.asks.get(id) {return Ok(Some((**ask).clone()));}
        if !self.archive_configured()? {return Ok(None);}
        super::archive::record(&self.database_path(),"asks",id)
    }

    /// The canonical ask, current answer and authenticated lineage at one read
    /// boundary. The agenda projector consumes these after releasing this lock.
    /// Keyset page of immutable creation edges for a background reverse index.
    /// The caller reads any needed cold record by its canonical ID after release.
    pub(crate) fn agenda_lineage_page(&self,after:&str,limit:usize)->anyhow::Result<Vec<(String,super::lineage::LineageRecord)>> {
        use std::ops::Bound::{Excluded,Unbounded};
        self.inspect(|s|s.lineage.records.range::<str,_>((Excluded(after),Unbounded))
            .take(limit.min(64)).map(|(k,v)|(k.clone(),v.clone())).collect())
    }

    pub(crate) fn agenda_source(&self,id:&str,host:&str) -> anyhow::Result<Option<crate::project_agendas::Source>> {
        let lock=self.lock_file()?;
        let _guard=diagnostics::LockGuard::acquire(lock,diagnostics::Operation::Lookup,diagnostics::Mode::Shared)?;
        let (hot,_)=self.read_state_shared()?;
        self.agenda_source_from(&hot, id, host)
    }

    /// Resolve one bounded agenda page at the same read boundary as its outbox.
    pub(crate) fn agenda_sources<'a>(
        &self,
        ids: impl IntoIterator<Item = (&'a str, &'a str)>,
    ) -> anyhow::Result<(std::sync::Arc<AskState>, Vec<Option<crate::project_agendas::Source>>)> {
        let lock = self.lock_file()?;
        let _guard = diagnostics::LockGuard::acquire(lock, diagnostics::Operation::Lookup, diagnostics::Mode::Shared)?;
        let (hot, _) = self.read_state_shared()?;
        let sources = ids.into_iter().map(|(id, host)| self.agenda_source_from(&hot, id, host))
            .collect::<anyhow::Result<Vec<_>>>()?;
        Ok((hot, sources))
    }

    fn agenda_source_from(&self, hot: &AskState, id: &str, host: &str) -> anyhow::Result<Option<crate::project_agendas::Source>> {
        let ask=match hot.asks.get(id) {
            Some(ask)=>(**ask).clone(),
            None if self.archive_configured()? => match super::archive::record(&self.database_path(),"asks",id)? {
                Some(ask)=>ask,None=>return Ok(None),
            },
            None=>return Ok(None),
        };
        let answer=match ask.answer_id.as_deref() {
            Some(key)=>match hot.answers.get(key) {
                Some(answer)=>Some(answer.clone()),
                None if self.archive_configured()?=>super::archive::record(&self.database_path(),"answers",key)?,
                None=>None,
            },
            None=>None,
        };
        let reference=super::lineage::DelegationRef::new(host,id).map_err(|_|anyhow::anyhow!("invalid delegation reference"))?;
        let lineage=hot.lineage.get(&reference).cloned();
        Ok(Some(crate::project_agendas::Source{ask,answer,lineage}))
    }

    pub fn all_ask_ids(&self) -> anyhow::Result<std::collections::BTreeSet<String>> {
        if !self.archive_configured()? {return Ok(self.shared()?.asks.keys().cloned().collect());}
        let lock=self.lock_file()?;
        let _lock = diagnostics::LockGuard::acquire(lock, diagnostics::Operation::History, diagnostics::Mode::Shared).context("ask reference inventory lock")?;
        super::archive::all_ask_ids(&self.database_path())
    }

    /// Cold-aware resource lookup. Admission never calls this; normal tools
    /// without historical resource arguments decode only the small hot set.
    pub fn lookup_snapshot(&self,inputs:&[&str]) -> anyhow::Result<AskState> {
        std::fs::create_dir_all(&self.dir)?;
        let lock=self.lock_file()?;
        let guard = diagnostics::LockGuard::acquire(lock, diagnostics::Operation::Lookup, diagnostics::Mode::Shared).context("ask history lookup lock")?;
        self.lookup_snapshot_guarded(inputs, guard)
    }

    /// Read-only tool preflight: wait at most `timeout` for a contended OS lock.
    /// This bounds lock acquisition only; decoding/SQLite are not a deadline.
    pub(crate) fn lookup_snapshot_with_timeout(&self, inputs: &[&str], timeout: std::time::Duration) -> anyhow::Result<Option<AskState>> {
        std::fs::create_dir_all(&self.dir)?;
        let lock = self.lock_file()?;
        let started = std::time::Instant::now();
        let waiter = diagnostics::Waiter::new(diagnostics::Operation::Preflight, diagnostics::Mode::Shared);
        loop {
            match fs2::FileExt::try_lock_shared(&lock) {
                Ok(()) => {
                    return self.lookup_snapshot_guarded(inputs, waiter.acquired(lock)).map(Some);
                },
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock
                    || error.raw_os_error() == fs2::lock_contended_error().raw_os_error() => {
                        let remaining = timeout.saturating_sub(started.elapsed());
                        if remaining.is_zero() { drop(lock); return Ok(None); }
                        std::thread::sleep(remaining.min(std::time::Duration::from_millis(10)));
                }
                Err(error) => { drop(lock); return Err(error).context("ask preflight lookup lock"); },
            }
        }
    }

    fn lookup_snapshot_guarded(
        &self,
        inputs: &[&str],
        guard: diagnostics::LockGuard,
    ) -> anyhow::Result<AskState> {
        use crate::management::v2::hot_store::ask_changes;
        let database = self.database_path();
        let mut guard = Some(guard);
        let result = ask_changes::with_lookup_snapshot(&database, |db, position| {
            // The verified WAL read now fixes both halves of every archive move.
            // Never keep the OS lock for a cache miss, ID scan or cold decode.
            let cached = Self::hot_cache_entry(&database);
            drop(guard.take());
            let hot = Self::lookup_hot_snapshot(db, &database, position, cached, SnapshotRead::WithArchive)?;
            Self::lookup_projection(&hot, inputs, Some(db), &database)
        })?;
        if let Some(state) = result {
            return Ok(state);
        }
        // No verified change feed: keep migration and the legacy read serialized.
        let (hot, _) = self.read_state_shared()?;
        Self::lookup_projection(&hot, inputs, None, &database)
    }

    fn hot_cache_entry(database: &Path) -> Option<CachedHotState> {
        ASK_STATE_CACHE.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref().filter(|(path, _, _, _)| path == database)
            .map(|(_, _, state, cursor)| (Arc::clone(state), cursor.clone()))
    }

    fn lookup_hot_snapshot(
        db: &rusqlite::Connection,
        database: &Path,
        position: crate::management::v2::hot_store::ask_changes::Position,
        mut cached: Option<CachedHotState>,
        read: SnapshotRead,
    ) -> anyhow::Result<Arc<AskState>> {
        use crate::management::v2::hot_store::ask_changes;
        if let Some((hot, Some(cursor))) = &cached {
            if cursor == &position {
                admission_metrics::Reason::CacheHit.count();
                return Ok(Arc::clone(hot));
            }
        }
        // Serialize only these materializations. A writer holding the OS lock
        // must never wait for a projection on an earlier WAL snapshot.
        static LOOKUP_REFRESH: Mutex<()> = Mutex::new(());
        #[cfg(test)]
        reader_safety_tests::before_lookup_refresh();
        let wait = admission_metrics::Phase::RefreshWait.start();
        let timing = RefreshSite::AskLookup.wait();
        let _refresh = LOOKUP_REFRESH.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let _held_timing = timing.acquired();
        drop(wait);
        if let Some((hot, Some(cursor))) = Self::hot_cache_entry(database) {
            // Only standalone reads may advance to a later committed view.
            // Archive reads still need the hot half of the pinned transaction.
            if cursor == position || (matches!(read, SnapshotRead::Immutable)
                && cursor.newer_than(&position) && !position.newer_than(&cursor))
            {
                admission_metrics::Reason::CacheHitAfterWait.count();
                return Ok(hot);
            }
            // A preceding reader may have decoded a usable base while we
            // waited. Never adopt another epoch: decode_snapshot also uses
            // the original Arc to guard publication across an epoch change.
            if position.newer_than(&cursor) && !cursor.newer_than(&position) {
                cached = Some((hot, Some(cursor)));
            }
        }
        let _load = admission_metrics::Phase::RefreshLoad.start();
        let cursor = cached.as_ref().and_then(|(_, cursor)| cursor.as_ref());
        let snapshot = ask_changes::read_pinned(db, position, cursor)?;
        Self::decode_snapshot(database.to_owned(), cached, snapshot).map(|(hot, _)| hot)
    }

    fn lookup_projection(
        hot: &AskState,
        inputs: &[&str],
        db: Option<&rusqlite::Connection>,
        database: &Path,
    ) -> anyhow::Result<AskState> {
        use super::archive;
        if inputs.is_empty() {
            note_whole_state_copy(); // Same whole-state copy as snapshot.
            return Ok(hot.clone());
        }
        let cutoff = match db {
            Some(db) => archive::persisted_cutoff_in(db)?,
            None => archive::persisted_cutoff(database)?,
        };
        let mut state = hot.clone();
        if cutoff.is_none() {
            return Ok(state);
        }
        let mut related = inputs.to_vec();
        let queries: Vec<_> = inputs.iter().map(|input| crate::short_ids::query(input)).collect();
        for (id, artifact) in hot.artifacts.iter() {
            if inputs.iter().zip(&queries).any(|(input, q)| {
                *input == id || archive::matches_query(q, id)
            }) {
                related.extend(artifact.asks.iter().map(String::as_str));
            }
        }
        let rows = match db {
            Some(db) => archive::matching_rows_in(db, database, &related)?,
            None => archive::matching_rows(database, &related)?,
        };
        merge_cold_rows(&mut state, rows)?;
        Ok(state)
    }

    /// First startup and later incremental sweeps share one persisted cutoff.
    /// Full callers drain bounded commits; the scheduler does one batch.
    pub fn archive_before(&self, requested: Option<DateTime<Utc>>, now: DateTime<Utc>) -> anyhow::Result<super::archive::MoveReport> {
        self.archive_fixed(requested, now, false)
    }

    pub fn archive_before_incremental(&self, now: DateTime<Utc>) -> anyhow::Result<super::archive::MoveReport> {
        match self.archive_before_batch(None, now) {
            Err(error) if error.is::<ArchiveBatchContended>() => Ok(Default::default()),
            result => result,
        }
    }

    /// Best-effort startup batch. Let the caller report contention and start
    /// admission while the periodic worker finishes draining the fixed cutoff.
    pub fn archive_before_batch(&self, requested: Option<DateTime<Utc>>, now: DateTime<Utc>) -> anyhow::Result<super::archive::MoveReport> {
        self.archive_fixed(requested, now, true)
    }

    fn archive_fixed(&self, requested: Option<DateTime<Utc>>, now: DateTime<Utc>, single_batch: bool)
        -> anyhow::Result<super::archive::MoveReport>
    {
        if self.host_queue {
            let runtime = self.dir.parent().context("asks runtime directory missing")?;
            let roster = crate::agent_management::AgentManagementStore::open(runtime.join("agent-management/v1"))
                .map_err(anyhow::Error::new)?;
            let sidecar = crate::director_address::Store::at(runtime.join("director-address"));
            return self.archive_before_inner(Some((&roster, &sidecar)), requested, now, single_batch);
        }
        self.archive_before_inner(None, requested, now, single_batch)
    }

    #[cfg(test)]
    pub(crate) fn archive_before_with_authority(&self, roster: &crate::agent_management::AgentManagementStore,
        sidecar: &crate::director_address::Store, requested: Option<DateTime<Utc>>, now: DateTime<Utc>)
        -> anyhow::Result<super::archive::MoveReport>
    {
        self.archive_before_inner(Some((roster, sidecar)), requested, now, false)
    }

    fn lock_fixed_archive_commit(
        &self,
        roster: Option<&crate::agent_management::AgentManagementStore>,
        try_only: bool,
    ) -> anyhow::Result<(diagnostics::LockGuard, Option<crate::platform::lock_accounting::FileGuard>)> {
        let fence = match roster {
            Some(roster) if try_only => Some(roster.try_lock_delivery_mutations().map_err(anyhow::Error::new)?
                .ok_or(ArchiveBatchContended)?),
            Some(roster) => Some(roster.lock_mutations().map_err(anyhow::Error::new)?),
            None => None,
        };
        let file = self.lock_file()?;
        let writer = if try_only {
            diagnostics::LockGuard::try_acquire_exclusive(file, diagnostics::Operation::Archive)?
                .ok_or(ArchiveBatchContended)?
        } else {
            diagnostics::LockGuard::acquire(file, diagnostics::Operation::Archive, diagnostics::Mode::Exclusive)
                .context("ask fixed archive commit lock")?
        };
        // Drop the Ask writer before releasing authority.
        Ok((writer, fence))
    }

    /// Plan from committed snapshots. In the commit section the order is
    /// authority, then the Ask writer, then SQLite. If either snapshot has
    /// moved, discard the plan without hashing or walking history under locks.
    fn archive_before_inner(
        &self,
        authority: Option<(&crate::agent_management::AgentManagementStore, &crate::director_address::Store)>,
        requested: Option<DateTime<Utc>>,
        now: DateTime<Utc>,
        single_batch: bool,
    ) -> anyhow::Result<super::archive::MoveReport> {
        use super::archive::{FIXED_BATCH_ASKS, FixedCutoffMismatch};
        const MAX_CONFLICTS: usize = 3;
        let database = self.database_path();
        let mut total = super::archive::MoveReport::default();
        let mut conflicts = 0;
        std::fs::create_dir_all(&self.dir)?;
        loop {
            let fallback = conflicts >= MAX_CONFLICTS;
            let roster = authority.map(|(roster, _)| roster);
            let mut commit = if fallback {
                if single_batch { return Err(ArchiveBatchContended.into()); }
                // Explicit full archives must progress under sustained writes.
                // Plan only this batch under locks; the next one is optimistic.
                Some(self.lock_fixed_archive_commit(roster, false)?)
            } else { None };
            let (hot, generation) = if fallback {
                self.read_state_shared()?
            } else {
                let guard = diagnostics::LockGuard::acquire(self.lock_file()?, diagnostics::Operation::History, diagnostics::Mode::Shared)
                    .context("ask fixed archive snapshot lock")?;
                let snapshot = self.read_state_shared()?;
                drop(guard);
                snapshot
            };
            let ownership = authority.map(|(_, sidecar)| sidecar.snapshot())
                .transpose().map_err(|error| anyhow::anyhow!("{error}"))?;
            let roots = ownership.as_ref().map(|state| super::archive::sidecar_roots(state)).unwrap_or_default();
            let persisted = super::archive::persisted_cutoff(&database)?;
            let cutoff = match (persisted, requested) {
                (Some(old), Some(new)) if old != new => {
                    return Err(FixedCutoffMismatch { persisted: old, requested: new }.into());
                }
                (Some(old), Some(_)) => old,
                (Some(old), None) => old,
                (None, Some(new)) => new,
                (None, None) => super::archive::activation_cutoff(now, None)?,
            };
            let missing: Vec<_> = roots.iter().filter(|id| !hot.asks.contains_key(*id)).map(String::as_str).collect();
            let promote = if persisted.is_some() && generation != 0 && !missing.is_empty() {
                super::archive::matching_rows(&database, &missing)?.into_keys()
                    .filter(|(kind, key)| kind == "asks" && roots.contains(key))
                    .map(|(_, id)| id).take(FIXED_BATCH_ASKS).collect::<Vec<_>>()
            } else { Vec::new() };
            let (prepared, deferred) = if generation == 0 || !promote.is_empty() {
                (Vec::new(), 0)
            } else {
                let (keys, deferred) = super::archive::plan_rolling(&hot, cutoff, &roots, FIXED_BATCH_ASKS)?;
                match super::archive::prepare_move(&database, generation, &keys) {
                    Ok(rows) => (rows, deferred),
                    Err(_error) if !fallback && self.store_generation()? != Some(generation) => {
                        conflicts += 1;
                        continue;
                    }
                    Err(error) => return Err(error),
                }
            };
            if prepared.is_empty() && promote.is_empty() && persisted.is_some() {
                total.generation = generation;
                return Ok(total);
            }
            if !fallback {
                #[cfg(test)]
                BEFORE_FIXED_ARCHIVE_COMMIT.with(|hook| {
                    if let Some(hook) = hook.borrow_mut().as_mut() { hook(); }
                });
                commit = Some(self.lock_fixed_archive_commit(roster, single_batch)?);
            }
            // Drop the guards before the prepared buffers, even on a replan.
            let _commit = commit;
            if !fallback {
                if self.store_generation()?.unwrap_or_default() != generation
                    || authority.zip(ownership.as_ref()).is_some_and(|((_, sidecar), expected)| !sidecar.snapshot_is_current(expected))
                {
                    conflicts += 1;
                    continue;
                }
            }
            if generation == 0 {
                super::archive::initialize_empty_policy(&database, cutoff)?;
                return Ok(total);
            }
            if !promote.is_empty() {
                let ids: Vec<_> = promote.iter().map(String::as_str).collect();
                let promoted = super::archive::promote_many(&database, generation, &ids)?;
                anyhow::ensure!(promoted.rows != 0, "ask archive planned a sidecar promotion but found no rows");
                if single_batch { return Ok(total); }
                conflicts = 0;
                continue;
            }
            let moved = super::archive::move_prepared_rows(&database, generation, &prepared, Some(cutoff), now)?;
            total.rows += moved.rows;
            total.bytes += moved.bytes;
            total.asks += moved.asks;
            total.generation = moved.generation;
            conflicts = 0;
            if single_batch || deferred == 0 || moved.rows == 0 { return Ok(total); }
        }
    }

    /// One bounded pass over closed delegations older than the rolling age.
    /// Plan complete dependency components outside the writer locks. The
    /// publication can rebase over a short, fully retained change suffix if
    /// none of those rows adds a dependency or changes a selected identity.
    /// The SQL move still commits with the validated generation as its CAS.
    /// The fixed cutoff policy and rollback format do not change.
    pub fn rolling_archive_pass(&self, max_age: chrono::Duration, max_asks: usize, now: chrono::DateTime<Utc>) -> anyhow::Result<RollingArchiveReport> {
        use crate::management::v2::hot_store::ask_changes;
        let mut report = RollingArchiveReport::default();
        if !self.archive_configured()? {
            return Ok(report);
        }
        let cutoff = now - max_age;
        let (roster, sidecar) = if self.host_queue {
            let runtime = self.dir.parent().context("asks runtime directory missing")?;
            (Some(crate::agent_management::AgentManagementStore::open(runtime.join("agent-management/v1")).map_err(anyhow::Error::new)?),
             Some(crate::director_address::Store::at(runtime.join("director-address"))))
        } else { (None, None) };
        std::fs::create_dir_all(&self.dir)?;
        let database = self.database_path();
        report.attempts = 1;
        let (hot, position) = {
            let _guard = diagnostics::LockGuard::acquire(self.lock_file()?, diagnostics::Operation::History, diagnostics::Mode::Shared)
                .context("ask rolling archive snapshot lock")?;
            let (hot, generation) = self.read_state_shared()?;
            if generation == 0 {
                return Ok(report);
            }
            let Some(position) = ask_changes::current(&database)?.filter(|position| position.generation == generation) else {
                report.replans = 1;
                report.defer_reason = Some("snapshot_position_changed".into());
                return Ok(report);
            };
            (hot, position)
        };
        let ownership = sidecar.as_ref().map(|store| store.snapshot()).transpose()
            .map_err(|error| anyhow::anyhow!("{error}"))?;
        let roots = ownership.as_ref().map(|state| super::archive::sidecar_roots(state)).unwrap_or_default();
        let (keys, deferred) = super::archive::plan_rolling(&hot, cutoff, &roots, max_asks)?;
        if keys.is_empty() {
            return Ok(report);
        }
        let prepared = match super::archive::prepare_rolling_rows(&database, &keys) {
            Ok(rows) => rows,
            Err(_error) if self.store_generation()? != Some(position.generation) => {
                report.replans = 1;
                report.defer_reason = Some("selected_rows_unavailable".into());
                return Ok(report);
            }
            Err(error) => return Err(error),
        };
        let position = match super::archive::revalidate_rolling_move(&database, &position, &keys)? {
            Ok(position) => position,
            Err(reason) => {
                report.replans = 1;
                report.defer_reason = Some(reason.into());
                return Ok(report);
            }
        };
        let mut writer = super::archive::prepare_rolling_writer(&database)?;
        let _fence = match &roster {
            Some(roster) => match roster.try_lock_delivery_mutations().map_err(anyhow::Error::new)? {
                Some(fence) => Some(fence),
                None => {
                    report.fence_busy = 1;
                    report.defer_reason = Some("authority_busy".into());
                    return Ok(report);
                }
            },
            None => None,
        };
        let Some(_lock) = diagnostics::LockGuard::try_acquire_exclusive(self.lock_file()?, diagnostics::Operation::Archive)? else {
            report.replans = 1;
            report.defer_reason = Some("ask_writer_busy".into());
            return Ok(report);
        };
        if sidecar.as_ref().zip(ownership.as_ref()).is_some_and(|(store, snapshot)| !store.snapshot_is_current(snapshot)) {
            report.replans = 1;
            report.defer_reason = Some("ownership_snapshot_changed".into());
            return Ok(report);
        }
        match super::archive::commit_rolling_move(&mut writer, &position, &prepared, now) {
            Ok(Some(moved)) => report.moved = moved,
            Ok(None) => {
                report.replans = 1;
                report.defer_reason = Some("archive_position_changed".into());
                return Ok(report);
            }
            Err(error) if crate::store::sqlite_contention::describe(&error).is_some() => {
                report.replans = 1;
                report.defer_reason = Some("archive_sqlite_busy".into());
                return Ok(report);
            }
            Err(error) => return Err(error),
        }
        report.deferred_asks = deferred;
        Ok(report)
    }

    pub fn archive_configured(&self) -> anyhow::Result<bool> {
        Ok(super::archive::persisted_cutoff(&self.database_path())?.is_some())
    }

    pub fn configure_archive_cutoff(&self,cutoff:chrono::DateTime<Utc>,daemon_stopped:bool) -> anyhow::Result<()> {
        anyhow::ensure!(daemon_stopped,"stop every cutex writer before changing the fixed archive cutoff");
        std::fs::create_dir_all(&self.dir)?;
        let lock=self.lock_file()?;
        let _lock = diagnostics::LockGuard::acquire(lock, diagnostics::Operation::Archive, diagnostics::Mode::Exclusive).context("ask archive policy lock")?;
        self.read_state_shared()?;
        super::archive::configure_cutoff(&self.database_path(),cutoff)
    }

    /// Restore a historical ask/attachment before a mutation. Called outside
    /// every with_state/inspect closure, never from a nested store lock.
    pub fn promote_history(&self, identity: &str) -> anyhow::Result<()> {
        if super::archive::persisted_cutoff(&self.database_path())?.is_none() {return Ok(());}
        let lock=self.lock_file()?;
        let _lock = diagnostics::LockGuard::acquire(lock, diagnostics::Operation::Archive, diagnostics::Mode::Exclusive).context("ask history promotion lock")?;
        let (_,generation)=self.read_state_shared()?;
        if generation==0 {return Ok(());}
        super::archive::promote(&self.database_path(),generation,identity)?;
        Ok(())
    }

    /// The outgoing binary must perform this before replacing it with
    /// r261/r260. The SQLite transaction restores latest data, not a backup.
    pub fn restore_archived_for_rollback(&self, daemon_stopped: bool) -> anyhow::Result<super::archive::MoveReport> {
        anyhow::ensure!(daemon_stopped,"stop every cutex writer before asks archive rollback");
        if super::archive::persisted_cutoff(&self.database_path())?.is_none() {return Ok(Default::default());}
        let lock=self.lock_file()?;
        let _lock = diagnostics::LockGuard::acquire(lock, diagnostics::Operation::Archive, diagnostics::Mode::Exclusive).context("ask archive rollback lock")?;
        let (_,generation)=self.read_state_shared()?;
        if generation==0 {return Ok(Default::default());}
        super::archive::restore_all(&self.database_path(),generation,true)
    }

    fn store_generation(&self) -> anyhow::Result<Option<u64>> {
        let database = self.database_path();
        if self.cache_generation {
            crate::management::v2::hot_store::ask_changes::cached_generation(&database)
        } else {
            crate::management::v2::hot_store::generation(&database, "asks")
        }
    }

    pub(super) fn artifact_path(&self, artifact_id: &str) -> anyhow::Result<PathBuf> {
        let digest = artifact_id
            .strip_prefix("art-")
            .filter(|digest| digest.len() == 64 && digest.bytes().all(|b| b.is_ascii_hexdigit()))
            .context("invalid artifact id")?;
        Ok(self.dir.join("artifacts").join(format!("{digest}.blob")))
    }

    fn read_state_shared(&self) -> anyhow::Result<(std::sync::Arc<AskState>, u64)> {
        self.read_state_shared_at(None)
    }

    fn read_state_shared_at(&self, observed: Option<&crate::management::v2::hot_store::ask_changes::Position>) -> anyhow::Result<(std::sync::Arc<AskState>, u64)> {
        #[cfg(test)]
        super::overview_cost::no_full_load();
        use crate::management::v2::hot_store::{self, ask_changes};
        let database = self.database_path();
        let mut observed = observed.cloned();
        let cached_position = ASK_STATE_CACHE.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref().filter(|(path, _, _, _)| path == &database)
            .and_then(|(_, generation, state, position)| {
                position.clone().map(|position| (*generation, std::sync::Arc::clone(state), position))
            });
        if let Some((generation, state, position)) = cached_position {
            if observed.is_none() {
                let probe = if self.cache_generation { ask_changes::cached_current } else { ask_changes::current };
                observed = probe(&database)?;
            }
            if observed.as_ref() == Some(&position) {
                admission_metrics::Reason::CacheHit.count();
                return Ok((state, generation));
            }
        }
        let refresh_wait = admission_metrics::Phase::RefreshWait.start();
        let wait = diagnostics::stage(diagnostics::Stage::RefreshWait);
        #[cfg(test)]
        pause_probe::before_refresh();
        let timing = RefreshSite::AskRead.wait();
        let _refresh = ASK_STATE_REFRESH.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let _held_timing = timing.acquired();
        drop(wait);
        drop(refresh_wait);
        let cached = Self::hot_cache_entry(&database);
        let cursor = cached.as_ref().and_then(|(_, position)| position.as_ref());
        // Reuse the refresh another reader published for the WAL position
        // this caller independently observed before waiting.
        if let (Some(observed), Some((state, Some(position)))) = (&observed, &cached) {
            if observed == position {
                admission_metrics::Reason::CacheHitAfterWait.count();
                return Ok((std::sync::Arc::clone(state), position.generation));
            }
        }
        let read = diagnostics::stage(diagnostics::Stage::SqliteSnapshot);
        let _load = admission_metrics::Phase::RefreshLoad.start();
        let mut snapshot = ask_changes::read(&database, cursor)?;
        if snapshot.is_none() {
            admission_metrics::Reason::CacheBootstrap.count();
            let loaded = hot_store::load_or_migrate(&database, "asks", &self.state_path(), |bytes| {
                let state: AskState = serde_json::from_slice(bytes).context("ask store is corrupt")?;
                ask_state_rows(&state)
            }, |rows| ask_state_from_rows(rows).map(|_| ()))?;
            if !loaded.exists {
                return Ok((std::sync::Arc::new(ask_state_from_owned_rows(loaded.rows)?), loaded.generation));
            }
            snapshot = ask_changes::read(&database, None)?;
        }
        drop(read);
        Self::decode_snapshot(database, cached, snapshot.context("verified AskStore has no change feed")?)
    }

    fn decode_snapshot(
        database: PathBuf,
        cached: Option<CachedHotState>,
        snapshot: crate::management::v2::hot_store::ask_changes::Snapshot,
    ) -> anyhow::Result<(Arc<AskState>, u64)> {
        use crate::management::v2::hot_store::ask_changes::Snapshot;
        let cursor = cached.as_ref().and_then(|(_, position)| position.as_ref());
        let decode = diagnostics::stage(diagnostics::Stage::Decode);
        let before = cached.as_ref().map(|(state, _)| state.as_ref());
        let (state, position, sessions) = match snapshot {
            Snapshot::Changed(position, changes) => {
                admission_metrics::Reason::CacheDelta.count();
                let base = &cached.as_ref().expect("delta has base state").0;
                if changes.is_empty() && cursor == Some(&position) {
                    return Ok((std::sync::Arc::clone(base), position.generation));
                }
                let mut state = (**base).clone();
                row_reuse::apply_delta(&mut state, &changes)?;
                let sessions = refresh_sessions(before, &state,
                    changes.iter().map(|((collection, key), _)| (collection.as_str(), key.as_str())));
                (state, position, sessions)
            }
            Snapshot::Full(position, rows) => {
                admission_metrics::Reason::CacheFull.count();
                let state = ask_state_from_owned_rows(rows)?;
                let mut sessions = std::collections::BTreeSet::new();
                for view in std::iter::once(&state).chain(before) {
                    let keys = view.asks.keys().map(|key| ("asks", key.as_str()))
                        .chain(view.deliveries.keys().map(|key| ("deliveries", key.as_str())))
                        .chain(view.pauses.keys().map(|key| ("pauses", key.as_str())))
                        .chain(view.presence.keys().map(|key| ("presence", key.as_str())))
                        .chain(view.leases.keys().map(|key| ("leases", key.as_str())));
                    sessions.extend(refresh_sessions(before, &state, keys));
                }
                (state, position, sessions)
            }
        };
        drop(decode);
        let state = std::sync::Arc::new(state);
        let generation = position.generation;
        let publish = diagnostics::stage(diagnostics::Stage::CachePublish);
        let replaced = {
            let mut cache = ASK_STATE_CACHE.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            if cache.as_ref().is_some_and(|(path, current, live, old)| {
                if path != &database {
                    return false;
                }
                // Readers can finish out of order. Never replace a later
                // cursor, or undo a concurrent switch to another feed epoch.
                match old {
                    Some(p) if p.same_epoch(&position) => p.newer_than(&position),
                    Some(_) => cached.as_ref().is_none_or(|(base, _)| !Arc::ptr_eq(live, base)),
                    None => *current > generation,
                }
            }) {
                None
            } else {
                cache.replace((database, generation, std::sync::Arc::clone(&state), Some(position)))
            }
        };
        drop(publish);
        drop(replaced);
        for session in sessions { crate::management::v2::admission::changed(&session); }
        Ok((state, generation))
    }

    /// Like [`Self::snapshot`] but never creates anything: `None` when the
    /// store does not exist yet (hot paths outside asks).
    pub fn peek(&self) -> anyhow::Result<Option<AskState>> {
        if !self.state_path().exists()
            && self.store_generation()?.is_none()
        {
            return Ok(None);
        }
        self.snapshot().map(Some)
    }

    /// Only for immutable snapshots. Keep inspect and writers serialized through
    /// their callbacks, including any derived owner-queue updates.
    fn immutable_snapshot(&self, guard: diagnostics::LockGuard) -> anyhow::Result<Arc<AskState>> {
        self.positioned_immutable_snapshot(guard, SnapshotRead::Immutable).map(|(state, _)| state)
    }

    fn positioned_immutable_snapshot(&self, guard: diagnostics::LockGuard, read: SnapshotRead) -> anyhow::Result<CachedHotState> {
        use crate::management::v2::hot_store::ask_changes;
        #[cfg(test)]
        super::overview_cost::no_full_load();
        let database = self.database_path();
        let cached = Self::hot_cache_entry(&database);
        let mut guard = Some(guard);
        if self.cache_generation {
            if let Some((state, Some(cursor))) = &cached {
                if ask_changes::cached_current(&database)?.as_ref() == Some(cursor) {
                    admission_metrics::Reason::CacheHit.count();
                    return Ok((Arc::clone(state), Some(cursor.clone())));
                }
            }
        }
        let snapshot = ask_changes::with_read_snapshot(&database, |db, position| {
            // Pin the exact epoch, sequence and generation under the file lock.
            // Wait for other readers and fetch rows only after releasing it.
            drop(guard.take());
            Self::lookup_hot_snapshot(db, &database, position.clone(), cached, read)
                .map(|state| (state, Some(position)))
        })?;
        match snapshot {
            Some(state) => Ok(state),
            // Legacy migration and unverified stores retain the original lock.
            None => self.read_state_shared().map(|(state, _)| (state, None)),
        }
    }

    /// Missing metadata is not proof of absence. Orphan rows may contain
    /// a real pending delegation or pause. Do not publish an empty queue
    /// projection for a damaged or incompletely imported store.
    fn enqueue_store_absent(&self) -> anyhow::Result<bool> {
        use crate::management::v2::hot_store::ask_changes::PauseReader;
        let path = self.database_path();
        if path.try_exists()? {
            let _input = crate::management::v2::control_timing::http::input::Step::PauseReader.enter();
            let mut reader = PauseReader::open(&path)?;
            if reader.snapshot(|_, _| Ok(()))?.is_some() { return Ok(false); }
            if !reader.confirmed_absent()? { return Err(UnverifiedAskOverview.into()); }
        }
        Ok(!self.state_path().try_exists()?)
    }

    /// Enqueue prepares the numbered projection after releasing this lock.
    /// Keep its exact WAL cursor even if another reader evicts the cache.
    pub(crate) fn enqueue_snapshot(&self) -> anyhow::Result<CachedHotState> {
        if self.enqueue_store_absent()? {
            return Ok((Arc::default(), None));
        }
        std::fs::create_dir_all(&self.dir)?;
        let guard = diagnostics::LockGuard::acquire(
            self.lock_file()?, diagnostics::Operation::Shared, diagnostics::Mode::Shared,
        ).context("ask enqueue snapshot lock")?;
        self.positioned_immutable_snapshot(guard, SnapshotRead::Enqueue)
    }

    /// Keep ask -> owner serialization through the nonblocking queue commit.
    /// No WAL snapshot survives the check. Never apply a plan across an epoch.
    pub(crate) fn commit_enqueue<T>(
        &self, session: &str, snapshot: &CachedHotState, commit: impl FnOnce() -> anyhow::Result<T>,
    ) -> anyhow::Result<Option<T>> {
        use crate::management::v2::hot_store::ask_changes;
        // Even an absent store needs the file lock: an ask writer can be
        // publishing its first owner rows before its first hot-store commit.
        std::fs::create_dir_all(&self.dir)?;
        let mut reader = snapshot.1.as_ref()
            .map(|_| ask_changes::PauseReader::open(&self.database_path())).transpose()?;
        let _guard = diagnostics::LockGuard::acquire(
            self.lock_file()?, diagnostics::Operation::Inspect, diagnostics::Mode::Shared,
        ).context("ask enqueue commit lock")?;
        if let (Some(reader), Some(previous)) = (&mut reader, &snapshot.1) {
            if reader.snapshot(|db, _| ask_changes::enqueue_unchanged(
                db, previous, &snapshot.0, session,
            ))? != Some(true) { return Ok(None); }
        } else {
            // Migration and legacy stores have no exact change cursor.
            let live = if self.enqueue_store_absent()? {
                Arc::default()
            } else {
                self.read_state_shared()?.0
            };
            if live.revision != snapshot.0.revision || !persisted_state_equal(&live, &snapshot.0)? {
                return Ok(None);
            }
        }
        commit().map(Some)
    }

    /// Read-only snapshot. Copy the immutable state after releasing the lock.
    pub fn snapshot(&self) -> anyhow::Result<AskState> {
        use crate::management::v2::control_timing::{Path, Stage, Trace};
        let mut timing = Trace::new(Path::AsksStoreRead);
        timing.status(500);
        timing.stage(Stage::ContextRead);
        std::fs::create_dir_all(&self.dir)?;
        let lock = self.lock_file()?;
        timing.stage(Stage::LockWait);
        let lock = diagnostics::LockGuard::acquire(lock, diagnostics::Operation::Snapshot, diagnostics::Mode::Shared).context("ask store lock")?;
        timing.stage(Stage::StoreRead);
        let result = self.immutable_snapshot(lock).map(|state| {
            note_whole_state_copy();
            (*state).clone()
        });
        timing.status(if result.is_ok() { 200 } else { 500 });
        result
    }

    /// Existing-store inspection while another lifecycle lock is held. Never
    /// waits for an asks writer (which may itself need the lifecycle lock),
    /// and never creates or migrates store files.
    pub fn try_snapshot_existing(&self) -> anyhow::Result<AskState> {
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .open(self.dir.join("asks-v1.lock"))?;
        let waiter = diagnostics::Waiter::new(diagnostics::Operation::Preflight, diagnostics::Mode::Shared);
        let acquired = fs2::FileExt::try_lock_shared(&lock);
        if let Err(error) = acquired { drop(lock); return Err(error).context("ask store busy; cannot prove no obligations"); }
        let _lock = waiter.acquired(lock);
        let database = self.database_path();
        if database.exists() {
            if let Some(loaded) = crate::management::v2::hot_store::verified_rows(&database, "asks")? {
                return ask_state_from_rows(&loaded.rows);
            }
        }
        let bytes = std::fs::read(self.state_path())?;
        serde_json::from_slice(&bytes).context("ask store is corrupt")
    }

    /// Read-only shared snapshot (shared lock): the cached parsed state
    /// itself, no copy. Hot read paths (the per-second scheduler pass) use
    /// this; [`Self::snapshot`] copies the whole store (17 MB of JSON on the
    /// Linux host, 2026-10-15) and is for callers that need an owned value.
    pub fn shared(&self) -> anyhow::Result<std::sync::Arc<AskState>> {
        #[cfg(test)]
        TEST_SHARED_READS.set(TEST_SHARED_READS.get()+1);
        use crate::management::v2::control_timing::{Path, Stage, Trace};
        let mut timing = Trace::new(Path::AsksStoreRead);
        timing.status(500);
        timing.stage(Stage::ContextRead);
        std::fs::create_dir_all(&self.dir)?;
        let lock = self.lock_file()?;
        timing.stage(Stage::LockWait);
        let lock = diagnostics::LockGuard::acquire(lock, diagnostics::Operation::Shared, diagnostics::Mode::Shared).context("ask store lock")?;
        timing.stage(Stage::StoreRead);
        let result = self.immutable_snapshot(lock);
        timing.status(if result.is_ok() { 200 } else { 500 });
        result
    }

    /// Like [`Self::peek`] without the copy: `None` when the store does not
    /// exist yet.
    pub fn peek_shared(&self) -> anyhow::Result<Option<std::sync::Arc<AskState>>> {
        if !self.state_path().exists()
            && self.store_generation()?.is_none()
        {
            return Ok(None);
        }
        self.shared().map(Some)
    }

    /// Read without cloning the complete cached state, retaining the ask shared
    /// lock through the callback for an existing store. Do not reenter the ask
    /// store or acquire another ask-store lock. Derived owner-queue writes are
    /// permitted only in the established ask -> owner lock order. An absent
    /// store stays absent. Use `project_snapshot` only for side-effect-free reads.
    #[track_caller]
    pub fn inspect<T>(&self, read: impl FnOnce(&AskState) -> T) -> anyhow::Result<T> {
        self.inspect_with_mode(false, read)?.context("blocking ask reader did not acquire its lock")
    }

    /// Like `inspect`, but a busy file lock returns None without running the callback.
    #[cfg(test)]
    #[track_caller]
    pub(super) fn try_inspect<T>(&self, read: impl FnOnce(&AskState) -> T) -> anyhow::Result<Option<T>> {
        match self.inspect_with_mode(true, read) {
            Err(e) if crate::management::v2::hot_store::ask_changes::PauseReader::busy(&e) => {
                admission_metrics::Reason::AskReadBusy.count();
                Ok(None)
            }
            result => result,
        }
    }

    /// Owner-only projection. Existing management databases must prove
    /// that their Ask store is either verified or genuinely empty.
    fn owner_snapshot<T: Default>(
        &self, read: impl FnOnce(&rusqlite::Connection) -> anyhow::Result<T>,
    ) -> anyhow::Result<Option<T>> {
        use crate::management::v2::hot_store::ask_changes::PauseReader;
        let path = self.database_path();
        if path.try_exists()? {
            let _input = crate::management::v2::control_timing::http::input::Step::PauseReader.enter();
            let (value, absent) = PauseReader::with_owner(&path, |reader| {
                let value = reader.snapshot(|db, _| read(db))?;
                let absent = value.is_none() && reader.confirmed_absent()?;
                Ok((value, absent))
            })?;
            if !absent { return Ok(value); }
        }
        Ok((!self.state_path().try_exists()?).then(T::default))
    }

    /// Committed HTTP receipt projection, including settled-none tombstones.
    /// In a verified hot store the keyed WAL read never waits for an Ask file
    /// writer. An unverified legacy home still needs the ordinary projection.
    pub(crate) fn owner_control_receipt(&self, action: &str) -> anyhow::Result<Value> {
        let key = AskState::action_key("owner", action);
        let hit = self.owner_snapshot(|db| {
            let row = crate::management::v2::hot_store::verified_row(db, "asks", "actions", &key)?;
            Ok(row.as_deref().map(serde_json::from_slice::<ActionRecord>).transpose()?)
        })?;
        match hit {
            Some(record) => Ok(super::operations::lookup_record(record.as_ref(), action)),
            None => self.project_snapshot(|s| super::operations::lookup(s, "owner", action)),
        }
    }

    /// A positive result only requests the ordinary writer, which checks
    /// again for a current wait under the mutation boundary.
    pub(in crate::asks) fn owner_has_wait(&self, session: &str) -> anyhow::Result<bool> {
        self.owner_snapshot(|db| {
            Ok(db.query_row(
                "SELECT EXISTS(SELECT 1 FROM hot_store_rows WHERE store='asks' AND collection='waits'
                    AND json_extract(CAST(value_json AS TEXT),'$.cutexSessionId')=?1)",
                [session], |row| row.get(0),
            )?)
        })?.ok_or_else(|| crate::asks::pause_admission::Deferred.into())
    }

    /// Pure projection only. Open and close on the caller's side of
    /// authority. Pin a fresh WAL snapshot only after both try-locks.
    fn try_gate_read<T>(
        &self,
        read: impl FnOnce(Option<&rusqlite::Connection>, &crate::agent_management::AgentManagementSnapshot)
            -> anyhow::Result<Option<T>>,
    ) -> anyhow::Result<Option<T>> {
        use super::pause_admission::{try_with_authority, Admission};
        use crate::management::v2::hot_store::ask_changes::PauseReader;
        let attempt = || -> anyhow::Result<Option<T>> {
            let database = self.database_path();
            let mut reader = database.try_exists()?.then(|| PauseReader::open(&database)).transpose()?;
            // Warm the schema and WAL outside authority. An empty management
            // database can precede the first Ask commit. Never confuse it
            // with a partial store or a legacy pause waiting for migration.
            let empty = match &reader {
                Some(db) if db.has_store()? => false,
                _ if self.state_path().try_exists()? => {
                    self.prepare_gate_store()?;
                    return Ok(None);
                }
                Some(db) if !db.confirmed_absent()? => return Ok(None),
                _ => true,
            };
            let file = self.dir.try_exists()?.then(|| self.lock_file()).transpose()?;
            if file.is_none() && !empty { return Ok(None); }
            #[cfg(test)]
            tests::gate_prepared(false);
            let Admission::Ready(value) = try_with_authority(|roster| {
                let wait = admission_metrics::Phase::AskReadWait.start();
                let _guard = if let Some(file) = file {
                    let Some(guard) = diagnostics::LockGuard::try_acquire(
                        file, diagnostics::Operation::Inspect, diagnostics::Mode::Shared,
                    )? else {
                        admission_metrics::Reason::GateAskLockBusy.count();
                        admission_metrics::Reason::AskReadBusy.count();
                        return Ok(None);
                    };
                    Some(guard)
                } else { None };
                drop(wait);
                if empty { return read(None, roster); }
                reader.as_mut().expect("initialized store").snapshot(|db, _| {
                    read(Some(db), roster)
                }).map(Option::flatten)
            })? else { return Ok(None) };
            // A supported first write installs durable metadata. Bracket the
            // authority check without stat/open calls under the host fence.
            if empty {
                let absent = match &reader {
                    Some(db) => db.confirmed_absent()?,
                    None => !database.try_exists()?,
                };
                if !absent || self.state_path().try_exists()? { return Ok(None); }
            }
            Ok(value)
        };
        match attempt() {
            Err(e) if PauseReader::busy(&e) => {
                admission_metrics::Reason::AskReadBusy.count();
                Ok(None)
            }
            result => result,
        }
    }

    /// Single attempt for an already reserved event.
    pub(super) fn try_authorized_snapshot<T>(
        &self, read: impl FnOnce(&AskState, &crate::agent_management::AgentManagementSnapshot) -> T,
    ) -> anyhow::Result<Option<T>> {
        self.try_gate_projection(false, read)
    }

    /// Only the scheduler may reobserve a hot snapshot once. A concurrent
    /// unrelated write can otherwise discard a complete round of gate work.
    /// Never retry a cold start, a busy lock or an executed callback.
    pub(super) fn try_gate_projection<T>(
        &self, retry_changed: bool,
        read: impl FnOnce(&AskState, &crate::agent_management::AgentManagementSnapshot) -> T,
    ) -> anyhow::Result<Option<T>> {
        use crate::management::v2::hot_store::ask_changes;
        let mut read = Some(read);
        for _ in 0..=usize::from(retry_changed) {
            let (expected, state) = match self.try_positioned_snapshot() {
                Ok(PositionedSnapshot::Ready(position, state)) => (position, state),
                Ok(PositionedSnapshot::RefreshBusy) => return Ok(None),
                Ok(PositionedSnapshot::Uninitialized) => {
                    self.prepare_gate_store()?;
                    return Ok(None);
                }
                Err(e) if ask_changes::PauseReader::busy(&e) => return Ok(None),
                Err(e) => return Err(e),
            };
            let mut changed = false;
            let result = self.try_gate_read(|db, roster| {
                let Some(db) = db else { return Ok(None) };
                if ask_changes::verified_position(db)?.as_ref() != Some(&expected) {
                    admission_metrics::Reason::PositionChanged.count();
                    changed = true;
                    return Ok(None);
                }
                let project = read.take().expect("only a matching snapshot consumes the projection");
                Ok(Some(project(&state, roster)))
            })?;
            if !changed { return Ok(result); }
        }
        Ok(None)
    }

    // Best-effort telemetry after close_batch, outside authority.
    pub(super) fn try_gate_controls<T>(
        &self, session: &str, read: impl FnOnce(&AskState) -> T,
    ) -> anyhow::Result<Option<T>> {
        use crate::management::v2::hot_store::ask_changes::PauseReader;
        let check = || -> anyhow::Result<Option<T>> {
            let database = self.database_path();
            if !self.dir.try_exists()? {
                return Ok((!database.try_exists()?).then(|| read(&AskState::default())));
            }
            let Some(_guard) = diagnostics::LockGuard::try_acquire(
                self.lock_file()?, diagnostics::Operation::Inspect, diagnostics::Mode::Shared,
            )? else { return Ok(None) };
            let mut state = AskState::default();
            if database.try_exists()? {
                let mut reader = PauseReader::open(&database)?;
                if let Some(rows) = reader.read(session, false)? {
                    if let Some(bytes) = rows.presence {
                        state.presence.insert(session.into(), serde_json::from_slice(&bytes)?);
                    }
                    if let Some(bytes) = rows.projects {
                        state.project_control = serde_json::from_slice(&bytes)?;
                    }
                    return Ok(Some(read(&state)));
                }
                if reader.has_store()? { return Ok(None); }
            }
            Ok((!self.state_path().try_exists()?).then(|| read(&state)))
        };
        match check() {
            Err(e) if PauseReader::busy(&e) => Ok(None),
            result => result,
        }
    }

    pub(super) fn try_authorized_gate_controls<T>(
        &self, session: &str,
        read: impl FnOnce(&AskState, &crate::agent_management::AgentManagementSnapshot) -> T,
    ) -> anyhow::Result<Option<T>> {
        self.try_gate_read(|db, roster| {
            let Some(db) = db else { return Ok(Some(read(&AskState::default(), roster))) };
            let mut rows = crate::management::v2::hot_store::Rows::new();
            read_ask_row(db, &mut rows, "state", "project_control")?;
            read_ask_row(db, &mut rows, "presence", session)?;
            read_ask_row(db, &mut rows, "pauses", session)?;
            Ok(Some(read(&ask_state_from_owned_rows(rows)?, roster)))
        })
    }

    /// Warm an unmigrated AskStore before taking the lifecycle barrier.
    /// The final start check still reads fresh controls under authority.
    pub fn prepare_runtime_start_controls(&self) -> anyhow::Result<()> {
        if self.state_path().try_exists()? {
            self.prepare_gate_store()?;
        }
        Ok(())
    }

    /// Boot preflight only. Never grant launch authority from this snapshot.
    pub fn try_boot_owner_offline(&self, session: &str) -> anyhow::Result<Option<bool>> {
        self.prepare_runtime_start_controls()?;
        self.try_runtime_start_controls(session, |state| state.owner_offline.contains(session))
    }

    /// The caller already holds roster authority. Try the Ask file lock once
    /// and pin a zero-wait SQLite read of just the relevant control rows.
    /// Never load or migrate a legacy store under lifecycle locks.
    pub(crate) fn try_runtime_start_controls<T>(
        &self,
        session: &str,
        read: impl FnOnce(&AskState) -> T,
    ) -> anyhow::Result<Option<T>> {
        use crate::management::v2::hot_store::{self, ask_changes::PauseReader};

        let attempt = || -> anyhow::Result<Option<T>> {
            let guard = if self.dir.try_exists()? {
                let Some(guard) = diagnostics::LockGuard::try_acquire(
                    self.lock_file()?, diagnostics::Operation::Inspect, diagnostics::Mode::Shared,
                )? else {
                    admission_metrics::Reason::AskReadBusy.count();
                    return Ok(None);
                };
                Some(guard)
            } else {
                None
            };

            let database = self.database_path();
            let state = if database.try_exists()? {
                let mut reader = PauseReader::open(&database)?;
                match reader.snapshot(|db, _| {
                    let mut rows = hot_store::Rows::new();
                    read_ask_row(db, &mut rows, "state", "project_control")?;
                    for collection in ["presence", "pauses", "owner_offline"] {
                        read_ask_row(db, &mut rows, collection, session)?;
                    }
                    ask_state_from_owned_rows(rows)
                })? {
                    Some(state) => state,
                    None if reader.confirmed_absent()? && !self.state_path().try_exists()? =>
                        AskState::default(),
                    None => return Ok(None),
                }
            } else if self.state_path().try_exists()? {
                return Ok(None);
            } else {
                AskState::default()
            };
            // On an empty home there is no lock file. If the first writer
            // just created the directory, require a fresh, locked read.
            if guard.is_none() && self.dir.try_exists()? {
                return Ok(None);
            }
            Ok(Some(read(&state)))
        };
        match attempt() {
            Err(error) if PauseReader::busy(&error) => {
                admission_metrics::Reason::AskReadBusy.count();
                Ok(None)
            }
            result => result,
        }
    }

    // The gate reader never enters the normal blocking refresh or migration
    // path. Only an exact verified position may reuse the cached state.
    fn try_gate_snapshot(&self) -> anyhow::Result<Option<Arc<AskState>>> {
        Ok(match self.try_positioned_snapshot()? {
            PositionedSnapshot::Ready(_, state) => Some(state),
            PositionedSnapshot::Uninitialized | PositionedSnapshot::RefreshBusy => None,
        })
    }

    fn try_positioned_snapshot(&self) -> anyhow::Result<PositionedSnapshot> {
        use crate::management::v2::hot_store::ask_changes;
        let database = self.database_path();
        if !database.try_exists()? { return Ok(PositionedSnapshot::Uninitialized); }
        let mut reader = ask_changes::PauseReader::open(&database)?;
        reader.snapshot(|db, _| {
            let Some(position) = ask_changes::verified_position(db)? else { return Ok(PositionedSnapshot::Uninitialized) };
            let cached = Self::hot_cache_entry(&database);
            let cursor = cached.as_ref().and_then(|(_, position)| position.as_ref());
            if let Some((state, Some(known))) = &cached {
                if known == &position {
                    return Ok(PositionedSnapshot::Ready(position, Arc::clone(state)));
                }
            }
            let timing = RefreshSite::AskTry.wait();
            let _refresh = match ASK_STATE_REFRESH.try_lock() {
                Ok(guard) => guard,
                Err(std::sync::TryLockError::WouldBlock) => {
                    admission_metrics::Reason::AskRefreshBusy.count();
                    return Ok(PositionedSnapshot::RefreshBusy);
                }
                Err(std::sync::TryLockError::Poisoned(e)) => e.into_inner(),
            };
            let _held_timing = timing.acquired();
            let snapshot = ask_changes::read_pinned(db, position.clone(), cursor)?;
            Self::decode_snapshot(database.clone(), cached, snapshot).map(|(state, _)| PositionedSnapshot::Ready(position, state))
        }).map(|snapshot| snapshot.unwrap_or(PositionedSnapshot::Uninitialized))
    }

    /// Called after dropping authority on a deferred timed read. Recheck
    /// under a try-lock so neither a busy writer nor a cache miss triggers
    /// an unnecessary migration. A subsequent tick takes a fresh snapshot.
    pub(super) fn prepare_gate_store(&self) -> anyhow::Result<()> {
        use crate::management::v2::hot_store::{self, ask_changes::PauseReader};
        if admission_metrics::under_authority() {
            return Ok(());
        }
        let database = self.database_path();
        if !database.try_exists()? && !self.state_path().try_exists()? { return Ok(()) }
        std::fs::create_dir_all(&self.dir)?;
        let Some(_guard) = diagnostics::LockGuard::try_acquire_exclusive(
            self.lock_file()?, diagnostics::Operation::Write,
        )? else { return Ok(()) };
        let prepare = || -> anyhow::Result<()> {
            if database.try_exists()? {
                let mut reader = PauseReader::open(&database)?;
                match reader.snapshot(|db, _| hot_store::ask_changes::verified_position(db))? {
                    Some(Some(_)) => return Ok(()),
                    None if !self.state_path().try_exists()? => return Ok(()),
                    _ => {}
                }
            }
            hot_store::try_migrate_asks(&database, &self.state_path(), |bytes| {
                let state: AskState = serde_json::from_slice(bytes).context("ask store is corrupt")?;
                ask_state_rows(&state)
            }, |rows| ask_state_from_rows(rows).map(|_| ()))
        };
        match prepare() {
            Err(e) if PauseReader::busy(&e) => {
                admission_metrics::Reason::AskWriteBusy.count();
                Ok(())
            }
            result => result,
        }
    }

    pub fn try_has_session_lease(&self, session: &str) -> anyhow::Result<Option<bool>> {
        self.try_session_controls(session, |state| state.leases.contains_key(session))
    }

    pub(crate) fn try_has_delegation_lease(&self, session: &str) -> anyhow::Result<Option<bool>> {
        self.try_session_controls(session, |state| state.leases.get(session)
            .is_some_and(|lease| lease.holder != super::model::LeaseHolder::Owner))
    }

    /// Read-only preflight. Do not rebuild the full scheduler cache under
    /// the lifecycle authority fence for one pause/lease check. The final
    /// claim still rechecks against the writer's current state.
    #[track_caller]
    pub(super) fn try_session_controls<T>(
        &self, session: &str, read: impl FnOnce(&AskState) -> T,
    ) -> anyhow::Result<Option<T>> {
        use crate::management::v2::hot_store;
        if !self.state_path().exists() && self.store_generation()?.is_none() {
            return Ok(Some(read(&self.legacy_overview()?)));
        }
        let read_wait = admission_metrics::Phase::AskReadWait.start();
        let Some(guard) = diagnostics::LockGuard::try_acquire(
            self.lock_file()?, diagnostics::Operation::Inspect, diagnostics::Mode::Shared,
        ).context("ask control lock")? else {
            admission_metrics::Reason::AskReadBusy.count();
            return Ok(None);
        };
        drop(read_wait);
        if let Some(state) = self.cached_overview()? {
            drop(guard);
            return Ok(Some(read(&state)));
        }
        let mut guard = Some(guard);
        let select = |db: &rusqlite::Connection, _: u64| {
            drop(guard.take());
            let mut rows = hot_store::Rows::new();
            read_ask_row(db, &mut rows, "state", "project_control")?;
            for kind in ["presence", "pauses", "leases"] {
                read_ask_row(db, &mut rows, kind, session)?;
            }
            Ok(rows)
        };
        let database = self.database_path();
        let snapshot = if self.cache_generation {
            hot_store::ask_changes::cached_probe(&database, select)?
        } else {
            hot_store::verified_snapshot(&database, "asks", select)?
        };
        let state = match snapshot {
            Some(rows) => ask_state_from_owned_rows(rows)?,
            None => self.legacy_overview()?,
        };
        drop(guard);
        Ok(Some(read(&state)))
    }

    #[track_caller]
    fn inspect_with_mode<T>(&self, try_only: bool, read: impl FnOnce(&AskState) -> T) -> anyhow::Result<Option<T>> {
        use crate::management::v2::control_timing::{Path, Stage, Trace};
        let mut timing = Trace::new(Path::AsksStoreRead);
        timing.status(500);
        timing.stage(Stage::ContextRead);
        if !try_only && !self.state_path().exists() && self.store_generation()?.is_none() {
            timing.stage(Stage::Dispatch);
            let result = read(&AskState::default());
            timing.status(200);
            return Ok(Some(result));
        }
        if try_only && !self.dir.try_exists()? {
            return Ok(None);
        }
        let lock = self.lock_file()?;
        timing.stage(Stage::LockWait);
        let _lock = if try_only {
            let Some(lock) = diagnostics::LockGuard::try_acquire(lock, diagnostics::Operation::Inspect, diagnostics::Mode::Shared).context("ask store lock")? else {
                admission_metrics::Reason::AskReadBusy.count();
                timing.status(503);
                return Ok(None);
            };
            lock
        } else {
            diagnostics::LockGuard::acquire(lock, diagnostics::Operation::Inspect, diagnostics::Mode::Shared).context("ask store lock")?
        };
        timing.stage(Stage::StoreRead);
        let state = if try_only {
            let Some(state) = self.try_gate_snapshot()? else {
                timing.status(503);
                return Ok(None);
            };
            state
        } else {
            self.read_state_shared()?.0
        };
        timing.stage(Stage::Dispatch);
        let _dispatch = diagnostics::stage(diagnostics::Stage::Dispatch);
        let result = read(&state);
        timing.status(200);
        Ok(Some(result))
    }

    /// Pure projection of one committed snapshot; no cross-store serialization.
    /// Unlike `inspect`, verified SQLite reads do not hold the ask OS lock.
    /// The callback must only derive an owned value: no side effects, other
    /// store locks, authority decisions or writes based on this old snapshot.
    /// Subsequent actions must revalidate under their existing write/CAS guard.
    /// Keep `inspect` for owner admission and every derived-write callback.
    pub(crate) fn project_snapshot<T>(&self, read: impl FnOnce(&AskState) -> T) -> anyhow::Result<T> {
        use crate::management::v2::control_timing::{Path, Stage, Trace};
        let mut timing = Trace::new(Path::AsksStoreRead);
        timing.status(500);
        timing.stage(Stage::ContextRead);
        let generation = self.store_generation()?;
        if generation.is_none() && !self.state_path().exists() {
            timing.stage(Stage::Dispatch);
            let result = read(&AskState::default());
            timing.status(200);
            return Ok(result);
        }
        // Legacy migration retains its existing coordination. Never acquire
        // a writer slot just to read an already verified SQLite generation.
        let _legacy_lock = if generation.is_none() {
            let lock = self.lock_file()?;
            timing.stage(Stage::LockWait);
            let _lock = diagnostics::LockGuard::acquire(lock, diagnostics::Operation::LegacyProjection, diagnostics::Mode::Shared).context("ask store projection migration lock")?;
            Some(_lock)
        } else { None };
        timing.stage(Stage::StoreRead);
        let (state, _) = self.read_state_shared()?;
        timing.stage(Stage::Dispatch);
        let result = read(&state);
        timing.status(200);
        Ok(result)
    }

    /// Admission can publish derived owner queue rows. A WAL snapshot alone
    /// can observe generation G while a writer has already synchronized
    /// owner rows for G+1. Retain the same shared-lock boundary as peek_shared
    /// when pinning the WAL snapshot or validating the cached Arc. Release it before
    /// any bus, receipt, ownership or owner-queue access.
    #[track_caller]
    pub(super) fn overview_guard(&self) -> anyhow::Result<Option<diagnostics::LockGuard>> {
        if !self.state_path().exists() && self.store_generation()?.is_none() {
            match crate::management::v2::hot_store::verification_status(&self.database_path(), "asks")? {
                None => return Ok(None),
                Some(false) => return Err(UnverifiedAskOverview.into()),
                // Verification completed after the generation probe. Still
                // take the normal lock and read a fresh verified snapshot.
                Some(true) => {}
            }
        }
        // The host database lives beside the lock directory. If the database
        // exists but the directory is absent, match shared() before locking.
        std::fs::create_dir_all(&self.dir)?;
        diagnostics::LockGuard::acquire(
            self.lock_file()?, diagnostics::Operation::Shared, diagnostics::Mode::Shared,
        ).map(Some).context("ask overview lock")
    }

    /// The queue repair CAS must still exclude ask writers through its
    /// commit. Close the keyed SQLite snapshot before entering the queue.
    pub(crate) fn inspect_revision<T>(&self, check: impl FnOnce(u64) -> T) -> anyhow::Result<T> {
        let Some(_guard) = self.overview_guard()? else { return Ok(check(0)) };
        let revision = crate::management::v2::hot_store::verified_snapshot(
            &self.database_path(), "asks", |db, _| {
                let mut rows = crate::management::v2::hot_store::Rows::new();
                read_ask_row(db, &mut rows, "state", "revision")?;
                Ok(ask_state_from_owned_rows(rows)?.revision)
            },
        )?;
        Ok(check(match revision {
            Some(value) => value,
            None => self.legacy_overview()?.revision,
        }))
    }

    /// Reuse the scheduler's parsed state only at the exact change-feed
    /// position. A cache miss must never cause a full hot load on a list.
    pub(super) fn cached_overview(&self) -> anyhow::Result<Option<Arc<AskState>>> {
        use crate::management::v2::hot_store::ask_changes;
        let database = self.database_path();
        let cached = ASK_STATE_CACHE.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref().filter(|(path, _, _, _)|path==&database)
            .and_then(|(_,_,state,position)| position.clone().map(|p|(Arc::clone(state),p)));
        let Some((state, position))=cached else {return Ok(None)};
        let probe = if self.cache_generation {ask_changes::cached_current} else {ask_changes::current};
        Ok((probe(&database)?.as_ref()==Some(&position)).then_some(state))
    }

    /// Only a pre-SQLite file or a fresh installation can reach this path.
    pub(crate) fn legacy_overview(&self) -> anyhow::Result<AskState> {
        match crate::management::v2::hot_store::verification_status(&self.database_path(), "asks")? {
            // Also cover loss of verification after the overview guard.
            Some(false) => return Err(UnverifiedAskOverview.into()),
            Some(true) => anyhow::bail!("refusing to read a legacy file over SQLite asks"),
            None => {}
        }
        match std::fs::File::open(self.state_path()) {
            Ok(file) => serde_json::from_reader(std::io::BufReader::new(file)).context("ask store is corrupt"),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(AskState::default()),
            Err(error) => Err(error).context("read legacy ask store"),
        }
    }

    fn lock_file(&self) -> anyhow::Result<std::fs::File> {
        Ok(OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(self.dir.join("asks-v1.lock"))?)
    }

    /// Locked read-modify-write; saves (and bumps `revision`) only when the
    /// state changed.
    #[track_caller]
    pub fn with_state<T>(&self, mutate: impl FnOnce(&mut AskState) -> T) -> anyhow::Result<T> {
        self.with_selection(&[],None,mutate)
    }

    /// A first owner pause always changes the numbered projection on an
    /// empty store. Arbitrary FnOnce writers cannot make that promise.
    #[track_caller]
    pub(super) fn with_owner_pause<T>(&self, mutate: impl FnOnce(&mut AskState) -> T) -> anyhow::Result<T> {
        self.with_selection_mode(&[], None, OrdinaryWrite::OwnerPause, mutate)?
            .context("blocking owner pause did not acquire its lock")
    }

    /// Busy timed callers may hold lifecycle authority. Leave their
    /// callback untouched when another asks writer is already active.
    #[track_caller]
    pub(super) fn try_with_state<T>(&self, mutate: impl FnOnce(&mut AskState) -> T) -> anyhow::Result<Option<T>> {
        self.with_selection_mode(&[], None, OrdinaryWrite::Try, mutate)
    }

    /// Only for unpublished reservations. Unlike try_with_state, contention
    /// can discard the result AFTER edit ran. Never replay the edit here:
    /// the next attempt must acquire fresh authority and validate its plan.
    #[track_caller]
    pub(super) fn try_admission_draft<T>(
        &self, queue: &crate::management::v2::user_input::UserInputRepository,
        edit: impl FnOnce(&mut AskState) -> T,
    ) -> anyhow::Result<Option<T>> {
        self.with_selection_mode(&[], None, OrdinaryWrite::Admission(queue), edit)
    }

    pub(crate) fn runtime_commands(&self) -> anyhow::Result<Vec<QueuedCommand>> {
        use crate::management::v2::hot_store;
        let commands = hot_store::verified_snapshot(&self.database_path(), "asks", |db, _| {
            hot_store::verified_row(db, "asks", "state", "commands")?
                .map(|row| serde_json::from_slice(&row).map_err(Into::into))
                .transpose()
                .map(Option::unwrap_or_default)
        })?;
        match commands {
            Some(commands) => Ok(commands),
            None => self.inspect(|state| state.commands.clone()),
        }
    }

    pub(crate) fn settle_runtime_commands(
        &self,
        settled: &std::collections::BTreeSet<String>,
    ) -> anyhow::Result<()> {
        self.edit_hot_selection(&[], false, |db, rows| {
            read_ask_row(db, rows, "state", "commands")?;
            Ok(true)
        }, |state| state.commands.retain(|item| !settled.contains(&item.command_id)))
    }

    /// A tool header updates only this caller's facade and the store revision.
    /// Never load the scheduler snapshot here, even on the first call or after
    /// a long idle period. Recheck freshness under the normal writer lock.
    pub(super) fn record_facade(
        &self,
        caller: &str,
        level: u32,
        now: DateTime<Utc>,
    ) -> anyhow::Result<()> {
        use crate::management::v2::hot_store;
        let fresh = |seen: &FacadeSeen| {
            seen.level == level
                && super::parse_time(&seen.at).is_some_and(|at| now - at < chrono::Duration::hours(1))
        };
        if self
            .overview_session(caller)?
            .facades
            .get(caller)
            .is_some_and(fresh)
        {
            return Ok(());
        }
        std::fs::create_dir_all(&self.dir)?;
        let database = self.database_path();
        let lock = diagnostics::LockGuard::acquire(
            self.lock_file()?,
            diagnostics::Operation::Write,
            diagnostics::Mode::Exclusive,
        )?;
        let selected = hot_store::verified_snapshot(&database, "asks", |db, generation| {
            let mut rows = hot_store::Rows::new();
            read_ask_row(db, &mut rows, "state", "revision")?;
            read_ask_row(db, &mut rows, "facades", caller)?;
            let fenced: bool = db.query_row(
                    "SELECT EXISTS(SELECT 1 FROM hot_store_rows WHERE store='asks' AND collection='state' AND row_key='routing')",
                    [], |row| row.get(0),
                )?;
            Ok((generation, ask_state_from_owned_rows(rows)?, fenced))
        })?;
        let update = |state: &mut AskState| {
            if !state.facades.get(caller).is_some_and(fresh) {
                state.facades.insert(
                    caller.to_owned(),
                    FacadeSeen {
                        level,
                        at: super::now_rfc3339(now),
                    },
                );
            }
        };
        let (generation, before, fenced) = match selected {
            Some(rows) => rows,
            None if self.state_path().exists() => {
                // A JSON-only installation must first migrate under its normal writer.
                drop(lock);
                return self.with_selection(&[], None, update);
            }
            None => {
                anyhow::ensure!(
                    !hot_store::has_store(&database, "asks")?,
                    "unverified facade store"
                );
                (0, AskState::default(), false)
            }
        };
        if before.facades.get(caller).is_some_and(fresh) {
            return Ok(());
        }
        let mut after = before.clone();
        update(&mut after);
        after.revision = before
            .revision
            .checked_add(1)
            .context("ask revision overflow")?;
        let mut changes = ask_state_changes(&before, &after)?;
        if !fenced {
            changes.push(hot_store::RowChange::Put {
                collection: "state".into(),
                key: "routing".into(),
                value: encode_row(&after.routing)?,
            });
        }
        // The ordinary writer installs the change feed on first use. Never
        // publish these two rows as a complete cached AskState.
        hot_store::commit_asks(&database, generation, changes)?;
        Ok(())
    }

    /// Gate workers update one occurrence's telemetry and may emit notices.
    /// They only consult the project controls and never install/remove a pause.
    pub(super) fn edit_gate_receipt<T>(&self, session: &str, edit: impl FnOnce(&mut AskState) -> T) -> anyhow::Result<T> {
        // Admission depends on the existence of the pause, not its telemetry.
        self.edit_hot_selection(&[], true, |db, rows| {
            read_ask_row(db, rows, "presence", session)?;
            read_ask_row(db, rows, "state", "project_control")?;
            read_ask_row(db, rows, "state", "notices")?;
            Ok(true)
        }, edit)
    }

    /// Prepare outside the fence. Borrow the connection for the attempt
    /// so even a deferred or failed transaction closes it after authority.
    fn with_gate_writer<T>(
        &self,
        run: impl FnOnce(&mut rusqlite::Connection, std::fs::File) -> anyhow::Result<Option<T>>,
    ) -> anyhow::Result<Option<T>> {
        use crate::management::v2::hot_store::{self, ask_changes};
        let write = || -> anyhow::Result<Option<T>> {
            let database = self.database_path();
            if !database.try_exists()? || !self.dir.try_exists()? { return Ok(None); }
            let mut db = hot_store::open_selected_ask_writer(&database)?;
            // Force SQLite to initialize the schema and WAL here. Position
            // and verification are still checked in the IMMEDIATE transaction.
            let initialized: bool = db.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='hot_store_meta')",
                [], |r| r.get(0),
            )?;
            if !initialized { return Ok(None); }
            let file = self.lock_file()?;
            #[cfg(test)]
            tests::gate_prepared(true);
            run(&mut db, file)
        };
        match write() {
            Ok(None) => { admission_metrics::Reason::AskWriteBusy.count(); Ok(None) }
            Err(e) if ask_changes::PauseReader::busy(&e) => {
                admission_metrics::Reason::AskWriteBusy.count();
                Ok(None)
            }
            result => result,
        }
    }

    pub(super) fn try_edit_gate_receipt<T>(
        &self, session: &str, edit: impl FnOnce(&mut AskState) -> T,
    ) -> anyhow::Result<Option<T>> {
        self.with_gate_writer(|db, file| Self::edit_prepared_receipt(db, file, session, edit))
    }

    pub(super) fn try_authorized_gate_edit<T>(
        &self, session: &str,
        edit: impl FnOnce(&mut AskState, &crate::agent_management::AgentManagementSnapshot) -> T,
    ) -> anyhow::Result<Option<T>> {
        use super::pause_admission::{try_with_authority, Admission};
        self.with_gate_writer(|db, file| {
            match try_with_authority(|roster| {
                Self::edit_prepared_receipt(db, file, session, |state| edit(state, roster))
            })? {
                Admission::Ready(value) => Ok(value),
                Admission::Deferred => Ok(None),
            }
        })
    }

    /// Pin the selected rows after both try-locks. Never run the edit on
    /// an unverified store or fall back to the blocking ordinary writer.
    fn edit_prepared_receipt<T>(
        db: &mut rusqlite::Connection, file: std::fs::File, session: &str,
        edit: impl FnOnce(&mut AskState) -> T,
    ) -> anyhow::Result<Option<T>> {
        use crate::management::v2::hot_store::{self, ask_changes};
        let wait = admission_metrics::Phase::AskWriteWait.start();
        let Some(_lock) = diagnostics::LockGuard::try_acquire_exclusive(
            file, diagnostics::Operation::Write,
        )? else { return Ok(None) };
        drop(wait);
        let tx = crate::platform::lock_accounting::runtime::Immediate::begin(db, "asks_immediate")?;
        let Some(position) = ask_changes::verified_position(&tx)? else { return Ok(None) };
        let mut rows = hot_store::Rows::new();
        for key in ["revision", "project_control", "notices"] {
            read_ask_row(&tx, &mut rows, "state", key)?;
        }
        read_ask_row(&tx, &mut rows, "presence", session)?;
        let before = ask_state_from_owned_rows(rows)?;
        let mut after = before.clone();
        let result = edit(&mut after);
        let mut changes = ask_state_changes(&before, &after)?;
        if !changes.is_empty() {
            after.revision = before.revision.checked_add(1).context("ask revision overflow")?;
            diff_singleton(&mut changes, "revision", &before.revision, &after.revision)?;
            // Match the ordinary writer's pre-r266 routing fence.
            let fenced: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM hot_store_rows WHERE store='asks' AND collection='state' AND row_key='routing')",
                [], |r| r.get(0),
            )?;
            if !fenced {
                changes.push(hot_store::RowChange::Put {
                    collection: "state".into(), key: "routing".into(),
                    value: encode_row(&before.routing)?,
                });
            }
            hot_store::apply_selected_ask_changes(&tx, position.generation, &changes)?;
            tx.commit()?;
        }
        Ok(Some(result))
    }

    pub(crate) fn note_owner_activity(&self, session: &str, at: DateTime<Utc>) -> anyhow::Result<()> {
        self.edit_observation("presence", session, None, None, |state| {
            super::wake::record_owner_activity(state, session, at)
        })
    }

    pub(crate) fn latest_pair_owner_activity(&self, from: &str, to: &str) -> anyhow::Result<Option<DateTime<Utc>>> {
        use crate::management::v2::hot_store;
        let activity = hot_store::verified_snapshot(&self.database_path(), "asks", |db, _| {
            let mut latest = None;
            for session in [from, to] {
                if let Some(row) = hot_store::verified_row(db, "asks", "presence", session)? {
                    let presence: Presence = serde_json::from_slice(&row)?;
                    latest = latest.max(presence.last_owner_activity_at);
                }
            }
            Ok(latest)
        })?;
        if let Some(activity) = activity {
            return Ok(activity);
        }
        self.inspect(|state| [from, to].into_iter().filter_map(|session| {
            state.presence.get(session).and_then(|presence| presence.last_owner_activity_at)
        }).max())
    }

    /// Local attempt-observer metadata does not change pause, execution,
    /// leases or owner admission. Peer asks keep their full snapshot outbox.
    pub(super) fn edit_attempt_metadata(
        &self,
        lease: &AdmissionLease,
        artifact: Option<&ArtifactRecord>,
        edit: impl Fn(&mut AskState),
    ) -> anyhow::Result<()> {
        let LeaseHolder::Ask { ask_id, .. } = &lease.holder else { return Ok(()); };
        self.edit_observation("asks", ask_id, Some(lease), artifact, edit)
    }

    /// Only local, replayable observations. Prepare the potentially large ask
    /// and its artifact outside the writer lock. A changed lease, routing
    /// fence or selected row invalidates the draft, including an absent key.
    #[track_caller]
    fn edit_observation(
        &self,
        collection: &str,
        id: &str,
        lease: Option<&AdmissionLease>,
        artifact: Option<&ArtifactRecord>,
        edit: impl Fn(&mut AskState),
    ) -> anyhow::Result<()> {
        use crate::management::v2::hot_store::{self, ask_changes, RowChange};
        std::fs::create_dir_all(&self.dir)?;
        let database = self.database_path();
        let session = lease.map(|lease| lease.cutex_session_id.as_str());
        let artifact_id = artifact.map(|a| a.artifact_id.as_str());
        let apply = |state: &mut AskState| {
            // A delayed event must not change the old attempt or grant
            // artifact access after reassignment, including on fallback.
            if lease.is_some_and(|lease| state.leases.get(&lease.cutex_session_id) != Some(lease)) {
                return;
            }
            if let Some(record) = artifact {
                Self::register_artifact(state, record);
            }
            edit(state)
        };
        let selected = |kind: &str, key: &str| {
            (kind == collection && key == id) || (kind == "artifacts" && Some(key) == artifact_id)
        };
        let mut writer = None;
        for attempt in 1..=2 {
            let snapshot = ask_changes::with_read_snapshot(&database, |db, position| {
                if !selected_edit_available(db, false)? { return Ok(None); }
                let mut rows = hot_store::Rows::new();
                read_ask_row(db, &mut rows, collection, id)?;
                if let Some(session) = session {
                    read_ask_row(db, &mut rows, "leases", session)?;
                }
                if let Some(key) = artifact_id {
                    if super::archive::contains_archived_artifact(db, key)? { return Ok(None); }
                    read_ask_row(db, &mut rows, "artifacts", key)?;
                }
                Ok(Some((position, rows)))
            })?.flatten();
            let Some((position, rows)) = snapshot else { break };
            let before = ask_state_from_owned_rows(rows)?;
            if before.asks.get(id).is_some_and(|ask| ask.remote.is_some() || ask.peer_inbound.is_some()) {
                break;
            }
            let mut after = before.clone();
            apply(&mut after);
            let mut changes = {
                let _stage = diagnostics::stage(diagnostics::Stage::RowDiff);
                ask_state_changes(&before, &after)?
            };
            if changes.is_empty() { return Ok(()); }
            // If a future observer emits notices or touches another collection,
            // let the ordinary writer recompute with all its dependencies.
            if !changes.iter().all(|change| matches!(change, RowChange::Put { collection, key, .. }
                if selected(collection, key))) { break; }
            #[cfg(test)]
            tests::compete_with_selected_write(self)?;
            if writer.is_none() {
                writer = Some(hot_store::open_selected_ask_writer(&database)?);
            }
            let db = writer.as_mut().expect("prepared observation writer");
            let lock = diagnostics::LockGuard::acquire(
                self.lock_file()?, diagnostics::Operation::Write, diagnostics::Mode::Exclusive,
            )?;
            let tx = match crate::platform::lock_accounting::runtime::Immediate::begin(db, "asks_immediate") {
                Ok(tx) => tx,
                Err(error) if matches!(error.sqlite_error_code(),
                    Some(rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked)) => {
                    drop(lock);
                    if attempt == 2 { break; }
                    if !crate::platform::lock_accounting::thread_holds_file_lock() {
                        crate::platform::lock_accounting::checked_operation!(RetrySleep,
                            std::thread::sleep(std::time::Duration::from_millis(10)));
                    }
                    continue;
                }
                Err(error) => return Err(error.into()),
            };
            let Some(current) = ask_changes::verified_position(&tx)? else { break };
            if current != position {
                let Some(keys) = ask_changes::recent_keys_pinned(&tx, &position, &current)? else { continue };
                if keys.iter().any(|(kind, key)| selected(kind, key)
                    || (kind == "leases" && Some(key.as_str()) == session)
                    || kind == "next_step_leases" || (kind == "state" && key == "routing")) {
                    continue;
                }
            }
            // Archive rows live outside the hot change feed.
            if let Some(key) = artifact_id {
                if super::archive::contains_archived_artifact(&tx, key)? { break; }
            }
            let revision: u64 = hot_store::verified_row(&tx, "asks", "state", "revision")?
                .map(|bytes| serde_json::from_slice(&bytes)).transpose()?.unwrap_or_default();
            let next = revision.checked_add(1).context("ask revision overflow")?;
            diff_singleton(&mut changes, "revision", &revision, &next)?;
            let _stage = diagnostics::stage(diagnostics::Stage::SqliteCommit);
            hot_store::apply_selected_ask_changes(&tx, current.generation, &changes)?;
            tx.commit()?;
            drop(lock);
            return Ok(());
        }
        // Keep the ordinary writer's queue synchronization, archive promotion
        // and peer outbox for non-local edits and sustained conflicts.
        self.with_selection(artifact_id.as_slice(), None, apply)
    }

    /// Claim a task notice using the hot ask, its parent chain, and the
    /// session's stop gates. An archived ask never becomes live here.
    pub(crate) fn edit_background_notice<T>(
        &self,
        id: &str,
        session: &str,
        edit: impl FnOnce(&mut AskState) -> T,
    ) -> anyhow::Result<T> {
        self.edit_hot_selection(&[], false, |db, rows| {
            for key in ["lineage", "notices"] {
                read_ask_row(db, rows, "state", key)?;
            }
            read_ask_row(db, rows, "owner_offline", session)?;
            read_ask_row(db, rows, "pauses", session)?;
            let mut next = Some(id.to_owned());
            while let Some(id) = next {
                let key = ("asks".to_owned(), id.clone());
                if rows.contains_key(&key) { break; }
                read_ask_row(db, rows, "asks", &id)?;
                let Some(row) = rows.get(&key) else { break };
                let ask: AskRecord = serde_json::from_slice(row)?;
                if ask.remote.is_some() || ask.peer_inbound.is_some() { return Ok(false) }
                next = ask.parent_ask;
            }
            Ok(true)
        }, edit)
    }

    /// Update only rows for commands or a local background notice. These
    /// mutations keep the admission projection (execution, leases, review
    /// and resume) unchanged. Legacy stores still use the ordinary writer.
    #[track_caller]
    fn edit_hot_selection<T>(
        &self,
        fallback_records: &[&str],
        independent_of_admission: bool,
        mut select: impl FnMut(&rusqlite::Connection, &mut crate::management::v2::hot_store::Rows) -> anyhow::Result<bool>,
        edit: impl FnOnce(&mut AskState) -> T,
    ) -> anyhow::Result<T> {
        use crate::management::v2::hot_store::{self, ask_changes};
        std::fs::create_dir_all(&self.dir)?;
        let database = self.database_path();
        if !database.is_file() {
            return self.with_selection(fallback_records, None, edit);
        }
        let mut writer = None;
        for attempt in 1..=6 {
            let selected = hot_store::verified_snapshot(&database, "asks", |db, _| {
                if !selected_edit_available(db, independent_of_admission)? { return Ok(None); }
                let Some(position) = ask_changes::verified_position(db)? else { return Ok(None) };
                let mut rows = hot_store::Rows::new();
                read_ask_row(db, &mut rows, "state", "revision")?;
                if !select(db, &mut rows)? { return Ok(None); }
                Ok(Some((position, ask_state_from_owned_rows(rows)?)))
            })?.flatten();
            let Some((position, before)) = selected else {
                return self.with_selection(fallback_records, None, edit);
            };
            #[cfg(test)]
            tests::compete_with_selected_write(self)?;
            if writer.is_none() {
                writer = Some(hot_store::open_selected_ask_writer(&database)?);
            }
            let lock = diagnostics::LockGuard::acquire(
                self.lock_file()?, diagnostics::Operation::Write, diagnostics::Mode::Exclusive,
            )?;
            let tx = match crate::platform::lock_accounting::runtime::Immediate::begin(
                writer.as_mut().expect("prepared writer"), "asks_immediate",
            ) {
                Ok(tx) => tx,
                Err(error) if matches!(error.sqlite_error_code(),
                    Some(rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked)) => {
                    drop(lock);
                    if attempt == 6 { break; }
                    if !crate::platform::lock_accounting::thread_holds_file_lock() {
                        crate::platform::lock_accounting::checked_operation!(RetrySleep,
                            std::thread::sleep(std::time::Duration::from_millis(10 * attempt)));
                    }
                    continue;
                }
                Err(error) => return Err(error.into()),
            };
            if ask_changes::verified_position(&tx)?.as_ref() != Some(&position) {
                continue;
            }
            let mut after = before.clone();
            let result = edit(&mut after);
            let changes = {
                let _stage = diagnostics::stage(diagnostics::Stage::RowDiff);
                let mut changes = ask_state_changes(&before, &after)?;
                if !changes.is_empty() {
                    after.revision = before.revision.checked_add(1).context("ask revision overflow")?;
                    diff_singleton(&mut changes, "revision", &before.revision, &after.revision)?;
                }
                changes
            };
            if !changes.is_empty() {
                let _stage = diagnostics::stage(diagnostics::Stage::SqliteCommit);
                hot_store::apply_selected_ask_changes(&tx, position.generation, &changes)?;
                tx.commit()?;
            }
            return Ok(result);
        }
        // Under sustained contention the ordinary writer selects under its
        // lock and can commit without an optimistic position check.
        self.with_selection(fallback_records, None, edit)
    }

    /// Management only drains one singleton, without republishing admission.
    pub(crate) fn take_pending_notices(&self) -> anyhow::Result<Vec<Notice>> {
        use crate::management::v2::hot_store;
        let pending = hot_store::verified_snapshot(&self.database_path(), "asks", |db, _| {
            let notices = hot_store::verified_row(db, "asks", "state", "notices")?;
            let notices: Vec<Notice> = notices.as_deref().map(serde_json::from_slice).transpose()?.unwrap_or_default();
            Ok(!notices.is_empty())
        })?;
        let pending = match pending {
            Some(pending) => pending,
            None => self.inspect(|state| !state.notices.is_empty())?,
        };
        if !pending { return Ok(Vec::new()); }
        self.edit_hot_selection(&[], true, |db, rows| {
            read_ask_row(db, rows, "state", "notices")?;
            Ok(true)
        }, |state| std::mem::take(&mut state.notices))
    }

    /// Candidate pending notices via the hot-row requester/time and ask indexes.
    /// Routing, closure and exact time are revalidated by the keyed mutation.
    pub(crate) fn pending_notice_keys(&self, requester: &str, role_asks: &[String], before: Option<chrono::DateTime<Utc>>) -> anyhow::Result<Vec<String>> {
        let database = self.database_path();
        crate::management::v2::hot_store::prepare(&database)?;
        let cutoff = before.map(|time| time.to_rfc3339());
        Ok(crate::management::v2::hot_store::verified_snapshot(&database, "asks", |db,_| {
            crate::management::v2::hot_store::pending_notice_keys(db,requester,role_asks,cutoff.as_deref())
        })?.unwrap_or_default())
    }

    /// Promotion and mutation share ONE file lock, so the incremental mover
    /// cannot cold-move a closed predecessor between lookup and update.
    #[track_caller]
    pub fn with_records<T>(&self, records:&[&str],mutate:impl FnOnce(&mut AskState)->T) -> anyhow::Result<T> {
        self.with_selection(records,None,mutate)
    }

    /// Update only the observed capability metadata of one receiver. No ask
    /// inventory or cold history is needed for this session-keyed write.
    pub fn record_stop_answer_capability(&self,session:&str,generation:u64,ready:Option<u64>)->anyhow::Result<()> {
        if !self.inspect(|s|s.presence.get(session).and_then(|p|p.stop_answer_generation)!=ready)? {return Ok(());}
        self.with_selection(&[],None,|s|{
            let p=s.presence.entry(session.into()).or_default();
            if p.runtime_generation.is_some_and(|current|current>generation){return;}
            p.stop_answer_generation=ready;
            if ready.is_some(){
                p.runtime_generation=Some(generation);
                super::automatic_gate::refresh(p);
            }
        })
    }

    /// An internal/scoped interrupt cannot inherit an older owner Stop proof.
    /// Preserve the work hold and touch only this receiver's pause metadata.
    pub fn revoke_stop_answer(&self,session:&str)->anyhow::Result<()> {
        if !self.inspect(|s|s.pauses.get(session).is_some_and(|p|p.stop_answer_authorized))? {return Ok(());}
        self.with_selection(&[],None,|s|{
            if let Some(p)=s.pauses.get_mut(session){p.stop_answer_authorized=false;}
        })
    }

    #[track_caller]
    pub fn with_new_ask_state<T>(&self,new:&NewAsk,mutate:impl FnOnce(&mut AskState)->T) -> anyhow::Result<T> {
        let records:Vec<&str>=new.follow_up_of.iter().chain(new.parent_ask.iter())
            .chain(new.body.attachments.iter()).chain(new.body.text_artifact.iter()).map(String::as_str).collect();
        self.with_selection(&records,Some((&new.requester,&new.action_id)),mutate)
    }

    #[track_caller]
    fn with_selection<T>(&self,records:&[&str],action:Option<(&Requester,&str)>,mutate:impl FnOnce(&mut AskState)->T) -> anyhow::Result<T> {
        self.with_selection_mode(records, action, OrdinaryWrite::Blocking, mutate)?.context("blocking ask writer did not acquire its lock")
    }

    #[track_caller]
    fn with_selection_mode<T>(&self,records:&[&str],action:Option<(&Requester,&str)>,mode:OrdinaryWrite<'_>,mutate:impl FnOnce(&mut AskState)->T) -> anyhow::Result<Option<T>> {
        use crate::management::v2::hot_store::{self, ask_changes};
        use crate::management::v2::control_timing::{Path, Stage, Trace};
        let try_only = matches!(mode, OrdinaryWrite::Try | OrdinaryWrite::Admission(_));
        let mut timing = Trace::new(Path::AsksStoreWrite);
        let prepare = try_only.then(|| admission_metrics::Phase::Prepare.start());
        let inside = (try_only && admission_metrics::under_authority())
            .then(|| admission_metrics::Phase::PrepareUnderAuthority.start());
        timing.status(500);
        timing.stage(Stage::ContextRead);
        std::fs::create_dir_all(&self.dir)?;
        // 054 §2.9: decided before the lock (the switch may read config).
        let input_ledger = crate::management::v2::input_ledger::enabled();
        let mut reclaim = WriteReclaim::default();
        let database = self.database_path();
        let probe = if self.cache_generation { ask_changes::cached_current } else { ask_changes::current };
        let mut position = probe(&database)?;
        // Creating SQLite tables and installing the change feed publish no
        // Ask state. Keep legacy JSON import on its existing serialized path.
        let may_initialize = position.is_none() && !self.state_path().try_exists()?;
        let mut warm = position.as_ref().map(|position| self.read_state_shared_at(Some(position))).transpose()?;
        // A blocking caller can already own the lifecycle fence. Preserve
        // its SQLite busy handling even in that case: there is no safe way
        // to turn a transient Bus writer into a failed owner operation.
        let mut writer = if position.is_some() || may_initialize {
            let started = Instant::now();
            let mut retry = false;
            loop {
                match hot_store::prepare_ask_writer(&database, !try_only && !retry) {
                    Ok(db) => break Some(db),
                    Err(error) if try_only && crate::store::sqlite_contention::describe(&error).is_some() => {
                        admission_metrics::Reason::SqliteBusy.count();
                        timing.status(503);
                        return Ok(None);
                    }
                    // Concurrent first opens can collide upgrading journal_mode
                    // to WAL without invoking SQLite's busy handler. Only retry
                    // idempotent schema preparation, before the AskStore lock or
                    // callback. Do not restart SQLite's five-second timeout.
                    Err(error) if may_initialize && !try_only && crate::store::sqlite_contention::is_busy(&error)
                        && started.elapsed() < Duration::from_secs(5) => {
                        admission_metrics::Reason::SqliteBusy.count();
                        retry = true;
                        if !crate::platform::lock_accounting::thread_holds_file_lock() {
                            crate::platform::lock_accounting::checked_operation!(RetrySleep,
                                std::thread::sleep(Duration::from_millis(5)));
                        } else {
                            std::thread::yield_now();
                        }
                    }
                    Err(error) => return Err(error),
                }
            }
        } else { None };
        // Retain only the open repository and its path proof, never a queue
        // writer or transaction. Drop both after the file guard, even on error.
        let queue = if matches!(mode, OrdinaryWrite::OwnerPause) && may_initialize
            && ask_changes::confirmed_absent(writer.as_ref().expect("prepared cold writer"))?
        {
            Some(owner_pause::Prepared::open(self)?)
        } else { None };
        timing.stage(Stage::LockWait);
        drop((prepare, inside));
        // Charge only time spent waiting for SQLite. File-lock queueing
        // (including reacquisition) must not consume this budget.
        let mut remaining = Duration::from_secs(5);
        let mut refreshed = false;
        let may_promote = !records.is_empty() || action.is_some();
        #[cfg(test)]
        reader_safety_tests::before_writer_lock();
        let lock = loop {
            let file = self.lock_file()?;
            let lock = if try_only {
                let _wait = admission_metrics::Phase::AskWriteWait.start();
                let Some(lock) = diagnostics::LockGuard::try_acquire_exclusive(file, diagnostics::Operation::Write).context("ask store lock")? else {
                    admission_metrics::Reason::AskWriteBusy.count();
                    timing.status(503);
                    return Ok(None);
                };
                lock
            } else {
                diagnostics::LockGuard::acquire(file, diagnostics::Operation::Write, diagnostics::Mode::Exclusive).context("ask store lock")?
            };
            let Some(db) = writer.as_mut() else { break lock };
            // An existing Bus writer must not make us wait with the file
            // locked. Do not reserve SQLite across the caller's FnOnce:
            // it may persist an owner reservation or read another store.
            match hot_store::probe_ask_writer(db) {
                Ok(()) => {
                    // Another writer can initialize or advance this store
                    // during preparation. Never run the FnOnce on stale data.
                    match ask_changes::verified_position(db)? {
                        None if may_initialize => {
                            // Offline rollback retains unverified metadata.
                            // Never treat that or orphaned rows as a new home.
                            anyhow::ensure!(ask_changes::confirmed_absent(db)?, "refusing unverified ask rows");
                            warm = Some((Arc::new(AskState::default()), 0));
                            position = None;
                        }
                        Some(current) if position.as_ref() != Some(&current) => {
                            if let Some((state, Some(cached))) = Self::hot_cache_entry(&database)
                                .filter(|(_, p)| p.as_ref() == Some(&current))
                            {
                                warm = Some((state, cached.generation));
                                position = Some(cached);
                            } else if !refreshed {
                                drop(lock);
                                refreshed = true;
                                warm = Some(self.read_state_shared_at(Some(&current))?);
                                position = Some(current);
                                continue;
                            } else {
                                // Bound re-entry under sustained contention.
                                warm = None;
                            }
                        }
                        None => warm = None,
                        Some(_) => {}
                    }
                    break lock;
                }
                Err(error) if matches!(error.sqlite_error_code(),
                    Some(rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked)) => {
                    drop(lock);
                    admission_metrics::Reason::SqliteBusy.count();
                    if try_only {
                        timing.status(503);
                        return Ok(None);
                    }
                    if remaining.is_zero() { return Err(error.into()); }
                    #[cfg(test)]
                    reader_safety_tests::before_writer_retry();
                    // Wait only on SQLite. Close its transaction before
                    // attempting to reacquire the AskStore lock.
                    db.busy_timeout(remaining)?;
                    let started = Instant::now();
                    hot_store::probe_ask_writer(db)?;
                    remaining = remaining.saturating_sub(started.elapsed());
                    db.busy_timeout(Duration::ZERO)?;
                }
                Err(error) => return Err(error.into()),
            }
        };
        timing.stage(Stage::StoreRead);
        if may_promote && self.archive_configured()? {
            let mut identities:Vec<String>=records.iter().map(|id|(*id).to_owned()).collect();
            if let Some((requester,key))=action {
                if let Some(ask)=super::archive::find_by_action(&self.database_path(),requester,key)? {identities.push(ask.ask_id);}
            }
            if !identities.is_empty() {
                let (_,generation)=self.read_state_shared()?;
                if generation!=0 {super::archive::promote_many(&self.database_path(),generation,&identities.iter().map(String::as_str).collect::<Vec<_>>())?;}
            }
        }
        let (before, generation) = match warm {
            Some(warm) if !may_promote || probe(&database)? == position => warm,
            _ => self.read_state_shared()?,
        };
        reclaim.before = Some(before);
        if let Some(queue) = &queue { queue.check()?; }
        // Do not hold a management writer across the callback or acquire it
        // for unchanged drafts. Legacy import retains its serialized writer.
        let db = writer.as_mut();
        let prepared = queue.as_ref();
        let begin = move || match (mode, db) {
            (OrdinaryWrite::Admission(owner), Some(db)) => {
                control_write::TimedTransaction::try_admission(db)
                    .map(|tx| tx.map(|tx| CommitWriter::Pinned(tx, Some(owner), None)))
            }
            (_, db) => Ok(Some(CommitWriter::Ordinary(db, prepared))),
        };
        let result = self.apply_draft(&mut reclaim, generation, begin, input_ledger, &mut timing, mutate)?;
        // Owner sync -> SQLite commit -> cache publication remain serialized.
        // Only destruction of the old generation / unchanged draft moves out.
        let released = lock.release();
        drop(reclaim);
        drop(released); // slow diagnostics include reclamation, after OS unlock
        match result {
            Ok(value) => {
                timing.status(200);
                Ok(Some(value))
            }
            Err(busy) => {
                use crate::management::v2::user_input::AskSyncWait;
                use crate::store::db::WriteBusy;
                match busy {
                    DraftWait::Management | DraftWait::Owner(AskSyncWait::Writer(WriteBusy::Sqlite)) =>
                        admission_metrics::Reason::SqliteBusy.count(),
                    DraftWait::Owner(AskSyncWait::Writer(WriteBusy::LocalWriter)) =>
                        admission_metrics::Reason::WriterBusy.count(),
                    DraftWait::Owner(AskSyncWait::Open) => unreachable!("prepared admission queue"),
                }
                timing.status(503);
                Ok(None)
            }
        }
    }

    /// Shared dispatch, derived changes, owner sync, commit and publication
    /// order. Only a discardable draft can return an unstarted write.
    fn apply_draft<'db, T>(
        &self, reclaim: &mut WriteReclaim, generation: u64,
        begin: impl FnOnce() -> anyhow::Result<Option<CommitWriter<'db>>>,
        input_ledger: bool, timing: &mut crate::management::v2::control_timing::Trace,
        mutate: impl FnOnce(&mut AskState) -> T,
    ) -> anyhow::Result<Result<T, DraftWait>> {
        use crate::management::v2::{control_timing::Stage, hot_store};
        let database = self.database_path();

        let before = reclaim.before.as_ref().expect("loaded state");
        note_whole_state_copy();
        reclaim.draft = Some({
            let _clone = diagnostics::stage(diagnostics::Stage::Clone);
            (**before).clone()
        });
        let state = reclaim.draft.as_mut().expect("cloned draft");
        timing.stage(Stage::Dispatch);
        let result = {
            let _dispatch = diagnostics::stage(diagnostics::Stage::Dispatch);
            mutate(state)
        };
        timing.stage(Stage::StoreWrite);
        // Final state, including direct writes and follow-up supersession.
        // Failure discards the draft before queue sync or SQLite commit.
        super::routing_policy::settlement::on_changes(before, state)?;
        {
            let _peers = diagnostics::stage(diagnostics::Stage::PeerProjection);
            super::returns::promote_next_step_leases(state);
            crate::peers::asks::queue_snapshots(state, before);
            canonicalize_changed_peer_asks(before, state)?;
        }
        let unchanged = {
            let _equality = diagnostics::stage(diagnostics::Stage::Equality);
            persisted_state_equal(before, state)?
        };
        if !unchanged {
            #[cfg(test)]
            reader_safety_tests::before_lease_sync(before, state);
            let Some(mut writer) = begin()? else { return Ok(Err(DraftWait::Management)) };
            // A first agent pause creates only presence and notices. With
            // none of sync_asks' inputs there is no owner projection to
            // update, so do not open/create a second database under the lock.
            let empty_projection = |s: &AskState| s.asks.is_empty() && s.deliveries.is_empty()
                && s.pauses.is_empty() && s.leases.is_empty();
            if generation != 0 || !empty_projection(before) || !empty_projection(state) {
                let _owner = diagnostics::stage(diagnostics::Stage::OwnerSync);
                match &mut writer {
                    CommitWriter::Ordinary(_, Some(queue)) => queue.sync(before, state)?,
                    CommitWriter::Ordinary(_, None) => self.queue_repository()?.sync_asks(before, state)?,
                    CommitWriter::Pinned(_, queue, turn) => {
                        use crate::management::v2::user_input::UserInputRepository;
                        if let Err(busy) = UserInputRepository::sync_asks_mode(*queue, before, state, true, turn.take(), None)? {
                            return Ok(Err(DraftWait::Owner(busy)));
                        }
                    }
                }
            }
            state.revision += 1;
            let diff = diagnostics::stage(diagnostics::Stage::RowDiff);
            let mut changes = ask_state_changes(before, state)?;
            // Input ledger (054 §2.9, block C4): the one hook for delegation
            // requests and results. Pure mapping of the changed rows; queued
            // after the commit, applied by the ledger writer thread.
            let ledger_jobs = if input_ledger { super::ledger::store_jobs(before, state, &changes) } else { Vec::new() };
            // The persisted routing row is also r266's old-reader fence.
            // Install it once, including when upgrading a pre-r266 database;
            // retaining that row is sufficient. Do not re-encode its entire
            // unchanged policy/grant/approval history on unrelated writes.
            if before.routing == state.routing && (generation == 0 || !match &writer {
                CommitWriter::Ordinary(..) => hot_store::has_row(&self.database_path(), "asks", "state", "routing")?,
                CommitWriter::Pinned(timed, ..) => timed.tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM hot_store_rows WHERE store='asks' AND collection='state' AND row_key='routing')",
                    [], |row| row.get::<_, bool>(0),
                )?,
            }) {
                changes.push(crate::management::v2::hot_store::RowChange::Put{
                    collection:"state".into(),key:"routing".into(),value:encode_row(&state.routing)?,
                });
            }
            drop(diff);
            let commit = diagnostics::stage(diagnostics::Stage::SqliteCommit);
            // Pinned writers already started their span at successful BEGIN.
            let write = matches!(&writer, CommitWriter::Ordinary(..))
                .then(|| admission_metrics::Phase::AskWriteTransaction.start());
            let position = match writer {
                // Arbitrary reservations cannot run inside our transaction
                // and cannot be replayed. Preserve their late BEGIN budget.
                CommitWriter::Ordinary(Some(db), _) => hot_store::commit_asks_on(db, generation, &changes)?,
                CommitWriter::Ordinary(None, _) => hot_store::commit_asks(&database, generation, changes)?,
                CommitWriter::Pinned(tx, ..) => tx.commit(generation, &changes)?,
            };
            drop(write);
            let next = position.generation;
            drop(commit);
            // Committed: queue in commit order (still under the store lock).
            super::ledger::enqueue(ledger_jobs);
            let _publication = diagnostics::stage(diagnostics::Stage::CachePublish);
            reclaim.replaced = ASK_STATE_CACHE
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner).replace((
                self.database_path(),
                next,
                std::sync::Arc::new(reclaim.draft.take().expect("committed draft")),
                Some(position),
            ));
        }
        Ok(Ok(result))
    }

    /// One bounded page per scheduler pass. Read cold evidence under the
    /// same AskStore lock as the hot snapshot, without promoting history.
    pub(super) fn sweep_closed_reviews(&self) -> anyhow::Result<()> {
        let host = super::routing_policy::integration::local_host_id();
        self.try_with_state(|state| {
            super::routing_policy::settlement::sweep(state, &host, |ids| {
                if ids.is_empty() || !self.archive_configured()? {
                    return Ok(Vec::new());
                }
                super::archive::records(&self.database_path(), "asks", ids)
            })
        })?.transpose()?;
        Ok(())
    }

    /// Offline rollback export for a release that still reads asks-v1.json.
    /// The caller must stop every cutex process sharing this home first.
    pub(crate) fn verify_legacy_export(&self) -> anyhow::Result<bool> {
        super::archive::require_legacy_compatible(&self.database_path())?;
        let Some(loaded) = crate::management::v2::hot_store::verified_rows(
            &self.database_path(),
            "asks",
        )? else {
            return Ok(false);
        };
        ask_state_from_rows(&loaded.rows)?;
        Ok(true)
    }

    /// Offline rollback export for a release that still reads asks-v1.json.
    /// The caller must stop every cutex process sharing this home first.
    pub fn export_legacy_json(&self) -> anyhow::Result<bool> {
        std::fs::create_dir_all(&self.dir)?;
        let lock = self.lock_file()?;
        let _lock = diagnostics::LockGuard::acquire(lock, diagnostics::Operation::Export, diagnostics::Mode::Exclusive).context("ask store rollback lock")?;
        super::archive::require_legacy_compatible(&self.database_path())?;
        let Some(loaded) = crate::management::v2::hot_store::verified_rows(&self.database_path(), "asks")? else {
            return Ok(false);
        };
        let state = ask_state_from_rows(&loaded.rows)?;
        let path = self.state_path();
        let already_equal = if let Ok(bytes) = std::fs::read(&path) {
            if let Ok(existing) = serde_json::from_slice::<AskState>(&bytes) {
                persisted_state_equal(&state, &existing)?
            } else {
                false
            }
        } else {
            false
        };
        if !already_equal {
            crate::config::atomic::write_private_pretty_json_atomic(&path, &state, "asks rollback export")?;
        }
        let checked: AskState = serde_json::from_slice(&std::fs::read(&path)?)?;
        anyhow::ensure!(persisted_state_equal(&state, &checked)?, "ask rollback export verification failed");
        crate::management::v2::hot_store::handoff_to_legacy(
            &self.database_path(),
            "asks",
            loaded.generation,
        )?;
        Ok(true)
    }

    /// Store bytes in the artifact store (content-addressed; idempotent) and
    /// record who may read them. Returns the artifact id.
    pub fn put_artifact(
        &self,
        bytes: &[u8],
        media_type: &str,
        readers: &[String],
        ask_id: Option<&str>,
        now: DateTime<Utc>,
    ) -> anyhow::Result<String> {
        let record = self.prepare_artifact(bytes, media_type, readers, ask_id, now)?;
        let id = &record.artifact_id;
        self.edit_hot_selection(&[id], true, |db, rows| {
            if super::archive::contains_archived_artifact(db, id)? { return Ok(false); }
            read_ask_row(db, rows, "artifacts", id)?;
            Ok(true)
        }, |state| Self::register_artifact(state, &record))?;
        Ok(record.artifact_id)
    }

    /// Persist immutable bytes before taking the writer lock. The attempt
    /// observer commits the ACL and the reference in one transaction.
    pub(super) fn prepare_artifact(
        &self,
        bytes: &[u8],
        media_type: &str,
        readers: &[String],
        ask_id: Option<&str>,
        now: DateTime<Utc>,
    ) -> anyhow::Result<ArtifactRecord> {
        let artifact_id = format!("art-{}", super::sha256_hex(bytes));
        let path = self.artifact_path(&artifact_id)?;
        if !path.exists() {
            std::fs::create_dir_all(path.parent().context("artifact dir")?)?;
            crate::config::atomic::write_private_bytes_atomic(&path, bytes)?;
        }
        Ok(ArtifactRecord {
            artifact_id, bytes: bytes.len(), media_type: media_type.into(),
            readers: readers.to_vec(), asks: ask_id.into_iter().map(str::to_owned).collect(),
            created_at: now_rfc3339(now),
        })
    }

    fn register_artifact(state: &mut AskState, pending: &ArtifactRecord) {
        let record = state.artifacts.entry(pending.artifact_id.clone()).or_insert_with(|| ArtifactRecord {
            readers: Vec::new(), asks: Vec::new(), ..pending.clone()
        });
        for reader in &pending.readers {
            if !record.readers.contains(reader) {
                record.readers.push(reader.clone());
            }
        }
        for ask_id in &pending.asks {
            if !record.asks.contains(ask_id) {
                record.asks.push(ask_id.clone());
            }
        }
    }

    /// Artifact bytes for `reader` (`None` = the owner). Unknown and
    /// unreadable artifacts look the same (`None`).
    pub fn read_artifact(&self, artifact_id: &str, reader: Option<&str>) -> anyhow::Result<Option<(ArtifactRecord, Vec<u8>)>> {
        // Internal event/answer delivery already has authority for its
        // referenced payload. A caller-supplied reader still takes the
        // original path and rechecks the current delegation ACL below.
        if reader.is_none() {
            if let Some(record)=crate::management::v2::hot_store::verified_snapshot(&self.database_path(),"asks",|db,_|{
                let cold=super::archive::persisted_cutoff_in(db)?.is_some();
                let bytes=super::collection_window::read(db,cold,"artifacts",artifact_id)?;
                Ok(bytes.map(|bytes|serde_json::from_slice::<ArtifactRecord>(&bytes)).transpose()?)
            })? {
                let Some(record)=record else {return Ok(None)};
                return match std::fs::read(self.artifact_path(artifact_id)?) {
                    Ok(bytes)=>Ok(Some((record,bytes))),
                    Err(e) if e.kind()==std::io::ErrorKind::NotFound=>Ok(None),
                    Err(e)=>Err(e.into()),
                };
            }
        }
        std::fs::create_dir_all(&self.dir)?;
        let lock=self.lock_file()?;
        let lock = diagnostics::LockGuard::acquire(lock, diagnostics::Operation::Artifact, diagnostics::Mode::Shared).context("artifact metadata read lock")?;
        let (state,_)=self.read_state_shared()?;
        let cold=self.archive_configured()?;
        let record=match state.artifacts.get(artifact_id) {
            Some(record)=>Some(record.clone()),
            None if cold=>super::archive::record::<ArtifactRecord>(&self.database_path(),"artifacts",artifact_id)?,
            None=>None,
        };
        let Some(record) = record else {
            return Ok(None);
        };
        let needs_ask_acl=reader.is_some_and(|reader|!record.readers.iter().any(|allowed|allowed==reader));
        let mut related=Vec::new();
        if needs_ask_acl {
            related.extend(record.asks.iter().filter_map(|id|state.asks.get(id).map(|ask|(**ask).clone())));
            if cold {
                let missing:Vec<&str>=record.asks.iter().filter(|id|!state.asks.contains_key(*id)).map(String::as_str).collect();
                related.extend(super::archive::records::<AskRecord>(&self.database_path(),"asks",&missing)?);
            }
        }
        // Current controller resolution can acquire the authority guard;
        // never invert role-action -> asks by holding this file lock there.
        drop(lock);
        if let Some(reader)=reader {
            if needs_ask_acl&&!related.iter().any(|ask|(ask.remote.is_none()&&ask.target_cutex_session_id==reader)||ask.readable_by(reader)) {return Ok(None);}
        }
        match std::fs::read(self.artifact_path(artifact_id)?) {
            Ok(bytes) => Ok(Some((record, bytes))),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    /// Prune records and delete orphaned artifact blobs.
    pub fn prune(&self, now: DateTime<Utc>) -> anyhow::Result<()> {
        self.prune_with(Some(CLOSED_RETENTION_DAYS), now)
    }

    /// [`AskState::prune_with`] and delete orphaned artifact blobs.
    pub fn prune_with(&self, closed_retention_days: Option<i64>, now: DateTime<Utc>) -> anyhow::Result<()> {
        if super::archive::persisted_cutoff(&self.database_path())?.is_some() {
            // Archive owns all user records and blobs once enabled. The old
            // retention implementation deletes metadata/orphans and cannot
            // see cold references. Never send it an incomplete hot state.
            self.archive_before_incremental(now)?;
            return Ok(());
        }
        let orphaned = self.with_state(|state| state.prune_with(closed_retention_days, now))?;
        for artifact_id in orphaned {
            if let Ok(path) = self.artifact_path(&artifact_id) {
                let _ = std::fs::remove_file(path);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    thread_local! {
        static GATE_PREPARED: std::cell::RefCell<Option<(bool, Box<dyn FnOnce()>)>> = const { std::cell::RefCell::new(None) };
        static SELECTED_WRITER_COMPETING_COMMITS: std::cell::Cell<u8> = const { std::cell::Cell::new(0) };
    }

    pub(crate) fn after_gate_prepare(write: bool, run: impl FnOnce() + 'static) {
        assert!(GATE_PREPARED.replace(Some((write, Box::new(run)))).is_none());
    }

    pub(super) fn gate_prepared(write: bool) {
        if GATE_PREPARED.with_borrow(|hook| hook.as_ref().is_some_and(|(w, _)| *w == write)) {
            assert!(!admission_metrics::under_authority());
            let (_, run) = GATE_PREPARED.take().unwrap();
            run();
        }
    }

    pub(super) fn compete_with_selected_write(store: &AskStore) -> anyhow::Result<()> {
        if SELECTED_WRITER_COMPETING_COMMITS.get() > 0 {
            SELECTED_WRITER_COMPETING_COMMITS.set(SELECTED_WRITER_COMPETING_COMMITS.get() - 1);
            store.with_state(|state| state.notice("competing", vec![], serde_json::Value::Null))?;
        }
        Ok(())
    }

    #[test]
    fn automatic_gate_selection_preserves_other_sessions_and_concurrent_notices() {
        let (store, dir) = temp_store("selected-gate");
        store.with_state(|s| {
            s.presence.entry("cutex.other".into()).or_default().busy=true;
            let p=s.presence.entry("cutex.target".into()).or_default();
            p.online=true;
            p.runtime_generation=Some(7);
            crate::asks::agent_pause::pause(s,"cutex.target","owner",None,Utc::now());
        }).unwrap();
        SELECTED_WRITER_COMPETING_COMMITS.set(1);
        store.edit_gate_receipt("cutex.target", |s| {
            assert!(!s.presence.contains_key("cutex.other"));
            let intent=crate::asks::automatic_gate::pending(s,"cutex.target",
                &crate::agent_management::AgentManagementSnapshot::empty()).unwrap();
            assert!(crate::asks::automatic_gate::acknowledge(s,"cutex.target",&intent,
                crate::asks::automatic_gate::Status::Confirmed));
        }).unwrap();
        assert_eq!(SELECTED_WRITER_COMPETING_COMMITS.replace(0),0);
        let state=store.snapshot().unwrap();
        assert!(state.presence["cutex.other"].busy);
        assert_eq!(state.presence["cutex.target"].agent_pause.as_ref().unwrap().phase,AgentPausePhase::Paused);
        assert!(state.notices.iter().any(|notice|notice.method=="competing"));
        assert_eq!(state.notices.iter().filter(|notice|notice.method==crate::asks::agent_pause::CHANGED_EVENT).count(),2);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn gate_defers_legacy_missing_feed_and_unfenced_sqlite_writes_before_edit() {
        use crate::asks::{automatic_gate, pause_admission};
        use crate::management::v2::hot_store;
        if run_with_private_hot_cache() {
            return;
        }
        for kind in ["hot", "legacy", "feed", "routing"] {
            let (store, dir) = temp_store(kind);
            let _instance = private_authority(&dir);
            let mut seed = AskState::default();
            let p = seed.presence.entry(TARGET.into()).or_default();
            p.online = true;
            p.runtime_generation = Some(7);
            crate::asks::agent_pause::pause(&mut seed, TARGET, "owner", None, Utc::now());
            for _ in 0..6 { seed.notice("competing", vec![], Value::Null); }
            if kind == "legacy" {
                hot_store::prepare(&store.database_path()).unwrap();
                std::fs::write(store.state_path(), serde_json::to_vec(&seed).unwrap()).unwrap();
            } else {
                store.with_state(|s| *s = seed).unwrap();
            }
            let db = hot_store::open_selected_ask_writer(&store.database_path()).unwrap();
            match kind {
                "routing" => assert_eq!(db.execute(
                    "DELETE FROM hot_store_rows WHERE store='asks' AND collection='state' AND row_key='routing'",
                    [],
                ).unwrap(), 1),
                "feed" => db.execute_batch("DROP TRIGGER ask_store_change_insert").unwrap(),
                _ => {}
            }
            db.execute_batch("BEGIN IMMEDIATE").unwrap();
            let (send, done) = std::sync::mpsc::channel();
            let other = store.clone();
            let worker = std::thread::spawn(move || {
                let _instance = private_authority(other.dir());
                assert_eq!(other.try_authorized_gate_edit(TARGET, |_, _| -> () {
                    panic!("busy edit ran")
                }).unwrap(), None);
                if matches!(kind, "legacy" | "feed") {
                    assert_eq!(automatic_gate::try_inspect(&other, |_, _| -> () {
                        panic!("read used an uninitialized store")
                    }).unwrap(), None);
                }
                send.send(()).unwrap();
            });
            done.recv_timeout(Duration::from_secs(2)).expect("gate waited on competing SQLite writer");
            assert_eq!(pause_admission::try_with_authority(|_| Ok(())).unwrap(),
                pause_admission::Admission::Ready(()));
            db.execute_batch("ROLLBACK").unwrap();
            worker.join().unwrap();
            if matches!(kind, "legacy" | "feed") {
                // No ordinary writer or snapshot is needed to bootstrap a later tick.
                assert_eq!(automatic_gate::try_inspect(&store, |_, _| ()).unwrap(), None);
            }
            assert_eq!(automatic_gate::try_inspect(&store, |s, _| {
                s.presence[TARGET].agent_pause.as_ref().unwrap().automatic_turn_gate
            }).unwrap(), Some(Some(automatic_gate::Status::Pending)));
            let edited = store.try_edit_gate_receipt(TARGET, |s| {
                s.presence.get_mut(TARGET).unwrap().busy = true;
                s.notices.iter().filter(|notice| notice.method == "competing").count()
            }).unwrap();
            assert_eq!(edited, Some(6));
            assert!(hot_store::verified_row(&db, "asks", "state", "routing").unwrap().is_some());
            assert!(store.snapshot().unwrap().presence[TARGET].busy);
            drop(db);
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn timed_gate_read_can_defer_a_cold_refresh() {
        // Both checks use the real process-wide refresh lock.
        if crate::test_support::test_runs_in_private_home(
            "asks::store::tests::timed_gate_read_can_defer_a_cold_refresh",
        ) {
            return;
        }
        let (store, dir) = temp_store("gate-refresh");
        store.with_state(|s| s.presence.entry(TARGET.into()).or_default().online = true).unwrap();
        store.clear_test_snapshot();
        let refresh = ASK_STATE_REFRESH.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let (send, done) = std::sync::mpsc::channel();
        let other = store.clone();
        let worker = std::thread::spawn(move || {
            assert!(matches!(other.try_positioned_snapshot().unwrap(), PositionedSnapshot::RefreshBusy));
            assert_eq!(other.try_gate_projection(true, |_, _| ()).unwrap(), None);
            send.send(other.try_inspect(|_| ()).unwrap()).unwrap();
        });
        let result = done.recv_timeout(Duration::from_secs(2));
        drop(refresh);
        worker.join().unwrap();
        assert_eq!(result.unwrap(), None);
        assert_eq!(store.try_inspect(|s| s.presence[TARGET].online).unwrap(), Some(true));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn selected_ask_writes_commit_after_every_optimistic_snapshot_is_stale() {
        let (store, dir) = temp_store("selected-ask-contention");
        let now = Utc::now();
        store.with_state(|state| state.notice("before", vec![], serde_json::Value::Null)).unwrap();

        let artifact = store.put_artifact(b"data", "text/plain", &["cutex.first".into()], None, now).unwrap();
        SELECTED_WRITER_COMPETING_COMMITS.set(6);
        let updated = store.put_artifact(b"data", "text/plain", &["cutex.second".into()], None, now);
        assert_eq!(SELECTED_WRITER_COMPETING_COMMITS.replace(0), 0);
        assert_eq!(updated.unwrap(), artifact);
        for reader in ["cutex.first", "cutex.second"] {
            assert!(store.read_artifact(&artifact, Some(reader)).unwrap().is_some());
        }

        SELECTED_WRITER_COMPETING_COMMITS.set(6);
        for offset in (0..6).rev() {
            store.note_owner_activity("cutex.owner", now - chrono::Duration::seconds(offset)).unwrap();
            assert_eq!(SELECTED_WRITER_COMPETING_COMMITS.get(), offset as u8);
        }
        SELECTED_WRITER_COMPETING_COMMITS.set(1);
        store.note_owner_activity("cutex.owner", now).unwrap();
        assert_eq!(SELECTED_WRITER_COMPETING_COMMITS.replace(0), 1, "unchanged activity needs no writer");
        assert_eq!(store.latest_pair_owner_activity("cutex.owner", "cutex.other").unwrap(), Some(now));
        let notices = store.take_pending_notices().unwrap();
        assert_eq!(notices.iter().filter(|notice| notice.method == "competing").count(), 12);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn attempt_metadata_uses_one_turn_despite_unrelated_notices() {
        let (store, dir) = temp_store("metadata-queue");
        let now = Utc::now();
        let ask = store.with_state(|s| s.create_ask(new_ask("attempt", "work"), now).unwrap().0).unwrap();
        let lease = AdmissionLease {
            cutex_session_id: TARGET.into(), native_message_id: "message".into(), runtime_generation: 1,
            turn_id: Some("turn".into()), since: now_rfc3339(now),
            holder: LeaseHolder::Ask { ask_id: ask.ask_id.clone(), attempt: 1 },
        };
        store.with_state(|s| s.leases.insert(TARGET.into(), lease.clone())).unwrap();
        let before = store.shared().unwrap().revision;
        SELECTED_WRITER_COMPETING_COMMITS.set(6);
        store.edit_attempt_metadata(&lease, None, |state| {
            state.asks.get_mut(&ask.ask_id).unwrap().revision += 1;
        }).unwrap();
        assert_eq!(SELECTED_WRITER_COMPETING_COMMITS.replace(0), 5);
        store.clear_test_snapshot();
        let committed = store.shared().unwrap();
        assert_eq!(committed.revision, before + 2);
        assert_eq!(committed.asks[&ask.ask_id].revision, ask.revision + 1);
        assert_eq!(committed.notices.iter().filter(|n| n.method == "competing").count(), 1);
        drop(committed);
        let artifact = store.prepare_artifact(b"stale", "text/plain", &[TARGET.into()], Some(&ask.ask_id), now).unwrap();
        store.edit_attempt_metadata(&lease, Some(&artifact), |draft| {
            assert!(!crate::platform::lock_accounting::thread_holds_file_lock());
            // Reassign while the old draft is being built, before validation.
            store.with_state(|s| s.leases.get_mut(TARGET).unwrap().runtime_generation += 1).unwrap();
            draft.asks.get_mut(&ask.ask_id).unwrap().revision += 1;
        }).unwrap();
        store.clear_test_snapshot();
        assert_eq!(store.shared().unwrap().asks[&ask.ask_id].revision, ask.revision + 1);
        assert!(store.read_artifact(&artifact.artifact_id, Some(TARGET)).unwrap().is_none());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn owner_activity_recomputes_when_the_absent_presence_row_is_inserted() {
        let (store, dir) = temp_store("presence-race");
        let now = Utc::now();
        let newer = now + chrono::Duration::seconds(1);
        store.with_state(|s| s.notice("before", vec![], serde_json::Value::Null)).unwrap();
        let calls = std::cell::Cell::new(0);
        store.edit_observation("presence", TARGET, None, None, |state| {
            assert!(!crate::platform::lock_accounting::thread_holds_file_lock());
            if calls.get() == 0 {
                store.with_state(|other| {
                    super::super::wake::record_owner_activity(other, TARGET, newer);
                    other.presence.get_mut(TARGET).unwrap().busy = true;
                }).unwrap();
            }
            calls.set(calls.get() + 1);
            super::super::wake::record_owner_activity(state, TARGET, now);
        }).unwrap();
        assert_eq!(calls.get(), 2);
        store.clear_test_snapshot();
        let committed = store.shared().unwrap();
        assert!(committed.presence[TARGET].busy);
        assert_eq!(committed.presence[TARGET].last_owner_activity_at, Some(newer));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn selected_ask_write_rereads_after_a_concurrent_notice_commit() {
        let (store, _dir) = temp_store("selected-ask-position");
        store.with_state(|state| state.notice("before", vec![], serde_json::Value::Null)).unwrap();
        let mut reads = 0;
        let mut edits = 0;
        let drained = store.edit_hot_selection(&[], true, |db, rows| {
            assert!(!crate::platform::lock_accounting::thread_holds_file_lock());
            read_ask_row(db, rows, "state", "notices")?;
            reads += 1;
            if reads == 1 {
                store.with_state(|state| state.notice("concurrent", vec![], serde_json::Value::Null))?;
            }
            Ok(true)
        }, |state| {
            edits += 1;
            std::mem::take(&mut state.notices)
        }).unwrap();
        assert_eq!(reads, 2);
        assert_eq!(edits, 1);
        assert_eq!(drained.iter().map(|notice| notice.method.as_str()).collect::<Vec<_>>(), ["before", "concurrent"]);
        assert!(store.take_pending_notices().unwrap().is_empty());
    }

    #[test]
    fn cold_session_control_probe_reads_only_the_requested_session() {
        cold_session_control_probe(true);
    }

    #[test]
    fn cold_session_control_probe_ordinary_writer() {
        cold_session_control_probe(false);
    }

    fn cold_session_control_probe(prepared: bool) {
        let (store, dir) = temp_store("session-controls");
        let pause = |state: &mut AskState| {
            for session in ["one", "two"] {
                crate::asks::control::owner_pause(state, session, chrono::Utc::now());
            }
        };
        let started = Instant::now();
        if prepared {
            store.with_owner_pause(pause).unwrap();
        } else {
            store.with_state(pause).unwrap();
        }
        let elapsed = started.elapsed().as_nanos();
        store.clear_test_snapshot();
        let paused = store.try_session_controls("one", |state| {
            assert!(!state.pauses.contains_key("two"));
            state.pauses.contains_key("one")
        }).unwrap();
        assert_eq!(paused, Some(true));
        assert!(store.cached_overview().unwrap().is_none());
        // Read the existing ring only after the measured write and probe.
        // It can be incomplete during a concurrent suite.
        let me = format!("{:?}", std::thread::current().id());
        for sample in crate::platform::lock_accounting::snapshot()["recent"].as_array().unwrap() {
            if sample["thread"] == me && sample["role"] == "asks_write" && sample["caller"]["file"] == file!() {
                eprintln!("owner-pause-sample {}", json!({"prepared":prepared,"totalNs":elapsed,"lock":sample}));
            }
        }
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn timed_state_access_does_not_wait_for_an_ask_writer() {
        // After releasing this writer, the timed reader must also have an
        // available refresh gate. Other stores share that gate in this process.
        if run_with_private_hot_cache() {
            return;
        }
        let (store, dir) = temp_store("try-writer");
        store.with_state(|state| { state.owner_offline.insert("cutex.fixture".into()); }).unwrap();
        let held = diagnostics::LockGuard::acquire(
            store.lock_file().unwrap(), diagnostics::Operation::Write, diagnostics::Mode::Exclusive,
        ).unwrap();
        assert_eq!(store.try_with_state(|_| -> () { panic!("busy write ran") }).unwrap(), None);
        assert_eq!(store.try_inspect(|_| -> () { panic!("busy read ran") }).unwrap(), None);
        assert_eq!(store.try_has_session_lease("cutex.fixture").unwrap(), None);
        drop(held);
        assert_eq!(store.try_inspect(|state| state.owner_offline.contains("cutex.fixture")).unwrap(), Some(true));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn runtime_start_controls_require_verified_pause_and_stop_rows() {
        let (store, dir) = temp_store("runtime-start-controls");
        assert_eq!(store.try_runtime_start_controls(TARGET, |state| {
            state.owner_offline.contains(TARGET)
        }).unwrap(), Some(false));
        assert!(!dir.exists(), "the empty-house check must stay read-only");

        std::fs::create_dir_all(&dir).unwrap();
        let mut legacy = AskState::default();
        legacy.owner_offline.insert(TARGET.into());
        crate::asks::control::owner_pause(&mut legacy, TARGET, Utc::now());
        crate::asks::agent_pause::pause(&mut legacy, TARGET, "owner", None, Utc::now());
        std::fs::write(store.state_path(), serde_json::to_vec(&legacy).unwrap()).unwrap();
        assert_eq!(store.try_runtime_start_controls(TARGET, |_| {
            panic!("an unmigrated AskStore cannot authorize a start")
        }).unwrap(), None::<()>);
        assert!(!store.database_path().exists());

        store.prepare_runtime_start_controls().unwrap();
        assert_eq!(store.try_runtime_start_controls(TARGET, |state| {
            (state.owner_offline.contains(TARGET),
             state.pauses.contains_key(TARGET),
             state.presence[TARGET].agent_pause.is_some())
        }).unwrap(), Some((true, true, true)));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn readonly_history_does_not_create_absent_store_or_migrate_legacy_json() {
        let (store, dir) = temp_store("readonly-history");
        assert!(store.readonly_history_snapshot().unwrap().asks.is_empty());
        assert!(!dir.exists());
        std::fs::create_dir_all(&dir).unwrap();
        let mut state = AskState::default();
        state.create_ask(new_ask("readonly", "legacy"), Utc::now()).unwrap();
        let bytes = serde_json::to_vec(&state).unwrap();
        std::fs::write(store.state_path(), &bytes).unwrap();
        for _ in 0..2 { assert_eq!(store.readonly_history_snapshot().unwrap(), state); }
        assert_eq!(std::fs::read(store.state_path()).unwrap(), bytes);
        assert!(!store.database_path().exists());
        assert!(!dir.join("asks-v1.lock").exists());
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 1);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn readonly_history_keeps_sqlite_generation_notices_and_cold_rows() {
        let (store, dir) = temp_store("readonly-history-sqlite");
        let old = parse_time("2026-10-01T00:00:00Z").unwrap();
        let cutoff = parse_time("2026-10-30T00:00:00Z").unwrap();
        let id = store.with_state(|state| {
            let (ask, _) = state.create_ask(new_ask("readonly-sqlite", "history"), old).unwrap();
            state.update_ask(&ask.ask_id, old, |ask| {
                ask.closed = Some(CloseOutcome::Abandoned);
                ask.execution = ExecutionState::Cancelled;
                ask.closed_at = Some(now_rfc3339(old));
            });
            state.notices.clear();
            ask.ask_id
        }).unwrap();
        store.with_state(|state| {for item in state.deliveries.values_mut() {
            item.state=DeliveryState::Acknowledged;item.settled_by=Some("read".into());
        }}).unwrap();
        assert_eq!(store.archive_before(Some(cutoff), cutoff).unwrap().asks, 1);
        let before = crate::management::v2::hot_store::verified_rows(&store.database_path(), "asks").unwrap().unwrap();
        let first = store.readonly_history_snapshot().unwrap();
        assert!(first.asks.contains_key(&id));
        assert_eq!(store.readonly_history_snapshot().unwrap(), first);
        let after = crate::management::v2::hot_store::verified_rows(&store.database_path(), "asks").unwrap().unwrap();
        assert_eq!(before.generation, after.generation);
        assert_eq!(before.rows, after.rows);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn readonly_history_corrupt_legacy_fails_without_repair() {
        let (store, dir) = temp_store("readonly-history-corrupt");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(store.state_path(), b"{broken").unwrap();
        assert!(store.readonly_history_snapshot().is_err());
        assert_eq!(std::fs::read(store.state_path()).unwrap(), b"{broken");
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 1);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn readonly_history_refuses_unverified_sqlite_instead_of_reimporting_json() {
        let (store, dir) = temp_store("readonly-history-unverified");
        store.with_state(|state| { state.create_ask(new_ask("unverified", "ask"), Utc::now()).unwrap(); }).unwrap();
        let database = store.database_path();
        let db = rusqlite::Connection::open(&database).unwrap();
        db.execute("UPDATE hot_store_meta SET verified=0 WHERE store='asks'", []).unwrap();
        let legacy = serde_json::to_vec(&AskState::default()).unwrap();
        std::fs::write(store.state_path(), &legacy).unwrap();
        assert!(store.readonly_history_snapshot().is_err());
        super::super::archive::configure_cutoff(&database, Utc::now()).unwrap();
        assert!(store.readonly_history_snapshot().is_err(), "archive policy cannot bypass unverified hot rows");
        let verified: i64 = db.query_row("SELECT verified FROM hot_store_meta WHERE store='asks'", [], |row| row.get(0)).unwrap();
        assert_eq!(verified, 0);
        assert_eq!(std::fs::read(store.state_path()).unwrap(), legacy);
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn new_ask_lineage_notice_is_minimal_routed_and_not_repeated_on_replay() {
        let mut state = AskState::default();
        let now = Utc::now();
        let (ask, created) = state.create_ask(new_ask("lineage-notice", "synthetic"), now).unwrap();
        assert!(created);
        let notices: Vec<_> = state.notices.iter().filter(|notice| notice.method == "cutex/delegation/lineageChanged").collect();
        assert_eq!(notices.len(), 1);
        assert_eq!(notices[0].params, json!({"projectId":ask.project_id,"resourceId":ask.ask_id,"revision":state.lineage.revision}));
        assert_eq!(notices[0].sessions.iter().collect::<std::collections::BTreeSet<_>>(),
            AskState::ask_sessions(&ask).iter().collect::<std::collections::BTreeSet<_>>());
        assert_eq!(notices[0].params.as_object().unwrap().len(), 3);
        let revision = state.lineage.revision;
        let (replayed, created) = state.create_ask(new_ask("lineage-notice", "synthetic"), now).unwrap();
        assert!(!created);
        assert_eq!(replayed.ask_id, ask.ask_id);
        assert_eq!(state.lineage.revision, revision);
        assert_eq!(state.notices.iter().filter(|notice| notice.method == "cutex/delegation/lineageChanged").count(), 1);
    }

    include!("project_delegation_history_tests.rs");

    pub const REQUESTER: &str = "cutex.00000000-0000-0000-0000-0000000000a1";
    pub const TARGET: &str = "cutex.00000000-0000-0000-0000-0000000000b1";

    /// The admission path opens the default roster independently of the
    /// AskStore. Scope that authority fence to this test's private directory
    /// without modifying process-wide HOME or skipping the real file lock.
    pub fn private_authority(dir: &std::path::Path) -> impl Drop {
        use crate::config::instance::{scoped_test_selection, Selection};
        scoped_test_selection(Selection::Custom(dir.join("instance")))
    }

    /// Run the case with its own AskState cache and refresh lock. The libtest
    /// workers still run these cases in parallel, and each child uses the real
    /// cache and nonblocking gate shared by its own threads.
    pub fn run_with_private_hot_cache() -> bool {
        let test = std::thread::current();
        let name = test.name().expect("expected a named libtest thread");
        crate::test_support::test_runs_in_private_home(name)
    }

    pub fn temp_store(label: &str) -> (AskStore, PathBuf) {
        let dir = std::env::temp_dir().join(format!("cutex-asks-{label}-{}", uuid::Uuid::new_v4().simple()));
        (AskStore::at(&dir), dir)
    }

    pub fn body(text: &str) -> AskBody {
        AskBody {
            text: text.into(),
            text_artifact: None,
            text_bytes: text.len(),
            text_sha256: crate::asks::sha256_hex(text.as_bytes()),
            attachments: Vec::new(),
        }
    }

    pub fn new_ask(action_id: &str, text: &str) -> NewAsk {
        NewAsk {
            owner_project: None,
            ask_id: None,
            action_id: action_id.into(),
            requester: Requester::Agent { cutex_session_id: REQUESTER.into(), name: Some("Eva".into()) },
            target_cutex_session_id: TARGET.into(),
            target_name: Some("Kimi".into()),
            project_id: Some("alpha".into()),
            body: body(text),
            title: None,
            options: AskOptions::default(),
            follow_up_of: None,
            parent_ask: None,
            gate: None,
        }
    }

    fn mixed_peer_state() -> AskState {
        use crate::peers::model as peer;
        let mut state = AskState::default();
        let (mut ask, _) = state.create_ask(new_ask("peer-equality", "hello"), Utc::now()).unwrap();
        let request = peer::Create {
            mention_grant_id: None,
            assistant_member: None,
            requester: peer::Requester { cutex_session_id: REQUESTER.into(), name: Some("Worker Name".into()), caps: Default::default() },
            target: TARGET.into(), title: "hello".into(), text: "hello".into(),
            options: ask.options.clone(), hops: 0, request_sha256: String::new(),
        };
        ask.ask_id = "peer-outbound".into();
        ask.remote = Some(peer::Remote {
            peer_id: "peer-fixture".into(), label: "Fixture".into(), target_name: "worker".into(),
            request: request.clone(), remote_state: None, late_answer: None,
            sync: peer::Sync {
                local_terminal: false, reconcile_at: None, interrupt_reason: None,
                state: "queued".into(), last_remote_revision: 0, pending_ops: vec![],
                last_error: Some("temporary failure".into()), next_attempt_at: None,
                last_received_at: now_rfc3339(Utc::now()), failures: 0, accepted: false, admitted: false, rate_limit: None,
            },
        });
        state.asks.insert(ask.ask_id.clone(), ask.clone().into());
        ask.ask_id = "peer-inbound".into();
        ask.remote = None;
        ask.peer_inbound = Some(peer::Inbound {
            hourly_exempt: false,
            dead_letters: vec![], queued_at: None, result_undeliverable: false,
            delivery_stopped: false, last_error: Some("temporary failure".into()),
            request, peer_deliveries: vec![peer::Event {
                event_id: "peer-event".into(), ask_id: ask.ask_id.clone(), revision: 1,
                snapshot: peer::Snapshot {
                    ask_id: ask.ask_id.clone(), revision: 1, execution: ExecutionState::Queued,
                    hold: None, closed: None, review: None, answer: None, text: None,
                    interrupt_reason: None, last_error: Some("temporary failure".into()), remote_state: None,
                },
            }], received_ops: vec![], next_attempt_at: None, failures: 0,
        });
        state.asks.insert(ask.ask_id.clone(), ask.into());
        state.notices.clear();
        state
    }

    #[test]
    fn stall_shadow_retains_revocation_across_reload_and_cannot_extend_expiry() {
        use crate::asks::continuation::{stall, STALL_WAKES};
        let mut state = mixed_peer_state();
        let id = "peer-outbound";
        let now = Utc::now();
        let notice = stall::StallNotice {
            budget_epoch: 1, revision: 8, paused_at: now,
            last_progress_at: Some(now - chrono::Duration::minutes(10)), empty_wakes: STALL_WAKES,
        };
        assert!(!stall::receive(&mut state, "peer-inbound", Some(notice.clone()), now));
        let fact = stall::ProgressEvidence::Steps { done: 3, total: 7 };
        assert!(stall::receive_with_progress(&mut state, id, Some(notice.clone()), now, None, Some(fact)));
        let persisted = serde_json::to_vec(&state).unwrap();
        assert!(stall::receive(&mut state, id, Some(notice.clone()), now));
        assert!(stall::receive_with_progress(&mut state, id, Some(notice.clone()), now, None,
            Some(stall::ProgressEvidence::NativeDiff)));
        assert_eq!(serde_json::to_vec(&state).unwrap(), persisted);
        let mut state: AskState = serde_json::from_slice(&persisted).unwrap();
        let key = state.asks[id].bounded_continuation.stall_delivery_id.clone().unwrap();
        assert!(stall::authorized(&state, &state.deliveries[&key]));
        let text = stall::prompt(&state.asks[id], now).unwrap();
        assert!(text.contains("advanced to 3 of 7") && text.contains("600s before the pause"));
        assert!(text.contains("This host cannot authorize") && text.contains("handler host"));
        assert!(text.contains("delegation_routing(operation=\"read\"") && text.contains("resume_continuation"));
        assert!(text.contains("allowedActions.approve=true") && text.contains("expected_epoch=card.authorityEpoch"));
        assert!(text.contains("<handler project ID>") && text.contains("<handler host name>"));
        assert!(!text.contains("alpha") && !text.contains("peer-fixture") && !text.contains("delegation_resume("));
        assert!(stall::receive(&mut state, id, None, now));
        let mut state: AskState = serde_json::from_slice(&serde_json::to_vec(&state).unwrap()).unwrap();
        assert!(!stall::receive(&mut state, id, Some(notice.clone()), now));
        assert!(stall::current(&state.asks[id]).is_none());
        assert!(!stall::authorized(&state, &state.deliveries[&key]));
        let before = now - chrono::Duration::minutes(2);
        let next = stall::StallNotice { budget_epoch: 2, paused_at: before, ..notice };
        assert!(stall::receive_until(&mut state, id, Some(next.clone()), before,
            Some(before + chrono::Duration::minutes(1))));
        let key = state.asks[id].bounded_continuation.stall_delivery_id.clone().unwrap();
        assert!(!stall::authorized(&state, &state.deliveries[&key]));
        assert!(stall::prompt(&state.asks[id], now).unwrap().contains("progress type is unknown"));
        assert_eq!(stall::notification(&state, &state.asks[id]).unwrap()["state"], "blocked");
        assert!(stall::receive_until(&mut state, id, Some(next), now,
            Some(now + chrono::Duration::minutes(5))));
        assert!(!stall::authorized(&state, &state.deliveries[&key]));
        assert_eq!(state.deliveries.values().filter(|d| stall::is_stall(d)).count(), 2);
    }

    fn assert_persisted_comparison(before: &AskState, after: &AskState, expected: bool) {
        // Preserve the previous mutation guard, including structurally equal
        // values, and independently compare its whole-document result.
        let legacy_equal = before == after || serde_json::to_vec(before).unwrap() == serde_json::to_vec(after).unwrap();
        assert_eq!(legacy_equal, expected);
        assert_eq!(persisted_state_equal(before, after).unwrap(), expected);
        assert_eq!(persisted_state_equal(after, before).unwrap(), expected);
    }

    #[test]
    fn persisted_equality_preserves_peer_normalization_and_real_changes() {
        let before = mixed_peer_state();
        assert_persisted_comparison(&before, &before, true);
        let mut normalized = before.clone();
        let remote = normalized.asks.get_mut("peer-outbound").unwrap().remote.as_mut().unwrap();
        remote.sync.last_error = Some("  temporary\n failure\t".into());
        remote.request.requester.name = Some(" Worker\nName ".into());
        let inbound = normalized.asks.get_mut("peer-inbound").unwrap().peer_inbound.as_mut().unwrap();
        inbound.last_error = Some("temporary\r\n failure".into());
        inbound.peer_deliveries[0].snapshot.last_error = Some("temporary\t failure".into());
        assert_persisted_comparison(&before, &normalized, true);
        let mut real_peer_change = normalized.clone();
        real_peer_change.asks.get_mut("peer-outbound").unwrap().remote.as_mut().unwrap().sync.accepted = true;
        assert_persisted_comparison(&before, &real_peer_change, false);
        let mut local_change = normalized.clone();
        let local = local_change.asks.iter().find(|(_, ask)| ask.remote.is_none() && ask.peer_inbound.is_none()).unwrap().0.clone();
        local_change.asks.get_mut(&local).unwrap().title.push('!');
        assert_persisted_comparison(&before, &local_change, false);
        let mut non_ask_change = normalized;
        non_ask_change.presence.insert(TARGET.into(), Presence { online: true, ..Default::default() });
        assert_persisted_comparison(&before, &non_ask_change, false);
        let mut removed_peer = before.clone();
        removed_peer.asks.get_mut("peer-outbound").unwrap().remote = None;
        assert_persisted_comparison(&before, &removed_peer, false);
        let mut replaced_key = before.clone();
        let ask = replaced_key.asks.remove("peer-outbound").unwrap();
        replaced_key.asks.insert("replacement".into(), ask);
        assert_persisted_comparison(&before, &replaced_key, false);
    }

    #[test]
    fn persisted_equality_write_preserves_peer_noop_bytes_and_persists_local_changes() {
        let (store, dir) = temp_store("mixed-peer-equality");
        store.with_state(|state| *state = mixed_peer_state()).unwrap();
        let database = store.database_path();
        let generation = crate::management::v2::hot_store::generation(&database, "asks").unwrap();
        let revision = store.snapshot().unwrap().revision;
        store.with_state(|state| {
            state.asks.get_mut("peer-outbound").unwrap().remote.as_mut().unwrap().sync.last_error = Some(" temporary\n failure ".into());
        }).unwrap();
        assert_eq!(crate::management::v2::hot_store::generation(&database, "asks").unwrap(), generation);
        store.with_state(|state| { state.wait_cancel.insert(TARGET.into(), 1); }).unwrap();
        let after = store.snapshot().unwrap();
        assert_eq!(after.revision, revision + 1);
        assert_eq!(after.wait_cancel[TARGET], 1);
        assert_eq!(after.asks["peer-outbound"].remote.as_ref().unwrap().sync.last_error.as_deref(), Some("temporary failure"));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    #[ignore = "private synthetic 14 MB mixed-peer comparison benchmark"]
    fn benchmark_persisted_equality_mixed_peer_history() {
        let mut before = mixed_peer_state();
        let payload = "synthetic history ".repeat(850);
        for i in 0..1000 {
            before.actions.insert(format!("action-{i}"), ActionRecord {
                tool: "fixture".into(), request_sha256: "digest".into(),
                result: Some(json!({"history": payload})), at: "2026-10-13T00:00:00Z".into(),
            });
        }
        let bytes = serde_json::to_vec(&before).unwrap().len();
        assert!(bytes >= 14_000_000);
        let mut real_change = before.clone();
        let local = real_change.asks.iter().find(|(_, ask)| ask.remote.is_none() && ask.peer_inbound.is_none()).unwrap().0.clone();
        real_change.asks.get_mut(&local).unwrap().title.push('!');
        let mut normalized_noop = before.clone();
        normalized_noop.asks.get_mut("peer-outbound").unwrap().remote.as_mut().unwrap().sync.last_error = Some(" temporary\n failure ".into());
        for (label, after) in [("real-local-change", &real_change), ("peer-normalization-noop", &normalized_noop), ("unchanged", &before)] {
            let rounds = 20;
            let start = std::time::Instant::now();
            for _ in 0..rounds {
                std::hint::black_box(before != *after && serde_json::to_vec(&before).unwrap() != serde_json::to_vec(after).unwrap());
            }
            let legacy = start.elapsed();
            let start = std::time::Instant::now();
            for _ in 0..rounds { std::hint::black_box(!persisted_state_equal(&before, after).unwrap()); }
            println!("mixed-peer persisted comparison: bytes={bytes} case={label} rounds={rounds} legacy_ms={:.3} record_ms={:.3}", legacy.as_secs_f64() * 1000.0, start.elapsed().as_secs_f64() * 1000.0);
        }
    }

    #[test]
    fn create_is_idempotent_on_action_id_and_bounded_per_target() {
        let mut state = AskState::default();
        let now = Utc::now();
        let (first, created) = state.create_ask(new_ask("a1", "Review the parser"), now).unwrap();
        assert!(created);
        assert_eq!(first.execution, ExecutionState::Queued);
        assert_eq!(first.title, "Review the parser");
        let (again, created) = state.create_ask(new_ask("a1", "Review the parser"), now).unwrap();
        assert!(!created);
        assert_eq!(again.ask_id, first.ask_id);
        let conflict = state.create_ask(new_ask("a1", "Something else"), now).unwrap_err();
        assert_eq!(conflict.code, "idempotency_conflict");
        for index in 1..crate::asks::MAX_QUEUED_PER_TARGET {
            state.create_ask(new_ask(&format!("b{index}"), "x"), now).unwrap();
        }
        let overloaded = state.create_ask(new_ask("overflow", "x"), now).unwrap_err();
        assert_eq!(overloaded.code, "target_overloaded");
        assert_eq!(overloaded.to_json()["status"], "no_write");
        let second = state.find_by_action(&new_ask("b1", "x").requester, "b1").unwrap().clone();
        assert_eq!(queue_position(&state, &second), Some(2));
        assert_eq!(state.notices.iter().filter(|notice| notice.method == "cutex/ask/created").count(), 50);
    }

    #[test]
    fn gated_agent_asks_wait_for_review_and_owner_asks_never_do() {
        let mut state = AskState::default();
        let now = Utc::now();
        let mut gated = new_ask("g", "do it");
        gated.gate = Some(GateRecord {
            required: true,
            differences: vec![],
            snapshot_sha256: "s".into(),
            inputs: Value::Null,
            approval_id: None,
            admitted_with_approval: false,
            stale_reason: None,
        });
        assert_eq!(state.create_ask(gated.clone(), now).unwrap().0.execution, ExecutionState::PendingReview);
        let mut owner = gated;
        owner.action_id = "o".into();
        owner.requester = Requester::Owner;
        assert_eq!(state.create_ask(owner, now).unwrap().0.execution, ExecutionState::Queued);
    }

    #[test]
    fn follow_up_requests_changes_on_a_review_ask() {
        let mut state = AskState::default();
        let now = Utc::now();
        let (ask, _) = state.create_ask(new_ask("r", "draft"), now).unwrap();
        state.update_ask(&ask.ask_id, now, |ask| {
            ask.execution = ExecutionState::Answered;
            ask.review = Some(ReviewState::AwaitingAcceptance);
        });
        let mut follow = new_ask("f", "again, with tests");
        follow.follow_up_of = Some(ask.ask_id.clone());
        state.create_ask(follow, now).unwrap();
        assert_eq!(state.asks[&ask.ask_id].review, Some(ReviewState::ChangesRequested));
        let mut stray = new_ask("s", "x");
        stray.follow_up_of = Some("ask-missing".into());
        assert_eq!(state.create_ask(stray, now).unwrap_err().code, "ask_not_found");
    }

    #[test]
    fn actions_replay_conflict_and_release() {
        let mut state = AskState::default();
        let now = Utc::now();
        assert_eq!(state.begin_action("me", "x", "agent_tell", "d1", now), ActionLookup::New);
        assert_eq!(state.begin_action("me", "x", "agent_tell", "d1", now), ActionLookup::InFlight);
        assert_eq!(state.begin_action("me", "x", "agent_tell", "d2", now), ActionLookup::Conflict);
        state.finish_action("me", "x", &json!({"ok": true}));
        assert_eq!(state.begin_action("me", "x", "agent_tell", "d1", now), ActionLookup::Replay(json!({"ok": true})));
        assert_eq!(state.begin_action("other", "x", "agent_tell", "d2", now), ActionLookup::New);
        state.release_action("other", "x");
        assert_eq!(state.begin_action("other", "x", "agent_tell", "d3", now), ActionLookup::New);
    }

    #[test]
    fn update_emits_state_and_close_notices_and_prune_drops_old_closed_asks() {
        let mut state = AskState::default();
        let now = Utc::now();
        let (ask, _) = state.create_ask(new_ask("p", "x"), now).unwrap();
        state.notices.clear();
        state.update_ask(&ask.ask_id, now, |ask| ask.activity_noop());
        assert!(state.notices.is_empty());
        state.update_ask(&ask.ask_id, now, |ask| {
            ask.execution = ExecutionState::Cancelled;
            ask.closed = Some(CloseOutcome::Cancelled);
            ask.closed_at = Some(now_rfc3339(now - chrono::Duration::days(31)));
        });
        let methods: Vec<&str> = state.notices.iter().map(|notice| notice.method.as_str()).collect();
        assert_eq!(methods, ["cutex/ask/stateChanged", "cutex/ask/closed"]);
        assert_eq!(state.asks[&ask.ask_id].revision, 2);
        state.prune(now);
        assert!(state.asks.is_empty());
    }

    impl AskRecord {
        fn activity_noop(&mut self) {}
    }

    #[test]
    fn artifacts_are_content_addressed_and_access_controlled() {
        let (store, dir) = temp_store("artifacts");
        let now = Utc::now();
        let id = store.put_artifact(b"long brief", "text/plain", &[REQUESTER.into()], None, now).unwrap();
        assert_eq!(id, store.put_artifact(b"long brief", "text/plain", &[], None, now).unwrap());
        assert_eq!(store.read_artifact(&id, Some(REQUESTER)).unwrap().unwrap().1, b"long brief");
        assert!(store.read_artifact(&id, Some(TARGET)).unwrap().is_none());
        assert!(store.read_artifact(&id, None).unwrap().is_some());
        // Attached to an ask, the target may read it.
        let mut ask = new_ask("att", "see attachment");
        ask.body.attachments = vec![id.clone()];
        store.with_state(|state| state.create_ask(ask, now).unwrap()).unwrap();
        assert!(store.read_artifact(&id, Some(TARGET)).unwrap().is_some());
        assert!(store.read_artifact("art-zz", None).unwrap().is_none());
        let revision = store.snapshot().unwrap().revision;
        assert!(revision >= 2);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn cached_reads_follow_writes_from_this_and_other_writers() {
        let (store, dir) = temp_store("read-cache");
        let now = Utc::now();
        store.with_state(|state| state.create_ask(new_ask("one", "first"), now).unwrap()).unwrap();
        let first = store.snapshot().unwrap();
        assert_eq!(first.asks.len(), 1);
        assert_eq!(store.snapshot().unwrap(), first, "unchanged file reads the same state");
        // A no-op mutation does not save (revision unchanged).
        store.with_state(|_| ()).unwrap();
        assert_eq!(store.snapshot().unwrap().revision, first.revision);
        // Another store handle / process advances the SQLite generation.
        let other = AskStore::at(&dir);
        other.with_state(|state| state.create_ask(new_ask("two", "second"), now).unwrap()).unwrap();
        let second = store.snapshot().unwrap();
        assert_eq!(second.asks.len(), 2);
        assert_eq!(second.revision, first.revision + 1);
        let third_writer = AskStore::at(&dir);
        third_writer.with_state(|state| { state.wait_cancel.insert("external".into(), 10); }).unwrap();
        assert_eq!(store.snapshot().unwrap().revision, second.revision + 1);
        assert_eq!(store.snapshot().unwrap().wait_cancel["external"], 10);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn legacy_json_migrates_once_and_offline_export_contains_latest_state() {
        let (store, dir) = temp_store("legacy-migrate-export");
        std::fs::create_dir_all(&dir).unwrap();
        let mut legacy = AskState::default();
        legacy.create_ask(new_ask("legacy", "before migration"), Utc::now()).unwrap();
        legacy.notices.clear();
        let backup = serde_json::to_vec_pretty(&legacy).unwrap();
        std::fs::write(dir.join("asks-v1.json"), &backup).unwrap();

        let loaded = store.snapshot().unwrap();
        assert_eq!(loaded.asks.len(), 1);
        assert_eq!(std::fs::read(dir.join("asks-v1.json")).unwrap(), backup);
        store.with_state(|state| { state.wait_cancel.insert(TARGET.into(), 7); }).unwrap();
        // Hot writes do not rewrite the rollback backup.
        assert_eq!(std::fs::read(dir.join("asks-v1.json")).unwrap(), backup);
        store.export_legacy_json().unwrap();
        assert_eq!(
            crate::management::v2::hot_store::generation(&store.database_path(), "asks").unwrap(),
            None,
            "rollback handoff makes the old JSON authoritative",
        );
        let mut exported: AskState = serde_json::from_slice(&std::fs::read(dir.join("asks-v1.json")).unwrap()).unwrap();
        assert_eq!(exported.wait_cancel[TARGET], 7);
        exported.wait_cancel.insert(TARGET.into(), 9);
        crate::config::atomic::write_private_pretty_json_atomic(
            &dir.join("asks-v1.json"),
            &exported,
            "simulated r256 ask write",
        )
        .unwrap();
        assert_eq!(AskStore::at(&dir).snapshot().unwrap().wait_cancel[TARGET], 9);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn corrupt_legacy_json_fails_closed_without_verified_sqlite_store() {
        let (store, dir) = temp_store("legacy-corrupt");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("asks-v1.json"), b"{\"asks\":").unwrap();
        assert!(store.snapshot().unwrap_err().to_string().contains("ask store is corrupt"));
        assert_eq!(
            crate::management::v2::hot_store::generation(&store.database_path(), "asks").unwrap(),
            None,
        );
        assert_eq!(std::fs::read(dir.join("asks-v1.json")).unwrap(), b"{\"asks\":");
        std::fs::remove_dir_all(dir).unwrap();
    }
    /// Synthetic large-store CPU/lock-work comparison. Run explicitly; no
    /// model, live daemon or owner data. Timings are observations, not CI gates.
    #[test]
    #[ignore]
    fn benchmark_large_store_send_probes() {
        eprintln!("items,json_bytes,legacy_agent_list_us,sqlite_agent_list_us,legacy_mutation_ms,sqlite_mutation_ms");
        for items in [1_000, 10_000] {
            let (mut store, dir) = temp_store(&format!("large-send-probes-{items}"));
            store.cache_generation = true;
            let mut baseline = AskState::default();
            for index in 0..items {
                baseline.actions.insert(format!("synthetic-{index}"), ActionRecord {
                    tool: "synthetic".into(),
                    request_sha256: "fixture".into(),
                    result: Some(json!({"text": "x".repeat(4_000)})),
                    at: "fixture".into(),
                });
            }
            store.with_state(|state| *state = baseline.clone()).unwrap();
            let legacy = dir.join("legacy-benchmark.json");
            let initial = serde_json::to_vec_pretty(&baseline).unwrap();
            std::fs::write(&legacy, &initial).unwrap();

            let started = std::time::Instant::now();
            for _ in 0..100 {
                assert!(crate::platform::file_stamp::FileStamp::of(&legacy).is_some());
            }
            let legacy_list_us = started.elapsed().as_micros();
            let started = std::time::Instant::now();
            for _ in 0..100 {
                assert!(!store.inspect(|state| state.pauses.contains_key("probe")).unwrap());
            }
            let sqlite_list_us = started.elapsed().as_micros();

            let mut legacy_state = baseline;
            let started = std::time::Instant::now();
            for index in 0..3 {
                legacy_state.actions.get_mut("synthetic-0").unwrap().at = format!("legacy-{index}");
                crate::config::atomic::write_private_pretty_json_atomic(
                    &legacy,
                    &legacy_state,
                    "legacy whole-store benchmark",
                )
                .unwrap();
            }
            let legacy_mutation_ms = started.elapsed().as_millis();
            let started = std::time::Instant::now();
            for index in 0..3 {
                store.with_state(|state| {
                    state.actions.get_mut("synthetic-0").unwrap().at = format!("sqlite-{index}");
                }).unwrap();
            }
            let sqlite_mutation_ms = started.elapsed().as_millis();
            eprintln!(
                "{items},{},{legacy_list_us},{sqlite_list_us},{legacy_mutation_ms},{sqlite_mutation_ms}",
                initial.len()
            );
            crate::management::v2::hot_store::clear_cached_generation();
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

}

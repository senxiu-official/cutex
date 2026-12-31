//! Evidence about foreground execution on one observer connection. A turn
//! identity is for routing and is not evidence of generation or tool activity.
use super::manager::AppServerManagedRuntimeStatus;
use serde::Serialize;
use serde_json::Value;
use std::collections::BTreeSet;
use std::time::{Duration, Instant};

// Presentation only. Never extends work evidence, a lease, or permission to stop.
const LEGACY_WORKING_GAP: Duration = super::turn_stall::STALL_AFTER;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum WorkState {
    Generating,
    ToolExecuting,
    Held,
    Idle,
    #[default]
    Unknown,
}

impl WorkState {
    pub fn busy(self) -> bool {
        matches!(self, Self::Generating | Self::ToolExecuting)
    }
}

pub(crate) fn thread_kind(value: &Value) -> Option<&str> {
    value.as_str().or_else(|| value.get("type")?.as_str())
}

fn id(value: &Value) -> Option<&str> {
    value
        .as_str()
        .filter(|id| !id.trim().is_empty() && id.len() <= 256)
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WorkEvidence {
    // Changed by authoritative turn observations even when an id is reused.
    pub(super) revision: u64,
    idle: bool,
    observed_start: bool,
    // A live, bound inProgress observation preserves attention on reconnect.
    // It cannot prove we saw all tools from the start of the turn.
    recovered_turn: bool,
    incomplete: bool,
    model: Option<Instant>,
    gap_since: Option<Instant>,
    // Display only. A locally observed turn may be waiting for its first
    // increment, or for output after a tool that supplied no execution proof.
    legacy_wait: Option<Instant>,
    tools: BTreeSet<String>,
    // A command can be announced before a process exists. Such an item
    // must not be displayed as executing or certify a parallel held stop.
    pending: BTreeSet<String>,
    // Bounded subset of pending. Never used by work_state or short_work_gap.
    legacy_pending: BTreeSet<String>,
    waiting: Option<String>,
    last_end: Option<String>,
}

impl WorkEvidence {
    /// Initial execution evidence from this connection's own start/resume response.
    pub fn bootstrap(response: &Value) -> Self {
        Self {
            idle: matches!(
                thread_kind(&response["thread"]["status"]),
                Some("idle" | "notLoaded")
            ),
            ..Self::default()
        }
    }

    pub(super) fn begin(&mut self, observed_start: bool) {
        *self = Self {
            revision: self.revision.wrapping_add(1),
            observed_start,
            legacy_wait: observed_start.then(Instant::now),
            last_end: self.last_end.take(),
            ..Self::default()
        };
    }

    pub(super) fn confirm_recovery(&mut self) {
        self.recovered_turn = true;
    }

    pub(super) fn confirm_start(&mut self) {
        if !self.observed_start
            && !self.recovered_turn
            && self.model.is_none()
            && self.tools.is_empty()
            && self.pending.is_empty()
            && self.waiting.is_none()
        {
            self.legacy_wait = Some(Instant::now());
        }
        self.observed_start = true;
        self.changed();
    }

    pub(super) fn ended(&self, turn: &str) -> bool {
        self.last_end.as_deref() == Some(turn)
    }

    pub(super) fn finish(&mut self, turn: Option<&str>, idle: bool) {
        *self = Self {
            revision: self.revision.wrapping_add(1),
            idle,
            last_end: turn.map(str::to_owned).or_else(|| self.last_end.take()),
            ..Self::default()
        };
    }

    fn recent_gap(&self, now: Instant) -> bool {
        self.gap_since
            .is_some_and(|at| now.saturating_duration_since(at) < LEGACY_WORKING_GAP)
    }

    fn legacy_display_at(&self, now: Instant) -> bool {
        if self.waiting.is_some() || self.incomplete {
            return false;
        }
        if !self.pending.is_empty() {
            return self.legacy_pending.len() == self.pending.len();
        }
        self.recent_gap(now)
            || self
                .legacy_wait
                .is_some_and(|at| now.saturating_duration_since(at) < LEGACY_WORKING_GAP)
    }

    pub(super) fn changed(&mut self) {
        self.idle = false;
        self.revision = self.revision.wrapping_add(1);
    }

    fn gate(&mut self, thread: &str, turn: &str, p: &Value) {
        self.waiting = None;
        self.legacy_wait = None;
        self.gap_since = None;
        if p["held"] != true {
            return;
        }
        self.legacy_pending.clear();
        let Some(rows) = p["waiting"].as_array() else {
            return;
        };
        if rows.len() > crate::asks::agent_pause::MAX_HELD
            || p.get("waitingCount")
                .is_some_and(|n| n.as_u64() != Some(rows.len() as u64))
        {
            return;
        }
        self.waiting = rows.iter().find_map(|row| {
            if row["turnId"] != turn
                || !row["agentId"].is_null()
                || (!row["threadId"].is_null() && row["threadId"] != thread)
                || id(&row["tool"]).is_none()
            {
                return None;
            }
            id(&row["callId"]).map(str::to_owned)
        });
        // Do not clear concurrent model or tool activity when one call is held.
    }

    pub(super) fn observe(&mut self, thread: &str, turn: &str, method: &str, p: &Value) {
        if p["threadId"] != thread || !p["agentId"].is_null() {
            return;
        }
        if matches!(
            method,
            "thread/toolGate/changed" | "claude/toolGate/changed"
        ) {
            self.gate(thread, turn, p);
            return;
        }
        if p["turnId"] != turn {
            return;
        }
        let item = &p["item"];
        match method {
            "item/agentMessage/delta"
            | "item/reasoning/textDelta"
            | "item/reasoning/summaryTextDelta"
            | "item/plan/delta" => {
                if p["delta"].as_str().is_some_and(|s| !s.is_empty()) {
                    self.legacy_wait = None;
                    self.gap_since = None;
                    self.model = Some(Instant::now());
                    self.waiting = None;
                }
            }
            "item/started"
            | "item/completed"
            | "item/commandExecution/outputDelta"
            | "item/mcpToolCall/progress" => {
                let kind = item["type"].as_str().unwrap_or_default();
                if matches!(kind, "agentMessage" | "reasoning" | "plan") {
                    if method == "item/completed" {
                        if self
                            .model
                            .take()
                            .is_some_and(|at| at.elapsed() < super::turn_stall::STALL_AFTER)
                        {
                            self.gap_since = Some(Instant::now());
                        }
                    }
                    return;
                }
                let progress = !matches!(method, "item/started" | "item/completed");
                if !progress
                    && !matches!(
                        kind,
                        "commandExecution"
                            | "mcpToolCall"
                            | "dynamicToolCall"
                            | "fileChange"
                            | "webSearch"
                            | "imageGeneration"
                    )
                {
                    return;
                }
                let Some(call) = id(if progress { &p["itemId"] } else { &item["id"] }) else {
                    self.incomplete = true;
                    return;
                };
                if method == "item/completed" {
                    if self.tools.remove(call) && self.tools.is_empty() {
                        self.gap_since = Some(Instant::now());
                    }
                    self.pending.remove(call);
                    if self.legacy_pending.remove(call)
                        && self.pending.is_empty()
                        && self.tools.is_empty()
                        && self.waiting.is_none()
                    {
                        self.legacy_wait = Some(Instant::now());
                    }
                    return;
                }
                self.legacy_wait = None;
                self.gap_since = None;
                // Claude publishes input waits and Agent/Task transcript cards as
                // in-progress dynamic calls. Retain them as unresolved so they
                // cannot certify a parallel held stop or count as execution.
                let waiting_card = kind == "dynamicToolCall"
                    && (!item["agentThreadId"].is_null()
                        || (item["namespace"] == "claude"
                            && matches!(
                                item["tool"].as_str(),
                                Some("AskUserQuestion" | "Agent" | "Task")
                            )));
                if waiting_card {
                    self.tools.remove(call);
                }
                let executing = progress
                    || if kind == "commandExecution" {
                        id(&item["processId"]).is_some()
                    } else {
                        !waiting_card && item["status"] == "inProgress"
                    };
                if self.tools.len() + self.pending.len() >= crate::asks::agent_pause::MAX_HELD
                    && !self.pending.contains(call)
                    && !self.tools.contains(call)
                {
                    self.incomplete = true;
                    return;
                }
                if executing {
                    self.pending.remove(call);
                    self.legacy_pending.remove(call);
                    if !self.tools.contains(call) {
                        self.tools.insert(call.to_owned());
                    }
                } else if !self.tools.contains(call) {
                    self.pending.insert(call.to_owned());
                    // Claude's own Agent/Task call can span a child wait.
                    // Preserve the parent display only. A child event, an
                    // owner question or recovery alone cannot start this.
                    if self.observed_start
                        && self.waiting.is_none()
                        && ((kind == "commandExecution"
                            && item["processId"].is_null()
                            && item["status"] == "inProgress")
                            || (kind == "webSearch" && item["status"].is_null())
                            || (kind == "dynamicToolCall"
                                && item["namespace"] == "claude"
                                && matches!(item["tool"].as_str(), Some("Agent" | "Task"))
                                && item["status"] == "inProgress"))
                    {
                        self.legacy_pending.insert(call.to_owned());
                    } else {
                        self.legacy_pending.remove(call);
                    }
                }
            }
            _ => {}
        }
    }
}

impl AppServerManagedRuntimeStatus {
    /// The caller also checks record, generation and thread before projecting.
    /// A reply-only ID has no independent turn observation on this connection.
    pub(crate) fn observed_foreground_turn(&self) -> bool {
        self.connected
            && self.runtime_generation > 0
            && (self.work.observed_start || self.work.recovered_turn)
            && self
                .active_turn_id
                .as_deref()
                .is_some_and(|turn| !turn.is_empty())
    }

    // Only summary.status uses this fallback. Never feed it to work_state,
    // activityStatus, the upgrade kit or a stop/interrupt decision.
    pub(crate) fn legacy_working_gap(&self) -> bool {
        self.observed_foreground_turn() && self.work.legacy_display_at(Instant::now())
    }

    pub(crate) fn short_work_gap(&self) -> bool {
        self.work.pending.is_empty()
            && self.legacy_working_gap()
            && self
                .work
                .gap_since
                .is_some_and(|at| at.elapsed() < Duration::from_secs(10))
    }

    /// The native observer only. Before exposing Held, also verify the
    /// durable pause with work_state_for_pause. Neither result authorizes a stop.
    pub fn work_state(&self) -> WorkState {
        if !self.connected {
            return WorkState::Unknown;
        }
        let evidence = &self.work;
        if self.active_turn_id.is_none() {
            return if evidence.idle {
                WorkState::Idle
            } else {
                WorkState::Unknown
            };
        }
        if !evidence.tools.is_empty() {
            return WorkState::ToolExecuting;
        }
        if let Some(at) = evidence.model {
            return if at.elapsed() < super::turn_stall::STALL_AFTER {
                WorkState::Generating
            } else {
                WorkState::Unknown
            };
        }
        if evidence.observed_start
            && evidence.waiting.is_some()
            && !evidence.incomplete
            && evidence
                .pending
                .iter()
                .all(|call| Some(call) == evidence.waiting.as_ref())
        {
            return WorkState::Held;
        }
        WorkState::Unknown
    }

    pub fn work_state_for_pause(&self, pause: &Value) -> WorkState {
        let state = self.work_state();
        if state != WorkState::Held {
            return state;
        }
        if pause["phase"] == "paused"
            && pause["toolGate"] == true
            && pause["at"] == "toolBoundary"
            && pause["held"].as_array().is_some_and(|rows| {
                rows.iter().any(|row| {
                    row["agentId"].is_null()
                        && id(&row["turnId"]) == self.active_turn_id.as_deref()
                        && id(&row["callId"]) == self.work.waiting.as_deref()
                })
            })
        {
            WorkState::Held
        } else {
            WorkState::Unknown
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn working_grace_requires_execution_and_expires_without_refresh_on_duplicate_end() {
        let mut evidence = WorkEvidence::default();
        evidence.begin(true);
        let item = json!({"threadId":"th","turnId":"t","item":{"type":"agentMessage","id":"i"}});
        evidence.observe("th", "t", "item/completed", &item);
        assert!(evidence.gap_since.is_none());
        evidence.observe(
            "th",
            "t",
            "item/agentMessage/delta",
            &json!({"threadId":"th","turnId":"t","delta":"a"}),
        );
        evidence.observe("th", "t", "item/completed", &item);
        let began = evidence.gap_since.unwrap();
        assert!(evidence.recent_gap(began));
        evidence.observe("th", "t", "item/completed", &item);
        assert!(!evidence.recent_gap(began + LEGACY_WORKING_GAP));
        evidence.begin(true);
        assert!(evidence.gap_since.is_none());
    }
}

#[cfg(test)]
mod legacy_gap_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn pending_command_is_legacy_display_only_on_a_directly_observed_turn() {
        let mut evidence = WorkEvidence::default();
        let cmd = json!({"threadId":"th","turnId":"t","item":{
            "type":"commandExecution","id":"cmd","status":"inProgress","processId":null}});
        evidence.begin(true);
        evidence.observe("th", "t", "item/started", &cmd);
        assert!(evidence.legacy_display_at(Instant::now() + Duration::from_secs(11)));
        assert!(evidence.tools.is_empty() && evidence.gap_since.is_none());
        evidence.observe("th", "t", "item/completed", &cmd);
        let end = evidence.legacy_wait.unwrap();
        assert!(evidence.legacy_display_at(end + Duration::from_secs(11)));
        assert!(!evidence.legacy_display_at(end + LEGACY_WORKING_GAP));
        assert!(evidence.gap_since.is_none());
        evidence.observe("th", "t", "item/started", &cmd);
        evidence.observe(
            "th",
            "t",
            "claude/toolGate/changed",
            &json!({
            "threadId":"th","held":true,"waiting":[{"turnId":"t","callId":"cmd","tool":"Read"}]}),
        );
        assert!(!evidence.legacy_display_at(Instant::now()));
        evidence.begin(false);
        evidence.confirm_recovery();
        for method in ["item/started", "item/completed"] {
            evidence.observe("th", "t", method, &cmd);
            assert!(!evidence.legacy_display_at(Instant::now()));
        }
    }

    #[test]
    fn tool_gap_covers_eleven_seconds_but_never_turns_into_work() {
        let mut evidence = WorkEvidence::default();
        evidence.begin(true);
        assert!(
            evidence.gap_since.is_none(),
            "no work before the first item"
        );
        let item = json!({"threadId":"th","turnId":"t","item":{
            "id":"cmd","type":"commandExecution","processId":"p"}});
        evidence.observe("th", "t", "item/started", &item);
        evidence.observe("th", "t", "item/completed", &item);
        let ended = evidence.gap_since.unwrap();
        assert!(evidence.recent_gap(ended + Duration::from_secs(11)));
        assert!(!evidence.recent_gap(ended + super::super::turn_stall::STALL_AFTER));
        assert!(evidence.tools.is_empty() && evidence.model.is_none());
        evidence.finish(Some("t"), true);
        assert!(evidence.gap_since.is_none());
    }
}

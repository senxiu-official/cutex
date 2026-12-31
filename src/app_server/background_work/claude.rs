//! Evidence from the existing, connection-local Claude task observer. A missing
//! response and a successful, explicitly partial SDK list are different facts.
use super::{AppServerManagedRuntimeStatus, Inventory};
use serde::Serialize;
use serde_json::{json, Value};
use std::collections::HashSet;
use uuid::Uuid;

#[derive(Debug, Clone, Copy, Default, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum BackgroundInventoryState {
    Complete,
    Incomplete,
    #[default]
    Unread,
    ReadError,
    Disconnected,
    Unknown,
    Invalid,
    Stale,
}

use BackgroundInventoryState::*;

impl BackgroundInventoryState {
    pub fn read_successfully(self) -> bool {
        matches!(self, Complete | Incomplete)
    }
}

/// Inline, fixed-size proof. Only aggregate fields leave the observer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ClaudeInventoryEvidence {
    pub(super) connection_id: Uuid,
    pub(super) state: BackgroundInventoryState,
    // Byte storage keeps the existing inline BackgroundWork size budget (48 bytes).
    active_tasks: [u8; 4],
}

impl ClaudeInventoryEvidence {
    /// Test fixture only (B3held lock-internal recheck tests).
    #[cfg(test)]
    pub(crate) fn for_tests(connection_id: Uuid, state: BackgroundInventoryState, active: u32) -> Self {
        Self { connection_id, state, active_tasks: active.to_ne_bytes() }
    }

    pub(crate) fn resource(self, generation: u64, thread: &str) -> Value {
        json!({"runtimeGeneration":generation,"threadId":thread,"connectionId":self.connection_id,
            "state":self.state,"activeTasks":self.state.read_successfully().then_some(u32::from_ne_bytes(self.active_tasks))})
    }
}

fn identifier(value: &Value) -> Option<&str> {
    value
        .as_str()
        .filter(|s| !s.trim().is_empty() && s.len() <= 256 && s.trim() == *s)
}

// The adapter omits background for foreground jobs. Count every live task,
// including nested shells, even when the older own-work summary excludes it.
fn task_row(task: &Value) -> Result<(&str, bool), BackgroundInventoryState> {
    let id = identifier(&task["taskId"]).ok_or(Invalid)?;
    if ["background", "ownedBySubagent"]
        .iter()
        .any(|key| task.get(key).is_some_and(|v| !v.is_boolean()))
        || ["turnId", "toolUseId", "itemId"].iter().any(|key| {
            task.get(key)
                .is_some_and(|v| !v.is_null() && identifier(v).is_none())
        })
    {
        return Err(Invalid);
    }
    let active = match task["status"].as_str() {
        Some("running" | "pending") => true,
        Some("completed" | "failed" | "stopped" | "killed" | "cancelled") => false,
        Some("unknown" | "lost") => return Err(Unknown),
        _ => return Err(Invalid),
    };
    if !matches!(
        task["taskType"].as_str(),
        Some("local_agent" | "agent" | "subagent" | "local_bash" | "local_shell" | "bash")
    ) {
        return Err(Invalid);
    }
    Ok((id, active))
}

/// A native result object, without JSON-RPC framing.
pub fn claude_inventory(reply: &Value) -> (BackgroundInventoryState, Option<usize>) {
    let (Some(rows), Some(complete)) = (
        reply["tasks"].as_array(),
        reply["completeInventory"].as_bool(),
    ) else {
        return (Invalid, None);
    };
    if reply.get("error").is_some()
        || !reply["nextCursor"].is_null()
        || reply.get("data").is_some()
        || reply
            .get("source")
            .is_some_and(|s| s != "observedSdkLifecycle")
    {
        return (Invalid, None);
    }
    let mut ids = HashSet::new();
    let mut count = 0;
    let mut unknown = false;
    for row in rows {
        if !ids.insert(row["taskId"].as_str()) {
            return (Invalid, None);
        }
        match task_row(row) {
            Ok((_, true)) => count += 1,
            Ok(_) => {}
            Err(Unknown) => unknown = true,
            Err(_) => return (Invalid, None),
        }
    }
    if unknown {
        return (Unknown, None);
    }
    (if complete { Complete } else { Incomplete }, Some(count))
}

pub fn claude_inventory_state(reply: &Value) -> BackgroundInventoryState {
    claude_inventory(reply).0
}
pub fn claude_inventory_active_tasks(reply: &Value) -> Option<usize> {
    claude_inventory(reply).1
}

impl Inventory {
    pub(super) fn claude_evidence(&self) -> Option<ClaudeInventoryEvidence> {
        let connection_id = self.claude_connection?;
        let state = if !self.seeds.is_empty() {
            Unread
        } else if !self.claude_read.read_successfully() {
            self.claude_read
        } else if self.task_fence_overflow {
            Unknown
        } else {
            self.claude_fault.unwrap_or(self.claude_read)
        };
        Some(ClaudeInventoryEvidence {
            connection_id,
            state,
            active_tasks: u32::try_from(self.all_active.len())
                .unwrap_or(u32::MAX)
                .to_ne_bytes(),
        })
    }

    pub(super) fn observe_claude_task(&mut self, task: &Value) {
        let (id, active) = match task_row(task) {
            Ok(row) => row,
            Err(fault) => {
                // A later unrelated event must not erase an unresolved task.
                if self.claude_fault != Some(Invalid) {
                    self.claude_fault = Some(fault);
                }
                return;
            }
        };
        let call = task["toolUseId"].as_str();
        if let Some(Some(current)) = self.all_active.get(id) {
            if call.is_some_and(|incoming| incoming != current) {
                self.claude_fault = Some(Unknown);
                return;
            }
        }
        if active {
            self.all_active.entry(id.into()).or_default();
            if let Some(call) = call {
                self.all_active.insert(id.into(), Some(call.to_owned()));
            }
        } else {
            self.all_active.remove(id);
        }
        self.task(task);
    }

    pub(super) fn apply_claude_snapshot(&mut self, value: &Value, thread: &str, mark: u64) {
        self.claude_read = if value.get("threadId").is_some_and(|t| t != thread) {
            Stale
        } else {
            claude_inventory_state(value)
        };
        self.complete = self.claude_read == Complete;
        if !self.claude_read.read_successfully() {
            return;
        }
        // An omitted row in a partial SDK list is not a terminal notification.
        if self.complete {
            self.tasks
                .retain(|id, _| self.task_revisions.get(id).is_some_and(|r| *r > mark));
            self.all_active
                .retain(|id, _| self.task_revisions.get(id).is_some_and(|r| *r > mark));
        }
        if let Some(rows) = value["tasks"].as_array() {
            for task in rows {
                let Some(id) = task["taskId"].as_str() else {
                    continue;
                };
                if !self.task_revisions.get(id).is_some_and(|r| *r > mark) {
                    self.observe_claude_task(task);
                }
            }
        }
    }
}

impl AppServerManagedRuntimeStatus {
    fn bound_inventory(
        &self,
        session: &str,
        thread: &str,
        generation: u64,
    ) -> Result<ClaudeInventoryEvidence, BackgroundInventoryState> {
        if generation == 0
            || session.is_empty()
            || thread.is_empty()
            || self.runtime_generation != generation
            || self.cutex_session_id != session
            || self.thread_id != thread
        {
            return Err(Stale);
        }
        if !self.connected {
            return Err(Disconnected);
        }
        self.background_work
            .as_ref()
            .and_then(|w| w.inventory)
            .ok_or(Unread)
    }

    pub fn background_inventory_state(
        &self,
        session: &str,
        thread: &str,
        generation: u64,
    ) -> BackgroundInventoryState {
        self.bound_inventory(session, thread, generation)
            .map(|v| v.state)
            .unwrap_or_else(|s| s)
    }
    pub fn background_inventory_active_tasks(
        &self,
        session: &str,
        thread: &str,
        generation: u64,
    ) -> Option<usize> {
        let evidence = self.bound_inventory(session, thread, generation).ok()?;
        evidence
            .state
            .read_successfully()
            .then_some(u32::from_ne_bytes(evidence.active_tasks) as usize)
    }
    pub fn background_inventory_connection_id(
        &self,
        session: &str,
        thread: &str,
        generation: u64,
    ) -> Option<Uuid> {
        self.bound_inventory(session, thread, generation)
            .ok()
            .map(|v| v.connection_id)
    }
}

/// Session projection. Do not reuse a snapshot removed by runtime_projection:
/// distinguish an unmatched earlier generation from an offline daemon.
pub(crate) fn claude_inventory_resource(
    status: Option<&AppServerManagedRuntimeStatus>,
    session: &str,
    thread: &str,
    generation: u64,
) -> Value {
    let result = status
        .ok_or(Disconnected)
        .and_then(|s| s.bound_inventory(session, thread, generation));
    match result {
        Ok(e) => e.resource(generation, thread),
        Err(state) => json!({"runtimeGeneration":generation,"threadId":thread,"connectionId":null,
            "state":state,"activeTasks":null}),
    }
}

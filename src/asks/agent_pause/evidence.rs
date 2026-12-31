//! Owner kit evidence is bound to one receipt. A missing process never
//! establishes how an operation ended. Only an explicit close does.
use super::{layers, view, AgentPause, AskError, AskState, ExpectedPause};
use crate::platform::{lock_accounting, process};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MaintenanceEvidence {
    pause_id: String,
    requested_at: String,
    status: Status,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
enum Status {
    Running { pid: u32, started_at: DateTime<Utc> },
    Closed,
}

fn identity(pid: u32) -> Option<DateTime<Utc>> {
    if lock_accounting::thread_holds_file_lock() || process::process_liveness(pid) != Some(true) {
        return None;
    }
    let started_at = process::process_started_at(pid).ok()?;
    // kill(0) alone can also succeed for zombies.
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    process::process_executable(pid).ok()?;
    Some(started_at)
}

/// One probe per distinct kit process in a session list, outside AskStore.
#[derive(Default)]
pub(crate) struct KitProcesses(BTreeMap<u32, Option<DateTime<Utc>>>);

impl MaintenanceEvidence {
    fn matches(&self, kit: &AgentPause) -> bool {
        kit.pause_id.as_deref() == Some(&self.pause_id) && self.requested_at == kit.requested_at
    }

    pub(super) fn active(&self, kit: &AgentPause, processes: &mut KitProcesses) -> Option<bool> {
        if !self.matches(kit) {
            return None;
        }
        match self.status {
            Status::Closed => Some(false),
            Status::Running { pid, started_at } => {
                let observed = processes.0.entry(pid).or_insert_with(|| identity(pid));
                (*observed == Some(started_at)).then_some(true)
            }
        }
    }
}

pub(crate) struct Registration {
    expected: Option<ExpectedPause>,
    status: Status,
}

impl Registration {
    // Capture process identity before acquiring the writer. Evidence-only
    // changes must carry a full conditional receipt, including the kit UUID.
    pub(crate) fn parse(
        params: &Value,
        expected: Option<ExpectedPause>,
        active: Option<bool>,
        pid: Option<u32>,
    ) -> Result<Option<Self>, AskError> {
        let invalid = || AskError::new("invalid_arguments", "invalid maintenance evidence");
        if params.get("operationPid").is_some() != pid.is_some()
            || params.get("maintenanceActive").is_some() != active.is_some()
            || params.get("expectedPause").is_some() != expected.is_some()
        {
            return Err(invalid());
        }
        if expected.is_none() && active.is_none() && pid.is_none() {
            return Ok(None);
        }
        if params.get("operationId").is_none() || expected.is_some() != active.is_some() {
            return Err(invalid());
        }
        let status = match (active, pid) {
            (Some(false), None) => Status::Closed,
            (None | Some(true), Some(pid)) => Status::Running {
                pid,
                started_at: identity(pid).ok_or_else(invalid)?,
            },
            _ => return Err(invalid()),
        };
        Ok(Some(Self { expected, status }))
    }

    pub(super) fn update_only(&self) -> bool {
        self.expected.is_some()
    }

    pub(super) fn apply(
        self,
        state: &mut AskState,
        session: &str,
        pause_id: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<Value, AskError> {
        let changed = || AskError::new("agent_pause_changed", "maintenance receipt changed");
        if self.expected.is_none() {
            let result = super::pause_with_id(state, session, "owner", None, now, pause_id);
            // A retry or a different operation cannot overwrite evidence.
            if result["changed"] != true {
                return Ok(result);
            }
        }
        let row = state.presence.get_mut(session).ok_or_else(changed)?;
        let kit = layers::maintenance(row).ok_or_else(changed)?;
        if pause_id != kit.pause_id.as_deref()
            || self
                .expected
                .is_some_and(|expected| !expected.matches(&kit))
        {
            return Err(changed());
        }
        let evidence = MaintenanceEvidence {
            pause_id: pause_id.ok_or_else(changed)?.to_owned(),
            requested_at: kit.requested_at.clone(),
            status: self.status,
        };
        let previous = row
            .maintenance_evidence
            .as_ref()
            .filter(|proof| proof.matches(&kit));
        if previous == Some(&evidence) {
            return Ok(json!({"agentPause":view(Some(&kit)), "changed":false}));
        }
        if previous.is_some() && evidence.status != Status::Closed {
            return Err(changed());
        }
        row.maintenance_evidence = Some(evidence);
        Ok(json!({"agentPause":view(Some(&kit)), "changed":true}))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn no_proof_from_missing_process_reused_pid_or_wrong_receipt() {
        let mut state = AskState::default();
        let now = Utc::now();
        super::super::pause_with_id(&mut state, "x", "owner", None, now, Some("maintenance:kit"));
        let mut kit = layers::maintenance(&state.presence["x"]).unwrap();
        let proof = MaintenanceEvidence {
            pause_id: "maintenance:kit".into(),
            requested_at: kit.requested_at.clone(),
            status: Status::Running {
                pid: 100,
                started_at: now,
            },
        };
        let mut processes = KitProcesses::default();
        processes.0.insert(100, None);
        assert_eq!(proof.active(&kit, &mut processes), None);
        processes
            .0
            .insert(100, Some(now + chrono::Duration::seconds(1)));
        assert_eq!(proof.active(&kit, &mut processes), None);
        processes.0.insert(100, Some(now));
        assert_eq!(proof.active(&kit, &mut processes), Some(true));
        kit.requested_at.push('x');
        assert_eq!(proof.active(&kit, &mut processes), None);
        let closed = MaintenanceEvidence {
            status: Status::Closed,
            ..proof
        };
        assert_eq!(closed.active(&kit, &mut processes), None);
    }
}

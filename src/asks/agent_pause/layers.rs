use super::{is_maintenance_pause, view, AgentPause};
use crate::asks::{control, project_control, store::AskState, store::Presence};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

/// An uninterrupted whole-agent hold needs one runtime gate even when it
/// has two owners. Only the extra identity is durable. Phase, held tools
/// and acknowledgement always come from the live gate on Presence.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MaintenancePause {
    pub(super) pause_id: String,
    pub(super) requested_at: String,
}

impl MaintenancePause {
    pub(super) fn project(&self, gate: &AgentPause) -> AgentPause {
        let mut result = gate.clone();
        result.pause_id = Some(self.pause_id.clone());
        result.requested_at = self.requested_at.clone();
        result.by = "owner".into();
        result.by_cutex_session_id = None;
        if let Some(at) = &mut result.paused_at {
            if *at < self.requested_at {
                at.clone_from(&self.requested_at);
            }
        }
        result
    }
}

pub(super) fn maintenance(row: &Presence) -> Option<AgentPause> {
    let gate = row.agent_pause.as_ref()?;
    if is_maintenance_pause(gate) {
        return Some(gate.clone());
    }
    row.maintenance_pause
        .as_ref()
        .map(|also| also.project(gate))
}

/// The identity of the maintenance layer on this agent, if any: the gate
/// itself when the maintenance pause owns it, else the extra layer (B1).
pub(crate) fn maintenance_layer_id(row: &Presence) -> Option<String> {
    maintenance(row).and_then(|pause| pause.pause_id)
}

pub(crate) fn reasons(
    state: &AskState,
    projects: &project_control::ProjectControlState,
    id: &str,
    processes: &mut super::KitProcesses,
) -> Vec<Value> {
    let mut result = project_control::reasons_in(projects, id);
    for project in &mut result {
        project["source"] = json!("project");
    }
    if let Some(row) = state.presence.get(id) {
        if let Some(individual) = row
            .agent_pause
            .as_ref()
            .filter(|p| !is_maintenance_pause(p))
        {
            let mut item = view(Some(individual));
            item["kind"] = json!("agent");
            // An owner pause the quota guard placed (pauseId prefix `quota-guard:`).
            item["source"] = if crate::management::v2::quota_guard::is_guard_pause(individual) {
                json!("quotaGuard")
            } else {
                json!(individual.by)
            };
            result.push(item);
        }
        if let Some(kit) = maintenance(row) {
            let mut item = view(Some(&kit));
            if let Some(active) = row.maintenance_evidence.as_ref()
                .and_then(|proof| proof.active(&kit, processes))
            {
                item["maintenanceActive"] = json!(active);
            }
            item["kind"] = json!("maintenance");
            item["source"] = json!("maintenance");
            result.push(item);
        }
    }
    if let Some(asks) = state.pauses.get(id) {
        let mut item = control::pause_json(Some(asks));
        item["kind"] = json!("asks");
        item["source"] = json!("asks");
        result.push(item);
    }
    result
}

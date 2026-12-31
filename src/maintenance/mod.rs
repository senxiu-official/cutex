//! Host maintenance control state, stored outside the daemon snapshot.

mod admission;
pub(crate) mod inbox;
pub(crate) mod mcp;
mod state;
mod store;
mod supervisor;

pub use admission::{
    automatic_turn_holds,
    reserve_background_dispatch, reserve_background_for_recipient, reserve_dispatch,
    reserve_recipient_dispatch, DispatchPermit, Hold,
};
pub(crate) use admission::{
    reserve_completion_write, reserve_owner_restore, reserve_takeover_restore,
    takeover_restore_request_id, TAKEOVER_RESTORE_REQUEST_PREFIX,
};
pub(crate) use state::*;
pub(crate) use store::*;
pub use supervisor::serve_kit;

/// Private runtime-host command. The native-method allowlist excludes it.
pub const INTERRUPT_FORWARD_METHOD: &str = "cutex/internal/maintenanceInterrupt";

pub(crate) fn status(
    state: &State,
    actor: &Actor,
    supervisor: Option<SupervisorStatus>,
) -> serde_json::Value {
    let owner = actor.kind == ActorKind::Owner;
    let health = match (supervisor.is_some(), state.operation.as_ref()) {
        (true, _) => "available",
        (false, Some(op)) if !op.phase.terminal() => "recovering",
        _ => "unavailable",
    };
    let mut value = serde_json::json!({
        "hostId": state.host_id,
        "health": health,
        "currentBackend": crate::build_info::COMMIT,
        "revision": state.revision,
        "plans": eligible_plans(supervisor),
        "operation": state.operation.as_ref().map(|op| op.view(
            state.allowed(actor, Permission::Interrupt), state.allowed(actor, Permission::Cancel), owner)),
    });
    if owner {
        value["grants"] = serde_json::json!(state.grants.values().collect::<Vec<_>>());
    }
    value
}

pub(crate) fn eligible_plans(supervisor: Option<SupervisorStatus>) -> Vec<Plan> {
    supervisor
        .into_iter()
        .flat_map(|status| status.plans)
        .filter(|plan| crate::build_info::COMMIT == Some(plan.from_backend.as_str()))
        .collect()
}

#[cfg(test)]
mod tests;

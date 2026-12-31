//! Additional native actions negotiated with the desktop. The 2A keys stay
//! available without this capability, including their existing Enter aliases.
use super::model::{
    RelayError, Result, TabAvailability, TabController, ACTION_BATCH_READBACK_V1, ACTION_BATCH_V1,
};
use super::state::{Device, Lease};
use serde_json::Value;

pub const CAPABILITY: &str = "browser-edit-actions-v1";
pub(crate) const UNSUPPORTED_HINT: &str = "This action requires browser-edit-actions-v1 on this host and in-app tab. Do not substitute two clicks for dblclick.";
pub(crate) const KEYS: &[&str] = &[
    "Home", "End", "Delete", "PageUp", "PageDown", "Space", "Ctrl+A", "Meta+A",
];

pub(crate) fn is_key(key: &str) -> bool {
    KEYS.contains(&key) || (key.len() == 1 && key.as_bytes()[0].is_ascii_alphabetic())
}

fn actions(operation: &Value) -> impl Iterator<Item = &Value> {
    operation.get("action").into_iter().chain(
        operation
            .get("actions")
            .and_then(Value::as_array)
            .into_iter()
            .flatten(),
    )
}

pub(crate) fn required(operation: &Value) -> bool {
    actions(operation).any(|a| {
        a["kind"] == "dblclick" || a["kind"] == "press" && a["key"].as_str().is_some_and(is_key)
    })
}

// Called with an active lease pinned to this registration's generation.
// Actual editability and the owner send policy are desktop preflight checks.
pub(super) fn preflight(device: &Device, lease: &Lease, operation: &Value) -> Result<()> {
    let edit = required(operation);
    let has = |cap: &str| device.registration.capabilities.iter().any(|s| s == cap);
    if edit && (device.registration.executor != "inApp" || !has(CAPABILITY)) {
        return Err(RelayError::new("unsupported_operation"));
    }
    if operation["kind"] == "tab.actBatch" && !has(ACTION_BATCH_V1) {
        return Err(RelayError::new("browser_action_batch_unavailable"));
    }
    if operation["snapshot"] == true && !has(ACTION_BATCH_READBACK_V1) {
        return Err(RelayError::new("browser_batch_snapshot_unavailable"));
    }
    if !edit {
        return Ok(());
    }
    if let Some(tab) = device
        .tab_observations
        .as_ref()
        .and_then(|(_, tabs)| tabs.get(&lease.view.lease_id))
    {
        if matches!(tab.controller, TabController::Owner)
            || matches!(tab.availability, TabAvailability::Paused)
        {
            return Err(RelayError::new("owner_paused"));
        }
        if matches!(tab.availability, TabAvailability::Unavailable) {
            return Err(RelayError::new("browser_unavailable"));
        }
        if lease
            .page_generation
            .is_some_and(|generation| tab.page_generation > generation)
        {
            return Err(RelayError::new("stale_ref"));
        }
    }
    if actions(operation)
        .filter_map(|a| a["ref"].as_str())
        .any(|r| !lease.refs.contains(r))
    {
        return Err(RelayError::new("stale_ref"));
    }
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ReceiptCheck {
    Normal,
    Invalid,
    UncertainStep,
}

// A batch can have a complete envelope but an unknown write. Keep the
// validated step list in that case without reporting success in status.
pub(super) fn check_receipt(
    operation: &Value,
    result: Option<&Value>,
    readback: bool,
) -> ReceiptCheck {
    use ReceiptCheck::*;
    let Some(response) = result.filter(|_| required(operation)) else {
        return Normal;
    };
    if operation["kind"] == "tab.act" {
        return if response.get("scroll").is_some()
            || response
                .get("newTab")
                .is_some_and(|v| operation["action"]["kind"] != "dblclick" || v.is_null())
        {
            Invalid
        } else {
            Normal
        };
    }
    let (Some(steps), Some(batch)) = (
        response["steps"].as_array(),
        operation["actions"].as_array(),
    ) else {
        return Invalid;
    };
    if steps.len() != batch.len()
        || ["page", "stopReason", "snapshot"]
            .iter()
            .any(|&k| response.get(k).is_some_and(Value::is_null))
    {
        return Invalid;
    }
    let mut check = Normal;
    for (step, action) in steps.iter().zip(batch) {
        if step.get("value").is_some_and(|v| !readback || v.is_null())
            || ["kind", "ref"].iter().any(|&field| {
                step.get(field).is_some_and(|value| {
                    !readback || !value.is_string() || action.get(field) != Some(value)
                })
            })
            || step["status"] == "not_run" && step.as_object().is_none_or(|s| s.len() != 1)
        {
            return Invalid;
        }
        if step["status"] == "failed" && step["code"] == "outcome_unknown" {
            check = UncertainStep;
        }
    }
    check
}

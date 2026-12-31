//! Script feature discovery. Never infer support from an observation or
//! activate a tab merely because the desktop advertised a capability.
use super::model::{RelayError, Result, TabAvailability, TabController, LOCATOR_V1};
use super::state::{self, Device, Lease, Relay};
use serde_json::{json, Value};

// Extend only when the corresponding host feature, registration filter,
// and request/result validation have landed together.
const HOST: &[&str] = &[
    super::model::ACTION_EVIDENCE_V1,
    super::model::ERROR_DETAIL_V1,
    LOCATOR_V1,
    super::model::CLICK_DIALOG_V1,
    super::content::CAPABILITY,
    super::edit_actions::CAPABILITY,
    super::files::CAPABILITY,
    super::files::TRANSFER_DEADLINE,
];

fn registered(device: &Device, feature: &str) -> bool {
    let has = |cap: &str| device.registration.capabilities.iter().any(|s| s == cap);
    device.registration.executor == "inApp"
        && device.sender.is_some()
        && HOST.contains(&feature)
        && has(feature)
        && (feature != super::model::ERROR_DETAIL_V1 || has(super::model::ACTION_EVIDENCE_V1))
        && (feature != super::files::TRANSFER_DEADLINE || has(super::files::CAPABILITY))
}

pub(super) fn advertised(relay: &Relay) -> Value {
    let selected = relay.state.lock().ok().and_then(|state| {
        state::preferred_device(&state).map(|device| {
            let features = HOST
                .iter()
                .copied()
                .filter(|s| registered(device, s))
                .collect::<Vec<_>>();
            (device.identity.clone(), features)
        })
    });
    // Credential checks must run outside the relay lock.
    let device = selected
        .filter(|(identity, _)| identity.check().is_ok())
        .map(|(_, features)| features)
        .unwrap_or_default();
    let host = HOST.iter().copied().filter(|feature| match *feature {
        super::files::CAPABILITY => relay.file_host,
        super::files::TRANSFER_DEADLINE => relay.file_host && super::files::host_supports_transfer_deadline(),
        _ => true,
    })
        .collect::<Vec<_>>();
    json!({"host":host,"device":device})
}

// The caller selects the session's lease. Observations can disqualify it,
// but are not required for devices without tab observation support.
pub(super) fn check_control(device: &Device, lease: &Lease) -> Result<()> {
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
    }
    Ok(())
}

pub(super) fn require(device: &Device, lease: &Lease, feature: &str) -> Result<()> {
    if device.generation != lease.generation || lease.view.state != "active" {
        return Err(RelayError::new("lease_revoked"));
    }
    check_control(device, lease)?;
    if !registered(device, feature) {
        return Err(RelayError::new("unsupported_operation"));
    }
    if matches!(feature, super::files::CAPABILITY | super::files::TRANSFER_DEADLINE) {
        super::files::Fence::capture(lease, device)?.require_document()?;
    }
    Ok(())
}

pub(super) fn supported(device: &Device, lease: &Lease, feature: &str) -> bool {
    require(device, lease, feature).is_ok()
}

pub(super) fn for_tab(device: &Device, lease: &Lease) -> Option<Value> {
    let features = HOST
        .iter()
        .copied()
        .filter(|s| supported(device, lease, s))
        .collect::<Vec<_>>();
    (!features.is_empty()).then(|| json!(features))
}

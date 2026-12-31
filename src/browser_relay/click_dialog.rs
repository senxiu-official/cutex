//! One click, one optional response policy. Only a checked receipt can survive completion.
use super::{
    model::{
        RelayError, Result, TabAvailability, TabController, CLICK_DIALOG_V1, CLICK_WITH_DIALOG_RULE,
        DIALOG_ACCEPT_NEEDS_BOUND_CLICK, DIALOG_PROMPT_NEEDS_EXPLICIT_TEXT,
    },
    state::{Device, Lease},
};
use serde_json::{json, Value};
use std::sync::OnceLock;

pub(crate) fn policy_schema() -> Value {
    json!({
        "type":"object","additionalProperties":false,
        "properties":{
            "type":{"type":"string","enum":["alert","confirm","prompt"]},
            "response":{"type":"string","enum":["accept","dismiss"]},
            "message":{"type":"string","maxLength":4096},
            "text":{"type":"string","maxLength":4096},
            "timeoutMs":{"type":"integer","minimum":1,"maximum":5000}
        },
        "required":["type","response"],
        "if":{"required":["text"]},
        "then":{"properties":{"type":{"const":"prompt"},"response":{"const":"accept"}}}
    })
}

pub(crate) fn receipt_schema() -> Value {
    json!({
        "type":"object","additionalProperties":false,
        "properties":{
            "dialogId":{"type":"string","minLength":1,"maxLength":128,"pattern":"^[A-Za-z0-9._:-]+$"},
            "actualType":{"type":"string","enum":["alert","confirm","prompt","beforeunload"]},
            "matched":{"type":"boolean"},"handled":{"type":"boolean"},
            "responseApplied":{"type":"boolean"},"expired":{"type":"boolean"},
            "reason":{"type":"string","enum":["not_opened","mismatch","expired","navigation","cancelled","response_failed","trigger_failed"]}
        },
        "required":["matched","handled","responseApplied","expired"],
        "allOf":[
            {"if":{"properties":{"responseApplied":{"const":true}}},
             "then":{"properties":{"matched":{"const":true},"handled":{"const":true},"expired":{"const":false}},"not":{"required":["reason"]}}},
            {"if":{"properties":{"matched":{"const":true}}},
             "then":{"properties":{"actualType":{"not":{"const":"beforeunload"}},"reason":{"not":{"enum":["mismatch","not_opened"]}}}}},
            {"if":{"required":["reason"],"properties":{"reason":{"const":"expired"}}},
             "then":{"properties":{"expired":{"const":true}}}}
        ]
    })
}

pub(crate) fn valid_receipt(value: &Value) -> bool {
    static VALIDATOR: OnceLock<jsonschema::Validator> = OnceLock::new();
    VALIDATOR
        .get_or_init(|| jsonschema::validator_for(&receipt_schema()).expect("dialog schema"))
        .is_valid(value)
}

// Both command arguments and wire operations have the same action(s) envelope.
// The shared action validator has already made click terminal and checked its ref.
pub(crate) fn bound_click(operation: &Value) -> Option<&Value> {
    let action = operation
        .get("action")
        .or_else(|| operation["actions"].as_array()?.last())?;
    (action["kind"] == "click" && action.get("dialog").is_some()).then_some(action)
}

/// The desktop owns the effective identity's send-confirmation setting. The
/// relay only accepts its refusal for a matching action and fixed reason.
#[derive(Clone, Copy)]
pub(crate) enum InputRefusal {
    StandaloneAccept,
    MissingPromptText,
}

impl InputRefusal {
    pub(crate) fn from_error(code: &str, details: &Value) -> Option<Self> {
        match (code, details["reason"].as_str()?) {
            ("permission_denied" | "approval_required", DIALOG_ACCEPT_NEEDS_BOUND_CLICK) => {
                Some(Self::StandaloneAccept)
            }
            ("permission_denied", DIALOG_PROMPT_NEEDS_EXPLICIT_TEXT) => Some(Self::MissingPromptText),
            _ => None,
        }
    }

    pub(super) fn applies_to(self, operation: &Value) -> bool {
        let kind = operation["kind"].as_str();
        match self {
            Self::StandaloneAccept => {
                let accept = |action: &Value| action["kind"] == "dialog" && action["response"] == "accept";
                match kind {
                    Some("tab.act") => accept(&operation["action"]),
                    Some("tab.actBatch") => operation["actions"].as_array()
                        .is_some_and(|actions| actions.iter().any(accept)),
                    _ => false,
                }
            }
            Self::MissingPromptText => {
                matches!(kind, Some("tab.act" | "tab.actBatch"))
                    && bound_click(operation).is_some_and(|action| {
                        let dialog = &action["dialog"];
                        dialog["type"] == "prompt" && dialog["response"] == "accept"
                            && dialog.get("text").is_none()
                    })
            }
        }
    }

    pub(crate) fn details(self, bound_click_negotiated: bool) -> Value {
        match self {
            Self::StandaloneAccept if bound_click_negotiated => {
                json!({"reason":DIALOG_ACCEPT_NEEDS_BOUND_CLICK,"rule":CLICK_WITH_DIALOG_RULE})
            }
            Self::StandaloneAccept => json!({"reason":DIALOG_ACCEPT_NEEDS_BOUND_CLICK}),
            Self::MissingPromptText => json!({"reason":DIALOG_PROMPT_NEEDS_EXPLICIT_TEXT}),
        }
    }
}

pub(crate) fn input_refusal_details(code: &str, detail: &Value) -> Option<Value> {
    let refusal = InputRefusal::from_error(code, detail)?;
    Some(refusal.details(detail["rule"] == CLICK_WITH_DIALOG_RULE))
}

pub(super) fn page(operation: &Value, device: &Device, lease: &Lease) -> Result<Option<u64>> {
    if bound_click(operation).is_none() {
        return Ok(None);
    }
    check_control(device, lease)?;
    if device
        .tab_observations
        .as_ref()
        .and_then(|(_, tabs)| tabs.get(&lease.view.lease_id))
        .is_some_and(|tab| {
            lease
                .page_generation
                .is_some_and(|page| tab.page_generation > page)
        })
    {
        return Err(RelayError::new("stale_ref"));
    }
    let actions = operation
        .get("action")
        .into_iter()
        .chain(operation["actions"].as_array().into_iter().flatten());
    if actions
        .filter_map(|a| a["ref"].as_str())
        .any(|r| !lease.refs.contains(r))
    {
        return Err(RelayError::new("stale_ref"));
    }
    lease
        .page_generation
        .map(Some)
        .ok_or(RelayError::new("stale_ref"))
}

pub(super) fn recheck(
    operation: &Value,
    device: &Device,
    lease: &Lease,
    pinned: Option<u64>,
) -> Result<()> {
    if page(operation, device, lease)? != pinned {
        return Err(RelayError::new("stale_ref"));
    }
    Ok(())
}

pub(super) fn negotiated(device: &Device) -> bool {
    device.registration.executor == "inApp"
        && device.registration.capabilities.iter().any(|cap| cap == CLICK_DIALOG_V1)
}

pub(super) fn check_control(device: &Device, lease: &Lease) -> Result<()> {
    if !negotiated(device) {
        return Err(RelayError::new("unsupported_operation"));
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
            return Err(RelayError::new("target_hidden"));
        }
    }
    Ok(())
}

// The old strict DTO still rejects a receipt anywhere else, including on
// unbound operations, earlier batch steps and nested observations.
pub(super) fn take_receipt(
    value: &mut Value,
    kind: &str,
    expected: Option<&str>,
) -> Result<Option<Value>> {
    let bad = || RelayError::new("invalid_result");
    if kind == "tab.actBatch" {
        // Check even unit variants (not_run) before serde discards their fields.
        if let Some(steps) = value["steps"].as_array() {
            if steps.iter().enumerate().any(|(i, step)| {
                step.get("dialog").is_some() && (expected.is_none() || i + 1 != steps.len())
            }) {
                return Err(bad());
            }
        }
    }
    let Some(expected) = expected else {
        return Ok(None);
    };
    let slot = match kind {
        "tab.act" => value,
        "tab.actBatch" => value["steps"]
            .as_array_mut()
            .and_then(|steps| steps.last_mut())
            .ok_or_else(bad)?,
        _ => return Err(bad()),
    };
    if slot.get("dialog").is_none() {
        return Ok(None);
    }
    if slot.get("scroll").is_some()
        || kind == "tab.actBatch"
            && (!matches!(slot["status"].as_str(), Some("done" | "failed"))
                || slot.get("kind").is_some_and(|k| k != "click")
                || slot.get("value").is_some())
    {
        return Err(bad());
    }
    let dialog = slot
        .as_object_mut()
        .and_then(|s| s.remove("dialog"))
        .ok_or_else(bad)?;
    if !valid_receipt(&dialog)
        || dialog["matched"] == true && dialog.get("actualType").is_some_and(|t| t != expected)
    {
        return Err(bad());
    }
    Ok(Some(dialog))
}

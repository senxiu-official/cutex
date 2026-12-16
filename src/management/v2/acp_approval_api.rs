use std::time::{Duration, Instant};

use serde::Deserialize;
use serde_json::{json, Value};

use crate::management::server::ManagementRequestContext;
use crate::runtime::acp_approval::{self, Authority, Observed, Settings};
use crate::runtime::dsh::AcpFlavor;
use crate::session::model::CutexSessionRecord;

use super::server::persistence_user_input_error;
use super::user_input::UserInputExecutionError;

pub(super) const METHOD: &str = "cutex/session/acpApproval/update";

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Patch {
    authority: Option<Authority>,
    authority_chosen: Option<bool>,
    native_mode: Option<String>,
    skip_permissions: Option<bool>,
}

fn change(
    settings: &Settings,
    patch: Patch,
    observed: Option<&Observed>,
) -> Result<Settings, &'static str> {
    let mut next = settings.clone();
    if let Some(authority) = patch.authority {
        next.authority = authority;
        next.authority_chosen = true;
    }
    if patch.authority_chosen == Some(true) {
        next.authority_chosen = true;
    }
    if let Some(mode) = patch.native_mode {
        if !observed.is_some_and(|report| {
            report
                .native_modes
                .iter()
                .any(|candidate| candidate.id == mode)
        }) {
            return Err("acp_approval_mode_unknown");
        }
        next.native_mode = Some(mode);
    }
    if let Some(skip) = patch.skip_permissions {
        if skip && next.authority != Authority::Native {
            return Err("acp_approval_native_required");
        }
        next.skip_permissions = skip;
    }
    if next.authority == Authority::Cutex {
        next.skip_permissions = false;
    }
    Ok(next)
}

fn effective<'a>(row: &CutexSessionRecord, observed: Option<&'a Observed>) -> Option<&'a Observed> {
    observed.filter(|report| {
        row.current_runtime_agent_id.as_deref() == Some(report.runtime_id.as_str())
            && crate::session::runtime_intent::record_online(row)
    })
}

fn view(
    row: &CutexSessionRecord,
    settings: &Settings,
    corrupt: bool,
    observed: Option<&Observed>,
) -> Value {
    let session = row.dsh_session.as_ref().unwrap();
    let supported = acp_approval::supported(session);
    let active = effective(row, observed).filter(|_| supported);
    let skip_active = active.is_some_and(|report| report.skip_permissions);
    let skip_pending = (supported && settings.skip() != skip_active).then_some(settings.skip());
    let pending = supported
        && (skip_pending.is_some()
            || active.map_or(settings.authority == Authority::Native, |report| {
                !report.applied
                    || report.authority != settings.authority
                    || (report.mode != settings.applied_mode()
                        && !(report.applied && report.mode == "default"
                            && report.code.as_deref() == Some("acp_approval_mode_unavailable")))
            }));
    let applied = active.filter(|report| report.applied);
    let native_modes = observed
        .filter(|_| supported)
        .map(|report| report.native_modes.as_slice())
        .unwrap_or_default();
    json!({
        "authority": if supported { settings.authority } else { Authority::Cutex },
        "authorityChosen": session.flavor != AcpFlavor::Antigravity || settings.authority_chosen,
        "nativeSupported": supported,
        "nativeModes": native_modes.iter().map(|mode| &mode.id).collect::<Vec<_>>(),
        "nativeModeNames": native_modes.iter().map(|mode| (&mode.id, &mode.name)).collect::<std::collections::BTreeMap<_, _>>(),
        "nativeMode": settings.native_mode.as_ref().filter(|_| supported),
        "skipPermissions": skip_active,
        "skipPermissionsPending": skip_pending,
        "pending": pending,
        "effectiveAuthority": applied.map(|report| report.authority).or_else(|| (!supported && crate::session::runtime_intent::record_online(row)).then_some(Authority::Cutex)),
        "effectiveNativeMode": applied.map(|report| report.mode.as_str()),
        "code": if corrupt { Some("acp_approval_settings_corrupt") } else { active.and_then(|report| report.code.as_deref()) },
    })
}

/// Used by both desktop and phone when reading the managed session resource.
pub(super) fn insert(value: &mut Value, row: &CutexSessionRecord) {
    let Some(session) = row
        .dsh_session
        .as_ref()
        .filter(|session| !session.spike && session.flavor.backend() == row.runtime_backend)
    else {
        return;
    };
    if session.flavor == AcpFlavor::Antigravity && !acp_approval::supported(session) {
        return;
    }
    let ((settings, corrupt), observed) = if acp_approval::supported(session) {
        let Ok(settings) = acp_approval::settings(session) else {
            return;
        };
        (settings, acp_approval::observed(session).ok().flatten())
    } else {
        ((Settings::default(), false), None)
    };
    value["acpApproval"] = view(row, &settings, corrupt, observed.as_ref());
}

fn refusal(code: &str, message: &str) -> UserInputExecutionError {
    UserInputExecutionError {
        stage: "acp_approval".into(),
        code: code.into(),
        message: message.into(),
        retryable: false,
        details: json!({}),
        outcome_unknown: false,
    }
}

/// Called with the owner's session lane and the ACP component reference held.
pub(super) fn update(
    context: ManagementRequestContext,
    id: &str,
    params: &Value,
) -> Result<Value, UserInputExecutionError> {
    let row = crate::session::store::shared_session_row(id)
        .map_err(persistence_user_input_error)?
        .ok_or_else(|| refusal("session_not_found", "session not found"))?;
    let session = row
        .dsh_session
        .as_ref()
        .filter(|session| {
            !session.spike
                && acp_approval::supported(session)
                && crate::runtime::lifecycle::cutex_session_host_is_local(
                    &row.host_id,
                    &crate::platform::host::current_host_name(),
                )
                && row.runtime_backend == session.flavor.backend()
                && row.is_active()
                && crate::agent_management::ensure_agent_not_permanently_retired(&row).is_ok()
        })
        .ok_or_else(|| {
            refusal(
                "acp_approval_unsupported",
                "a local active Antigravity session with a compatible adapter is required",
            )
        })?;
    let patch: Patch = serde_json::from_value(params.clone())
        .map_err(|_| refusal("invalid_request", "invalid ACP approval settings"))?;
    let observed = acp_approval::observed(session).ok().flatten();
    let (settings, corrupt) =
        acp_approval::settings(session).map_err(persistence_user_input_error)?;
    let next = change(&settings, patch, observed.as_ref()).map_err(|code| {
        let message = if code == "acp_approval_mode_unknown" {
            "the requested mode was not advertised by this Antigravity session"
        } else {
            "skipPermissions requires native approval authority"
        };
        refusal(code, message)
    })?;
    if corrupt || next != settings {
        acp_approval::write(session, &next).map_err(persistence_user_input_error)?;
    }
    if crate::session::runtime_intent::record_online(&row) {
        // The owner preference stays durable if the adapter must defer it.
        let _ = crate::app_server::client::with_rpc_deadline(
            Instant::now() + Duration::from_secs(4),
            || {
                (context.forward_native_request)(
                    id,
                    json!({
                        "id": uuid::Uuid::new_v4().to_string(),
                        "method": acp_approval::APPLY_NATIVE_METHOD,
                        "params": {"threadId": session.thread_id},
                    }),
                )
            },
        );
    }
    let observed = acp_approval::observed(session).ok().flatten();
    Ok(json!({ "acpApproval": view(&row, &next, false, observed.as_ref()) }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn patch(value: Value) -> Patch {
        serde_json::from_value(value).unwrap()
    }

    #[test]
    fn only_an_explicit_authority_choice_marks_the_prompt_complete() {
        let initial = Settings::default();
        let untouched = change(&initial, patch(json!({})), None).unwrap();
        assert_eq!(initial, untouched);
        assert!(!untouched.authority_chosen);
        let chosen = change(&initial, patch(json!({ "authority": "cutex" })), None).unwrap();
        assert!(chosen.authority_chosen);
        assert_eq!(chosen.authority, Authority::Cutex);
        assert!(!chosen.skip());
        let acknowledged =
            change(&initial, patch(json!({ "authorityChosen": true })), None).unwrap();
        assert!(acknowledged.authority_chosen);
        assert_eq!(acknowledged.authority, Authority::Cutex);
    }

    #[test]
    fn registered_update_validates_the_desktop_wire_shape() {
        let request =
            |params| json!({ "requestId": "fixture", "method": METHOD, "params": params });
        assert!(super::super::session::cutex_method_is_registered(METHOD));
        assert!(
            super::super::contract_validation::validate_cutex_request(&request(json!({
                "authority": "native", "authorityChosen": true,
                "nativeMode": "vendor-preview", "skipPermissions": false,
            })))
            .is_ok()
        );
        assert!(
            super::super::contract_validation::validate_cutex_request(&request(json!({
                "authorityChosen": false,
            })))
            .is_err()
        );
        assert!(
            super::super::contract_validation::validate_cutex_request(&request(json!({
                "expectedRevision": 42,
            })))
            .is_err()
        );
    }

    #[test]
    fn validates_modes_from_this_session_and_resets_skip_when_returning_to_cutex() {
        let observed = Observed {
            runtime_id: "current".into(),
            authority: Authority::Cutex,
            mode: "default".into(),
            native_modes: vec![acp_approval::NativeMode {
                id: "vendor-preview".into(),
                name: "Preview".into(),
            }],
            skip_permissions: false,
            applied: true,
            code: None,
        };
        let native = json!({ "authority": "native", "nativeMode": "vendor-preview", "skipPermissions": true });
        let initial = Settings::default();
        assert_eq!(
            change(&initial, patch(native.clone()), None).unwrap_err(),
            "acp_approval_mode_unknown"
        );
        assert_eq!(
            change(
                &initial,
                patch(json!({ "skipPermissions": true })),
                Some(&observed)
            )
            .unwrap_err(),
            "acp_approval_native_required"
        );
        let chosen = change(&initial, patch(native), Some(&observed)).unwrap();
        assert_eq!(chosen.applied_mode(), "vendor-preview");
        assert!(chosen.skip());
        let cutex = change(
            &chosen,
            patch(json!({ "authority": "cutex" })),
            Some(&observed),
        )
        .unwrap();
        assert!(cutex.authority_chosen);
        assert!(!cutex.skip());
        assert_eq!(cutex.applied_mode(), "default");
        assert_eq!(cutex.native_mode, chosen.native_mode);
    }
}

use serde_json::{json, Value};

use super::{error, store_unavailable, UserInputExecutionError};
use crate::personal_assistants::{runtime_policy, Fault};
use crate::session::{model::CutexSessionRecord, store};

pub fn profile_error(failure: &anyhow::Error, stage: &str) -> UserInputExecutionError {
    let Some(fault) = failure.downcast_ref::<Fault>() else {
        return store_unavailable(anyhow::anyhow!("{failure:#}"));
    };
    let message = match fault.0 {
        runtime_policy::PROFILE_BINDING_MISMATCH =>
            "The assistant's configured account differs from its launch binding. Choose its original account or switch to a compatible account before starting it.",
        "assistant_profile_required" =>
            "Select an account for the assistant before starting it.",
        "assistant_profile_runtime_unsupported" | "assistant_provider_unqualified" =>
            "This account is incompatible with the assistant's pinned runtime.",
        _ => return UserInputExecutionError {
            stage: stage.into(),
            ..error(fault.0, format!("Assistant account change rejected ({})", fault.0), json!({}))
        },
    };
    UserInputExecutionError {
        stage: stage.into(),
        ..error(fault.0, message, json!({}))
    }
}

pub(super) struct Switch {
    before: CutexSessionRecord,
}

pub(super) fn prepare(
    session_id: &str,
    to: &str,
    model: Option<&str>,
    effort: Option<&str>,
) -> Result<Option<Switch>, UserInputExecutionError> {
    let before = store::shared_session_row(session_id).map_err(store_unavailable)?
        .ok_or_else(|| error("session_not_found", "the agent disappeared", json!({})))?;
    if !runtime_policy::normal_agent(&before).map_err(|e| profile_error(&e, "route"))? {
        return Ok(None);
    }
    let mut candidate = (*before).clone();
    candidate.profile = Some(to.into());
    candidate.model_defaults = model.map(str::to_owned);
    candidate.reasoning_defaults = effort.map(str::to_owned);
    runtime_policy::prepare_profile_change(&mut candidate).map_err(|e| profile_error(&e, "route"))?;
    if candidate.claude_session.is_none() && candidate.explicit_launch.is_some() {
        crate::launch::stock::current_configuration(&candidate).map_err(|failure|
            error("assistant_profile_target_unavailable",
                format!("Cannot launch this assistant on {to}: {failure:#}"), json!({ "profile": to }))
        )?;
    }
    Ok(Some(Switch { before: (*before).clone() }))
}

impl Switch {
    pub(super) fn restore_committed(&self, set: &Value, to: &str) -> Result<Value, UserInputExecutionError> {
        let expected_revision = set["revision"].as_u64().ok_or_else(||
            error("assistant_profile_recovery_unconfirmed", "The account write did not return a revision.", json!({}))
        )?;
        self.restore(expected_revision, to, false)?.ok_or_else(||
            error("assistant_profile_recovery_unconfirmed", "The committed account change was not found.", json!({}))
        )
    }

    /// A failed save response may follow a successful session commit (the IM
    /// projection is written afterwards). Recover from the observed row.
    pub(super) fn restore_if_committed(&self, previous_revision: u64, to: &str)
        -> Result<Option<Value>, UserInputExecutionError>
    {
        self.restore(previous_revision.saturating_add(1), to, true)
    }

    fn restore(&self, expected_revision: u64, to: &str, allow_original: bool)
        -> Result<Option<Value>, UserInputExecutionError>
    {
        let path = store::cutex_sessions_path().map_err(store_unavailable)?;
        store::with_locked_session_rows(&path, |rows| {
            let before = &self.before;
            let record = rows.session_mut(&before.cutex_session_id)
                .ok_or_else(|| anyhow::anyhow!("The assistant session disappeared."))?;
            // A second writer may have started a runtime or edited the account.
            // Restore only the change this switch committed on its own row.
            anyhow::ensure!(
                record.is_active()
                    && record.runtime_generation >= before.runtime_generation
                    && record.runtime_generation <= before.runtime_generation.saturating_add(1)
                    && record.runtime_pid.is_none()
                    && record.current_runtime_agent_id.is_none()
                    && record.app_server_runtime.is_none()
                    && record.app_server_launch_claim_id.is_none(),
                "The session changed or its runtime ownership could not be confirmed offline."
            );
            if allow_original && record.durable_revision() == expected_revision.saturating_sub(1)
                && record.profile == before.profile && record.profile_binding == before.profile_binding
            {
                return Ok(None);
            }
            anyhow::ensure!(record.durable_revision() == expected_revision && record.profile.as_deref() == Some(to),
                "The assistant's account has changed since the switch started.");
            record.profile.clone_from(&before.profile);
            record.profile_binding.clone_from(&before.profile_binding);
            record.provider_family.clone_from(&before.provider_family);
            record.model_defaults.clone_from(&before.model_defaults);
            record.reasoning_defaults.clone_from(&before.reasoning_defaults);
            record.reasoning_resolution.clone_from(&before.reasoning_resolution);
            if let (Some(current), Some(previous)) = (&mut record.claude_session, &before.claude_session) {
                current.model.clone_from(&previous.model);
            }
            let revision = record.bump_durable_revision()?;
            record.updated_at = chrono::Utc::now().to_rfc3339();
            let profile = record.profile.clone();
            rows.commit()?;
            Ok(Some(json!({ "revision": revision, "configuredProfile": profile })))
        }).map_err(store_unavailable)
    }
}

pub(super) fn restart_error(
    to: &str,
    launch: UserInputExecutionError,
    recovery: Result<(), UserInputExecutionError>,
) -> UserInputExecutionError {
    match recovery {
        Ok(()) => error("assistant_profile_start_failed",
            format!("The assistant could not start on {to}. It is back online on its previous account. {}", launch.message),
            json!({ "profile": to, "launchCode": launch.code })),
        Err(recovery) => recovery_error(to, launch, recovery),
    }
}

pub(super) fn recovery_error(
    to: &str,
    failure: UserInputExecutionError,
    recovery: UserInputExecutionError,
) -> UserInputExecutionError {
    let mut result = error("assistant_profile_recovery_unconfirmed",
        format!("The assistant could not switch to {to}, and recovery could not be confirmed. {} {}", failure.message, recovery.message),
        json!({ "profile": to, "causeCode": failure.code, "recoveryCode": recovery.code }));
    result.outcome_unknown = true;
    result
}

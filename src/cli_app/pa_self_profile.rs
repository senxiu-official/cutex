//! Host adapter for the accepted Personal Assistant Profile change.
use super::{management_archive, management_context};
use cutex::{
    agent_management::AgentArchiveRuntime,
    management::v2::user_input::{session_input_lock, UserInputExecutionError},
    personal_assistants::{self_actions, self_profile, Fault, Store},
    session::{pa_self_effects, store::shared_session_row},
};
use serde_json::{json, Value};

pub(super) fn apply(pa: &Store, intent: &self_actions::EffectIntent) -> anyhow::Result<Value> {
    let (revision, profile) = self_profile::change(intent)?;
    if let Some(receipt) = pa_self_effects::lookup_profile(intent)? {
        return Ok(receipt);
    }
    let session = intent.target().session_id();
    let lane = session_input_lock(session)?;
    let _reservation = lane.reserve()?;
    self_actions::verify_effect(pa, intent)?;
    let current = shared_session_row(session)?.ok_or(Fault("assistant_required"))?;
    let params = json!({"expectedRevision":revision,"profile":profile});
    let method = "cutex/session/profile/set";

    // Check the normal account, family, and pinned-runtime policy before
    // requesting a stop. The real write repeats these checks.
    management_context::mutate_management_v2_session_using(
        session,
        method,
        params.clone(),
        |_, _| Ok(()),
    )
    .map_err(profile_failure)?;

    let online = management_archive::runtime_registration_live(&current)?;
    let witness = self_profile::prepare_stop(pa, intent, &current, online)?;
    if online {
        let result = management_context::mutate_management_v2_session(
            session,
            "cutex/runtime/offline",
            json!({"expectedRuntimeGeneration":witness.generation(),"reason":"PA Profile change"}),
        )
        .map_err(runtime_failure)?;
        anyhow::ensure!(
            result["status"] == "offline",
            "PA Profile change is waiting for the exact runtime to stop"
        );
    }
    let offline = shared_session_row(session)?.ok_or(Fault("assistant_required"))?;
    management_archive::StoppingArchiveRuntime.verify_offline(&offline)?;
    let witness = self_profile::record_offline(pa, intent, &offline)?;
    let outcome = management_context::mutate_management_v2_session_using(
        session,
        method,
        params,
        |candidate, key| self_profile::persist_candidate(pa, intent, &witness, candidate, key),
    );
    if let Some(receipt) = pa_self_effects::lookup_profile(intent)? {
        return Ok(receipt);
    }
    outcome.map_err(profile_failure)
}

fn profile_failure(error: UserInputExecutionError) -> anyhow::Error {
    if !error.retryable
        && !error.outcome_unknown
        && matches!(
            error.code.as_str(),
            "claude_account_mismatch"
                | "provider_family_mismatch"
                | "profile_switch_cli_mismatch"
                | "assistant_profile_binding_mismatch"
                | "assistant_profile_runtime_unsupported"
                | "assistant_provider_unqualified"
                | "credential_missing"
        )
    {
        return self_profile::Refusal {
            code: error.code,
            message: error.message,
            details: error.details,
        }
        .into();
    }
    runtime_failure(error)
}

fn runtime_failure(error: UserInputExecutionError) -> anyhow::Error {
    anyhow::anyhow!("{}: {}", error.code, error.message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn account_mismatch_is_terminal_only_when_the_core_knows_the_outcome() {
        let base = UserInputExecutionError {
            stage: "route".into(),
            code: "claude_account_mismatch".into(),
            message: "This thread is pinned to a different account".into(),
            retryable: false,
            outcome_unknown: false,
            details: json!({"ownerActionRequired": true}),
        };
        let terminal = profile_failure(base.clone());
        let refusal = terminal.downcast_ref::<self_profile::Refusal>().unwrap();
        assert_eq!(refusal.code, base.code);
        assert_eq!(refusal.details, base.details);
        let mut unknown = base;
        unknown.outcome_unknown = true;
        assert!(profile_failure(unknown)
            .downcast_ref::<self_profile::Refusal>()
            .is_none());
    }
}

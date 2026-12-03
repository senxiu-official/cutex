//! Owner settlement of an interrupted PA Profile change. No session writes.
use super::{
    fault, require,
    self_actions::{self, EffectIntent, SelfActionOutcome},
    self_profile, self_settlement, Store,
};
use crate::{
    agent_bus::model::AgentRegistrationClass,
    management::{control_plane::HumanManagementPrincipal, v2::user_input::session_input_lock},
    session::{pa_self_effects, service::cutex_session_key_for_user_id, store as sessions},
};
use anyhow::Result;
use rusqlite::TransactionBehavior;
use serde_json::json;

#[derive(serde::Serialize)]
struct Review<'a> {
    assistant_revision: u64,
    session_revision: u64,
    runtime_generation: u64,
    native_thread: Option<&'a str>,
    cancel: bool,
}

pub(crate) fn cancel_as_owner(
    store: &Store,
    intent: &EffectIntent,
    owner: &HumanManagementPrincipal,
    expected_assistant_revision: u64,
    expected_session_revision: u64,
    expected_runtime_generation: u64,
    expected_native_thread_id: Option<&str>,
) -> Result<SelfActionOutcome> {
    settle(
        store,
        intent,
        owner,
        Review {
            assistant_revision: expected_assistant_revision,
            session_revision: expected_session_revision,
            runtime_generation: expected_runtime_generation,
            native_thread: expected_native_thread_id,
            cancel: true,
        },
    )
}

pub(crate) fn complete_as_owner(
    store: &Store,
    intent: &EffectIntent,
    owner: &HumanManagementPrincipal,
    expected_assistant_revision: u64,
    expected_session_revision: u64,
    expected_runtime_generation: u64,
    expected_native_thread_id: Option<&str>,
) -> Result<SelfActionOutcome> {
    settle(
        store,
        intent,
        owner,
        Review {
            assistant_revision: expected_assistant_revision,
            session_revision: expected_session_revision,
            runtime_generation: expected_runtime_generation,
            native_thread: expected_native_thread_id,
            cancel: false,
        },
    )
}

fn settle(
    store: &Store,
    intent: &EffectIntent,
    owner: &HumanManagementPrincipal,
    review: Review<'_>,
) -> Result<SelfActionOutcome> {
    let (original_revision, _) = self_profile::change(intent)?;
    require(
        intent.source().is_owner_instruction() && !intent.source().input_id().trim().is_empty(),
        "owner_instruction_required",
    )?;
    let target = intent.target();
    let session = target.session_id();
    let assistant = target.assistant_id();
    let settlement_digest =
        crate::approvals::request_digest(&json!(["ownerProfileSettlement", intent, review]));
    let _provisioning = store.provisioning_lock(assistant)?;
    let lane = session_input_lock(session)?;
    let _reservation = lane.reserve()?;
    let mut db = store.connection()?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    self_settlement::ensure_profile_plan(
        &tx,
        intent,
        review.assistant_revision,
        review.session_revision,
        review.runtime_generation,
        review.native_thread,
        review.cancel,
    )?;
    match self_actions::prior(
        &tx,
        target.actor_session(),
        intent.action_id(),
        intent.digest(),
    )? {
        Some(SelfActionOutcome::Accepted { intent: stored }) if &stored == intent => {}
        Some(SelfActionOutcome::Applied { receipt })
            if &receipt.target == target
                && &receipt.source == intent.source()
                && receipt.result["settlementDigest"] == settlement_digest =>
        {
            return Ok(SelfActionOutcome::Applied { receipt });
        }
        _ => return Err(fault("action_conflict")),
    }
    let row = Store::read(&tx, assistant)?;
    require(
        row.session_id.as_deref() == Some(session)
            && row.config.home_instance_id == target.instance_id(),
        "binding_conflict",
    )?;
    require(
        row.revision == review.assistant_revision,
        "revision_conflict",
    )?;
    let path = sessions::cutex_sessions_path()?;
    let outcome = sessions::with_locked_session_rows(&path, |rows| {
        let key = cutex_session_key_for_user_id(rows.committed(), session)
            .ok_or_else(|| fault("assistant_required"))?;
        let record = rows
            .session(&key)
            .ok_or_else(|| fault("assistant_required"))?;
        require(
            record.cutex_session_id == session
                && record.is_active()
                && record.retired_at.is_none()
                && record.agent_enabled
                && record.registration_class == AgentRegistrationClass::Persistent
                && record
                    .creation_action
                    .as_deref()
                    .and_then(|action| action.strip_prefix("human-agent:personal-assistant-"))
                    == Some(assistant),
            "binding_conflict",
        )?;
        require(
            record.durable_revision() == review.session_revision,
            "revision_conflict",
        )?;
        require(
            record.runtime_generation == review.runtime_generation,
            "stale_runtime_generation",
        )?;
        require(
            record.app_server_thread_id() == review.native_thread,
            "confirmation_stale",
        )?;

        let session_receipt = pa_self_effects::lookup_profile(intent)?;
        let mut result = json!({"settledBy":"owner","settlementDigest":settlement_digest,
            "cutexSessionId":session,"revision":review.session_revision,"assistantRevision":row.revision});
        if review.cancel {
            require(
                session_receipt.is_none(),
                "assistant_profile_effect_applied",
            )?;
            result["outcome"] = json!("cancelled");
        } else {
            let session_receipt =
                session_receipt.ok_or_else(|| fault("assistant_profile_effect_missing"))?;
            let (applied_revision, applied_profile) =
                self_profile::committed_profile(intent, original_revision, &session_receipt)?;
            let profile = record
                .profile
                .as_deref()
                .filter(|name| {
                    !name.trim().is_empty()
                        && name.len() <= 256
                        && !name.chars().any(char::is_control)
                })
                .ok_or_else(|| fault("invalid_profile"))?;
            let revision = self_profile::save_configured_profile(&tx, row, profile)?;
            result["outcome"] = json!("completed");
            result["assistantRevision"] = json!(revision);
            result["configuredProfile"] = json!(profile);
            result["originalConfiguredProfile"] = json!(applied_profile);
            result["originalSessionRevision"] = json!(applied_revision);
        }
        let outcome = self_actions::finish_effect_as_owner_in(&tx, intent, result, owner)?;
        tx.commit()?;
        Ok(outcome)
    })?;
    self_actions::publish(store, assistant);
    Ok(outcome)
}

//! The daemon worker executes its saved, target-bound PA intents.
use cutex::personal_assistants::{self_actions::EffectIntent, Store};
pub(super) fn settle(
    owner: &cutex::management::control_plane::HumanManagementPrincipal,
    id: &str,
    action: &str,
    request: &cutex::personal_assistants::self_settlement::SettlementRequest,
    context: &cutex::management::server::ManagementRequestContext,
) -> anyhow::Result<serde_json::Value> {
    cutex::personal_assistants::self_settlement::settle(
        &Store::open_default()?, owner, id, action, request, context,
        &mut super::management_archive::StoppingArchiveRuntime,
    )
}
pub(super) fn execute(intent: &EffectIntent) -> anyhow::Result<serde_json::Value> {
    cutex::personal_assistants::self_host::execute(
        &Store::open_default()?,
        intent,
        &mut super::management_archive::StoppingArchiveRuntime,
        |session, method, params| {
            if method == "pa-self/profile" {
                let intent: EffectIntent = serde_json::from_value(params)?;
                anyhow::ensure!(
                    intent.target().session_id() == session,
                    "PA profile target mismatch"
                );
                return super::pa_self_profile::apply(&Store::open_default()?, &intent);
            }
            anyhow::ensure!(
                method == "cutex/runtime/offline",
                "unsupported PA host callback"
            );
            super::management_context::mutate_management_v2_session(session, method, params)
                .map_err(|e| anyhow::anyhow!("{}: {}", e.code, e.message))
        },
    )
}

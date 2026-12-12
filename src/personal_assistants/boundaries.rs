//! Generic owner surfaces must direct dedicated PA identities to their own
//! orchestration. Internal lifecycle effects use the normal provider directly.
use super::{require, Store};
use anyhow::Result;

pub(crate) const REQUEST_REQUIRED: &str = "personal_assistant_request_required";

pub(crate) fn delegation_handler(id: &str) -> std::result::Result<(), crate::asks::store::AskError> {
    use crate::asks::store::AskError;
    if is_assistant_session(id).map_err(|_|AskError::new("persistence_unavailable","Cannot check recipient identity."))? {
        return Err(AskError::new(REQUEST_REQUIRED, "Send an asynchronous Personal Assistant request instead."));
    }
    Ok(())
}

pub(crate) fn is_assistant_session(id: &str) -> Result<bool> {
    let record = crate::session::store::shared_session_row(id)?;
    super::lifecycle::protects_session(id, record.as_deref())
}

pub fn individual_session(id: &str) -> Result<()> {
    require(
        !is_assistant_session(id)?,
        "personal_assistant_lifecycle_managed",
    )
}

pub fn individual_project(id: &str) -> Result<()> {
    if !Store::present()? {
        return Ok(());
    }
    let conn = Store::read_only(&Store::default_root()?)?;
    let bound:bool=conn.query_row("SELECT EXISTS(SELECT 1 FROM pa_assistants WHERE json_extract(body,'$.coordinationProjectId')=?1)",[id],|r|r.get(0))?;
    require(!bound, "personal_assistant_lifecycle_managed")
}

pub fn project_mutation(
    request: &crate::management::control_plane::HumanManagementProjectMutationRequest,
) -> Result<()> {
    use crate::management::control_plane::HumanManagementProjectMutationKind as Kind;
    if matches!(
        request.operation,
        Kind::Archive { .. }
            | Kind::Restore
            | Kind::Remove
            | Kind::AssignDirector { .. }
            | Kind::ClearDirector
            | Kind::RotateDirector { .. }
    ) {
        individual_project(request.project_id.as_str())?;
    }
    Ok(())
}

//! Generic owner surfaces must direct dedicated PA identities to their own
//! orchestration. Internal lifecycle effects use the normal provider directly.
use super::{require, Store};
use anyhow::Result;

pub(crate) const REQUEST_REQUIRED: &str = "personal_assistant_request_required";

pub(crate) fn delegation_handler(id: &str) -> std::result::Result<(), crate::asks::store::AskError> {
    classify_handler(is_assistant_session(id))
}

pub(crate) fn tell_handler(id: &str) -> std::result::Result<(), crate::asks::store::AskError> {
    classify_handler(retry_tell_identity(|| is_assistant_session(id), |delay| {
        crate::platform::lock_accounting::checked_operation!(RetrySleep, std::thread::sleep(delay))
    }))
}

fn retry_tell_identity(
    mut read: impl FnMut() -> Result<bool>,
    mut wait: impl FnMut(std::time::Duration),
) -> Result<bool> {
    for delay in [15, 30] {
        match read() {
            Err(error) if crate::store::sqlite_contention::describe(&error).is_some()
                && !crate::platform::lock_accounting::thread_holds_file_lock() => {
                let jitter = (uuid::Uuid::new_v4().as_u128() % 8) as u64;
                wait(std::time::Duration::from_millis(delay + jitter));
            }
            result => return result,
        }
    }
    read()
}

fn classify_handler(identity: Result<bool>) -> std::result::Result<(), crate::asks::store::AskError> {
    use crate::asks::store::AskError;
    if identity.map_err(|_|AskError::new("persistence_unavailable","Cannot check recipient identity."))? {
        return Err(AskError::new(REQUEST_REQUIRED, "Send an asynchronous Personal Assistant request instead."));
    }
    Ok(())
}

#[cfg(test)]
#[test]
fn tell_identity_retries_only_sqlite_contention_and_still_protects_assistants() {
    let mut attempts = 0;
    let mut waits = 0;
    let identity = retry_tell_identity(|| {
        attempts += 1;
        if attempts <= 2 {
            return Err(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_BUSY), None,
            ).into());
        }
        Ok(true)
    }, |_| waits += 1);
    assert_eq!(attempts, 3);
    assert_eq!(waits, 2);
    assert_eq!(classify_handler(identity).unwrap_err().code, REQUEST_REQUIRED);
    assert_eq!(classify_handler(retry_tell_identity(
        || anyhow::bail!("unexpected read error"), |_| panic!("must not retry"),
    )).unwrap_err().code, "persistence_unavailable");
}

#[cfg(test)]
thread_local! {
    pub(crate) static IDENTITY_BUSY_READS: std::cell::Cell<u8> = const { std::cell::Cell::new(0) };
}

pub(crate) fn is_assistant_session(id: &str) -> Result<bool> {
    #[cfg(test)]
    if IDENTITY_BUSY_READS.get() > 0 {
        IDENTITY_BUSY_READS.set(IDENTITY_BUSY_READS.get() - 1);
        return Err(rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_BUSY), None,
        ).into());
    }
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

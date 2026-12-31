//! `cutex/session/delete {expectedRevision?}`: permanently delete a cutex
//! session (durable record + native thread), and the delete-empty step of
//! `cutex/session/retire` (settings `archiveDeleteEmpty`, off on new installs).
//!
//! The app layer (`ManagementRequestContext::delete_session`) refuses a
//! session that is still referenced (Director / Operator / owned services:
//! `session_referenced`; a plain project membership is dropped with it) or busy
//! (active turn or launch in progress: `session_busy`), stops a running
//! runtime, saves a recovery copy of the record and rollout(s) under
//! `runtime/session-deletes/<UTC stamp>-<id>/`, deletes the native thread
//! (native `thread/delete` on a private app-server on the session's native
//! home; storage move as fallback) and finally removes the record.
//!
//! Emits `cutex/session/deleted` (on the deleted session's stream) after a
//! confirmed delete, also when a retire deleted an empty session
//! (`viaRetire: true`, no `cutex/session/retired` then).

use crate::platform::lock_accounting::checked_operation;
use serde_json::{json, Value};

use crate::management::control_plane::HumanManagementPrincipal;
use crate::management::server::{ManagementSessionDeleteHandler, ManagementSessionMutationHandler};

use super::repository::EventRepository;
use super::server::{
    append_cutex_event, invalid_user_input_error, post_operation_persistence_error,
    ValidatedCutexRequest,
};
use super::user_input::UserInputExecutionError;

pub const METHOD: &str = "cutex/session/delete";
pub const EVENT: &str = "cutex/session/deleted";

/// Read the roster and service references that prevent permanent deletion.
/// A plain project membership is cleaned up with the session.
pub fn blocking_references(session: &str) -> anyhow::Result<Value> {
    let id = crate::role_revision::CutexSessionId::new(session.to_string())
        .map_err(|_| anyhow::anyhow!("invalid cutex session id"))?;
    let provider = crate::agent_management::AgentManagementProvider::open_default()?;
    let found = provider.session_delete_references(&id)?;
    let services = crate::services::store::ServiceStore::open_default()?.load()
        .map_err(|error| anyhow::anyhow!(error.message))?;
    let owned_services: Vec<_> = services.services.values()
        .filter(|service| service.owner_cutex_session_id.as_deref() == Some(session) && service.owner_scope.is_session())
        .map(|service| &service.slug)
        .collect();
    if !found.blocks_delete() && owned_services.is_empty() {
        return Ok(Value::Null);
    }
    let mut blockers: Vec<_> = found.director_projects.iter()
        .map(|project| json!({"kind":"directorAuthority","projectId":project})).collect();
    blockers.extend(found.operator_grant_projects.iter()
        .map(|project| json!({"kind":"operatorGrant","projectId":project})));
    blockers.extend(owned_services.iter().map(|slug| json!({"kind":"ownedService","serviceSlug":slug})));
    let mut details = serde_json::to_value(found)?;
    details["ownedServices"] = json!(owned_services);
    details["blockingReferences"] = json!(blockers);
    Ok(details)
}

pub fn referenced_error(mut details: Value) -> UserInputExecutionError {
    let message = if details["nativeForkReferences"] == true {
        details["blockingReferences"] = json!([{"kind":"nativeFork"}]);
        "a fork of this session on the same runtime home still reads its history; delete that fork first"
    } else {
        "this session is still referenced (Director, Deputy or owned services); resolve those first"
    };
    UserInputExecutionError {
        code: "session_referenced".into(), message: message.into(), stage: "route".into(),
        retryable: false, outcome_unknown: false, details,
    }
}

pub fn deletion_retry_after_refresh(mut error: UserInputExecutionError) -> UserInputExecutionError {
    error.details["retryAction"] = json!("refreshAndRetry");
    error
}

/// Input of the app-layer delete handler.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionDeleteRequest {
    /// Durable revision the caller saw; `None` applies to the current one.
    pub expected_revision: Option<u64>,
    /// Retire path: delete only a session that never received input and
    /// return `{deleted: false}` (nothing changed) for any other session.
    pub only_if_empty: bool,
    /// Internal callback input, never accepted in the session request JSON.
    /// Project deletion records this stable recovery key before dispatch.
    pub project_recovery: Option<ProjectRecovery>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectRecovery {
    pub key: crate::role_revision::Sha256,
    pub retained_paths: Vec<std::path::PathBuf>,
}

pub fn project_recovery_path(key: &crate::role_revision::Sha256) -> anyhow::Result<std::path::PathBuf> {
    Ok(crate::config::paths::config_dir()?.join(project_recovery_relative(key)))
}

pub(super) fn project_recovery_relative(key: &crate::role_revision::Sha256) -> std::path::PathBuf {
    std::path::Path::new("runtime").join("session-deletes")
        .join(format!("project-v1-{}", key.as_str()))
}

/// Retain the private recovery directory across receipt writes and moves.
#[cfg(windows)]
pub struct SessionRecoveryGuard {
    _pin: super::storage_cleanup_fs::ArchiveDirectoryPin,
}

/// A project inventory may release this immediately. Deletion must retain
/// it until the state move, including while stopping and reloading the agent.
#[must_use]
pub struct SessionStateGuard {
    #[cfg(windows)]
    root: Option<crate::config::paths::windows::ManagedRoot>,
    #[cfg(windows)]
    paths: Option<(std::path::PathBuf, std::path::PathBuf)>,
    #[cfg(windows)]
    source: Option<super::storage_cleanup_fs::SessionDirectory>,
}

impl SessionStateGuard {
    pub fn hold(record: &crate::session::model::CutexSessionRecord) -> anyhow::Result<Self> {
        #[cfg(windows)]
        {
            use crate::config::paths::windows::{child_of_under, same_directory, ManagedRoot};
            let paths = Self::paths(record)?;
            let Some((recorded, expected)) = &paths else {
                return Ok(Self { root: None, paths, source: None });
            };
            let root = ManagedRoot::open(&crate::config::paths::config_dir()?)?;
            let recorded = root.resolve(recorded)?;
            let expected = root.resolve(expected)?;
            let parent = expected.parent().ok_or_else(|| anyhow::anyhow!("missing state parent"))?;
            let source = super::storage_cleanup_fs::SessionDirectory::pin(&root, &recorded, &expected)?;
            anyhow::ensure!(
                child_of_under(Some(root.path()), &recorded, parent)? && same_directory(&recorded, &expected)?,
                "session state is not in its managed agent directory"
            );
            Ok(Self { root: Some(root), paths, source })
        }
        #[cfg(not(windows))]
        {
            let _ = record;
            Ok(Self {})
        }
    }

    #[cfg(windows)]
    fn paths(
        record: &crate::session::model::CutexSessionRecord,
    ) -> anyhow::Result<Option<(std::path::PathBuf, std::path::PathBuf)>> {
        let (recorded, parent) = if let Some(session) = &record.dsh_session {
            (&session.state_dir, crate::config::paths::runtime_dir()?.join(session.flavor.state_root()))
        } else if let Some(session) = &record.claude_session {
            (&session.state_dir, crate::config::paths::runtime_dir()?.join("claude").join("sessions"))
        } else {
            return Ok(None);
        };
        let id = std::ffi::OsStr::new(&record.cutex_session_id);
        anyhow::ensure!(std::path::Path::new(id).file_name() == Some(id), "invalid session directory name");
        Ok(Some((recorded.clone(), parent.join(id))))
    }

    #[cfg(windows)]
    pub fn verify(&self, record: &crate::session::model::CutexSessionRecord) -> anyhow::Result<bool> {
        anyhow::ensure!(self.paths == Self::paths(record)?, "session state binding changed");
        if let Some((recorded, expected)) = &self.paths {
            if self.source.is_none() {
                // Never authorize an entry that appeared after an absent suffix.
                anyhow::ensure!(
                    !self.resolve(recorded)?.try_exists()? && !self.resolve(expected)?.try_exists()?,
                    "session state appeared"
                );
            }
        }
        Ok(self.source.is_some())
    }

    #[cfg(windows)]
    fn root(&self) -> anyhow::Result<&crate::config::paths::windows::ManagedRoot> {
        self.root.as_ref().ok_or_else(|| anyhow::anyhow!("missing managed session root"))
    }

    #[cfg(windows)]
    fn resolve(&self, path: &std::path::Path) -> anyhow::Result<std::path::PathBuf> {
        self.root()?.resolve(path)
    }

    /// A pending DSH swap can contain absolute names written through the
    /// configured alias. Pin its descendants while the caller replays it.
    #[cfg(windows)]
    pub fn pin_state_file(
        &self,
        path: &std::path::Path,
    ) -> anyhow::Result<(std::path::PathBuf, Vec<std::fs::File>)> {
        use crate::config::paths::windows::{direct_entry, hold_below};
        let (recorded, _) = self.paths.as_ref().ok_or_else(|| anyhow::anyhow!("missing session binding"))?;
        anyhow::ensure!(self.source.is_some(), "absent session directory");
        let state = self.resolve(recorded)?;
        let path = self.resolve(path)?;
        let parent = path.parent().ok_or_else(|| anyhow::anyhow!("missing swap parent"))?;
        let held = hold_below(Some(&state), parent)?
            .ok_or_else(|| anyhow::anyhow!("missing session swap directory"))?;
        direct_entry(&path)?;
        Ok((path, held))
    }

    #[cfg(windows)]
    pub fn prepare_recovery(
        &self,
        directory: &std::path::Path,
    ) -> anyhow::Result<(std::path::PathBuf, SessionRecoveryGuard)> {
        let path = self.resolve(directory)?;
        let pin = super::storage_cleanup_fs::prepare_session_recovery(self.root()?, &path)?;
        Ok((path, SessionRecoveryGuard { _pin: pin }))
    }

    #[cfg(windows)]
    pub fn move_to(self, recovery: &std::path::Path, name: &str) -> anyhow::Result<bool> {
        let Some(source) = self.source else { return Ok(false) };
        let root = self.root.as_ref().ok_or_else(|| anyhow::anyhow!("missing managed session root"))?;
        source.move_to(root, &root.resolve(recovery)?, name)?;
        Ok(true)
    }
}

/// Inventory/cleanup share the same ownership and path checks.
pub fn check_project_member_storage(
    record: &crate::session::model::CutexSessionRecord,
    retained: &[std::path::PathBuf],
) -> anyhow::Result<SessionStateGuard> {
    use super::project_delete::ensure_record_storage_separate;
    let guard = SessionStateGuard::hold(record)?;
    if let Some(session) = &record.dsh_session {
        let parent = crate::config::paths::runtime_dir()?.join(session.flavor.state_root());
        #[cfg(not(windows))]
        {
            let expected = parent.join(&record.cutex_session_id);
            anyhow::ensure!(crate::config::paths::same_managed_directory(&session.state_dir, &expected)?, "DSH state is not in its managed agent directory");
        }
        verify_managed_agent_directory(&session.state_dir, &parent)?;
        ensure_record_storage_separate(&session.state_dir, retained)?;
    } else if let Some(session) = &record.claude_session {
        let parent = crate::config::paths::runtime_dir()?.join("claude").join("sessions");
        #[cfg(not(windows))]
        {
            let expected = parent.join(&record.cutex_session_id);
            anyhow::ensure!(crate::config::paths::same_managed_directory(&session.state_dir, &expected)?, "Claude state is not in its managed agent directory");
        }
        verify_managed_agent_directory(&session.state_dir, &parent)?;
        ensure_record_storage_separate(&session.state_dir, retained)?;
        let recovery = crate::config::paths::runtime_dir()?.join("session-deletes");
        #[cfg(windows)]
        let recovery = guard.resolve(&recovery)?;
        for history in crate::runtime::claude::fork_history::session_delete_history(record)? {
            history.ensure_same_volume(&recovery)?;
            for path in history.paths() {
                ensure_record_storage_separate(&path, retained)?;
            }
        }
    } else if record.codex_session_id.is_some() {
        let native_home = match &record.explicit_launch {
            Some(launch) => launch.native_home.clone(),
            None => crate::launch::local_deployment::LocalDeployment::source_home()?,
        };
        for path in [native_home.join("sessions"), native_home.join("archived_sessions")] {
            ensure_record_storage_separate(&path, retained)?;
        }
    }
    super::archive_records::check_project_delete_source(record, retained)?;
    Ok(guard)
}

fn verify_managed_agent_directory(
    path: &std::path::Path,
    parent: &std::path::Path,
) -> anyhow::Result<()> {
    match path.canonicalize() {
        Ok(actual) => {
            let runtime = crate::config::paths::runtime_dir()?;
            let relative_parent = parent.strip_prefix(&runtime)?;
            let canonical_runtime = runtime.canonicalize()?;
            let expected = canonical_runtime.join(relative_parent)
                .join(path.file_name().ok_or_else(|| anyhow::anyhow!("missing session directory name"))?);
            anyhow::ensure!(actual == expected, "session data directory is redirected");
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    Ok(())
}

#[cfg(test)]
fn parse_params(params: &Value) -> Result<Option<u64>, UserInputExecutionError> {
    parse_delete_params(params).map(|(expected, _)| expected)
}

/// r290 P10 (B7): `{expectedRevision?, stopFirst?}`. `stopFirst: true` is the
/// owner's confirmed "停止并删除": a running turn is stopped (the
/// `cutex/turn/stop` path) before the delete instead of refusing it.
pub(super) fn parse_delete_params(params: &Value) -> Result<(Option<u64>, bool), UserInputExecutionError> {
    let object = params
        .as_object()
        .ok_or_else(|| invalid_user_input_error("params must be an object"))?;
    if let Some(key) = object.keys().find(|key| !matches!(key.as_str(), "expectedRevision" | "stopFirst")) {
        return Err(invalid_user_input_error(&format!("unknown parameter {key}")));
    }
    let stop_first = match object.get("stopFirst") {
        None | Some(Value::Null) => false,
        Some(Value::Bool(value)) => *value,
        Some(_) => return Err(invalid_user_input_error("stopFirst must be a boolean")),
    };
    let expected = match object.get("expectedRevision") {
        None | Some(Value::Null) => None,
        Some(_) => Some(super::server::required_safe_integer_param(object, "expectedRevision")?),
    };
    Ok((expected, stop_first))
}

/// r290 P10 (B7): how long a `stopFirst` delete waits, after the stop
/// returned, for the session to become deletable (turn end settled, launch
/// claim gone). Never deletes while the session is still busy.
const STOP_FIRST_SETTLE: std::time::Duration = std::time::Duration::from_secs(20);
const STOP_FIRST_POLL: std::time::Duration = std::time::Duration::from_millis(250);

/// A refusal the stop can clear (nothing was changed by the attempt).
fn busy_refusal(error: &UserInputExecutionError) -> bool {
    !error.outcome_unknown
        && (error.code == "session_busy" || error.code == crate::asks::pause_admission::ADMISSION_BUSY_CODE)
}

fn stop_timeout(stage: &str, message: String, last: Option<&UserInputExecutionError>) -> UserInputExecutionError {
    UserInputExecutionError {
        stage: stage.into(),
        code: "session_stop_timeout".into(),
        message,
        retryable: true,
        details: json!({
            "stopFirst": true,
            "deleted": false,
            "lastRefusal": last.map(|error| json!({ "code": error.code, "details": error.details })),
        }),
        outcome_unknown: false,
    }
}

/// r290 P10 (B7): delete; with `stop_first`, a busy refusal runs `stop` (the
/// owner's `cutex/turn/stop`: queue pause + stop hold, interrupt, wait) and
/// retries the delete until it is no longer busy or `settle` passed. The
/// delete handler re-checks busy under the session lane every time, so a
/// session with a running writer is never deleted.
fn delete_stopping_first(
    delete: &dyn Fn(&SessionDeleteRequest) -> Result<Value, UserInputExecutionError>,
    stop: &dyn Fn() -> Result<Value, UserInputExecutionError>,
    expected_revision: Option<u64>,
    stop_first: bool,
    settle: std::time::Duration,
) -> Result<Value, UserInputExecutionError> {
    let request = SessionDeleteRequest { expected_revision, only_if_empty: false, project_recovery: None };
    let first = delete(&request);
    let refusal = match first {
        Err(error) if stop_first && busy_refusal(&error) => error,
        other => return other,
    };
    match stop() {
        Ok(_) => {}
        Err(error) if error.code == "interrupt_timeout" => {
            return Err(stop_timeout("interrupt", format!("the running turn did not stop in time; nothing was deleted: {}", error.message), Some(&refusal)));
        }
        Err(error) => return Err(error),
    }
    // Keep the owner's revision fence across the stop and every retry. A
    // concurrent edit must be reviewed before a new destructive request.
    let request = SessionDeleteRequest { expected_revision, only_if_empty: false, project_recovery: None };
    let deadline = std::time::Instant::now() + settle;
    let mut last = refusal;
    loop {
        match delete(&request) {
            Ok(mut result) => {
                if let Some(object) = result.as_object_mut() {
                    object.insert("stoppedFirst".into(), Value::Bool(true));
                }
                return Ok(result);
            }
            Err(error) if busy_refusal(&error) => last = error,
            Err(error) => return Err(error),
        }
        if std::time::Instant::now() >= deadline {
            return Err(stop_timeout("route", "the session was stopped but is still busy; nothing was deleted, retry shortly".into(), Some(&last)));
        }
        checked_operation!(RetrySleep, std::thread::sleep(STOP_FIRST_POLL.min(settle)));
    }
}

fn require_owner(owner: Option<&HumanManagementPrincipal>) -> Result<(), UserInputExecutionError> {
    if owner.is_some() {
        return Ok(());
    }
    Err(UserInputExecutionError {
        stage: "route".into(),
        code: "cutex_method_denied".into(),
        message: "session delete requires the Management root credential".into(),
        retryable: false,
        details: json!({}),
        outcome_unknown: false,
    })
}

pub(super) fn dispatch(
    event_repository: &EventRepository,
    delete: ManagementSessionDeleteHandler,
    owner: Option<&HumanManagementPrincipal>,
    cutex_session_id: &str,
    session: &Value,
    request: &ValidatedCutexRequest,
    // r290 P10 (B7): the owner's `cutex/turn/stop` for this session, run only
    // for `stopFirst: true` when the delete was refused as busy.
    stop: &dyn Fn() -> Result<Value, UserInputExecutionError>,
) -> Result<Value, UserInputExecutionError> {
    require_owner(owner)?;
    let (expected_revision, stop_first) = parse_delete_params(&request.params)?;
    super::archive::require_archive_revision(
        session,
        request.params.as_object().expect("validated object"),
    ).map_err(|error| {
        if error.code == "revision_conflict" { deletion_retry_after_refresh(error) } else { error }
    })?;
    // The delete moves the session's state directory: stop its offline
    // history reader first and keep it stopped (Windows: open handles / cwd).
    let fence = super::history::fence_offline_reader(cutex_session_id);
    let result = delete_stopping_first(
        &|request: &SessionDeleteRequest| delete(cutex_session_id, request),
        stop,
        expected_revision,
        stop_first,
        STOP_FIRST_SETTLE,
    );
    super::history::invalidate_session(cutex_session_id);
    drop(fence);
    let result = result?;
    validate_receipt(&result, cutex_session_id)?;
    super::session_cache_lifecycle::forget(cutex_session_id);
    super::attachments::remove_session_attachments(cutex_session_id);
    super::owner_images::remove_session(cutex_session_id).map_err(post_operation_persistence_error)?;
    append_deleted_event(event_repository, cutex_session_id, session, request, &result, false)?;
    Ok(result)
}

/// `cutex/session/retire`: with `archiveDeleteEmpty` on (and the root
/// credential), an active session that never received input is deleted
/// instead of retired; the result is the delete receipt (`deleted: true`).
/// Anything else is the ordinary retire.
pub(super) fn dispatch_retire(
    event_repository: &EventRepository,
    delete: ManagementSessionDeleteHandler,
    mutate_session: ManagementSessionMutationHandler,
    owner: Option<&HumanManagementPrincipal>,
    cutex_session_id: &str,
    session: &Value,
    request: &ValidatedCutexRequest,
) -> Result<Value, UserInputExecutionError> {
    let object = super::archive::check_retire_fences(session, request)?;
    let active = session.get("lifecycle").and_then(Value::as_str) != Some("retired");
    if owner.is_some() && active && delete_empty_enabled() {
        let expected_revision = match object.get("expectedRevision") {
            None | Some(Value::Null) => None,
            Some(value) => value.as_u64(),
        };
        let fence = super::history::fence_offline_reader(cutex_session_id);
        let deleted = delete(
            cutex_session_id,
            &SessionDeleteRequest {
                expected_revision,
                only_if_empty: true,
                project_recovery: None,
            },
        );
        drop(fence);
        match deleted {
            Ok(result) if result.get("deleted").and_then(Value::as_bool) == Some(true) => {
                validate_receipt(&result, cutex_session_id)?;
                super::session_cache_lifecycle::forget(cutex_session_id);
                super::attachments::remove_session_attachments(cutex_session_id);
                super::owner_images::remove_session(cutex_session_id).map_err(post_operation_persistence_error)?;
                append_deleted_event(event_repository, cutex_session_id, session, request, &result, true)?;
                return Ok(result);
            }
            Ok(_) => {}
            // A refused delete changed nothing: archive as usual.
            Err(error) if retire_falls_back(&error) => {}
            Err(error) => return Err(error),
        }
    }
    super::archive::dispatch_session_retire(
        event_repository,
        mutate_session,
        cutex_session_id,
        session,
        request,
    )
}

/// Delete refusals that leave the session unchanged, so the retire proceeds.
fn retire_falls_back(error: &UserInputExecutionError) -> bool {
    !error.outcome_unknown
        && matches!(
            error.code.as_str(),
            "session_referenced" | "session_busy" | "session_delete_unsupported" | "session_delete_failed"
        )
}

fn delete_empty_enabled() -> bool {
    crate::config::store::load_codez_config_checked()
        .map(|config| config.archive_delete_empty)
        .unwrap_or(false)
}

fn validate_receipt(result: &Value, cutex_session_id: &str) -> Result<(), UserInputExecutionError> {
    let valid = result.get("deleted").and_then(Value::as_bool) == Some(true)
        && result.get("cutexSessionId").and_then(Value::as_str) == Some(cutex_session_id)
        && result.get("backupPath").and_then(Value::as_str).is_some()
        && result.get("deletedAt").and_then(Value::as_str).is_some();
    if valid {
        Ok(())
    } else {
        Err(post_operation_persistence_error(anyhow::anyhow!(
            "session delete returned an invalid receipt"
        )))
    }
}

fn append_deleted_event(
    event_repository: &EventRepository,
    cutex_session_id: &str,
    session: &Value,
    request: &ValidatedCutexRequest,
    result: &Value,
    via_retire: bool,
) -> Result<(), UserInputExecutionError> {
    if let Some(epoch) = session["createdAt"].as_str() {
        super::file_data::session_deleted(cutex_session_id,epoch);
    }
    append_cutex_event(
        event_repository,
        cutex_session_id,
        super::model::EventCorrelation {
            thread_id: session
                .pointer("/native/threadId")
                .and_then(Value::as_str)
                .map(str::to_string),
            management_request_id: Some(request.request_id.clone()),
            ..Default::default()
        },
        EVENT,
        event_params(cutex_session_id, result, via_retire),
    )
    .map_err(post_operation_persistence_error)
}

pub(super) fn event_params(cutex_session_id: &str, result: &Value, via_retire: bool) -> Value {
    json!({
        "cutexSessionId": cutex_session_id,
        "threadId": result.get("threadId").cloned().unwrap_or(Value::Null),
        "viaRetire": via_retire,
        "backupPath": result.get("backupPath").cloned().unwrap_or(Value::Null),
        "deletedAt": result.get("deletedAt").cloned().unwrap_or(Value::Null),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    #[cfg(windows)]
    #[test]
    fn windows_session_delete_pins_the_configured_alias_and_rejects_redirected_children() -> anyhow::Result<()> {
        use crate::config::instance::{scoped_test_selection, Selection};
        use crate::platform::shared_assets::link_directory;
        use crate::session::model::{CutexSessionRecord, CutexSessionRuntimeBackend};
        use std::fs;
        let base = std::env::temp_dir().join(format!("state-{}", uuid::Uuid::new_v4()));
        let real = base.join("real");
        let alias = base.join("alias");
        fs::create_dir_all(&real)?;
        link_directory(&real, &alias)?;
        let home = alias.join("instance");
        let _selection = scoped_test_selection(Selection::Custom(home.clone()));
        let runtime = home.join("runtime");
        let id = "cutex.alias-test";
        let state = runtime.join("dsh").join(id);
        fs::create_dir_all(&state)?;
        fs::write(state.join("marker"), b"original")?;
        let mut record = CutexSessionRecord::new(
            id.into(), None, "host".into(), home.display().to_string(), None,
        )?;
        record.runtime_backend = CutexSessionRuntimeBackend::Dsh;
        record.dsh_session = Some(serde_json::from_value(json!({
            "thread_id": "fixture", "state_dir": state, "node": "node", "adapter": "adapter",
            "dsh_cli": "dsh", "patch": "patch", "install_root": "install", "spike": false
        }))?);
        let recovery = runtime.join("session-deletes/test");
        let parent = runtime.join("dsh");
        let moved = runtime.join("other");
        fs::rename(&parent, &moved)?;
        link_directory(&moved.canonicalize()?, &parent)?;
        assert!(SessionStateGuard::hold(&record).is_err());
        fs::remove_dir(&parent)?;
        fs::rename(&moved, &parent)?;
        let guard = check_project_member_storage(&record, &[])?;
        assert!(fs::rename(&alias, base.join("changed")).is_err());
        assert!(fs::rename(&parent, &moved).is_err());
        assert!(fs::rename(&state, parent.join("foreign")).is_err());
        let outside = base.join("outside");
        fs::create_dir(&outside)?;
        let (file, _parents) = guard.pin_state_file(&state.join("marker"))?;
        assert_eq!(file.canonicalize()?, state.join("marker").canonicalize()?);
        assert!(guard.pin_state_file(&runtime.join("other/marker")).is_err());
        let linked = state.join("linked");
        link_directory(&outside, &linked)?;
        assert!(guard.pin_state_file(&linked.join("marker")).is_err());
        fs::remove_dir(&linked)?;
        let recovery_parent = recovery.parent().unwrap();
        link_directory(&outside, recovery_parent)?;
        assert!(guard.prepare_recovery(&recovery).is_err());
        assert!(!outside.join("test").exists());
        fs::remove_dir(recovery_parent)?;
        let (physical, pin) = guard.prepare_recovery(&recovery)?;
        assert!(guard.verify(&record)?);
        assert!(guard.move_to(&physical, "dsh-state")?);
        assert_eq!(fs::read(recovery.join("dsh-state/marker"))?, b"original");
        assert!(!state.exists());
        drop(pin);
        fs::remove_dir(&alias)?;
        fs::remove_dir_all(base)?;
        Ok(())
    }

    static CALLS: Mutex<Vec<(String, SessionDeleteRequest)>> = Mutex::new(Vec::new());
    type R = Result<Value, UserInputExecutionError>;

    fn receipt(id: &str) -> Value {
        json!({
            "cutexSessionId": id,
            "deleted": true,
            "threadId": "018a0000-0000-7000-8000-000000000001",
            "nativeDelete": "thread/delete",
            "runtimeStopped": false,
            "backupPath": "C:/x/session-deletes/20261007T000000Z-cutex.s1",
            "deletedAt": "2026-10-07T00:00:00Z",
        })
    }

    fn ok_handler(id: &str, request: &SessionDeleteRequest) -> Result<Value, UserInputExecutionError> {
        CALLS.lock().unwrap().push((id.to_string(), request.clone()));
        Ok(receipt(id))
    }

    fn refusing_handler(_: &str, _: &SessionDeleteRequest) -> Result<Value, UserInputExecutionError> {
        panic!("handler must not run")
    }

    fn no_stop() -> Result<Value, UserInputExecutionError> {
        panic!("stop must not run")
    }

    fn refusal(code: &str, details: Value) -> UserInputExecutionError {
        UserInputExecutionError {
            stage: "route".into(),
            code: code.into(),
            message: String::new(),
            retryable: true,
            details,
            outcome_unknown: false,
        }
    }

    // r290 P10 (B7) ------------------------------------------------------

    #[test]
    fn stop_first_param_is_an_optional_boolean() {
        assert_eq!(parse_delete_params(&json!({})).unwrap(), (None, false));
        assert_eq!(parse_delete_params(&json!({ "stopFirst": true, "expectedRevision": 3 })).unwrap(), (Some(3), true));
        assert_eq!(parse_delete_params(&json!({ "stopFirst": null })).unwrap(), (None, false));
        assert!(parse_delete_params(&json!({ "stopFirst": "yes" })).is_err());
        assert!(parse_delete_params(&json!({ "interrupt": true })).is_err());
    }

    #[test]
    fn busy_delete_without_stop_first_is_refused_and_never_stops() {
        let busy = |_: &SessionDeleteRequest| -> R { Err(refusal("session_busy", json!({ "activeTurnId": "t", "canStopFirst": true }))) };
        let error = delete_stopping_first(&busy, &no_stop, Some(4), false, std::time::Duration::ZERO).unwrap_err();
        assert_eq!(error.code, "session_busy");
        assert_eq!(error.details["canStopFirst"], true);
    }

    #[test]
    fn stop_first_stops_then_deletes_once_idle() {
        use std::cell::{Cell, RefCell};
        let stopped = Cell::new(false);
        let seen = RefCell::new(Vec::new());
        let delete = |request: &SessionDeleteRequest| -> R {
            seen.borrow_mut().push(request.clone());
            // Busy until the stop ran, then one more busy poll (turn end settling).
            if !stopped.get() || seen.borrow().len() == 2 {
                return Err(refusal("session_busy", json!({ "activeTurnId": "t" })));
            }
            Ok(receipt("cutex.s1"))
        };
        let stop = || -> R { stopped.set(true); Ok(json!({ "interruptedTurnId": "t" })) };
        let result = delete_stopping_first(&delete, &stop, Some(4), true, std::time::Duration::from_secs(5)).unwrap();
        assert_eq!(result["deleted"], true);
        assert_eq!(result["stoppedFirst"], true);
        assert!(stopped.get());
        let seen = seen.borrow();
        assert_eq!(seen.len(), 3);
        assert_eq!(seen[0].expected_revision, Some(4), "the first attempt keeps the caller's revision");
        assert!(seen[1..].iter().all(|r| r.expected_revision == Some(4) && !r.only_if_empty));
    }

    #[test]
    fn stop_first_on_an_idle_session_just_deletes() {
        let ok = |_: &SessionDeleteRequest| -> R { Ok(receipt("cutex.s1")) };
        let result = delete_stopping_first(&ok, &no_stop, None, true, std::time::Duration::ZERO).unwrap();
        assert!(result.get("stoppedFirst").is_none());
    }

    #[test]
    fn stop_first_times_out_with_a_clear_code_and_never_deletes_a_busy_session() {
        let busy = |_: &SessionDeleteRequest| -> R { Err(refusal("session_busy", json!({ "activeTurnId": "t" }))) };
        let stop = || -> R { Ok(json!({})) };
        let error = delete_stopping_first(&busy, &stop, None, true, std::time::Duration::from_millis(10)).unwrap_err();
        assert_eq!(error.code, "session_stop_timeout");
        assert_eq!(error.details["deleted"], false);
        assert_eq!(error.details["lastRefusal"]["code"], "session_busy");
        let slow = || -> R { Err(refusal("interrupt_timeout", json!({}))) };
        let error = delete_stopping_first(&busy, &slow, None, true, std::time::Duration::ZERO).unwrap_err();
        assert_eq!(error.code, "session_stop_timeout");
    }

    #[test]
    fn stop_first_keeps_other_refusals() {
        let referenced = |_: &SessionDeleteRequest| -> R { Err(refusal("session_referenced", json!({}))) };
        let error = delete_stopping_first(&referenced, &no_stop, None, true, std::time::Duration::ZERO).unwrap_err();
        assert_eq!(error.code, "session_referenced");
    }

    #[test]
    fn stop_first_keeps_the_revision_fence_if_the_session_changes() {
        let stopped = std::cell::Cell::new(false);
        let delete = |request: &SessionDeleteRequest| -> R {
            if !stopped.get() {
                return Err(refusal("session_busy", json!({})));
            }
            assert_eq!(request.expected_revision, Some(4));
            Err(refusal("revision_conflict", json!({"currentRevision": 5})))
        };
        let stop = || -> R { stopped.set(true); Ok(json!({})) };
        let error = delete_stopping_first(&delete, &stop, Some(4), true, std::time::Duration::ZERO).unwrap_err();
        assert_eq!(error.code, "revision_conflict");
    }

    #[test]
    fn stop_first_requires_the_owner() {
        let (root, repository) = repository();
        let session = json!({ "revision": 7 });
        let denied = dispatch(&repository, refusing_handler, None, "cutex.s1", &session,
            &request(METHOD, json!({ "stopFirst": true })), &no_stop).unwrap_err();
        assert_eq!(denied.code, "cutex_method_denied");
        std::fs::remove_dir_all(root).ok();
    }

    fn request(method: &str, params: Value) -> ValidatedCutexRequest {
        ValidatedCutexRequest {
            request_id: "delete-req-1".into(),
            method: method.into(),
            params,
        }
    }

    fn repository() -> (std::path::PathBuf, EventRepository) {
        let root = std::env::temp_dir().join(format!("cutex-v2-delete-{}", uuid::Uuid::new_v4()));
        let repository = EventRepository::open(&root, crate::platform::host::current_host_name())
            .expect("open event repository");
        (root, repository)
    }

    #[test]
    fn params_accept_only_optional_expected_revision() {
        assert_eq!(parse_params(&json!({})).unwrap(), None);
        assert_eq!(parse_params(&json!({ "expectedRevision": null })).unwrap(), None);
        assert_eq!(parse_params(&json!({ "expectedRevision": 4 })).unwrap(), Some(4));
        for bad in [
            json!({ "expectedRevision": "4" }),
            json!({ "sessionId": "cutex.s1" }),
            json!({ "expectedRevision": 4, "force": true }),
            json!([]),
        ] {
            assert!(parse_params(&bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn delete_requires_root_checks_revision_and_emits_deleted_event() {
        let (root, repository) = repository();
        let session = json!({ "revision": 7, "native": { "threadId": "t-1" } });
        let denied = dispatch(&repository, refusing_handler, None, "cutex.s1", &session,
            &request(METHOD, json!({})), &no_stop).unwrap_err();
        assert_eq!(denied.code, "cutex_method_denied");
        let owner = HumanManagementPrincipal::authenticated();
        let conflict = dispatch(&repository, refusing_handler, Some(&owner), "cutex.s1", &session,
            &request(METHOD, json!({ "expectedRevision": 6 })), &no_stop).unwrap_err();
        assert_eq!(conflict.code, "revision_conflict");
        assert_eq!(conflict.details["retryAction"], "refreshAndRetry");
        let result = dispatch(&repository, ok_handler, Some(&owner), "cutex.s1", &session,
            &request(METHOD, json!({ "expectedRevision": 7 })), &no_stop).unwrap();
        assert_eq!(result["deleted"], true);
        let calls = CALLS.lock().unwrap().clone();
        assert!(calls.iter().any(|(id, call)| id == "cutex.s1"
            && call == &SessionDeleteRequest { expected_revision: Some(7), only_if_empty: false, project_recovery: None }));
        let page = repository.page(super::super::repository::ReplayQuery::default()).unwrap();
        assert_eq!(page.events.len(), 1);
        let event = page.events[0].cutex.as_ref().unwrap();
        assert_eq!(event.method, EVENT);
        assert_eq!(event.params["viaRetire"], false);
        assert_eq!(event.params["threadId"], "018a0000-0000-7000-8000-000000000001");
        std::fs::remove_dir_all(root).ok();
    }

    /// Offline history, then delete: the warm offline reader is gone before
    /// the handler moves the state directory and cannot restart during it.
    #[cfg(target_os = "linux")]
    #[test]
    fn offline_reader_is_stopped_before_the_delete_moves_the_state() {
        // Post-delete image cleanup resolves the default runtime directory.
        if crate::test_support::test_runs_in_private_home(
            "management::v2::session_delete::tests::offline_reader_is_stopped_before_the_delete_moves_the_state",
        ) {
            return;
        }
        use super::super::history::reader_probe;
        fn handler(id: &str, _: &SessionDeleteRequest) -> Result<Value, UserInputExecutionError> {
            let dir = reader_probe::dir(id);
            assert_eq!(reader_probe::holders(&dir), Vec::<u32>::new(), "the offline reader still holds the state the delete moves");
            assert!(reader_probe::read(id).is_err(), "no offline reader starts during the delete");
            Ok(receipt(id))
        }
        let (root, repository) = repository();
        let id = format!("cutex.delete-reader-{}", uuid::Uuid::new_v4());
        let dir = reader_probe::session(&id);
        reader_probe::read(&id).unwrap();
        assert!(!reader_probe::holders(&dir).is_empty());
        let owner = HumanManagementPrincipal::authenticated();
        let session = json!({ "revision": 7, "native": { "threadId": "t-1" } });
        dispatch(&repository, handler, Some(&owner), &id, &session, &request(METHOD, json!({})), &no_stop).unwrap();
        assert_eq!(reader_probe::spawns(&id), 1);
        super::super::history::evict_offline_reader(&id);
        let _ = std::fs::remove_dir_all(dir);
        std::fs::remove_dir_all(root).ok();
    }

    #[test]
    fn mismatched_receipt_is_rejected_before_the_event() {
        fn other(_: &str, _: &SessionDeleteRequest) -> Result<Value, UserInputExecutionError> {
            Ok(receipt("cutex.other"))
        }
        let (root, repository) = repository();
        let owner = HumanManagementPrincipal::authenticated();
        let error = dispatch(&repository, other, Some(&owner), "cutex.s1", &json!({ "revision": 1 }),
            &request(METHOD, json!({})), &no_stop).unwrap_err();
        assert_eq!(error.code, "event_persistence_unavailable");
        assert!(repository.page(super::super::repository::ReplayQuery::default()).unwrap().events.is_empty());
        std::fs::remove_dir_all(root).ok();
    }

    #[test]
    fn retire_without_root_or_of_a_retired_session_never_deletes() {
        fn retire(_: &str, _: &str, _: Value) -> Result<Value, UserInputExecutionError> {
            Ok(json!({
                "cutexSessionId": "cutex.s1", "revision": 8, "lifecycle": "retired",
                "runtimeGeneration": 0, "status": "offline", "retiredAt": "2026-10-07T00:00:00Z",
            }))
        }
        let (root, repository) = repository();
        let session = json!({ "revision": 7, "lifecycle": "active", "runtime": { "runtimeGeneration": 0 } });
        let result = dispatch_retire(&repository, refusing_handler, retire, None, "cutex.s1",
            &session, &request("cutex/session/retire", json!({}))).unwrap();
        assert_eq!(result["lifecycle"], "retired");
        let page = repository.page(super::super::repository::ReplayQuery::default()).unwrap();
        assert_eq!(page.events[0].cutex.as_ref().unwrap().method, "cutex/session/retired");
        std::fs::remove_dir_all(root).ok();
    }

    #[test]
    fn only_refusals_that_changed_nothing_fall_back_to_retire() {
        let refusal = |code: &str, outcome_unknown: bool| UserInputExecutionError {
            stage: "route".into(),
            code: code.into(),
            message: String::new(),
            retryable: false,
            details: json!({}),
            outcome_unknown,
        };
        for code in ["session_referenced", "session_busy", "session_delete_unsupported", "session_delete_failed"] {
            assert!(retire_falls_back(&refusal(code, false)), "{code}");
        }
        assert!(!retire_falls_back(&refusal("persistence_uncertain", true)));
        assert!(!retire_falls_back(&refusal("session_delete_failed", true)));
        assert!(!retire_falls_back(&refusal("revision_conflict", false)));
    }

    #[test]
    fn delete_result_and_event_match_the_registry() {
        let validation = super::super::contract_validation::validate_cutex_response;
        validation(&json!({
            "contractVersion": 2, "requestId": "r", "cutexSessionId": "cutex.s1",
            "cutex": { "method": METHOD, "result": receipt("cutex.s1") },
        }))
        .expect("delete response matches the registry");
        validation(&json!({
            "contractVersion": 2, "requestId": "r", "cutexSessionId": "cutex.s1",
            "cutex": { "method": "cutex/session/retire", "result": receipt("cutex.s1") },
        }))
        .expect("retire may answer with a delete receipt");
        let mut event = event_params("cutex.s1", &receipt("cutex.s1"), true);
        super::super::contract_validation::validate_cutex_event_message(&json!({
            "method": EVENT, "params": event.clone(),
        }))
        .expect("deleted event matches the registry");
        event["unexpected"] = json!(1);
        assert!(super::super::contract_validation::validate_cutex_event_message(&json!({
            "method": EVENT, "params": event,
        }))
        .is_err());
        for params in [json!({}), json!({ "expectedRevision": 3 })] {
            super::super::contract_validation::validate_cutex_request(&json!({
                "requestId": "r", "method": METHOD, "params": params,
            }))
            .expect("delete request is valid");
        }
        assert!(super::super::contract_validation::validate_cutex_request(&json!({
            "requestId": "r", "method": METHOD, "params": { "force": true },
        }))
        .is_err());
    }
}

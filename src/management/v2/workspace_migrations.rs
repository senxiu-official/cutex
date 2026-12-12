//! Owner-authorized, resumable migration of privately allocated workspaces.
use super::{
    archive_records as records,
    storage_cleanup_fs::{self as files, workspace_copy},
    storage_directories::{self as directories, WorkspaceRoot},
};
use crate::session::{model::CutexSessionRecord, service::cutex_session_launch_cwd, store};
use anyhow::{ensure, Context};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::HashSet,
    net::TcpStream,
    path::{Path, PathBuf},
    sync::{Mutex, OnceLock},
    time::Duration,
};
use uuid::Uuid;

const PATH: &str = "/v2/storage/workspace-migrations";
const PREVIEW: &str = "/v2/storage/workspace-migrations/preview";
const JOBS: &str = "runtime/storage/workspace-migrations";
const MAX_ITEMS: usize = 100;

/// Daemon callbacks use the ordinary lifecycle of the existing thread. An
/// unknown or busy observation must never authorize a stop.
pub struct Runtime {
    pub idle: fn(&CutexSessionRecord) -> anyhow::Result<Option<bool>>,
    pub stop: fn(&CutexSessionRecord) -> anyhow::Result<()>,
    pub owner_allows_restore: fn(&str) -> anyhow::Result<bool>,
    pub startup_wants_online: fn(&CutexSessionRecord) -> anyhow::Result<bool>,
    pub restart: fn(
        &CutexSessionRecord,
        &str,
        &crate::management::control_plane::HumanManagementPrincipal,
    ) -> anyhow::Result<()>,
    pub release: fn(&str),
}

static RUNTIME: OnceLock<Runtime> = OnceLock::new();
static WORKER: Mutex<bool> = Mutex::new(false);
static QUEUE_PREFERENCE: Mutex<Option<(String, chrono::DateTime<chrono::Utc>)>> = Mutex::new(None);

fn replace_queue_preference(item: Option<&Item>) -> Option<String> {
    let next = item.map(|item| (
        item.session_id.clone(),
        item.idle_since.unwrap_or_else(chrono::Utc::now) + worker::WAIT_LIMIT,
    ));
    let mut preference = QUEUE_PREFERENCE.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let previous = std::mem::replace(&mut *preference, next);
    previous.map(|(id, _)| id)
        .filter(|id| preference.as_ref().is_none_or(|(current, _)| current != id))
}

/// Let a migration claim the idle boundary before automatic owner-queue
/// delivery. Existing delegation leases may still make progress.
pub fn defers_automatic_queue(id: &str) -> anyhow::Result<bool> {
    let waiting = QUEUE_PREFERENCE.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
        .as_ref().is_some_and(|(current, deadline)| current == id && *deadline > chrono::Utc::now());
    Ok(waiting && crate::asks::store::AskStore::open_default()?.try_has_delegation_lease(id)? != Some(true))
}
thread_local! {
    static EFFECT: std::cell::RefCell<Option<String>> = const { std::cell::RefCell::new(None) };
}

fn with_runtime_effect<T>(id: &str, operation: impl FnOnce() -> T) -> T {
    struct Restore(Option<String>);
    impl Drop for Restore {
        fn drop(&mut self) {
            EFFECT.with(|effect| effect.replace(self.0.take()));
        }
    }
    let _restore = Restore(EFFECT.with(|effect| effect.replace(Some(id.to_owned()))));
    operation()
}

pub fn blocks_runtime(row: &CutexSessionRecord) -> bool {
    row.workspace_migration_id.is_some()
        && !EFFECT.with(|effect| effect.borrow().as_deref() == Some(&row.cutex_session_id))
}

pub fn blocks_admission(id: &str) -> anyhow::Result<bool> {
    Ok(store::shared_session_row(id)?.is_some_and(|row| blocks_runtime(&row)))
}

pub fn ensure_lifecycle_unheld(
    row: &CutexSessionRecord,
) -> Result<(), crate::agent_management::AgentManagementError> {
    if row.workspace_migration_id.is_some() {
        return Err(crate::agent_management::AgentManagementError::Conflict(
            "workspace_migration_in_progress",
        ));
    }
    Ok(())
}

pub fn install(runtime: Runtime) -> anyhow::Result<()> {
    RUNTIME
        .set(runtime)
        .map_err(|_| anyhow::anyhow!("workspace migration runtime already installed"))?;
    spawn(crate::config::paths::config_dir()?)
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Binding {
    cwd: String,
    managed_cwd: Option<String>,
    temp_root_id: Option<String>,
    writable_roots: Vec<String>,
}

impl Binding {
    fn of(row: &CutexSessionRecord) -> Self {
        Self {
            cwd: row.cwd.clone(),
            managed_cwd: row.managed_cwd.clone(),
            temp_root_id: row.runtime_temp_root_id.clone(),
            writable_roots: row.sandbox_writable_roots.clone(),
        }
    }

    fn relocate(
        &self,
        source: &Path,
        new_path: &Path,
        temp: Option<String>,
    ) -> anyhow::Result<Self> {
        let replace = |value: &str| -> anyhow::Result<String> {
            let path = Path::new(value);
            if super::archived_workspace::path_within(path, source) {
                let relative: PathBuf = path
                    .components()
                    .skip(source.components().count())
                    .collect();
                let relocated = if relative.as_os_str().is_empty() {
                    new_path.to_path_buf()
                } else {
                    new_path.join(relative)
                };
                return Ok(relocated
                    .to_str()
                    .context("workspace path is not Unicode")?
                    .into());
            }
            Ok(value.into())
        };
        Ok(Self {
            cwd: replace(&self.cwd)?,
            managed_cwd: self.managed_cwd.as_deref().map(replace).transpose()?,
            temp_root_id: temp,
            writable_roots: self
                .writable_roots
                .iter()
                .map(|root| replace(root))
                .collect::<anyhow::Result<_>>()?,
        })
    }

    fn apply(&self, row: &mut CutexSessionRecord) -> anyhow::Result<()> {
        row.cwd.clone_from(&self.cwd);
        row.managed_cwd.clone_from(&self.managed_cwd);
        row.runtime_temp_root_id.clone_from(&self.temp_root_id);
        row.sandbox_writable_roots.clone_from(&self.writable_roots);
        if let Some(previous) = &row.creator_path_snapshot {
            row.creator_path_snapshot =
                Some(crate::agent_management::creator_paths::Snapshot::capture(
                    row,
                    previous.owner_approved,
                )?);
        }
        row.bump_durable_revision()?;
        row.updated_at = chrono::Utc::now().to_rfc3339();
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Plan {
    session_id: String,
    thread_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    created_at: Option<String>,
    revision: u64,
    host: String,
    source: PathBuf,
    identity: (u64, u64),
    old: Binding,
    workspace_target: WorkspaceRoot,
    temp_target: WorkspaceRoot,
    copy: bool,
}

impl Plan {
    fn confirmation(&self) -> anyhow::Result<String> {
        Ok(
            crate::role_revision::sha256_bytes(&serde_json::to_vec(self)?)
                .as_str()
                .to_owned(),
        )
    }

    fn matches(&self, row: &CutexSessionRecord) -> bool {
        row.app_server_thread_id() == Some(self.thread_id.as_str())
            && self.created_at.as_ref().is_none_or(|created| created == &row.created_at)
            && row.host_id == self.host
            && row.is_active()
            && !row.is_retired()
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
enum Stage {
    WaitingForIdle,
    Stopping,
    Copying,
    Restarting,
    RollingBack,
    Complete,
    Failed,
}
impl Stage {
    fn terminal(self) -> bool {
        matches!(self, Self::Complete | Self::Failed)
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Selection {
    session_id: String,
    confirmation: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Start {
    request_id: Uuid,
    sessions: Vec<Selection>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Preview {
    session_ids: Vec<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Item {
    session_id: String,
    stage: Stage,
    plan: Option<Plan>,
    restore_online: bool,
    target: Option<(PathBuf, (u64, u64))>,
    next: Option<Binding>,
    reason_code: Option<String>,
    #[serde(default)]
    entered_at: Option<chrono::DateTime<chrono::Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    idle_since: Option<chrono::DateTime<chrono::Utc>>,
    #[serde(default)]
    stop_started: Option<bool>,
    #[serde(default)]
    rollback_attempts: u8,
    #[serde(default)]
    retry_at: Option<chrono::DateTime<chrono::Utc>>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Job {
    input: Start,
    queued_at: chrono::DateTime<chrono::Utc>,
    items: Vec<Item>,
}

fn job_path(home: &Path, id: Uuid) -> PathBuf {
    home.join(JOBS).join(format!("{id}.json"))
}

fn save(home: &Path, job: &Job) -> anyhow::Result<()> {
    records::write(&job_path(home, job.input.request_id), job)
}

fn cancel_path(home: &Path, id: Uuid) -> PathBuf {
    home.join(JOBS).join(format!("cancel-{id}.json"))
}

fn ids_valid<'a>(ids: impl IntoIterator<Item = &'a str>) -> bool {
    let mut seen = HashSet::new();
    for id in ids {
        if seen.len() == MAX_ITEMS
            || crate::role_revision::CutexSessionId::new(id.to_owned()).is_err()
            || !seen.insert(id)
        {
            return false;
        }
    }
    !seen.is_empty()
}

fn runtime_supported(row: &CutexSessionRecord) -> bool {
    row.runtime_backend == crate::session::model::CutexSessionRuntimeBackend::Host
        && row.claude_session.is_none()
}

fn plan(
    home: &Path,
    id: &str,
    sessions: &crate::session::model::CutexSessionStore,
) -> Result<Plan, &'static str> {
    let row = sessions.sessions.get(id).ok_or("session_not_found")?;
    if !runtime_supported(row) {
        return Err("runtime_not_supported");
    }
    let host = crate::platform::host::current_host_name();
    if !crate::runtime::lifecycle::cutex_session_host_is_local(&row.host_id, &host) {
        return Err("workspace_wrong_host");
    }
    if row.workspace_migration_id.is_some() {
        return Err("workspace_migration_in_progress");
    }
    let thread = row
        .app_server_thread_id()
        .filter(|_| row.is_active() && !row.is_retired())
        .ok_or("workspace_session_unsupported")?;
    let source = PathBuf::from(cutex_session_launch_cwd(row));
    // A managed override outside the allocated original cwd is an explicit
    // workspace. The migration only owns a session's allocated directory.
    if !super::archived_workspace::path_within(Path::new(&row.cwd), &source)
        || !super::archived_workspace::path_within(&source, Path::new(&row.cwd))
    {
        return Err("workspace_explicit_cwd");
    }
    let source_root =
        directories::workspace_source(home, &source).map_err(|_| "workspace_unregistered")?;
    if !exclusive(sessions, id, &source) {
        return Err("workspace_shared");
    }
    if project_workspace(&source).map_err(|_| "migration_persistence_unavailable")? {
        return Err("workspace_shared");
    }
    let identity = files::pin_archive_directory(&source)
        .map_err(|_| "workspace_source_unavailable")?
        .identity;
    let (workspace_target, temp_target) =
        directories::migration_targets(home, &source_root).map_err(directory_reason)?;
    let copy = workspace_target != source_root;
    if !copy && temp_target.id == row.runtime_temp_root_id {
        return Err("workspace_already_at_default");
    }
    Ok(Plan {
        session_id: id.into(),
        thread_id: thread.into(),
        created_at: Some(row.created_at.clone()),
        revision: row.durable_revision(),
        host: row.host_id.clone(),
        source,
        identity,
        old: Binding::of(row),
        workspace_target,
        temp_target,
        copy,
    })
}

fn exclusive(sessions: &crate::session::model::CutexSessionStore, id: &str, source: &Path) -> bool {
    let within = super::archived_workspace::path_within;
    !sessions.sessions.values().any(|other| {
        other.cutex_session_id != id
            && std::iter::once(cutex_session_launch_cwd(other))
                .chain(std::iter::once(other.cwd.as_str()))
                .chain(other.sandbox_writable_roots.iter().map(String::as_str))
                .map(Path::new)
                .any(|other| within(other, source) || within(source, other))
    })
}

fn project_workspace(source: &Path) -> anyhow::Result<bool> {
    let snapshot =
        crate::agent_management::AgentManagementStore::project_delete_preview_snapshot()?;
    Ok(snapshot
        .project_states
        .values()
        .filter_map(|state| state.workspace_root.as_deref())
        .map(Path::new)
        .any(|root| {
            super::archived_workspace::path_within(source, root)
                || super::archived_workspace::path_within(root, source)
        }))
}

fn directory_reason(error: anyhow::Error) -> &'static str {
    error
        .downcast_ref::<directories::DirectoryError>()
        .map_or("directory_unavailable", |error| error.code)
}

fn preview(home: &Path, request: Preview) -> anyhow::Result<Value> {
    if !ids_valid(request.session_ids.iter().map(String::as_str)) {
        return Err(crate::agent_names::NameError::new(
            "migration_request_failed",
            "Supply 1–100 distinct local session IDs",
        )
        .into());
    }
    let planned = store::with_cutex_session_store(|sessions| {
        request
            .session_ids
            .into_iter()
            .map(|id| {
                let candidate = plan(home, &id, sessions);
                (id, candidate)
            })
            .collect::<Vec<_>>()
    })?;
    let items = planned.into_iter().map(|(id,candidate)| {
        let view = candidate.and_then(|plan| {
            let size = if plan.copy {
                workspace_copy::measure(&plan.source, plan.identity).map_err(|_| "workspace_tree_unsupported")?
            } else {
                workspace_copy::Size::default()
            };
            // Rough effective throughput for copying, hashing and verifying.
            let estimated_seconds = size.bytes.div_ceil(32 * 1024 * 1024)
                .saturating_add(size.files.div_ceil(1_000));
            let copy_warning = (estimated_seconds > worker::WAIT_LIMIT.num_seconds() as u64)
                .then_some("workspace_copy_may_timeout");
            Ok(json!({
                "sessionId":id,"eligible":true,"reasonCode":null,"revision":plan.revision,
                "currentCwd":plan.source,"targetRoot":plan.workspace_target.path,
                "targetTempRoot":plan.temp_target.path,"targetTempRootId":plan.temp_target.id,
                "currentTempRootId":plan.old.temp_root_id,"copiesWorkspace":plan.copy,
                "estimatedBytes":size.bytes,"estimatedFiles":size.files,
                "copyWarning":copy_warning,
                "confirmation":plan.confirmation().map_err(|_| "migration_persistence_unavailable")?,
            }))
        });
        view.unwrap_or_else(|code| json!({"sessionId":id,"eligible":false,"reasonCode":code}))
    }).collect::<Vec<_>>();
    Ok(json!({"items":items}))
}

fn start(home: &Path, input: Start) -> anyhow::Result<Value> {
    if !ids_valid(
        input
            .sessions
            .iter()
            .map(|selection| selection.session_id.as_str()),
    ) {
        return Err(crate::agent_names::NameError::new(
            "migration_request_failed",
            "Supply 1–100 distinct local session IDs",
        )
        .into());
    }
    let _lock = records::lock_wait(&home.join(JOBS).join("jobs.lock"))?;
    if let Some(job) = records::read::<Job>(&job_path(home, input.request_id))? {
        if serde_json::to_vec(&job.input)? != serde_json::to_vec(&input)? {
            return Err(crate::agent_names::NameError::new(
                "migration_request_conflict",
                "Request ID already belongs to a different migration",
            )
            .into());
        }
        return Ok(progress(&job));
    }
    let items = store::with_cutex_session_store(|sessions| {
        input
            .sessions
            .iter()
            .map(|selection| {
                let candidate = plan(home, &selection.session_id, sessions).and_then(|plan| {
                    if plan.confirmation().ok().as_deref() == Some(selection.confirmation.as_str())
                    {
                        Ok(plan)
                    } else {
                        Err("workspace_preview_changed")
                    }
                });
                Item {
                    session_id: selection.session_id.clone(),
                    stage: if candidate.is_ok() {
                        Stage::WaitingForIdle
                    } else {
                        Stage::Failed
                    },
                    restore_online: false,
                    target: None,
                    next: None,
                    reason_code: candidate.as_ref().err().map(|code| code.to_string()),
                    plan: candidate.ok(),
                    entered_at: None,
                    idle_since: None,
                    stop_started: None,
                    rollback_attempts: 0,
                    retry_at: None,
                }
            })
            .collect()
    })?;
    let can_prime = !worker::has_pending_job(home)?;
    let job = Job {
        input,
        queued_at: chrono::Utc::now(),
        items,
    };
    save(home, &job)?;
    if can_prime {
        let _ = replace_queue_preference(job.items.iter().find(|item| item.stage == Stage::WaitingForIdle));
    }
    Ok(progress(&job))
}

fn progress(job: &Job) -> Value {
    json!({"jobId":job.input.request_id,"complete":job.items.iter().all(|item|item.stage.terminal()),
        "items":job.items.iter().map(|item| json!({
            "sessionId":item.session_id,"stage":item.stage,
            "reasonCode":if item.stage == Stage::RollingBack && item.retry_at.is_some() {
                Some("workspace_rollback_restart_retry")
            } else {
                item.reason_code.as_deref()
            },
            "sourceCwd":item.plan.as_ref().map(|plan|&plan.source),
            "targetCwd":item.target.as_ref().map(|(path,_)|path),
            "restoresOnline":item.restore_online,
        })).collect::<Vec<_>>()
    })
}

pub(super) fn handles(path: &str) -> bool {
    path == PATH || path.starts_with("/v2/storage/workspace-migrations/")
}

pub(super) fn handle(
    stream: &mut TcpStream,
    request: &crate::http::server::SimpleHttpRequest,
    path: &str,
) -> anyhow::Result<()> {
    use crate::http::server::write_json_response;
    let refuse = |stream: &mut TcpStream, status, code, message: &str| {
        super::server::write_v2_error(
            stream,
            status,
            super::server::http_reason_for(status),
            code,
            message,
            status == 503,
            json!({"reasonCode":code}),
        )
    };
    if !super::storage_cleanup_access::cleanup_allowed() {
        return refuse(
            stream,
            403,
            "migration_forbidden",
            "Workspace migration requires owner-local access",
        );
    }
    let home = crate::config::paths::config_dir()?;
    let result = match (request.method.as_str(), path) {
        ("POST", PREVIEW) => serde_json::from_slice(&request.body)
            .map_err(anyhow::Error::from)
            .and_then(|body| preview(&home, body))
            .map(|value| (200, value)),
        ("POST", PATH) if RUNTIME.get().is_none() => {
            return refuse(
                stream,
                503,
                "migration_worker_unavailable",
                "The workspace migration worker is unavailable",
            );
        }
        ("POST", PATH) => serde_json::from_slice(&request.body)
            .map_err(anyhow::Error::from)
            .and_then(|body| start(&home, body))
            .and_then(|value| {
                spawn(home.clone())?;
                Ok((202, value))
            }),
        ("POST", path) if path.ends_with("/cancel") => {
            let Some(id) = path
                .strip_prefix("/v2/storage/workspace-migrations/")
                .and_then(|rest| rest.strip_suffix("/cancel"))
                .and_then(|id| Uuid::parse_str(id).ok())
            else {
                return refuse(
                    stream,
                    404,
                    "migration_not_found",
                    "Workspace migration was not found",
                );
            };
            match records::read::<Job>(&job_path(&home, id)) {
                Ok(Some(job)) => records::write(&cancel_path(&home, id), &true).and_then(|()| {
                    spawn(home.clone())?;
                    Ok((202, progress(&job)))
                }),
                Ok(None) => {
                    return refuse(
                        stream,
                        404,
                        "migration_not_found",
                        "Workspace migration was not found",
                    )
                }
                Err(error) => Err(error),
            }
        }
        ("GET", _) => {
            let Some(id) = path
                .strip_prefix(PATH)
                .and_then(|path| path.strip_prefix('/'))
                .and_then(|id| Uuid::parse_str(id).ok())
            else {
                return refuse(
                    stream,
                    404,
                    "migration_not_found",
                    "Workspace migration was not found",
                );
            };
            match records::read::<Job>(&job_path(&home, id)) {
                Ok(Some(job)) => Ok((200, progress(&job))),
                Ok(None) => {
                    return refuse(
                        stream,
                        404,
                        "migration_not_found",
                        "Workspace migration was not found",
                    )
                }
                Err(error) => Err(error),
            }
        }
        _ => {
            return refuse(
                stream,
                405,
                "method_not_allowed",
                "Use POST to preview or start, or GET to read a job",
            )
        }
    };
    match result {
        Ok((status, value)) => write_json_response(
            stream,
            status,
            super::server::http_reason_for(status),
            &value,
        ),
        Err(error) => {
            let (status, code) = match error.downcast_ref::<crate::agent_names::NameError>() {
                Some(error) if error.code == "migration_request_conflict" => (409, error.code),
                Some(error) => (400, error.code),
                None if error.is::<serde_json::Error>() => (400, "migration_request_failed"),
                None => (503, "migration_persistence_unavailable"),
            };
            refuse(stream, status, code, &error.to_string())
        }
    }
}

#[path = "workspace_migrations_worker.rs"]
mod worker;
use worker::spawn;

#[cfg(test)]
#[path = "workspace_migrations_tests.rs"]
mod tests;

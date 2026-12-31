//! Registered worktrees are joined with current sessions and Git at read time.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, Read};
use std::net::TcpStream;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use fs2::FileExt;
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::agent_management::{
    current_project_id, project_exists, AgentManagementSnapshot, AgentManagementStore, ProjectId,
};
use crate::http::server::{write_json_response, SimpleHttpRequest};
use crate::session::{model::CutexSessionRecord, store::shared_session_row};

use super::{error, load, normalized, reservation_id, root, validate_root};
use crate::management::v2::{
    native_requests::canonical_request_sha256,
    server::{http_reason_for, write_v2_error},
    user_input::UserInputExecutionError,
    workspace_git::{
        git_repository_missing, inspect_worktree_git, worktree_status, GitRepositoryMissing,
    },
};

const LIST: &str = "/v2/worktrees";
const EXTERNAL: &str = "/v2/worktrees/external";
const MAX_EXTERNAL_RECEIPTS: usize = 4096;

pub(crate) fn matches(path: &str) -> bool {
    matches!(path, LIST | EXTERNAL)
}

/// File identity survives a branch switch. It also distinguishes a newly
/// created checkout at the same path in the same repository.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub(super) struct CheckoutId {
    file: (u64, u64),
    created_ns: Option<u64>,
}

pub(super) fn checkout_id(path: &Path) -> Result<CheckoutId> {
    optional_checkout_id(path)?.context("linked worktree's .git file is missing")
}

fn optional_checkout_id(path: &Path) -> Result<Option<CheckoutId>> {
    let path = path.join(".git");
    match fs::symlink_metadata(&path) {
        Ok(meta) if meta.file_type().is_file() => {}
        Ok(_) => return Ok(None),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err.into()),
    }
    let file = File::open(path)?;
    let metadata = file.metadata()?;
    #[cfg(unix)]
    let key = {
        use std::os::unix::fs::MetadataExt;
        (metadata.dev(), metadata.ino())
    };
    #[cfg(windows)]
    let key = crate::platform::private_fs::identity(&file)?.publication_key();
    let created_ns = metadata
        .created()
        .ok()
        .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
        .and_then(|duration| u64::try_from(duration.as_nanos()).ok());
    Ok(Some(CheckoutId {
        file: key,
        created_ns,
    }))
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct ExternalBinding {
    id: String,
    repo_path: PathBuf,
    path: PathBuf,
    checkout_id: CheckoutId,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct ExternalReceipt {
    digest: String,
    session_id: String,
    #[serde(default)]
    sequence: u64,
}

#[derive(Default, Deserialize, Serialize)]
struct ExternalStore {
    by_session: BTreeMap<String, ExternalBinding>,
    requests: BTreeMap<String, ExternalReceipt>,
}

fn external_path(root: &Path) -> PathBuf {
    root.join("external.json")
}

fn read_external(root: &Path) -> Result<ExternalStore> {
    match File::open(external_path(root)) {
        Ok(file) => {
            let cap = crate::store::manifest::EXTERNAL_WORKTREE_CONFIG_BYTES;
            let mut bytes = Vec::new();
            file.take((cap + 1) as u64).read_to_end(&mut bytes)?;
            anyhow::ensure!(
                bytes.len() <= cap,
                "external worktree registration store exceeds its size limit"
            );
            Ok(serde_json::from_slice(&bytes)?)
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(ExternalStore::default()),
        Err(err) => Err(err.into()),
    }
}

impl ExternalStore {
    fn record_receipt(
        &mut self,
        request_id: String,
        digest: String,
        session_id: String,
    ) -> Result<Vec<u8>> {
        let sequence = self
            .requests
            .values()
            .map(|item| item.sequence)
            .max()
            .unwrap_or(0);
        let mut older: Vec<_> = self
            .requests
            .iter()
            .map(|(id, item)| (item.sequence, id.clone()))
            .collect();
        older.sort_unstable();
        let mut oldest = older.into_iter();
        let excess = oldest.len().saturating_sub(MAX_EXTERNAL_RECEIPTS - 1);
        for (_, id) in oldest.by_ref().take(excess) {
            self.requests.remove(&id);
        }
        self.requests.insert(
            request_id,
            ExternalReceipt {
                digest,
                session_id,
                sequence: sequence.saturating_add(1),
            },
        );
        loop {
            let bytes = serde_json::to_vec_pretty(self)?;
            if bytes.len() <= crate::store::manifest::EXTERNAL_WORKTREE_CONFIG_BYTES
                || oldest.len() == 0
            {
                return Ok(bytes);
            }
            // Make room for bindings under the byte cap, retaining the new receipt.
            let discard = oldest.len().div_ceil(2);
            for (_, id) in oldest.by_ref().take(discard) {
                self.requests.remove(&id);
            }
        }
    }
}

struct Binding<'a> {
    id: &'a str,
    repo_path: &'a Path,
    path: &'a Path,
    base: Option<&'a str>,
    checkout_id: Option<CheckoutId>,
}

impl<'a> From<&'a ExternalBinding> for Binding<'a> {
    fn from(binding: &'a ExternalBinding) -> Self {
        Self {
            id: &binding.id,
            repo_path: &binding.repo_path,
            path: &binding.path,
            base: None,
            checkout_id: Some(binding.checkout_id),
        }
    }
}

impl<'a> From<&'a super::WorktreeReservation> for Binding<'a> {
    fn from(record: &'a super::WorktreeReservation) -> Self {
        Self {
            id: &record.id,
            repo_path: &record.repo_path,
            path: &record.path,
            base: Some(&record.base_sha),
            checkout_id: record.checkout_id,
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Row<'a> {
    id: &'a str,
    instance_id: &'a str,
    host_id: &'a str,
    project_id: Option<ProjectId>,
    cutex_session_id: &'a str,
    member_name: String,
    binding_state: &'static str,
    ownership: &'static str,
    availability: &'static str,
    inspection_error: Option<&'static str>,
    repo_id: String,
    repo_path: &'a Path,
    base_sha: Option<&'a str>,
    branch: Option<String>,
    path: &'a Path,
    cwd: &'a str,
    head_sha: Option<String>,
    uncommitted_count: Option<usize>,
}

/// Owner-visible checkout history survives removal of the session and project.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(in crate::management::v2) struct RetainedWorktree {
    id: String,
    repo_path: PathBuf,
    pub path: PathBuf,
    base_sha: String,
    checkout_id: Option<CheckoutId>,
    session_id: String,
    member_name: String,
    cwd: String,
}

pub(in crate::management::v2) fn project_delete_retained(
    session: &CutexSessionRecord,
    member_name: &str,
) -> Result<Option<RetainedWorktree>> {
    let Some(id) = managed_id(session) else { return Ok(None); };
    let directory = read_root()?;
    Ok(read_managed(&directory, id)?.map(|record| RetainedWorktree {
        id: record.id,
        repo_path: record.repo_path,
        path: record.path,
        base_sha: record.base_sha,
        checkout_id: record.checkout_id,
        session_id: session.cutex_session_id.clone(),
        member_name: member_name.to_owned(),
        cwd: session.cwd.clone(),
    }))
}

fn read_root() -> Result<PathBuf> {
    let config = crate::config::paths::config_dir()?;
    let directory = normalized(&config)?.join("wt");
    match fs::symlink_metadata(&directory) {
        Ok(_) => validate_root(&directory)?,
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => return Err(err.into()),
    }
    Ok(directory)
}

fn managed_id(session: &CutexSessionRecord) -> Option<&str> {
    session.creation_action.as_deref()
        .and_then(|action| action.strip_prefix("managed-worktree:"))
        .filter(|id| id.len() == 32 && id.bytes().all(|byte| byte.is_ascii_hexdigit()))
}

fn read_managed(root: &Path, id: &str) -> Result<Option<super::WorktreeReservation>> {
    let record = load(root, id)?;
    anyhow::ensure!(
        record.as_ref().is_none_or(|record| record.id == id && record.path.is_absolute()),
        "invalid managed worktree reservation"
    );
    Ok(record)
}

struct GitStatus {
    branch: Option<String>,
    head: Option<String>,
    count: usize,
}

fn checked_git(path: &Path, args: &[&str]) -> Result<Vec<u8>> {
    let output = inspect_worktree_git(path, args)?;
    if git_repository_missing(&output) {
        return Err(io::Error::other(GitRepositoryMissing).into());
    }
    anyhow::ensure!(
        output.status.success(),
        "Git {} failed: {}",
        args[0],
        String::from_utf8_lossy(&output.stderr)
            .chars()
            .take(400)
            .collect::<String>()
    );
    Ok(output.stdout)
}

fn current_repo(path: &Path) -> Result<PathBuf> {
    let repo = checked_git(
        path,
        &["rev-parse", "--path-format=absolute", "--git-common-dir"],
    )?;
    let repo = std::str::from_utf8(&repo)?.trim_end_matches(['\r', '\n']);
    normalized(Path::new(repo))
}

fn linked_checkout(path: &Path) -> Result<bool> {
    let listing = checked_git(path, &["worktree", "list", "--porcelain", "-z"])?;
    let mut first = true;
    let mut at_start = true;
    for field in listing.split(|&byte| byte == 0) {
        if field.is_empty() {
            first = false;
            at_start = true;
        } else if at_start {
            // Git always reports its primary checkout (or bare repository) first.
            if !first
                && field
                    .strip_prefix(b"worktree ")
                    .and_then(|value| std::str::from_utf8(value).ok())
                    .is_some_and(|value| Path::new(value) == path)
            {
                return Ok(true);
            }
            at_start = false;
        }
    }
    Ok(false)
}

fn directory_present(path: &Path) -> io::Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(meta) => Ok(meta.is_dir()),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(err),
    }
}

fn status(binding: &Binding<'_>) -> Result<Option<GitStatus>> {
    let path = binding.path;
    if !directory_present(path)?
        || !directory_present(binding.repo_path)?
        || normalized(path)? != path
    {
        return Ok(None);
    }
    let Some(identity) = optional_checkout_id(path)? else {
        return Ok(None);
    };
    if binding
        .checkout_id
        .is_some_and(|expected| identity != expected)
        || current_repo(path)? != binding.repo_path
        || !linked_checkout(path)?
    {
        return Ok(None);
    }
    let output = checked_git(
        path,
        &[
            "status",
            "--porcelain=v2",
            "-b",
            "-z",
            "--untracked-files=all",
        ],
    )?;
    let (branch, head, count) = worktree_status(&output);
    Ok(Some(GitStatus {
        branch,
        head,
        count,
    }))
}

fn row_status(
    result: Result<Option<GitStatus>>,
) -> (&'static str, Option<&'static str>, Option<GitStatus>) {
    match result {
        Ok(Some(git)) => ("present", None, Some(git)),
        Ok(None) => ("missing", None, None),
        Err(err) => match err.downcast_ref::<io::Error>() {
            Some(cause)
                if cause
                    .get_ref()
                    .is_some_and(|inner| inner.is::<GitRepositoryMissing>()) =>
            {
                ("missing", None, None)
            }
            Some(cause) if cause.kind() == io::ErrorKind::TimedOut => {
                ("unknown", Some("worktree_inspection_timeout"), None)
            }
            _ => ("unknown", Some("worktree_inspection_failed"), None),
        },
    }
}

struct Catalog {
    root: PathBuf,
    roster: AgentManagementSnapshot,
    instance_id: String,
    host_id: String,
}

impl Catalog {
    fn open() -> Result<Self> {
        Ok(Self {
            root: read_root()?,
            roster: AgentManagementStore::open_default()?.snapshot()?,
            instance_id: crate::management::instance::instance_id(),
            host_id: crate::platform::host::current_host_name(),
        })
    }

    fn project(&self, session: &CutexSessionRecord) -> Option<ProjectId> {
        self.roster
            .agent_by_session(&session.cutex_session_id)
            .and_then(|agent| current_project_id(&self.roster, agent))
    }

    fn managed(&self, session: &CutexSessionRecord) -> Result<Option<super::WorktreeReservation>> {
        let Some(id) = managed_id(session) else {
            return Ok(None);
        };
        read_managed(&self.root, id)
    }

    fn row<'a>(&'a self, binding: Binding<'a>, session: &'a CutexSessionRecord) -> Result<Row<'a>> {
        self.binding_row(binding, self.project(session), &session.cutex_session_id,
            crate::session::metadata::cutex_session_presented_name(session), &session.cwd, "session")
    }

    fn binding_row<'a>(
        &'a self, binding: Binding<'a>, project_id: Option<ProjectId>, cutex_session_id: &'a str,
        member_name: String, cwd: &'a str, binding_state: &'static str,
    ) -> Result<Row<'a>> {
        let (availability, inspection_error, git) = row_status(status(&binding));
        let repo = binding
            .repo_path
            .to_str()
            .context("repository path must be Unicode")?;
        Ok(Row {
            id: binding.id,
            instance_id: &self.instance_id,
            host_id: &self.host_id,
            project_id,
            cutex_session_id,
            member_name,
            binding_state,
            ownership: if binding.base.is_some() {
                "managed"
            } else {
                "external"
            },
            availability,
            inspection_error,
            repo_id: reservation_id("worktree-repository", repo),
            repo_path: binding.repo_path,
            base_sha: binding.base,
            branch: git.as_ref().and_then(|state| state.branch.clone()),
            path: binding.path,
            cwd,
            head_sha: git.as_ref().and_then(|state| state.head.clone()),
            uncommitted_count: git.map(|state| state.count),
        })
    }

    fn retained_rows(&self, project: &ProjectId, worktrees: &[RetainedWorktree]) -> Result<Vec<serde_json::Value>> {
        worktrees.iter().map(|worktree| {
            let binding = Binding {
                id: &worktree.id, repo_path: &worktree.repo_path, path: &worktree.path,
                base: Some(&worktree.base_sha), checkout_id: worktree.checkout_id,
            };
            let row = self.binding_row(binding, Some(project.clone()), &worktree.session_id,
                worktree.member_name.clone(), &worktree.cwd, "retained")?;
            Ok(serde_json::to_value(row)?)
        }).collect()
    }

    fn is_local(&self, session: &CutexSessionRecord) -> bool {
        crate::runtime::lifecycle::cutex_session_host_is_local(&session.host_id, &self.host_id)
    }
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Register {
    request_id: String,
    cutex_session_id: String,
    path: PathBuf,
}

fn inspect_error(cause: impl std::fmt::Display) -> UserInputExecutionError {
    error("worktree_inspection_failed", cause.to_string(), true)
}

fn invalid(message: &str) -> UserInputExecutionError {
    error("invalid_request", message, false)
}

fn conflict(message: &str) -> UserInputExecutionError {
    error("worktree_conflict", message, false)
}

fn list(request: &SimpleHttpRequest) -> Result<serde_json::Value, UserInputExecutionError> {
    let query = request
        .path
        .split_once('?')
        .map(|(_, query)| query)
        .unwrap_or("");
    let fields: Vec<_> = url::form_urlencoded::parse(query.as_bytes()).collect();
    let [(key, id)] = fields.as_slice() else {
        return Err(invalid("supply exactly one worktree filter"));
    };
    let catalog = Catalog::open().map_err(inspect_error)?;
    let sessions: Vec<_> = match key.as_ref() {
        "cutexSessionId" => {
            let session = shared_session_row(id.as_ref())
                .map_err(inspect_error)?
                .ok_or_else(|| error("session_not_found", "unknown durable session ID", false))?;
            vec![session]
        }
        "projectId" => {
            let project =
                ProjectId::new(id.to_string()).map_err(|_| invalid("invalid projectId"))?;
            if let Some(worktrees) = crate::management::v2::project_delete::journal::retained_worktrees(&catalog.roster, &project)
                .map_err(inspect_error)? {
                let rows = catalog.retained_rows(&project, &worktrees).map_err(inspect_error)?;
                return Ok(json!({"worktrees":rows}));
            }
            if !project_exists(&catalog.roster, &project) {
                return Err(error("project_not_found", "unknown project ID", false));
            }
            let mut sessions = Vec::new();
            for agent in catalog.roster.agents.values() {
                if current_project_id(&catalog.roster, agent).as_ref() == Some(&project) {
                    if let Some(session) = shared_session_row(agent.cutex_session_id.as_str())
                        .map_err(inspect_error)?
                    {
                        sessions.push(session);
                    }
                }
            }
            sessions
        }
        _ => {
            return Err(invalid(
                "worktree filter must be projectId or cutexSessionId",
            ))
        }
    };
    let external = read_external(&catalog.root).map_err(inspect_error)?;
    let mut rows = BTreeMap::new();
    for session in sessions
        .into_iter()
        .filter(|session| catalog.is_local(session))
    {
        let managed = catalog.managed(&session).map_err(inspect_error)?;
        let binding = managed.as_ref().map(Binding::from).or_else(|| {
            external
                .by_session
                .get(&session.cutex_session_id)
                .map(Binding::from)
        });
        if let Some(binding) = binding {
            let row = catalog.row(binding, &session).map_err(inspect_error)?;
            let value = serde_json::to_value(&row).map_err(inspect_error)?;
            if rows.insert(row.id.to_string(), value).is_some() {
                return Err(inspect_error(
                    "a worktree is bound to more than one session",
                ));
            }
        }
    }
    Ok(json!({"worktrees": rows.into_values().collect::<Vec<_>>()}))
}

fn register(request: &SimpleHttpRequest) -> Result<serde_json::Value, UserInputExecutionError> {
    let payload: Register = serde_json::from_slice(&request.body)
        .map_err(|_| invalid("expected requestId, cutexSessionId and path"))?;
    if payload.request_id.is_empty()
        || payload.request_id.len() > 256
        || payload.request_id.chars().any(char::is_control)
        || !payload.path.is_absolute()
        || payload.path.to_string_lossy().chars().any(char::is_control)
    {
        return Err(invalid(
            "requestId must be 1–256 bytes and path must be absolute",
        ));
    }
    let digest = canonical_request_sha256(&json!(payload)).map_err(inspect_error)?;
    let directory = root().map_err(inspect_error)?;
    let lock = crate::platform::file_lock::open_private(&directory.join("external.lock"), true)
        .map_err(inspect_error)?;
    if let Err(err) = FileExt::try_lock_exclusive(&lock) {
        return Err(if crate::platform::file_lock::lock_contended(&err) {
            error(
                "request_in_progress",
                "another worktree registration is in progress",
                true,
            )
        } else {
            inspect_error(err)
        });
    }
    let mut external = read_external(&directory).map_err(inspect_error)?;
    if let Some(receipt) = external.requests.get(&payload.request_id) {
        if receipt.digest != digest {
            return Err(error(
                "idempotency_conflict",
                "requestId was used with another payload",
                false,
            ));
        }
        let catalog = Catalog::open().map_err(inspect_error)?;
        let session = shared_session_row(&receipt.session_id)
            .map_err(inspect_error)?
            .ok_or_else(|| {
                error(
                    "session_not_found",
                    "registered session is no longer available",
                    false,
                )
            })?;
        let binding = external
            .by_session
            .get(&receipt.session_id)
            .ok_or_else(|| inspect_error("registration receipt has no binding"))?;
        drop(lock);
        return serde_json::to_value(
            catalog
                .row(binding.into(), &session)
                .map_err(inspect_error)?,
        )
        .map_err(inspect_error);
    }
    let catalog = Catalog::open().map_err(inspect_error)?;
    let session = shared_session_row(&payload.cutex_session_id)
        .map_err(inspect_error)?
        .filter(|session| catalog.is_local(session) && !session.is_retired())
        .ok_or_else(|| {
            error(
                "session_not_found",
                "select an active durable session on this daemon",
                false,
            )
        })?;
    crate::artifacts::paths::validate_resolved_local_path(&payload.path)
        .map_err(|_| invalid("path must be on this host's local filesystem"))?;
    let path = normalized(&payload.path)
        .map_err(|err| conflict(&format!("the checkout path cannot be resolved: {err}")))?;
    let cwd = normalized(Path::new(&session.cwd))
        .map_err(|err| conflict(&format!("the session cwd cannot be resolved: {err}")))?;
    if !cwd.starts_with(&path) {
        return Err(conflict("the session cwd is outside the checkout"));
    }
    if path.starts_with(&directory)
        || catalog.managed(&session).map_err(inspect_error)?.is_some()
        || external
            .by_session
            .iter()
            .any(|(id, item)| id != &payload.cutex_session_id && item.path == path)
    {
        return Err(conflict(
            "the checkout or session already has a worktree binding",
        ));
    }
    let checkout_id = optional_checkout_id(&path)
        .map_err(inspect_error)?
        .ok_or_else(|| conflict("path must be the root of a linked Git worktree"))?;
    if !linked_checkout(&path).map_err(inspect_error)? {
        return Err(conflict("path must be the root of a linked Git worktree"));
    }
    let repo_path = current_repo(&path).map_err(inspect_error)?;
    let id = reservation_id(
        "external-worktree",
        path.to_str()
            .ok_or_else(|| invalid("path must be Unicode"))?,
    );
    let candidate = ExternalBinding {
        id,
        repo_path,
        path,
        checkout_id,
    };
    if let Some(existing) = external.by_session.get(&payload.cutex_session_id) {
        if existing.path != candidate.path
            || existing.repo_path != candidate.repo_path
            || existing.checkout_id != candidate.checkout_id
        {
            return Err(conflict(
                "the session already has a different worktree binding",
            ));
        }
    }
    let row = catalog
        .row((&candidate).into(), &session)
        .map_err(inspect_error)?;
    if let Some(code) = row.inspection_error {
        return Err(error(
            code,
            "could not inspect the checkout during registration",
            true,
        ));
    }
    if row.availability == "missing" {
        return Err(conflict("the checkout changed during registration"));
    }
    let value = serde_json::to_value(row).map_err(inspect_error)?;
    external
        .by_session
        .entry(payload.cutex_session_id.clone())
        .or_insert(candidate);
    let bytes = external
        .record_receipt(payload.request_id, digest, payload.cutex_session_id)
        .map_err(inspect_error)?;
    if bytes.len() > crate::store::manifest::EXTERNAL_WORKTREE_CONFIG_BYTES {
        return Err(conflict("external worktree registration store is full"));
    }
    crate::config::atomic::write_private_bytes_atomic(&external_path(&directory), &bytes)
        .map_err(inspect_error)?;
    Ok(value)
}

pub(crate) fn handle(
    stream: &mut TcpStream,
    request: &SimpleHttpRequest,
    path: &str,
) -> Result<()> {
    let result = match (request.method.as_str(), path) {
        ("GET", LIST) => list(request),
        ("POST", EXTERNAL) => register(request),
        _ => {
            return write_v2_error(
                stream,
                405,
                "Method Not Allowed",
                "invalid_method",
                "unsupported worktree method",
                false,
                json!({}),
            )
        }
    };
    match result {
        Ok(value) => write_json_response(stream, 200, "OK", &value),
        Err(err) => {
            let status = match err.code.as_str() {
                "invalid_request" => 400,
                "project_not_found" | "session_not_found" => 404,
                "request_in_progress" => 202,
                "idempotency_conflict" | "worktree_conflict" => 409,
                _ => 503,
            };
            write_v2_error(
                stream,
                status,
                http_reason_for(status),
                &err.code,
                &err.message,
                err.retryable,
                err.details,
            )
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn managed_worktree_ownership_follows_head_and_detects_checkout_replacement() {
        let tmp = std::env::temp_dir().join(format!("wx-{}", uuid::Uuid::new_v4().simple()));
        let primary = tmp.join("repo");
        fs::create_dir_all(&primary).unwrap();
        let tmp = normalized(&tmp).unwrap();
        let primary = tmp.join("repo");
        let checkout = tmp.join("linked");
        let git = |path: &Path, args: &[&str]| checked_git(path, args).unwrap();
        git(&primary, &["init", "-q"]);
        fs::write(primary.join("shared"), "base").unwrap();
        fs::write(primary.join(".gitignore"), "ignored\n").unwrap();
        git(&primary, &["add", "."]);
        git(
            &primary,
            &[
                "-c",
                "user.name=Fixture",
                "-c",
                "user.email=test@example.test",
                "commit",
                "-qm",
                "base",
            ],
        );
        let base = String::from_utf8(git(&primary, &["rev-parse", "HEAD"]))
            .unwrap()
            .trim()
            .to_string();
        git(
            &primary,
            &[
                "worktree",
                "add",
                "-b",
                "candidate",
                checkout.to_str().unwrap(),
            ],
        );
        let repo = current_repo(&checkout).unwrap();
        let binding = Binding {
            id: "test",
            repo_path: &repo,
            path: &checkout,
            base: Some(&base),
            checkout_id: Some(checkout_id(&checkout).unwrap()),
        };
        assert!(linked_checkout(&checkout).unwrap());
        assert!(!linked_checkout(&primary).unwrap());
        assert_eq!(
            status(&binding).unwrap().unwrap().branch.as_deref(),
            Some("candidate")
        );
        git(&checkout, &["switch", "-c", "changed"]);
        fs::write(checkout.join("shared"), "staged").unwrap();
        git(&checkout, &["add", "shared"]);
        fs::write(checkout.join("shared"), "unstaged").unwrap();
        fs::write(checkout.join("new"), "new").unwrap();
        fs::write(checkout.join("ignored"), "ignored").unwrap();
        let current = status(&binding).unwrap().unwrap();
        assert_eq!(current.branch.as_deref(), Some("changed"));
        assert_eq!(current.head.as_deref(), Some(base.as_str()));
        assert_eq!(current.count, 2);
        let moved = tmp.join("moved");
        fs::rename(&primary, &moved).unwrap();
        assert_eq!(row_status(status(&binding)).0, "missing");
        fs::rename(&moved, &primary).unwrap();
        assert_eq!(row_status(status(&binding)).0, "present");
        // The recorded common dir still exists, but Git cannot use the link.
        let link = checkout.join(".git");
        let original = fs::read(&link).unwrap();
        fs::write(&link, "gitdir: ../absent\n").unwrap();
        let (availability, error, live_status) = row_status(status(&binding));
        assert_eq!((availability, error), ("missing", None));
        assert!(live_status.is_none());
        fs::write(&link, original).unwrap();
        git(
            &primary,
            &["worktree", "remove", "-f", checkout.to_str().unwrap()],
        );
        assert!(status(&binding).unwrap().is_none());
        git(
            &primary,
            &[
                "worktree",
                "add",
                "--detach",
                checkout.to_str().unwrap(),
                &base,
            ],
        );
        assert!(status(&binding).unwrap().is_none());
        fs::remove_dir_all(tmp).unwrap();
    }

    #[test]
    fn managed_worktree_inspection_failures_have_row_status_and_reason() {
        for (kind, expected) in [
            (io::ErrorKind::TimedOut, "worktree_inspection_timeout"),
            (
                io::ErrorKind::PermissionDenied,
                "worktree_inspection_failed",
            ),
            (io::ErrorKind::NotFound, "worktree_inspection_failed"),
        ] {
            let (availability, error, git) = row_status(Err(io::Error::from(kind).into()));
            assert_eq!((availability, error), ("unknown", Some(expected)));
            assert!(git.is_none());
        }
    }

    #[test]
    fn managed_worktree_external_receipts_roll_over_without_losing_bindings() {
        let mut store = ExternalStore::default();
        let binding = ExternalBinding {
            id: "checkout".into(),
            repo_path: "repo".into(),
            path: "linked".into(),
            checkout_id: CheckoutId {
                file: (1, 2),
                created_ns: None,
            },
        };
        store.by_session.insert("session".into(), binding);
        let legacy = r#"{"digest":"legacy","sessionId":"session"}"#;
        store
            .requests
            .insert("legacy".into(), serde_json::from_str(legacy).unwrap());
        for sequence in 1..MAX_EXTERNAL_RECEIPTS {
            store.requests.insert(
                sequence.to_string(),
                ExternalReceipt {
                    digest: "digest".into(),
                    session_id: "session".into(),
                    sequence: sequence as u64,
                },
            );
        }
        let bytes = store
            .record_receipt("new".into(), "new-digest".into(), "session".into())
            .unwrap();
        assert_eq!(store.requests.len(), MAX_EXTERNAL_RECEIPTS);
        assert!(!store.requests.contains_key("legacy"));
        assert_eq!(store.requests["new"].digest, "new-digest");
        let mut store: ExternalStore = serde_json::from_slice(&bytes).unwrap();
        // Simulate unusually long recorded paths leaving little room for receipts.
        let cap = crate::store::manifest::EXTERNAL_WORKTREE_CONFIG_BYTES;
        store.by_session.get_mut("session").unwrap().path = "x".repeat(cap - 4096).into();
        let bytes = store
            .record_receipt("latest".into(), "latest-digest".into(), "session".into())
            .unwrap();
        assert!(bytes.len() <= cap);
        assert!(store.requests.len() < MAX_EXTERNAL_RECEIPTS);
        assert_eq!(store.requests["latest"].digest, "latest-digest");
        assert_eq!(store.by_session["session"].id, "checkout");
    }
}

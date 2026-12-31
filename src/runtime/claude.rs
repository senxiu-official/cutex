//! Claude's adapter and native session are separate identities from Codex rollouts.
//! This controller never reads login credentials or submits a model prompt.
use crate::platform::lock_accounting::checked_operation;
use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};
use std::process::Command;
#[cfg(all(not(windows), not(target_os = "linux")))]
use std::process::Stdio;
use std::time::{Duration, Instant};

use anyhow::{ensure, Context};
use chrono::{DateTime, Utc};
use fs2::FileExt;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::app_server::client::{AppServerClient, AppServerClientOptions, AppServerEndpoint};
use crate::config::atomic::write_private_pretty_json_atomic;
use crate::profiles::appearance::AgentTurnQuestions;
use crate::session::model::{CutexSessionRecord, CutexSessionRuntimeBackend};
use crate::session::store::{
    cutex_sessions_path, with_locked_session_rows,
};

mod account_switch_history;
mod job;
pub mod account_switch;
pub mod fork_history;
pub mod permission_rules;
pub mod code_sources;
pub mod skill_catalog;
pub mod side;
mod start_refusal;
#[cfg(target_os = "linux")]
mod linux_scope;
mod shell_context;
pub use shell_context::{matches_shell_agent, shell_ancestors};
pub use start_refusal::{ClaudeStartRefusal, SCHEMA_START_REFUSAL_CODE, SCHEMA_START_REFUSAL_DETAIL, is_schema_start_refusal};
pub(crate) use start_refusal::hold_schema_refusal;
#[cfg(test)]
#[path = "claude_occurrence_extra_tests.rs"]
mod occurrence_extra_tests;
pub mod structure;
pub(crate) mod process_receipt;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClaudeDeployment {
    pub python: PathBuf,
    pub adapter_source: PathBuf,
    pub claude_cli: PathBuf,
    pub claude_home: PathBuf,
    pub tui_binary: PathBuf,
}

impl ClaudeDeployment {
    pub fn validate(&self) -> anyhow::Result<()> {
        for path in [&self.python, &self.claude_cli, &self.tui_binary] {
            ensure!(
                path.is_absolute() && path.is_file(),
                "executable missing: {}",
                path.display()
            );
        }
        ensure!(
            self.adapter_source.is_absolute()
                && self
                    .adapter_source
                    .join("src/cute_claude/__main__.py")
                    .is_file()
                && self.adapter_source.join("scripts/connect_tui.py").is_file(),
            "Claude adapter source missing"
        );
        ensure!(
            self.claude_home.is_absolute() && self.claude_home.is_dir(),
            "Claude login home missing"
        );
        // The login (credentials, sessions) belongs to the instance; binaries
        // and the adapter source may be shared read-only.
        crate::config::instance::require_inside_home(&self.claude_home, "Claude claude_home")?;
        Ok(())
    }

    pub fn install(&self) -> anyhow::Result<()> {
        let _runtime_reference = crate::runtime::reference_guard::acquire_shared()?;
        self.validate()?;
        write_private_pretty_json_atomic(&deployment_path()?, self, "Claude deployment")
    }

    pub fn selected() -> anyhow::Result<Self> {
        let value: Self = serde_json::from_slice(
            &std::fs::read(deployment_path()?)
                .context("Claude runtime not installed; use cutex human claude install")?,
        )?;
        value.validate()?;
        Ok(value)
    }
}

pub(crate) fn deployment_path() -> anyhow::Result<PathBuf> {
    Ok(crate::config::paths::runtime_dir()?.join("claude/deployment.json"))
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClaudeSession {
    pub deployment: ClaudeDeployment,
    pub thread_id: String,
    pub state_dir: PathBuf,
    pub model: String,
    #[serde(default)]
    pub effort: Option<crate::profiles::appearance::ClaudeEffort>,
    #[serde(default)]
    pub instructions: String,
    /// File-editing tools. Unless [`Self::write_explicit`], this is only the
    /// value at creation / last start: launches follow the profile's current
    /// rule ([`effective_tools`]).
    #[serde(default)]
    pub allow_write: bool,
    /// Bash; follows the profile unless [`Self::exec_explicit`].
    #[serde(default)]
    pub allow_exec: bool,
    /// The write rule was set for this session (CLI flag, wizard, session
    /// settings) and no longer follows the profile. Records written before
    /// r225 have neither flag: they all follow the profile.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub write_explicit: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub exec_explicit: bool,
    #[serde(default)]
    pub native_session_id: Option<String>,
    #[serde(default)]
    pub connection_id: Option<String>,
    /// The Claude Code permission mode the owner created the agent in
    /// (`launch.claudePermissionMode`, capability
    /// `claude-launch-permission-mode`). Sent once as
    /// `thread/settings/update` at the first successful start, then cleared:
    /// afterwards the adapter keeps the thread's mode itself.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initial_permission_mode: Option<String>,
}

/// Exact-occurrence proof for Archive. The controller lock remains held from
/// preparation through offline verification, so a concurrent Start/Close cannot
/// replace the occurrence between those phases.
pub struct ClaudeArchiveRuntime {
    controller_lock: File,
    adapter_pid: Option<u32>,
    adapter_started_at: Option<DateTime<Utc>>,
}

impl ClaudeArchiveRuntime {
    pub fn prepare(record: &CutexSessionRecord) -> anyhow::Result<Self> {
        ensure!(
            record.runtime_backend == CutexSessionRuntimeBackend::ClaudeSubscription,
            "session is not a Claude subscription runtime"
        );
        let session = record
            .claude_session
            .as_ref()
            .context("Claude session missing")?;
        ensure!(
            session.native_session_id.is_some(),
            "Claude native session identity missing"
        );
        let controller_lock = lock(session)?;
        let Some(pid) = record.runtime_pid else {
            // A cleared durable claim with a reachable server is not an offline
            // proof. Archive must fail closed rather than shutdown an occurrence
            // that was not part of the reviewed record.
            ensure!(
                connect(session).is_err(),
                "Claude runtime claim is cleared but its adapter is still reachable"
            );
            return Ok(Self {
                controller_lock,
                adapter_pid: None,
                adapter_started_at: None,
            });
        };
        let adapter_started_at = if crate::platform::process::process_is_running(pid) {
            Some(crate::platform::process::process_started_at(pid).context(
                "Claude adapter process identity unavailable; Archive made no change",
            )?)
        } else {
            None
        };
        let (client, ready) = match connect(session) {
            Ok(connected) => connected,
            Err(error) => {
                let occurrence_exited = match adapter_started_at {
                    None => true,
                    Some(started_at) => {
                        Self::adapter_occurrence_exited(pid, started_at)?
                    }
                };
                if occurrence_exited {
                    return Ok(Self {
                        controller_lock,
                        adapter_pid: Some(pid),
                        adapter_started_at,
                    });
                }
                return Err(error).context("Claude adapter is alive but unreachable");
            }
        };
        let status = Self::exact_status(
            client.handle().request(
                "claude/runtime/status",
                json!({"threadId":session.thread_id}),
            )?,
            record,
            session,
            ready.pid,
        )?;
        ensure!(
            matches!(
                status["state"].as_str(),
                Some("waiting" | "working" | "interrupting" | "offline" | "closed")
            ),
            "Claude runtime is not in an archivable state: {}",
            status["state"]
        );
        Ok(Self {
            controller_lock,
            adapter_pid: Some(pid),
            adapter_started_at,
        })
    }

    pub fn stop_and_verify(&mut self, record: &CutexSessionRecord) -> anyhow::Result<()> {
        let session = Self::reviewed_session(record)?;
        let Some(pid) = self.adapter_pid else {
            #[cfg(target_os = "linux")]
            linux_scope::stop(record, session)?;
            return self.verify_offline(record);
        };
        let Some(started_at) = self
            .adapter_started_at
        else {
            #[cfg(target_os = "linux")]
            linux_scope::stop(record, session)?;
            return self.verify_offline(record);
        };
        ensure!(
            crate::platform::process::process_started_at(pid)? == started_at,
            "Claude adapter process occurrence changed before stop"
        );
        let (client, ready) = match connect(session) {
            Ok(connected) => connected,
            Err(error) => {
                if Self::adapter_occurrence_exited(pid, started_at)? {
                    #[cfg(target_os = "linux")]
                    linux_scope::stop(record, session)?;
                    return self.verify_offline(record);
                }
                return Err(error).context("Claude adapter is alive but unreachable");
            }
        };
        let _status = Self::exact_status(
            client.handle().request(
                "claude/runtime/status",
                json!({"threadId":session.thread_id}),
            )?,
            record,
            session,
            ready.pid,
        )?;
        let closed = client.handle().request(
            "claude/runtime/close",
            json!({"threadId":session.thread_id}),
        )?;
        validate_status(session, &closed)?;
        ensure!(
            closed["processExitConfirmed"] == true
                || matches!(closed["state"].as_str(), Some("offline" | "closed")),
            "Claude native child exit is unconfirmed"
        );
        client.handle().request(
            "claude/server/shutdown",
            json!({"runtimeId":ready.runtime_id}),
        )?;
        let deadline = Instant::now() + Duration::from_secs(10);
        while crate::platform::process::process_is_running(pid) {
            if Instant::now() >= deadline {
                anyhow::bail!("Claude adapter PID {pid} did not exit after shutdown");
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        #[cfg(target_os = "linux")]
        linux_scope::stop(record, session)?;
        ensure!(connect(session).is_err(), "Claude adapter endpoint remained reachable");
        let _ = &self.controller_lock;
        Ok(())
    }

    pub fn verify_offline(&mut self, record: &CutexSessionRecord) -> anyhow::Result<()> {
        let session = Self::reviewed_session(record)?;
        #[cfg(target_os = "linux")]
        linux_scope::verify_empty(record, session)?;
        ensure!(
            connect(session).is_err(),
            "Claude adapter endpoint remained reachable"
        );
        if let Some(pid) = self.adapter_pid {
            if let Some(started_at) = self.adapter_started_at {
                if crate::platform::process::process_is_running(pid) {
                    let observed = crate::platform::process::process_started_at(pid)?;
                    ensure!(
                        observed != started_at,
                        "Claude adapter PID is still running"
                    );
                }
            }
        }
        let _ = &self.controller_lock;
        Ok(())
    }

    fn reviewed_session(
        record: &CutexSessionRecord,
    ) -> anyhow::Result<&crate::runtime::claude::ClaudeSession> {
        ensure!(
            record.runtime_backend == CutexSessionRuntimeBackend::ClaudeSubscription
                && record.claude_session.is_some(),
            "reviewed Claude session changed"
        );
        Ok(record.claude_session.as_ref().unwrap())
    }

    fn adapter_occurrence_exited(
        pid: u32,
        started_at: DateTime<Utc>,
    ) -> anyhow::Result<bool> {
        if !crate::platform::process::process_is_running(pid) {
            return Ok(true);
        }
        Ok(crate::platform::process::process_started_at(pid)? != started_at)
    }

    fn exact_status(
        status: Value,
        record: &CutexSessionRecord,
        session: &ClaudeSession,
        ready_pid: u32,
    ) -> anyhow::Result<Value> {
        validate_status(session, &status)?;
        let native = session
            .native_session_id
            .as_deref()
            .context("Claude native session identity missing")?;
        ensure!(
            status["sessionId"].as_str() == Some(native),
            "Claude status native identity mismatch"
        );
        ensure!(
            status["connectionId"].as_str() == session.connection_id.as_deref(),
            "Claude status connection occurrence mismatch"
        );
        ensure!(
            record.runtime_pid == Some(ready_pid),
            "Claude durable adapter PID mismatch"
        );
        Ok(status)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Ready {
    endpoint: String,
    runtime_id: String,
    pid: u32,
}

/// The adapter's private SQLite writer lease arbitrates server ownership.
/// This shorter lock serializes local controller operations, not model turns.
fn controller_lock_file(session: &ClaudeSession) -> anyhow::Result<File> {
    std::fs::create_dir_all(&session.state_dir)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&session.state_dir, std::fs::Permissions::from_mode(0o700))?;
    }
    let file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(session.state_dir.join("controller.lock"))?;
    Ok(file)
}

fn try_controller_lock(session: &ClaudeSession) -> anyhow::Result<File> {
    let file = controller_lock_file(session)?;
    file.try_lock_exclusive().context("Claude lifecycle operation is already running; retry when it finishes")?;
    Ok(file)
}

pub(crate) fn lock(session: &ClaudeSession) -> anyhow::Result<File> {
    let file = controller_lock_file(session)?;
    // An owner gesture can overlap a short observer settlement. Native probes
    // never hold this lock; allow that local commit to finish before refusing.
    let deadline = Instant::now() + Duration::from_millis(200);
    loop {
        match file.try_lock_exclusive() {
            Ok(()) => return Ok(file),
            Err(error) if error.raw_os_error() == fs2::lock_contended_error().raw_os_error() && Instant::now() < deadline =>
                std::thread::sleep(Duration::from_millis(5)),
            Err(error) => return Err(error).context("Claude lifecycle operation is already running; retry when it finishes"),
        }
    }
}

/// The current write / exec rules of a Claude profile (unset = on); a
/// session without profile gets the default.
pub fn profile_tools(profile: Option<&str>) -> anyhow::Result<(bool, bool)> {
    let default = crate::profiles::appearance::CLAUDE_TOOLS_DEFAULT;
    let Some(name) = profile else { return Ok((default, default)) };
    let path = crate::config::paths::accounts_path()?;
    if !path.exists() {
        return Ok((default, default));
    }
    let accounts: crate::profiles::model::AccountsStore = serde_json::from_slice(&std::fs::read(path)?)?;
    Ok(match crate::profiles::lookup::find_account(&accounts, name)? {
        Some(account) => (account.options.claude.write(), account.options.claude.exec()),
        None => (default, default),
    })
}

fn workflow_account(id: &str) -> anyhow::Result<crate::profiles::model::StoredAccount> {
    crate::profiles::store::account_by_id(id)?
        .filter(|account| account.cli_kind == crate::profiles::model::CliKind::Claude)
        .context("the approved Claude workflow account is no longer available")
}

fn launch_account(record: &CutexSessionRecord) -> anyhow::Result<Option<crate::profiles::model::StoredAccount>> {
    if let Some(id) = record.workflow_profile_id() {
        return workflow_account(id).map(Some);
    }
    record.profile.as_deref().map(crate::profiles::store::account_by_key).transpose().map(Option::flatten)
}

/// Tools a start of this session launches with: a rule set for the session
/// wins, otherwise the profile's current rule (a session without profile
/// keeps its stored values: nothing to follow).
pub fn effective_tools(record: &CutexSessionRecord, session: &ClaudeSession) -> anyhow::Result<(bool, bool)> {
    if crate::personal_assistants::host::is_assistant(record) {
        return if crate::personal_assistants::runtime_policy::normal_agent(record)? {
            Ok((if session.write_explicit {session.allow_write}else{true}, if session.exec_explicit {session.allow_exec}else{true}))
        } else { Ok((false, false)) };
    }
    let profile = match (record.workflow_profile_id(), record.profile.as_deref()) {
        (Some(id), _) if !(session.write_explicit && session.exec_explicit) => {
            let account = workflow_account(id)?;
            (account.options.claude.write(), account.options.claude.exec())
        }
        (_, Some(name)) if !(session.write_explicit && session.exec_explicit) => profile_tools(Some(name))?,
        _ => (session.allow_write, session.allow_exec),
    };
    Ok((
        if session.write_explicit { session.allow_write } else { profile.0 },
        if session.exec_explicit { session.allow_exec } else { profile.1 },
    ))
}

/// Adapter tool flags of a start ([`effective_tools`]).
pub fn tool_args(record: &CutexSessionRecord, session: &ClaudeSession) -> anyhow::Result<Vec<&'static str>> {
    let (write, exec) = effective_tools(record, session)?;
    Ok([(write, "--allow-write"), (exec, "--allow-exec")]
        .into_iter()
        .filter_map(|(on, flag)| on.then_some(flag))
        .collect())
}

pub fn create(
    name: &str,
    cwd: &Path,
    model: &str,
    allow_write: bool,
    allow_exec: bool,
) -> anyhow::Result<CutexSessionRecord> {
    create_profile(name,cwd,model,Some(allow_write),Some(allow_exec),None,true,None)
}

/// `allow_write` / `allow_exec`: Some = set for this session, None = follow the
/// profile's rule (resolved again at every start, see [`effective_tools`]).
pub fn create_profile(name:&str,cwd:&Path,model:&str,allow_write:Option<bool>,allow_exec:Option<bool>,profile:Option<String>,managed:bool,effort:Option<crate::profiles::appearance::ClaudeEffort>)->anyhow::Result<CutexSessionRecord> {
    create_profile_with_creator(name,cwd,model,allow_write,allow_exec,profile,managed,effort,None)
}

/// The actor is supplied only by an authorized new-session path; imports and
/// legacy callers keep None. Stamped before the first session row is persisted.
#[allow(clippy::too_many_arguments)]
pub fn create_profile_with_creator(name:&str,cwd:&Path,model:&str,allow_write:Option<bool>,allow_exec:Option<bool>,profile:Option<String>,managed:bool,effort:Option<crate::profiles::appearance::ClaudeEffort>,created_by:Option<crate::session::model::SessionCreatedBy>)->anyhow::Result<CutexSessionRecord> {
    create_profile_with_permissions(name, cwd, model, allow_write, allow_exec, profile, managed, effort, created_by, None)
}

pub struct CreatePermissions {
    pub sandbox: String,
    pub approval: String,
    pub mode: String,
    pub disable_write_and_exec: bool,
}

#[allow(clippy::too_many_arguments)]
pub fn create_profile_with_permissions(name:&str,cwd:&Path,model:&str,allow_write:Option<bool>,allow_exec:Option<bool>,profile:Option<String>,managed:bool,effort:Option<crate::profiles::appearance::ClaudeEffort>,created_by:Option<crate::session::model::SessionCreatedBy>,permissions:Option<CreatePermissions>)->anyhow::Result<CutexSessionRecord> {
    create_profile_before_commit(name, cwd, model, allow_write, allow_exec, profile, managed, effort, created_by, permissions, || Ok(()))
}

#[allow(clippy::too_many_arguments)]
pub fn create_profile_before_commit(name:&str,cwd:&Path,model:&str,allow_write:Option<bool>,allow_exec:Option<bool>,profile:Option<String>,managed:bool,effort:Option<crate::profiles::appearance::ClaudeEffort>,created_by:Option<crate::session::model::SessionCreatedBy>,permissions:Option<CreatePermissions>,before_commit:impl FnOnce() -> anyhow::Result<()>)->anyhow::Result<CutexSessionRecord> {
    create_selected_profile(name, cwd, model, allow_write, allow_exec, profile, managed, effort, created_by, permissions, None, before_commit)
}

pub fn create_workflow_session(
    name: &str, cwd: &Path, model: &str, selected: &crate::profiles::model::StoredAccount,
    effort: Option<crate::profiles::appearance::ClaudeEffort>, permissions: Option<CreatePermissions>,
) -> anyhow::Result<CutexSessionRecord> {
    let account = workflow_account(&selected.id)?;
    ensure!(account.claude_account == selected.claude_account, "workflow Claude login changed before launch");
    create_selected_profile(
        name, cwd, model, None, None, Some(account.id.clone()), false, effort,
        Some(crate::session::model::SessionCreatedBy::System), permissions, Some(&account), || Ok(()),
    )
}

#[allow(clippy::too_many_arguments)]
fn create_selected_profile(
    name: &str, cwd: &Path, model: &str, allow_write: Option<bool>, allow_exec: Option<bool>,
    profile: Option<String>, managed: bool, effort: Option<crate::profiles::appearance::ClaudeEffort>,
    created_by: Option<crate::session::model::SessionCreatedBy>, permissions: Option<CreatePermissions>,
    workflow: Option<&crate::profiles::model::StoredAccount>, before_commit: impl FnOnce() -> anyhow::Result<()>,
) -> anyhow::Result<CutexSessionRecord> {
    let _runtime_reference = crate::runtime::reference_guard::acquire_shared()?;
    ensure!(
        !name.trim().is_empty()
            && name.trim() == name
            && name.chars().count() <= 128
            && !name.chars().any(char::is_control),
        "valid agent name required"
    );
    ensure!(
        !model.trim().is_empty() && model.len() <= 256 && !model.chars().any(char::is_control),
        "model required"
    );
    let mut deployment = ClaudeDeployment::selected()?;
    if let Some(permissions) = &permissions {
        ensure!(
            permission_modes_of(&adapter_features(&deployment.adapter_source)).contains(&permissions.mode),
            "the installed Claude runtime does not offer permission mode `{}`",
            permissions.mode
        );
    }
    // The profile's Claude account decides the login home the session
    // freezes (default = the deployment's shared home, as before accounts).
    let (account, home) = match workflow {
        Some(account) => super::claude_accounts::workflow_home(account, &deployment.claude_home)?,
        None => super::claude_accounts::home_for_profile(profile.as_deref(), &deployment.claude_home)?,
    };
    if account != super::claude_accounts::DEFAULT_ACCOUNT_ID {
        deployment.claude_home = home;
        if super::claude_accounts::api_launch_config(&deployment.claude_home)?.is_some() {
            ensure!(
                adapter_features(&deployment.adapter_source)["apiAccounts"] == true,
                "Claude API account {account} needs an adapter that declares features.apiAccounts (claude-r7 or newer); install it with cutex human claude install"
            );
        }
    }
    let cwd = cwd.canonicalize()?;
    ensure!(cwd.is_dir(), "working directory required");
    // The record keeps the ordinary spelling, not the Win32 verbatim form
    // canonicalize() returns on Windows (`\\?\F:\x`): Projects, specs and
    // the owner name the directory without it (r244 `mismatch: cwd`).
    let cwd = std::path::PathBuf::from(crate::agent_management::strip_verbatim_prefix(
        cwd.to_str().context("working directory must be valid Unicode")?,
    ));
    let thread_id = uuid::Uuid::new_v4().to_string();
    let id = format!("cutex.{}", uuid::Uuid::new_v4());
    let mut record = CutexSessionRecord::new(
        id.clone(),
        None,
        crate::platform::host::current_host_name(),
        cwd.to_string_lossy().into_owned(),
        None,
    )?;
    record.stamp_created_by_at_creation(created_by.as_ref())?;
    record.runtime_backend = CutexSessionRuntimeBackend::ClaudeSubscription;
    record.formal_agent_name = managed.then(||name.into());
    record.thread_name = Some(name.into());
    record.profile = profile;
    record.agent_enabled = managed;
    record.agent_groups = crate::agent_bus::groups::normalize_registered_agent_groups(Vec::new(), None, &record.cwd);
    record.exposed_to_backend = true;
    record.registration_class = if managed {crate::agent_bus::model::AgentRegistrationClass::Persistent} else {crate::agent_bus::model::AgentRegistrationClass::LocalOnly};
    record.model_defaults = Some(model.into());
    let disable_write_and_exec = permissions.as_ref().is_some_and(|permissions| permissions.disable_write_and_exec);
    let allow_write = if disable_write_and_exec { Some(false) } else { allow_write };
    let allow_exec = if disable_write_and_exec { Some(false) } else { allow_exec };
    let initial_permission_mode = permissions.map(|permissions| {
        record.permission_defaults = Some(permissions.sandbox.clone());
        record.sandbox_mode = Some(permissions.sandbox);
        record.approval_policy = Some(permissions.approval);
        permissions.mode
    });
    record.reasoning_defaults = effort.map(|v|v.as_str().into());
    let effort_profile = match workflow {
        Some(account) => Some(account.clone()),
        None => record.profile.as_deref().map(crate::profiles::store::account_by_key).transpose()?.flatten(),
    };
    record.reasoning_resolution = Some(crate::profiles::reasoning::resolve_claude(
        effort_profile.as_ref(), model, effort.map(|value| value.as_str()), None,
    )?);
    let profile_tools = match workflow {
        Some(account) => (account.options.claude.write(), account.options.claude.exec()),
        None => profile_tools(record.profile.as_deref())?,
    };
    record.claude_session = Some(ClaudeSession {
        deployment,
        thread_id,
        state_dir: crate::config::paths::runtime_dir()?
            .join("claude/sessions")
            .join(&id),
        model: model.into(),
        effort,
        instructions: String::new(),
        allow_write: allow_write.unwrap_or(profile_tools.0),
        allow_exec: allow_exec.unwrap_or(profile_tools.1),
        write_explicit: allow_write.is_some(),
        exec_explicit: allow_exec.is_some(),
        native_session_id: None,
        connection_id: None,
        initial_permission_mode,
    });
    let path = cutex_sessions_path()?;
    before_commit()?;
    with_locked_session_rows(&path, |rows| {
        ensure!(
            !rows
                .sessions()
                .map(|(_, record)| record)
                .any(|r| !r.is_retired() && r.formal_agent_name.as_deref() == Some(name)),
            "agent name already exists"
        );
        rows.insert_session(id, record.clone());
        rows.commit().map(drop)
    })?;
    crate::notify::session::session(
        &record.claude_session.as_ref().unwrap().thread_id,
        crate::notify::session::Change::Set(
            crate::config::store::load_codez_config_checked()?.new_session_notification,
        ),
    )
    .with_context(|| {
        format!(
            "Claude agent {} was saved; notification preference initialization failed",
            record.cutex_session_id
        )
    })?;
    Ok(record)
}

pub(super) fn record(id: &str) -> anyhow::Result<CutexSessionRecord> {
    // One record out of the cached store, not a copy of the whole store.
    let record = crate::session::store::with_cutex_session_store(|store| {
        store.sessions.get(id).cloned()
    })?
    .context("session not found")?;
    ensure!(
        record.runtime_backend == CutexSessionRuntimeBackend::ClaudeSubscription
            && record.claude_session.is_some(),
        "session is not a Claude subscription runtime"
    );
    ensure!(
        crate::runtime::lifecycle::cutex_session_host_is_local(
            &record.host_id,
            &crate::platform::host::current_host_name()
        ),
        "use SSH to manage this remote Claude runtime"
    );
    Ok(record)
}

pub(super) fn connect(session: &ClaudeSession) -> anyhow::Result<(AppServerClient, Ready)> {
    connect_with(session, false)
}

/// `interactive`: the connection relays the owner's decisions
/// (`claudeInteractiveApprovals`); it subscribes to no thread, so it never
/// receives approval requests itself.
fn connect_with(session: &ClaudeSession, interactive: bool) -> anyhow::Result<(AppServerClient, Ready)> {
    connect_with_request_timeout(session, interactive, Duration::from_secs(60))
}

fn connect_with_request_timeout(session: &ClaudeSession, interactive: bool, request_timeout: Duration) -> anyhow::Result<(AppServerClient, Ready)> {
    connect_with_timeouts(session, interactive, request_timeout, Duration::from_millis(300))
}

fn connect_with_timeouts(
    session: &ClaudeSession,
    interactive: bool,
    request_timeout: Duration,
    connect_timeout: Duration,
) -> anyhow::Result<(AppServerClient, Ready)> {
    connect_for_operation(session,interactive,request_timeout,connect_timeout,false)
}

fn connect_for_operation(
    session: &ClaudeSession,
    interactive: bool,
    request_timeout: Duration,
    connect_timeout: Duration,
    rewind: bool,
) -> anyhow::Result<(AppServerClient, Ready)> {
    let ready: Ready =
        serde_json::from_slice(&std::fs::read(session.state_dir.join("server.json"))?)?;
    #[cfg(target_os = "linux")]
    linux_scope::verify_adapter(session, ready.pid)?;
    let token = std::fs::read_to_string(session.state_dir.join("rpc-token"))?;
    let mut options = AppServerClientOptions::new(AppServerEndpoint::LoopbackWebSocket {
        url: ready.endpoint.clone(),
        bearer_token: Some(token.trim().into()),
    });
    if interactive {
        options.extra_capabilities.insert("claudeInteractiveApprovals".to_string(), Value::Bool(true));
    }
    if rewind {
        options.extra_capabilities.insert("cutexMemoryRewindV1".into(),Value::Bool(true));
    }
    options.connect_timeout = connect_timeout;
    options.request_timeout = request_timeout;
    let client = AppServerClient::connect(options)?;
    let capabilities = client.handle().request("claude/capabilities", json!({}))?;
    ensure!(
        capabilities["implementation"] == "cute-claude-app-server"
            && capabilities["runtimeId"] == ready.runtime_id
            && capabilities["backend"] == "claude-subscription-sdk"
            && capabilities["persistentRuntime"] == true
            && capabilities["ensureThread"] == "claude/thread/ensure",
        "Claude adapter identity/capabilities mismatch"
    );
    account_switch::verify_adapter_account(session, &capabilities)?;
    Ok((client, ready))
}

/// Why a safety-check decision could not be handed to the Claude runtime.
#[derive(Debug)]
pub enum SafetyDecisionError {
    /// No adapter runs for this agent.
    Offline,
    /// The agent's adapter predates safety grants (feature `safetyGrants`).
    Unsupported,
    /// The adapter refused (`data.code`, e.g. `safety_block_closed`).
    Refused { code: String, message: String, data: Value },
    Failed(anyhow::Error),
}

/// Forward the owner's decision on a safety block
/// (`thread/safetyCheck/grant|dismiss`, docs/safety-grants.md) to the
/// agent's running adapter. Management calls this only from its owner-only
/// route; the adapter accepts it only from an interactive connection.
pub fn safety_check_decision(id: &str, method: &str, mut params: Value) -> Result<Value, SafetyDecisionError> {
    let record = record(id).map_err(SafetyDecisionError::Failed)?;
    let session = record.claude_session.as_ref().ok_or(SafetyDecisionError::Unsupported)?;
    if adapter_features(&session.deployment.adapter_source)["safetyGrants"] != true {
        return Err(SafetyDecisionError::Unsupported);
    }
    if record.runtime_pid.is_none() {
        return Err(SafetyDecisionError::Offline);
    }
    let (client, _) = connect_with(session, true).map_err(|_| SafetyDecisionError::Offline)?;
    if adapter_features(&session.deployment.adapter_source)["safetyGrantReadWindow"] != true {
        if let Some(params) = params.as_object_mut() { params.remove("noticeInputId"); }
    }
    match client.handle().request(method, params) {
        Ok(result) => Ok(result),
        Err(crate::app_server::client::AppServerClientError::Rpc(error)) => {
            let data = error.data.unwrap_or(Value::Null);
            let code = data.get("code").and_then(Value::as_str).unwrap_or("runtime_refused").to_string();
            Err(SafetyDecisionError::Refused { code, message: error.message, data })
        }
        Err(error) => Err(SafetyDecisionError::Failed(anyhow::Error::new(error))),
    }
}

/// The adapter's recent safety blocks of this agent's thread
/// (`thread/safetyCheck/list`), newest first; empty when the adapter does
/// not run or predates `safetyGrants`. Observers use it to catch blocks
/// reported while nobody was connected.
pub fn safety_blocks(id: &str) -> anyhow::Result<Vec<Value>> {
    let record = record(id)?;
    let Some(session) = record.claude_session.as_ref() else {
        return Ok(Vec::new());
    };
    if record.runtime_pid.is_none() || adapter_features(&session.deployment.adapter_source)["safetyGrants"] != true {
        return Ok(Vec::new());
    }
    let (client, _) = connect(session)?;
    let listed = client.handle().request("thread/safetyCheck/list", json!({"threadId": session.thread_id}))?;
    Ok(listed["data"].as_array().cloned().unwrap_or_default())
}

/// Applies the profile's native runtime overrides and returns its
/// AskUserQuestion mode and file checkpointing policy (default on).
// r290 P13: selected and pinned adapters must explicitly understand percent-only settings.
pub fn selected_model_context_supported() -> bool {
    ClaudeDeployment::selected().is_ok_and(|deployment|
        adapter_features(&deployment.adapter_source)["modelContextSettingsV1"] == true)
}

fn validate_model_context_adapter(root: Option<crate::profiles::claude_compaction::ClaudeCompaction>,
    models: Option<&crate::profiles::claude_compaction::ModelTable>, source: &Path) -> anyhow::Result<()> {
    let needs_v1 = root.is_some_and(|value| value.auto_compact_window.is_none())
        || models.is_some_and(|models| models.values().any(|value| value.auto_compact_window.is_none()));
    ensure!(!needs_v1 || adapter_features(source)["modelContextSettingsV1"] == true,
        "percent-only compaction requires a Claude adapter with modelContextSettingsV1; update the selected or pinned adapter");
    Ok(())
}

fn apply_profile_runtime(account: Option<&crate::profiles::model::StoredAccount>, command: &mut Command, adapter_source: &Path) -> anyhow::Result<(AgentTurnQuestions, bool)> {
    let default_checkpointing = crate::profiles::settings_api::DEFAULT_CLAUDE_FILE_CHECKPOINTING;
    let Some(account) = account else { return Ok((AgentTurnQuestions::default(), default_checkpointing)); };
    let questions = account.options.agent_turn_questions.unwrap_or_default();
    let checkpointing = account.options.claude_file_checkpointing.unwrap_or(default_checkpointing);
    // r290 P13: validate the actual pinned adapter, not the selected deployment.
    let root = crate::profiles::claude_compaction::read_id(&account.id)?;
    let models = crate::profiles::claude_compaction::read_models_id(&account.id)?;
    validate_model_context_adapter(root, models.as_ref(), adapter_source)?;
    // claude-compaction: `claude-runtime.json` (profiles/claude_compaction.rs).
    if let Some(settings) = root {
        // r290 P13
        settings.apply_env(command);
    }
    // claude-compaction-models: the per-model table for the adapter (claude-r24+; older ones ignore it).
    if let Some(table) = models {
        command.env(crate::profiles::claude_compaction::MODELS_ENV,
            crate::profiles::claude_compaction::models_json(&table).to_string());
    }
    Ok((questions, checkpointing))
}

/// The profile's environment for the Claude process, then the agent child defaults where the profile set none
/// (child_defaults): Claude Code's shells inherit both, so no .NET first run writes to the owner's user PATH. The
/// daemon's own value is inherited as is; later launch layers (code sources) still win.
fn apply_profile_and_child_env(account: Option<&crate::profiles::model::StoredAccount>, command: &mut Command, adapter_source: &Path) -> anyhow::Result<(AgentTurnQuestions, bool)> {
    let applied = apply_profile_runtime(account, command, adapter_source)?;
    crate::launch::child_defaults::apply_missing(command);
    Ok(applied)
}

/// The launch text cutex appends to the Claude Code preset system prompt
/// (`# Cutex`, AGENTS.md, `# File references`, `# Memory`), written to the
/// session state dir for adapters whose `features.json` declares
/// `systemAppend`. Older adapters keep their own system prompt (and get no
/// file: they would refuse the flag).
fn write_system_append(record: &CutexSessionRecord, session: &ClaudeSession, features: &Value) -> anyhow::Result<Option<PathBuf>> {
    if features["systemAppend"] != true {
        return Ok(None);
    }
    let (sections, snapshot) = crate::memory::harness::claude_system_append_with_snapshot(record, features["systemAppendFile"] == true)?;
    let text = crate::memory::harness::join_sections(&sections);
    let path = session.state_dir.join(SYSTEM_APPEND_FILE);
    crate::config::atomic::write_private_bytes_atomic(&path, text.as_bytes())
        .with_context(|| format!("write Claude system prompt append {}", path.display()))?;
    crate::memory::idle_note::launched(&record.cutex_session_id, snapshot, false);
    Ok(Some(path))
}

/// File name of the system prompt append in a Claude session state dir.
pub const SYSTEM_APPEND_FILE: &str = "system-append.md";

/// `--agent-turn-questions` for adapters whose `features.json` declares
/// `agentTurnQuestions`; an older adapter would refuse the flag (it keeps
/// waiting for an answer in every turn).
fn agent_turn_questions_args(features: &Value, mode: AgentTurnQuestions) -> Vec<&'static str> {
    if features["agentTurnQuestions"] == true {
        vec!["--agent-turn-questions", mode.as_str()]
    } else {
        Vec::new()
    }
}

fn file_checkpointing_args(features: &Value, enabled: bool) -> Vec<&'static str> {
    if features["fileCheckpointing"] == true {
        vec!["--file-checkpointing", if enabled { "enabled" } else { "disabled" }]
    } else {
        Vec::new()
    }
}

/// `cutex-mcp-tools.json`: the façade and the agent's tools. An adapter
/// declaring `features.approvalWait` (claude-r16+) also gets
/// `approvalWaitSecs`: it gives the façade that hold (approval-wait) and
/// lets the cutex tools that may hold run past its usual tool timeout.
fn mcp_tools_descriptor(executable: &std::path::Path, tools: Value, features: &Value) -> Value {
    let mut descriptor = json!({"executable": executable, "tools": tools});
    if features["approvalWait"] == true {
        descriptor["approvalWaitSecs"] = json!(crate::approvals::APPROVAL_WAIT_SECS);
    }
    descriptor
}

fn agent_mcp_tools_descriptor(executable: &std::path::Path, tools: Value, features: &Value) -> Value {
    let mut descriptor = mcp_tools_descriptor(executable, tools, features);
    // Older adapters ignore this field. Never add these tools to the
    // launch-time list because grants can change while Claude is running.
    descriptor["liveTools"] = json!(crate::maintenance::mcp::definitions());
    if features["liveRoleCatalog"] == true {
        descriptor["liveRoleCatalog"] = json!(true);
    }
    descriptor
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct McpClaimIdentity { thread_id: String, runtime_agent_id: String, generation: u64 }

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct OldBootAdapterClaim {
    adapter_pid: u32, adapter_runtime_id: String, ready_modified: DateTime<Utc>,
    thread_id: String, connection_id: String, runtime_agent_id: String, generation: u64,
}

fn same_adapter_claim(current: &CutexSessionRecord, observed: &CutexSessionRecord) -> bool {
    current.cutex_session_id == observed.cutex_session_id
        && current.runtime_backend == observed.runtime_backend
        && current.host_id == observed.host_id
        && current.runtime_generation == observed.runtime_generation
        && current.runtime_pid == observed.runtime_pid
        && current.current_runtime_agent_id == observed.current_runtime_agent_id
        && current.claude_session == observed.claude_session
}

/// Positive old-boot evidence is independent of today's occupant of a reused
/// PID. Unavailable/mismatched files do not prove death. No process is killed,
/// and stale lock files are left to the adapter's normal OS/SQLite lease.
pub(crate) fn claim_predates_boot(record: &CutexSessionRecord) -> anyhow::Result<bool> {
    Ok(preboot_claim_evidence(record)?.is_some())
}

fn claim_predates_boot_at(record: &CutexSessionRecord, boot: DateTime<Utc>) -> anyhow::Result<bool> {
    Ok(preboot_claim_evidence_at(record, boot)?.is_some())
}

pub(crate) fn preboot_claim_evidence(record: &CutexSessionRecord) -> anyhow::Result<Option<OldBootAdapterClaim>> {
    preboot_claim_evidence_at(record, crate::platform::process::system_boot_time()?)
}

fn preboot_claim_evidence_at(record: &CutexSessionRecord, boot: DateTime<Utc>) -> anyhow::Result<Option<OldBootAdapterClaim>> {
    preboot_claim_evidence_with(record, boot, crate::platform::process::process_started_at)
}

fn preboot_claim_evidence_with(record: &CutexSessionRecord, boot: DateTime<Utc>, birth: impl FnOnce(u32) -> anyhow::Result<DateTime<Utc>>) -> anyhow::Result<Option<OldBootAdapterClaim>> {
    let Some(session) = &record.claude_session else { return Ok(None) };
    let Some(pid) = record.runtime_pid.filter(|pid| *pid > 0) else { return Ok(None) };
    let Some(connection) = session.connection_id.as_deref() else { return Ok(None) };
    if record.runtime_backend != CutexSessionRuntimeBackend::ClaudeSubscription || record.runtime_generation == 0
        || record.current_runtime_agent_id.as_deref().and_then(|id| id.strip_prefix("claude.")) != Some(connection) { return Ok(None); }
    let path = session.state_dir.join("server.json");
    let before = std::fs::metadata(&path)?.modified()?;
    // GetTickCount-based Windows boot time has millisecond rounding/jitter.
    let descriptor_at: DateTime<Utc> = before.into();
    if descriptor_at + chrono::Duration::seconds(2) >= boot { return Ok(None); }
    // Utc::now - uptime can move after an RTC/NTP correction. A readable
    // occupant born before this descriptor may still be its genuine adapter.
    if birth(pid).is_ok_and(|born| born <= descriptor_at + chrono::Duration::seconds(2)) { return Ok(None); }
    let ready_bytes = std::fs::read(&path)?;
    let ready: Ready = serde_json::from_slice(&ready_bytes)?;
    let binding_path = session.state_dir.join("cutex-mcp-binding.json");
    let binding_at = std::fs::metadata(&binding_path)?.modified()?;
    let binding_bytes = std::fs::read(&binding_path)?;
    let binding: McpClaimIdentity = serde_json::from_slice(&binding_bytes)?;
    ensure!(before == std::fs::metadata(&path)?.modified()? && ready_bytes == std::fs::read(&path)?
        && binding_at == std::fs::metadata(&binding_path)?.modified()? && binding_bytes == std::fs::read(&binding_path)?,
        "Claude adapter evidence changed during old-boot check");
    let matches = ready.pid == pid && !ready.runtime_id.is_empty() && !ready.endpoint.is_empty()
        && binding.thread_id == session.thread_id && binding.generation == record.runtime_generation
        && Some(binding.runtime_agent_id.as_str()) == record.current_runtime_agent_id.as_deref();
    Ok(matches.then(|| OldBootAdapterClaim { adapter_pid: pid, adapter_runtime_id: ready.runtime_id,
        ready_modified: descriptor_at, thread_id: binding.thread_id, connection_id: connection.to_owned(),
        runtime_agent_id: binding.runtime_agent_id, generation: binding.generation }))
}

fn claim_blocks_start(record: &CutexSessionRecord, liveness: impl FnOnce(u32) -> Option<bool>, old_boot: impl FnOnce() -> bool) -> bool {
    record.runtime_pid.is_some_and(|pid| liveness(pid) != Some(false) && !old_boot())
}

pub(crate) fn adapter_is_reachable(record: &CutexSessionRecord) -> bool {
    record.claude_session.as_ref().is_some_and(|session|
        connect_with_request_timeout(session, false, Duration::from_secs(3)).is_ok())
}

fn ensure_server(record: &CutexSessionRecord) -> anyhow::Result<(AppServerClient, Ready)> {
    ensure_server_inner(record, None, false)
}

fn ensure_server_with_claim(
    record: &CutexSessionRecord,
    probe_source: Option<&CutexSessionRecord>,
) -> anyhow::Result<(AppServerClient, Ready)> {
    ensure_server_inner(record, probe_source, false)
}

fn ensure_server_for_operation(
    record: &CutexSessionRecord,
    rewind: bool,
) -> anyhow::Result<(AppServerClient, Ready)> {
    ensure_server_inner(record, None, rewind)
}

fn ensure_server_inner(
    record: &CutexSessionRecord,
    probe_source: Option<&CutexSessionRecord>,
    rewind: bool,
) -> anyhow::Result<(AppServerClient, Ready)> {
    let verification_only = probe_source.is_some();
    debug_assert!(!(verification_only && rewind));
    let connect = |session: &ClaudeSession| {
        connect_for_operation(session, false, Duration::from_secs(60), Duration::from_millis(300), rewind)
    };
    crate::agent_management::creator_paths::before_start(record)?;
    let session = record
        .claude_session
        .as_ref()
        .context("Claude session missing")?;
    match connect(session) {
        Ok(connected) => return Ok(connected),
        Err(error) if error.is::<account_switch::WrongAdapterAccount>() => return Err(error),
        Err(_) => {}
    }
    ensure!(!claim_blocks_start(record, crate::platform::process::process_liveness,
        || claim_predates_boot(record).unwrap_or(false)),
        "existing Claude adapter is alive but unreachable; no duplicate server was started");
    ensure!(same_adapter_claim(&self::record(&record.cutex_session_id)?, probe_source.unwrap_or(record)),
        "Claude occurrence changed before adapter replacement; reload this session");
    #[cfg(target_os = "linux")]
    linux_scope::verify_empty(record, session)?;
    session.deployment.validate()?;
    let mcp = if verification_only {
        None
    } else if crate::personal_assistants::runtime_policy::normal_agent(record)? {
        Some(crate::personal_assistants::runtime_policy::verified_current_facade()?)
    } else { Some(std::env::current_exe()?.with_file_name(if cfg!(windows) { "cutex-mcp.exe" } else { "cutex-mcp" })) };
    let mcp_config = session.state_dir.join("cutex-mcp-tools.json");
    if let Some(mcp) = &mcp {
        ensure!(mcp.is_file(), "Cutex MCP executable missing: {}", mcp.display());
        let describe = if record.agent_enabled { agent_mcp_tools_descriptor } else { mcp_tools_descriptor };
        let features = adapter_features(&session.deployment.adapter_source);
        let mut catalog = describe(mcp, if record.agent_enabled || record.is_owned_session() {
            crate::agent_bus::tool_policy::tools_list_for_session(&record.cutex_session_id)["tools"].clone()
        } else { json!([]) }, &features);
        // Business MCP. Never include these tools in the control/role catalog.
        job::attach(&mut catalog, record, &features);
        write_private_pretty_json_atomic(&mcp_config,
            &crate::agent_bus::mcp::ToolCatalog(&catalog), "Claude MCP tools")?;
    }
    let log_path = session.state_dir.join("adapter.stderr.log");
    if std::fs::metadata(&log_path).is_ok_and(|m| m.len() > 2 * 1024 * 1024) {
        let previous = session.state_dir.join("adapter.stderr.log.1");
        if previous.exists() { std::fs::remove_file(&previous)?; }
        std::fs::rename(&log_path, previous)?;
    }
    let log = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&log_path).context("open Claude adapter log")?;
    let stderr_start = log.metadata()?.len();
    let mut command = crate::launch::command::claude_backend_command(&session.deployment.python);
    // A different profile also resets an interactive model override when the
    // two profiles happen to have the same default model. A normal restart
    // preserves that override. This launch hint never changes a live owner.
    let profile_launch_path = session.state_dir.join("profile-launch.json");
    let account = launch_account(record)?;
    ensure!(record.profile.is_none() || account.is_some(), "Claude launch profile missing");
    let profile_id = account.as_ref().map(|account| &account.id);
    let profile_launch = json!({"profileId": profile_id});
    let previous_profile = std::fs::read(&profile_launch_path).ok()
        .and_then(|raw| serde_json::from_slice::<Value>(&raw).ok());
    // No sidecar yet (the first start after this release, or a fresh
    // session) is not a profile change: never reset a hand-picked model then.
    command.env("CUTEX_CLAUDE_RESET_LAUNCH_MODEL", if record.profile.is_some()
        && previous_profile.as_ref().is_some_and(|previous| previous != &profile_launch) { "1" } else { "0" });
    let (agent_turn_questions, checkpointing) = apply_profile_and_child_env(account.as_ref(), &mut command, &session.deployment.adapter_source)?;
    // proxy-modes: the Profile's effective proxy (loopback always in NO_PROXY).
    let proxy = account.as_ref().and_then(|account| account.proxy.as_ref());
    let config = crate::config::store::load_codez_config();
    command.envs(crate::config::proxy_outbound::runtime_proxy_envs(proxy.or(config.proxy.as_ref())));
    // Old records can carry either spelling. Preserve the frozen record and
    // use ordinary paths for the adapter and its launch configuration.
    #[cfg(windows)]
    let (launch_state, launch_home) = (
        &crate::config::paths::windows::external_directory(session.state_dir.clone())?,
        &crate::config::paths::windows::external_directory(session.deployment.claude_home.clone())?,
    );
    #[cfg(not(windows))]
    let (launch_state, launch_home) = (&session.state_dir, &session.deployment.claude_home);
    command
        .args([
            "-u",
            "-m",
            "cute_claude",
            "--backend",
            "subscription",
            "--listen",
            "ws://127.0.0.1:0",
        ])
        .arg("--model")
        .arg(&session.model)
        .arg("--workspace")
        .arg(&record.cwd)
        .arg("--state-dir")
        .arg(launch_state)
        .arg("--ready-file")
        .arg(launch_state.join("server.json"))
        .arg("--claude-cli")
        .arg(&session.deployment.claude_cli)
        .arg("--claude-config-dir")
        .arg(launch_home)
        .env("PYTHONPATH", session.deployment.adapter_source.join("src"))
        .current_dir(&record.cwd);
    if mcp.is_some() {
        command.arg("--cutex-mcp-config").arg(&mcp_config);
    }
    #[cfg(all(not(windows), not(target_os = "linux")))]
    command.stdin(Stdio::null()).stdout(Stdio::null()).stderr(log);
    if let Some(effort) = session.effort {
        command.arg("--effort").arg(effort.as_str());
    }
    command.envs(super::privacy::CLAUDE.iter().copied());
    command.args(tool_args(record, session)?);
    let features = native_schema(session)["capabilities"]["features"].clone();
    let assistant = crate::personal_assistants::host::is_assistant(record);
    let normal_assistant = assistant && crate::personal_assistants::runtime_policy::normal_agent(record)?;
    let restricted_assistant = assistant && !normal_assistant;
    if normal_assistant {
        ensure!(features["personalAssistantAgent"]==true,"this assistant needs a personalAssistantAgent adapter");
        command.arg("--personal-assistant-agent");
    } else if restricted_assistant { command.arg("--personal-assistant"); }
    if !verification_only && features["externalInput"] == true {
        command.arg("--external-owner-id").arg(&record.cutex_session_id)
            .arg("--external-runtime-generation")
            .arg(record.runtime_generation.checked_add(1).context("generation overflow")?.to_string());
    }
    if !verification_only && features["externalInput"] == true && features["externalInputImagesSidecar"] == true {
        command.arg("--external-input-images-sidecar").arg(image_sidecar(&record.cutex_session_id,session,record.runtime_generation.checked_add(1).context("generation overflow")?)?);
    }
    if !verification_only && !restricted_assistant && features["managedSkills"] == true {
        for path in structure::managed_skill_roots(record)? {
            command.arg("--managed-skills-root").arg(path);
        }
    }
    // API account: the adapter reads the key file named here and gives the
    // key only to this session's Claude Code process.
    match super::claude_accounts::bind_session_api_account(
        launch_home,
        launch_state,
        features["apiAccounts"] == true,
    )? {
        Some(api_config) => {
            command.arg("--api-account-config").arg(api_config);
        }
        None => {
            #[cfg(windows)]
            super::privacy::subscription_shell(&mut command, std::env::var_os("CLAUDE_CODE_USE_POWERSHELL_TOOL"));
        }
    }
    // Persistent "always allow" rules of this workspace (claude-permission-rules).
    if !verification_only {
        permission_rules::prepare_launch(record, session).context("prepare Claude workspace permission rules")?;
    }
    command.args(agent_turn_questions_args(&features, agent_turn_questions));
    command.args(file_checkpointing_args(&features, checkpointing));
    // claude-code-sources: Claude Code settings sources, claude.ai connectors
    // and the host's MCP layers (secret values only in this env). A broken MCP
    // store must not block the agent: warn and launch without these flags.
    let code_plan = if verification_only || restricted_assistant {
        None
    } else {
        match code_sources::prepare_launch(record, &session.state_dir, &features) {
            Ok((plan, args)) => {
                command.args(args);
                for (key, value) in &plan.envs {
                    command.env(key, value);
                }
                Some(plan)
            }
            Err(error) => {
                eprintln!("claude: Claude Code sources / MCP layers skipped for {}: {error:#}", record.cutex_session_id);
                None
            }
        }
    };
    if !verification_only {
        if let Some(path) = write_system_append(record, session, &features)? {
            command.arg("--system-append-file").arg(path);
        }
    }
    // The CLI resolves the current Claude occurrence from the shell's OS ancestry.
    // An ambient identity from the daemon or a previous launch is never a Claude hint.
    crate::config::env::remove_child_env(&mut command, crate::config::env::CUTEX_AGENT_ID_ENV_VAR);
    #[cfg(target_os = "linux")]
    let (mut command, scope_start_lease) = linux_scope::prepare_command(record, session, command, log)?;
    #[cfg(unix)]
    let probe_lease = verification_only.then(|| account_switch::probe_launch_lease(session)).transpose()?;
    #[cfg(unix)]
    {
        use std::os::fd::AsRawFd;
        use std::os::unix::process::CommandExt;
        let probe_fd = probe_lease.as_ref().map(File::as_raw_fd);
        unsafe {
            command.pre_exec(move || {
                // The verification adapter owns this lease even if cutex dies before readiness.
                if let Some(fd) = probe_fd {
                    if libc::fcntl(fd, libc::F_SETFD, 0) < 0 {
                        return Err(std::io::Error::last_os_error());
                    }
                }
                if libc::setsid() < 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
    }
    // The adapter and its descendants (Claude Code, shells, dev servers) share
    // the Agent's kill-on-close Job object, whose last handle lives in the
    // adapter: when the adapter exits or is killed nothing is left behind,
    // and a management restart does not touch it.
    #[cfg(windows)]
    let mut child = {
        let name = if probe_source.is_some() {
            account_switch::probe_job_name(session)?
        } else {
            crate::runtime::process_scope::managed_agent_job_name(&record.cutex_session_id)
        };
        let job = crate::platform::windows_job::create_or_join_agent_job(&name)?;
        crate::platform::windows_spawn::spawn_detached_in_job(&command, &log, &job)
            .context("launch Claude adapter process")?
    };
    #[cfg(not(windows))]
    let mut child = checked_operation!(ProcessStart, command.spawn())?;
    #[cfg(unix)]
    drop(probe_lease);
    #[cfg(target_os = "linux")]
    drop(scope_start_lease);
    let launched_process = process_receipt::ProcessIdentity::read(child.id());
    let deadline = Instant::now() + Duration::from_secs(20);
    let result = loop {
        if let Some(status) = child.try_wait()? {
            if !status.success() && start_refusal::schema_refusal_in_stderr(&log_path, stderr_start) {
                crate::asks::store::AskStore::open_default()?.with_state(|state| {
                    hold_schema_refusal(state, &record.cutex_session_id, record.runtime_generation, Utc::now());
                })?;
                break Err(ClaudeStartRefusal.into());
            }
            break Err(anyhow::anyhow!(
                "Claude adapter exited {status}; see {}",
                session.state_dir.join("adapter.stderr.log").display()
            ));
        }
        if let Ok(connected) = connect(session) {
            break Ok(connected);
        }
        if Instant::now() >= deadline {
            if probe_source.is_some() {
                // A probe has no session row or observer to reap it after a
                // readiness timeout. Stop only its owned child/scope here.
                #[cfg(windows)]
                account_switch::stop_probe_job(session)?;
                #[cfg(target_os = "linux")]
                linux_scope::stop(record, session)?;
                #[cfg(all(unix, not(target_os = "linux")))]
                checked_operation!(ProcessStop, child.kill())?;
            }
            break Err(anyhow::anyhow!(
                "Claude adapter startup still unconfirmed; retry Start for {id}; see {log}",
                id = record.cutex_session_id,
                log = session.state_dir.join("adapter.stderr.log").display()
            ));
        }
        std::thread::sleep(Duration::from_millis(100));
    };
    if let Ok((_, ready)) = &result {
        let receipt = process_receipt::retry_once(|| {
            let process = launched_process.as_ref().map_err(|error| anyhow::anyhow!("{error:#}"))?;
            #[cfg(target_os = "linux")]
            let process = {
                // systemd-run can still be executing when spawn returns. It
                // execs the adapter at the same PID and birth time.
                let launched = process_receipt::ProcessIdentity::read(process.pid)?;
                ensure!(launched.started_at == process.started_at, "Claude launch occurrence changed");
                launched
            };
            process_receipt::record(&session.state_dir, &session.deployment, process.clone(), ready.pid)
        });
        if let Err(error) = receipt {
            // The adapter is already serving. Missing evidence keeps prune fail closed.
            eprintln!("claude: process receipt unavailable for {}: {error:#}", record.cutex_session_id);
        }
    }
    // A CLI may exit while the adapter stays alive. In the long-lived management
    // process this waiter also reaps the child; it never kills it on TUI detach.
    std::thread::spawn(move || {
        let _ = checked_operation!(ProcessWait, child.wait());
    });
    if result.is_ok() {
        // A hint only: the adapter is already serving, so a failed write must
        // not turn a started runtime into a failed start.
        if let Err(error) = write_private_pretty_json_atomic(&profile_launch_path, &profile_launch, "Claude launch profile") {
            eprintln!("claude: launch profile hint not written for {}: {error:#}", record.cutex_session_id);
        }
        if let Some(plan) = &code_plan {
            code_sources::record_launch(&session.state_dir, plan);
        }
    }
    result
}

/// The Claude permission modes a new agent may start in with the selected
/// Claude runtime (`features.json` `claudePermissionModes`; empty = the
/// runtime does not offer them, or none is installed).
pub fn launch_permission_modes() -> Vec<String> {
    let Ok(deployment) = ClaudeDeployment::selected() else {
        return Vec::new();
    };
    permission_modes_of(&adapter_features(&deployment.adapter_source))
}

fn image_sidecar(owner:&str,session:&ClaudeSession,generation:u64)->anyhow::Result<PathBuf> {
    let binding=crate::launch::stock::ExternalInputBinding {
        version:1,owner_id:owner.to_owned(),thread_id:session.thread_id.clone(),
        runtime_generation:generation,canonical_byte_limit:Default::default()
    };
    let directory=session.state_dir.join(format!("external-images-{}",uuid::Uuid::new_v4()));
    crate::management::client_tokens::ensure_private_dir(&directory)?;
    binding.stage_image_sidecar(&directory)
}

fn external_bind_params(owner:&str,record:&CutexSessionRecord)->anyhow::Result<Value> {
    let session=record.claude_session.as_ref().context("Claude session missing")?;
    let mut params=json!({"ownerId":owner,"runtimeGeneration":record.runtime_generation});
    if adapter_features(&session.deployment.adapter_source)["externalInputImagesSidecar"]==true {
        params["imageSidecarPath"]=json!(image_sidecar(owner,session,record.runtime_generation)?);
    }
    Ok(params)
}
fn permission_modes_of(features: &Value) -> Vec<String> {
    let listed = features["claudePermissionModes"].as_array().cloned().unwrap_or_default();
    crate::config::new_thread::CLAUDE_PERMISSION_MODES
        .iter()
        .filter(|mode| listed.iter().any(|value| value.as_str() == Some(**mode)))
        .map(|mode| mode.to_string())
        .collect()
}

/// `thread/settings/update` for a starting mode, in the Codex v2 shape the
/// adapter maps (components/claude-runtime protocol.py `requested_mode`):
/// plan turns plan mode on over the adapter's default mode.
fn initial_mode_patch(thread_id: &str, mode: &str) -> anyhow::Result<Value> {
    let workspace = json!({"type": "workspaceWrite", "writableRoots": [], "networkAccess": true,
        "excludeTmpdirEnvVar": false, "excludeSlashTmp": false});
    let mut patch = match mode {
        "bypassPermissions" => json!({"approvalPolicy": "never", "sandboxPolicy": {"type": "dangerFullAccess"}}),
        "auto" => json!({"approvalPolicy": "on-request", "approvalsReviewer": "auto_review", "sandboxPolicy": workspace}),
        "acceptEdits" => json!({"approvalPolicy": "on-request", "approvalsReviewer": "user", "sandboxPolicy": workspace}),
        "default" => json!({"approvalPolicy": "on-request", "approvalsReviewer": "user",
            "sandboxPolicy": {"type": "readOnly", "networkAccess": false}}),
        "plan" => json!({"collaborationMode": {"mode": "plan",
            "settings": {"model": "", "reasoning_effort": null, "developer_instructions": null}}}),
        other => anyhow::bail!("unknown Claude permission mode `{other}`"),
    };
    patch["threadId"] = json!(thread_id);
    Ok(patch)
}

fn validate_status(session: &ClaudeSession, status: &Value) -> anyhow::Result<()> {
    ensure!(
        status["threadId"] == session.thread_id,
        "Claude response belongs to another thread"
    );
    if let Some(expected) = &session.native_session_id {
        if let Some(actual) = status["sessionId"].as_str() {
            ensure!(actual == expected, "Claude native session identity changed");
        }
    }
    Ok(())
}

fn uncommitted_start_connection(
    recorded_pid: Option<u32>,
    recorded_connection: Option<&str>,
    adapter_pid: u32,
    connection: &str,
) -> Option<String> {
    (recorded_pid != Some(adapter_pid) || recorded_connection != Some(connection))
        .then(|| connection.to_owned())
}

fn close_uncommitted_start(
    connection: &str,
    mut request: impl FnMut(&str) -> anyhow::Result<Value>,
) -> anyhow::Result<()> {
    let current = request("claude/runtime/status")?;
    if current["connectionId"].as_str() == Some(connection) {
        request("claude/runtime/close")?;
    }
    Ok(())
}

fn finish_start<T>(
    committed: anyhow::Result<T>,
    uncommitted_connection: Option<&str>,
    cleanup: impl FnOnce(&str) -> anyhow::Result<()>,
) -> anyhow::Result<T> {
    committed.map_err(|error| {
        if let Some(connection) = uncommitted_connection {
            if let Err(cleanup_error) = cleanup(connection) {
                return error.context(format!(
                    "could not discard uncommitted Claude connection: {cleanup_error:#}"
                ));
            }
        }
        error
    })
}

fn resolve_running_effort(
    handle: &crate::app_server::client::AppServerHandle,
    session: &ClaudeSession,
    profile: Option<&crate::profiles::model::StoredAccount>,
    status: &Value,
    handshake: Option<&crate::profiles::claude_models::ModelHandshake>,
    supported: bool,
) -> anyhow::Result<crate::profiles::reasoning::SessionEffort> {
    let model = status["model"].as_str().unwrap_or(&session.model);
    let configured = if supported {
        status["effort"].as_str()
    } else {
        session.effort.map(|value| value.as_str())
    };
    let resolution = crate::profiles::reasoning::resolve_claude(profile, model, configured, handshake)?;
    if supported && configured.is_none() {
        let applied = handle.request_with_timeout("claude/effort/applyInherited", json!({
            "threadId": session.thread_id, "model": model, "connectionId": status["connectionId"],
            "generation": status["nativeConnectionGeneration"],
            "effort": resolution.resolution.value,
        }), Duration::from_secs(5)).context("apply resolved Claude reasoning effort")?;
        ensure!(applied["requestedModel"] == model
            && applied["resolvedModel"] == json!(resolution.resolved_model)
            && applied["effort"] == json!(resolution.resolution.value),
            "Claude reasoning effort acknowledgement changed");
    }
    Ok(resolution)
}

/// Persist an explicit next-start selection while the adapter is offline.
/// Current and old pins keep their own state authority and native identity.
pub fn apply_offline_launch_selection(
    record: &mut CutexSessionRecord,
    model: Option<&str>,
    effort: Option<Option<&str>>,
) -> anyhow::Result<()> {
    use crate::profiles::appearance::ClaudeEffort;
    ensure!(record.runtime_pid.is_none(), "take the Claude agent offline before changing its saved model");
    let session = record.claude_session.as_mut().context("Claude session missing")?;
    let model = model.unwrap_or(&session.model).trim().to_owned();
    ensure!(!model.is_empty() && model.len() <= 256 && !model.chars().any(char::is_control),
        "Claude model must be a nonempty identifier");
    let previous = session.effort;
    let chosen = match effort {
        Some(Some(value)) => ClaudeEffort::parse(value)?.context("choose an offered Claude effort or clear it explicitly")?.into(),
        Some(None) => None,
        None => previous,
    };
    let features = adapter_features(&session.deployment.adapter_source);
    let atomic = features["offlineLaunchSelection"] == true;
    if !atomic && !(effort.is_none() && features["launchModelUpdate"] == true) {
        return Err(crate::profiles::pinned_selection::UpgradeRequired.into());
    }
    let changed_model = model != session.model;
    let profile = record.profile.as_deref().map(crate::profiles::store::account_by_key).transpose()?.flatten();
    let reference = profile.as_ref().is_none_or(crate::profiles::reasoning::uses_claude_reference);
    if reference {
        crate::profiles::claude_models::validate_pinned_selection(session, &model, chosen.map(|v| v.as_str()), changed_model)?;
    }
    let reasoning = if record.reasoning_resolution.is_some() {
        Some(crate::profiles::reasoning::resolve_claude(
            profile.as_ref(), &model, chosen.map(|value| value.as_str()), None,
        )?)
    } else {
        None
    };
    session.model = model.clone();
    session.effort = chosen;
    record.model_defaults = Some(model);
    record.reasoning_defaults = chosen.map(|value| value.as_str().into());
    record.claude_model_handshake = None;
    record.claude_launch_selection_pending |= atomic;
    record.reasoning_resolution = reasoning;
    Ok(())
}

pub fn start(id: &str) -> anyhow::Result<Value> {
    start_expected(id, None)
}

pub fn start_expected(id: &str, expected_generation: Option<u64>) -> anyhow::Result<Value> {
    let _runtime_reference = crate::runtime::reference_guard::acquire_shared()?;
    let lane = crate::management::v2::user_input::session_input_lock(id)?;
    let _operation = lane.reserve()?;
    let initial = record(id)?;
    let _lock = lock(initial.claude_session.as_ref().unwrap())?;
    let record = record(id)?;
    let _account_admission = crate::profiles::cleanup_admission::admit_record(&record)?;
    check_generation(&record, expected_generation)?;
    crate::agent_management::creator_paths::before_start(&record)?;
    ensure!(
        !crate::agent_management::agent_execution_blocked(&record),
        "restore the archived agent before starting it"
    );
    // A re-pin requested while the session was online takes effect here,
    // when no adapter is running and this Start spawns a fresh one.
    let record = super::claude_pin::apply_pending_at_start(record)?;
    let session = record
        .claude_session
        .as_ref()
        .context("Claude session missing")?;
    let features = adapter_features(&session.deployment.adapter_source);
    if record.claude_launch_selection_pending && features["offlineLaunchSelection"] != true {
        return Err(crate::profiles::pinned_selection::UpgradeRequired.into());
    }
    let pinned_profile = launch_account(&record)?;
    if pinned_profile.as_ref().is_none_or(crate::profiles::reasoning::uses_claude_reference) {
        crate::profiles::claude_models::validate_pinned_selection(
            session, &session.model, session.effort.map(|value| value.as_str()), false,
        )?;
    }
    let supports_effort_resolution = features["resolvedReasoningEffort"] == true;
    let effort_profile = pinned_profile.filter(|_| record.reasoning_resolution.is_some());
    let mut launch_record = record.clone();
    if record.reasoning_resolution.is_some() && session.effort.is_none() && !supports_effort_resolution {
        // Older adapters only accept a launch flag. Fix Profile inheritance for new
        // agents on those pins without changing how an existing session starts.
        let resolved = crate::profiles::reasoning::resolve_claude(effort_profile.as_ref(), &session.model, None, None)?;
        if let Some(value) = resolved.resolution.value.as_deref() {
            launch_record.claude_session.as_mut().unwrap().effort = crate::profiles::appearance::ClaudeEffort::parse(value)?;
        }
    }
    let (client, ready) = crate::agent_management::verify_claim_outside_host_fence(
        "Claude adapter and thread preparation",
        || self::record(id),
        || {
            let (client, ready) = ensure_server(&launch_record)?;
            let mut ensure_thread = json!({"threadId":session.thread_id,"cwd":record.cwd,"model":session.model,"instructions":session.instructions});
            if record.claude_launch_selection_pending {
                if let Some(expected) = &session.native_session_id {
                    let saved = client.handle().request("claude/thread/inspect", json!({"threadId":session.thread_id}))?;
                    ensure!(saved["nativeSession"]["session_id"].as_str() == Some(expected),
                        "Claude native history mapping is missing or changed; restore its saved adapter state before changing its selection");
                }
                ensure_thread["launchSelection"] = json!({"effort": session.effort.map(|value| value.as_str())});
            }
            client.handle().request("claude/thread/ensure", ensure_thread)?;
            if let Some(mode) = &session.initial_permission_mode {
                // Before claude/runtime/start: the adapter stores the mode and the
                // native session connects in it.
                let patch = initial_mode_patch(&session.thread_id, mode)?;
                client.handle().request("thread/settings/update", patch).with_context(|| {
                    format!("the Claude agent could not be put into its permission mode `{mode}`")
                })?;
            }
            if let Some(expected) = &session.native_session_id {
                let saved = client.handle().request(
                    "claude/thread/inspect",
                    json!({"threadId":session.thread_id}),
                )?;
                ensure!(saved["nativeSession"]["session_id"].as_str() == Some(expected), "Claude native history mapping is missing or changed; restore its saved adapter state before starting");
            }
            Ok((client, ready))
        },
    )?;
    crate::agent_management::recheck_automatic_runtime_start(id)?;
    // The session lane and adapter controller lock serialize this admitted
    // start. Publish its exact connection only after the binding CAS below.
    let mut uncommitted_connection = None;
    let started = crate::agent_management::outside_host_fence(
        "Claude runtime start and readiness", || -> anyhow::Result<_> {
        let status = client.handle().request(
            "claude/runtime/start",
            json!({"threadId":session.thread_id}),
        )?;
        // A stale PID survives adapter death. Only the same adapter and
        // connection together identify an already committed runtime.
        if status["threadId"] == session.thread_id {
            if let Some(connection) = status["connectionId"].as_str() {
                uncommitted_connection = uncommitted_start_connection(
                    record.runtime_pid, session.connection_id.as_deref(), ready.pid, connection,
                );
            }
        }
        validate_status(session, &status)?;
        ensure!(
            matches!(status["state"].as_str(), Some("waiting" | "working")),
            "Claude runtime is not ready: {}",
            status["state"]
        );
        account_switch::rebind_lineage(&record, &client, &ready)?;
        let native = status["sessionId"]
            .as_str()
            .context("Claude native identity missing")?;
        let connection = status["connectionId"]
            .as_str()
            .context("Claude connection identity missing")?;
        let handshake = crate::profiles::claude_models::ModelHandshake::from_runtime_status(&status);
        let effort_resolution = if record.reasoning_resolution.is_some() {
            Some(resolve_running_effort(&client.handle(), session, effort_profile.as_ref(), &status, handshake.as_ref(), supports_effort_resolution)?)
        } else {
            None
        };
        let native = native.to_owned();
        let connection = connection.to_owned();
        Ok((status, native, connection, handshake, effort_resolution))
    });
    let committed = (|| -> anyhow::Result<_> {
        let (status, native, connection, handshake, effort_resolution) = started??;
        crate::agent_management::recheck_automatic_runtime_start(id)?;
        crate::agent_management::ensure_agent_not_permanently_retired(&record)?;
        let path = cutex_sessions_path()?;
        crate::session::store::update_session_row(&path, id, |current| {
            ensure!(
                same_adapter_claim(current, &record)
                    && current.workspace_migration_id == record.workspace_migration_id
                    && current.cwd == record.cwd
                    && !current.is_retired(),
                "Claude configuration changed during start; reload this session"
            );
            let binding = current.claude_session.as_mut().unwrap();
            if binding.connection_id.as_deref() != Some(connection.as_str()) {
                current.runtime_generation = current
                    .runtime_generation
                    .checked_add(1)
                    .context("generation overflow")?;
            }
            binding.connection_id = Some(connection.clone());
            binding.native_session_id = Some(native.clone());
            // Applied above; from now on the adapter keeps the thread's mode.
            binding.initial_permission_mode = None;
            current.claude_launch_selection_pending = false;
            current.claude_model_handshake = handshake;
            if let Some(resolution) = effort_resolution {
                current.reasoning_resolution = Some(resolution);
            }
            current.current_runtime_agent_id = Some(format!("claude.{connection}"));
            current.runtime_pid = Some(ready.pid);
            current.updated_at = chrono::Utc::now().to_rfc3339();
            Ok(())
        })?
        .context("session removed during start")?;
        Ok(status)
    })();
    let status = finish_start(committed, uncommitted_connection.as_deref(), |connection| {
        crate::agent_management::outside_host_fence("discard uncommitted Claude connection", || {
            let handle = client.handle();
            let params = json!({"threadId": session.thread_id});
            close_uncommitted_start(connection, |method| {
                Ok(handle.request_with_timeout(method, params.clone(), Duration::from_secs(5))?)
            })
        })?
    })?;
    crate::agent_management::outside_host_fence("Claude runtime bind", || -> anyhow::Result<_> {
        if adapter_features(&session.deployment.adapter_source)["externalInput"] == true {
            let current = self::record(id)?;
            client.handle().request("claude/externalInput/bind", external_bind_params(id,&current)?)?;
        }
        refresh_mcp_binding(id)
    })??;
    Ok(status)
}

pub fn refresh_mcp_binding(id: &str) -> anyhow::Result<()> {
    let record = record(id)?;
    let session = record.claude_session.as_ref().unwrap();
    let config = crate::config::store::load_codez_config_checked()?;
    // The binding is readable by the agent itself, so it carries only this
    // agent's credential (bound to its runtime id and durable session).
    let token = crate::agent_bus::agent_auth::launch_credential(
        &config,
        record.current_runtime_agent_id.as_deref().unwrap_or_default(),
        &record.cutex_session_id,
    )
    .context("Agent Bus token missing")?;
    let port = crate::agent_bus::service::agent_bus_port(&config);
    write_private_pretty_json_atomic(&session.state_dir.join("cutex-mcp-binding.json"),
        &json!({"threadId":session.thread_id,"runtimeAgentId":record.current_runtime_agent_id,
            "generation":record.runtime_generation,"url":format!("http://127.0.0.1:{port}/"),"token":token}), "Claude MCP binding")
}

pub fn status(id: &str) -> anyhow::Result<Value> {
    let record = record(id)?;
    let session = record.claude_session.as_ref().unwrap();
    if record.runtime_pid.is_none() {
        return Ok(json!({"threadId":session.thread_id,"state":"offline"}));
    }
    let (client, _) = connect(session)?;
    let mut status = client.handle().request(
        "claude/runtime/status",
        json!({"threadId":session.thread_id}),
    )?;
    validate_status(session, &status)?;
    status["processReceiptWarning"] = json!(record.runtime_pid.and_then(|pid|
        process_receipt::warning(&session.state_dir, pid)));
    Ok(status)
}

pub fn close(id: &str) -> anyhow::Result<Value> {
    close_expected(id, None)
}

pub fn close_expected(id: &str, expected_generation: Option<u64>) -> anyhow::Result<Value> {
    close_expected_with_idle_check(id, expected_generation, false)
}

fn close_expected_with_idle_check(id: &str, expected_generation: Option<u64>, for_account_switch: bool) -> anyhow::Result<Value> {
    let lane = crate::management::v2::user_input::session_input_lock(id)?;
    let _operation = lane.reserve()?;
    let initial = record(id)?;
    let _lock = lock(initial.claude_session.as_ref().unwrap())?;
    let record = record(id)?;
    check_generation(&record, expected_generation.or(Some(initial.runtime_generation)))?;
    ensure!(record.claude_session == initial.claude_session,
        "Claude configuration changed before close; owner unchanged");
    crate::session::runtime_stop::RequestedStop::run(id, record.runtime_generation, || {
    let session = record.claude_session.as_ref().unwrap();
    if record.runtime_pid.is_none() {
        #[cfg(target_os = "linux")]
        linux_scope::stop(&record, session)?;
        // r290 P9: a repeated explicit stop supersedes an earlier kit restore,
        // even though there is no remaining process or generation to change.
        crate::session::store::update_session_row(&cutex_sessions_path()?, id, |current| {
            ensure!(same_adapter_claim(current, &record), "Claude occurrence changed during close");
            current.updated_at = Utc::now().to_rfc3339();
            Ok(())
        })?.context("Claude session disappeared during close")?;
        return Ok(json!({"threadId":session.thread_id,"state":"offline"}));
    }
    let (client, ready) = match connect(session) {
        Ok(connected) => connected,
        Err(error) => {
            // The recorded adapter died without a close (crash, kill, host
            // restart): nothing is left to stop, so the close settles its
            // stale claim like a confirmed close instead of failing (offline,
            // profile switch, archive and delete all stop through here).
            #[cfg(target_os = "linux")]
            linux_scope::stop(&record, session)?;
            if clear_dead_adapter_claim(
                &cutex_sessions_path()?,
                id,
                &record,
                crate::management::v2::health::process_may_be_running,
            )? {
                return Ok(json!({
                    "threadId": session.thread_id,
                    "state": "offline",
                    "staleRuntimeCleared": true,
                }));
            }
            return Err(error);
        }
    };
    #[cfg(target_os = "linux")]
    let scoped_adapter = linux_scope::recorded(&record, session)?;
    #[cfg(target_os = "linux")]
    if let Some(scope) = &scoped_adapter {
        let _ = scope.is_empty()?;
    }
    let status = if for_account_switch {
        client.handle().request("claude/accountSwitch/closeIdle", account_switch::params(session, &ready)?)?
    } else {
        client.handle().request("claude/runtime/close", json!({"threadId":session.thread_id}))?
    };
    validate_status(session, &status)?;
    ensure!(
        status["processExitConfirmed"] == true || status["state"] == "offline",
        "Claude child exit is unconfirmed; retained runtime binding"
    );
    #[cfg(target_os = "linux")]
    if scoped_adapter.is_some() {
        let shutdown = client.handle().request("claude/server/shutdown", json!({"runtimeId":ready.runtime_id}));
        let deadline = Instant::now() + Duration::from_secs(3);
        while crate::platform::process::process_is_running(ready.pid) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(50));
        }
        linux_scope::stop(&record, session)?;
        ensure!(clear_ended_claim(&cutex_sessions_path()?, &record)?, "Claude occurrence changed during close; reload this session");
        if let Err(error) = shutdown {
            eprintln!("Claude adapter shutdown RPC ended before scope stop: {error}");
        }
        return Ok(status);
    }
    if for_account_switch {
        account_switch::shutdown_adapter(&client, &ready)?;
        ensure!(clear_ended_claim(&cutex_sessions_path()?, &record)?, "Claude occurrence changed during close; reload this session");
    } else {
        ensure!(clear_ended_claim(&cutex_sessions_path()?, &record)?, "Claude occurrence changed during close; reload this session");
        client.handle().request("claude/server/shutdown", json!({"runtimeId":ready.runtime_id}))?;
    }
    Ok(status)
    }, |_| true)
}

/// Clear the runtime claim of a Claude session whose recorded adapter is
/// gone: its PID is not running (`running` fails closed) and the caller saw
/// its endpoint refuse. Exact occurrence only: the row must still carry the
/// observed PID, generation and Claude binding, so a Start that rebound the
/// session meanwhile keeps its claim. Returns whether the row was cleared.
/// The same fields the `claude_dead_adapter` health fix clears.
pub(crate) fn clear_dead_adapter_claim(
    path: &Path,
    id: &str,
    observed: &CutexSessionRecord,
    running: impl Fn(u32) -> bool,
) -> anyhow::Result<bool> {
    if observed.pending_launch_id.is_some() || observed.app_server_launch_claim_id.is_some() { return Ok(false); }
    let Some(pid) = observed.runtime_pid else {
        return Ok(false);
    };
    if pid == 0 || (running(pid) && !claim_predates_boot(observed).unwrap_or(false)) {
        return Ok(false);
    }
    if let Some(session) = observed.claude_session.as_ref() {
        if !adapter_scope_is_empty(observed, session)? {
            return Ok(false);
        }
    }
    with_locked_session_rows(path, |rows| {
        let Some(current) = rows.session(id) else {
            return Ok(false);
        };
        if !same_adapter_claim(current, observed) || current.claude_session.is_none()
            || current.pending_launch_id.is_some() || current.app_server_launch_claim_id.is_some()
        {
            return Ok(false);
        }
        if running(pid) && !claim_predates_boot(current).unwrap_or(false) { return Ok(false); }
        rows.preserve_unmodified_json(id);
        let current = rows.session_mut(id).context("session disappeared")?;
        current.runtime_pid = None;
        current.current_runtime_agent_id = None;
        current.updated_at = chrono::Utc::now().to_rfc3339();
        rows.commit()?;
        Ok(true)
    })
}

pub(crate) fn adapter_scope_is_empty(
    record: &CutexSessionRecord,
    session: &ClaudeSession,
) -> anyhow::Result<bool> {
    #[cfg(target_os = "linux")]
    return linux_scope::is_empty(record, session);
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (record, session);
        Ok(true)
    }
}

/// Observer reconciliation (management's Claude observer, every 5 s): a
/// session whose recorded adapter PID is gone and whose endpoint refuses is
/// offline, so its stale claim is cleared and it stops being observed.
/// Skipped while a Start / Close holds the controller lock.
pub fn reconcile_dead_adapter(id: &str) -> anyhow::Result<bool> {
    let initial = record(id)?;
    let Some(pid) = initial.runtime_pid else { return Ok(false) };
    if initial.is_retired() || initial.pending_launch_id.is_some() || initial.app_server_launch_claim_id.is_some()
        || (crate::platform::process::process_liveness(pid) != Some(false)
        && !claim_predates_boot(&initial).unwrap_or(false)) { return Ok(false); }
    if !dead_probe_due(&initial, Instant::now()) { return Ok(false); }
    // A current adapter with restored/old timestamps can still answer. Probe
    // before taking lifecycle locks so a slow connection cannot block its owner.
    if adapter_is_reachable(&initial) { return Ok(false); }
    let lane = crate::management::v2::user_input::session_input_lock(id)?;
    let _operation = match lane.try_lock() {
        Ok(reservation) => reservation,
        // Observer callbacks must not block a lifecycle operation that joins
        // them. The next observer poll retries reconciliation.
        Err(crate::management::v2::session_coordination::ReservationError::WouldBlock) => return Ok(false),
        Err(error) => return Err(error.into()),
    };
    let Ok(_lock) = try_controller_lock(initial.claude_session.as_ref().unwrap()) else {
        return Ok(false);
    };
    let record = record(id)?;
    if !same_adapter_claim(&record, &initial) {
        return Ok(false);
    }
    clear_dead_adapter_claim(
        &cutex_sessions_path()?,
        id,
        &record,
        crate::management::v2::health::process_may_be_running,
    )
}

fn dead_probe_due(record: &CutexSessionRecord, now: Instant) -> bool {
    use std::{collections::HashMap, sync::{Mutex, OnceLock}};
    static LAST: OnceLock<Mutex<HashMap<String, (String, Instant)>>> = OnceLock::new();
    let key = serde_json::to_string(&(record.runtime_generation, record.runtime_pid,
        &record.current_runtime_agent_id, record.claude_session.as_ref().map(|session| (&session.thread_id, &session.connection_id)))).unwrap_or_default();
    let mut last = LAST.get_or_init(Default::default).lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    last.retain(|_, (_, at)| now.saturating_duration_since(*at) < Duration::from_secs(60));
    if last.get(&record.cutex_session_id).is_some_and(|(previous, at)| previous == &key && now.saturating_duration_since(*at) < Duration::from_secs(10)) { return false; }
    if last.len() >= 512 && !last.contains_key(&record.cutex_session_id) { return false; }
    last.insert(record.cutex_session_id.clone(), (key, now)); true
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ClaudeOccurrenceCheck { Live, Ended, EndedUnverified, Unknown }

/// Fresh authenticated logical-owner verification, with all native IO outside
/// lifecycle/authority/Bus locks. Neither status reads nor terminal settlement
/// can start, stop, replay input, advance generation or rewrite an MCP binding.
pub(crate) fn verify_occurrence(
    observed: &CutexSessionRecord,
    adapter_started_at: DateTime<Utc>,
    adapter_runtime_id: &str,
) -> anyhow::Result<ClaudeOccurrenceCheck> {
    use ClaudeOccurrenceCheck::*;
    let id = &observed.cutex_session_id;
    let Some(pid) = observed.runtime_pid else { return Ok(Unknown) };
    let Some(session) = observed.claude_session.as_ref() else { return Ok(Unknown) };
    if crate::platform::process::process_started_at(pid)? != adapter_started_at { return Ok(Unknown); }
    let (client, ready) = connect_with_request_timeout(session, false, Duration::from_secs(3))?;
    if ready.pid != pid || ready.runtime_id != adapter_runtime_id { return Ok(Unknown); }
    let status = client.handle().request("claude/runtime/status", json!({"threadId":session.thread_id}))?;
    drop(client);
    if crate::platform::process::process_started_at(pid)? != adapter_started_at { return Ok(Unknown); }
    let current_ready: Ready = serde_json::from_slice(&std::fs::read(session.state_dir.join("server.json"))?)?;
    if current_ready.pid != pid || current_ready.runtime_id != adapter_runtime_id { return Ok(Unknown); }
    let result = classify_occurrence_status(observed, &status);
    if result != Ended { return Ok(result); }
    let lane = crate::management::v2::user_input::session_input_lock(id)?;
    let _operation = match lane.try_lock() {
        Ok(reservation) => reservation,
        Err(crate::management::v2::session_coordination::ReservationError::WouldBlock) => return Ok(Unknown),
        Err(error) => return Err(error.into()),
    };
    let Ok(_controller_lock) = try_controller_lock(session) else { return Ok(Unknown) };
    if crate::platform::process::process_started_at(pid)? != adapter_started_at { return Ok(Unknown); }
    let current_ready: Ready = serde_json::from_slice(&std::fs::read(session.state_dir.join("server.json"))?)?;
    if current_ready.pid != pid || current_ready.runtime_id != adapter_runtime_id { return Ok(Unknown); }
    // The shared close CAS advances the session-store revision and invalidates
    // cached row/shared reads. It does not directly publish an SSE notification.
    Ok(if clear_ended_claim(&cutex_sessions_path()?, observed)? { Ended } else { Unknown })
}

fn classify_occurrence_status(record: &CutexSessionRecord, status: &Value) -> ClaudeOccurrenceCheck {
    use ClaudeOccurrenceCheck::*;
    let Some(session) = &record.claude_session else { return Unknown };
    if status["threadId"].as_str() != Some(session.thread_id.as_str())
        || session.connection_id.is_none()
        || status["connectionId"].as_str() != session.connection_id.as_deref()
        || session.native_session_id.as_ref().is_some_and(|native| status["sessionId"].as_str() != Some(native.as_str())) {
        return Unknown;
    }
    match (status["ownerTaskAlive"].as_bool(), status["state"].as_str()) {
        (Some(true), Some("waiting" | "working" | "interrupting")) => Live,
        // Keep explicit-close's retained binding while cleanup is uncertain.
        (Some(false), Some("close_unverified")) => EndedUnverified,
        (Some(false), Some("closed")) => Ended,
        (Some(false), Some("failed" | "ended")) if status["processExitConfirmed"] == true => Ended,
        _ => Unknown,
    }
}

fn clear_ended_claim(path: &Path, observed: &CutexSessionRecord) -> anyhow::Result<bool> {
    with_locked_session_rows(path, |rows| {
        let Some(current) = rows.session(&observed.cutex_session_id) else { return Ok(false) };
        if !same_adapter_claim(current, observed) || observed.runtime_pid.is_none() {
            return Ok(false);
        }
        rows.preserve_unmodified_json(&observed.cutex_session_id);
        let current = rows.session_mut(&observed.cutex_session_id).context("session disappeared")?;
        current.runtime_pid = None;
        current.current_runtime_agent_id = None;
        current.updated_at = chrono::Utc::now().to_rfc3339();
        rows.commit()?;
        Ok(true)
    })
}

fn check_generation(record: &CutexSessionRecord, expected: Option<u64>) -> anyhow::Result<()> {
    if let Some(expected) = expected {
        ensure!(
            expected == record.runtime_generation,
            "runtime generation changed: expected {expected}, current {}",
            record.runtime_generation
        );
    }
    Ok(())
}

/// Schema identity of the adapter's Codex app-server subset.
pub const ADAPTER_SCHEMA_VERSION: &str = "0.3.0+cutex";

/// `native.schema` of a Claude session resource: the adapter protocol plus
/// `capabilities.features`, the Codex v2 surfaces the deployed adapter serves
/// (`src/cute_claude/features.json`), so clients can hide the others.
/// `features` is null for an adapter that predates the file. Files are read
/// from the session's deployment and cached by modification time.
pub fn native_schema(session: &ClaudeSession) -> Value {
    let source = session.deployment.adapter_source.join("src/cute_claude");
    let mut features = adapter_features(&session.deployment.adapter_source);
    // Desktops before `claude-session-skills` list the Codex catalog in their
    // skill picker. Advertising it here would offer Claude paths outside this
    // session's managed catalog. Newer desktops read GET /v2/sessions/{id}/skills
    // and key on `managedSkills` instead. The adapter's own skills/list + skill
    // input remain available to its TUI.
    if features["skillInput"] == true {
        features["skillInput"] = json!(false);
    }
    let sha256 = cached_file_value(&source.join("protocol.py"), |raw| {
        use sha2::Digest;
        Some(Value::String(format!("{:x}", sha2::Sha256::digest(raw))))
    });
    json!({
        "protocol": "claude-app-server-subset",
        "majorVersion": 1,
        "version": ADAPTER_SCHEMA_VERSION,
        "sha256": sha256,
        "channel": "experimental",
        "capabilities": { "experimentalApi": true, "features": features },
        "extensions": ["claude-runtime-v1"],
    })
}

type SteeringCache = std::collections::HashMap<String, (u64, bool)>;

fn live_steering() -> &'static std::sync::Mutex<SteeringCache> {
    static CACHE: std::sync::OnceLock<std::sync::Mutex<SteeringCache>> = std::sync::OnceLock::new();
    CACHE.get_or_init(Default::default)
}

/// Record what a session's live adapter generation reported in
/// `claude/capabilities` (`input.sameTurnSteering`), so the session
/// projection advertises `turnSteer` only when the running adapter really
/// steers. Called wherever cutex reads the live capabilities.
pub fn note_live_capabilities(session: &str, generation: u64, capabilities: &Value) {
    let steers = capabilities.pointer("/input/sameTurnSteering").and_then(Value::as_bool) == Some(true);
    if let Ok(mut cache) = live_steering().lock() {
        cache.insert(session.to_string(), (generation, steers));
    }
}

/// `input.sameTurnSteering` of `session`'s live adapter `generation`, when
/// cutex has read it (`None`: not read for this generation).
pub fn live_same_turn_steering(session: &str, generation: u64) -> Option<bool> {
    let cache = live_steering().lock().ok()?;
    cache.get(session).filter(|(known, _)| *known == generation).map(|(_, steers)| *steers)
}

/// The projected `turnSteer` of a Claude session: the deployed adapter's
/// static claim (`features.json`) and, once read, the live generation's
/// `sameTurnSteering`; either one saying no wins.
pub fn projected_turn_steer(static_claim: &Value, live: Option<bool>) -> bool {
    static_claim.as_bool() == Some(true) && live != Some(false)
}

/// `features` of an adapter source's `features.json` (null when absent).
pub fn adapter_features(adapter_source: &Path) -> Value {
    cached_file_value(&adapter_source.join("src/cute_claude/features.json"), |raw| {
        serde_json::from_slice::<Value>(raw)
            .ok()?
            .get("features")
            .filter(|features| features.is_object())
            .cloned()
    })
}

fn cached_file_value(path: &Path, parse: impl Fn(&[u8]) -> Option<Value>) -> Value {
    type Cache = std::collections::HashMap<PathBuf, (std::time::SystemTime, Value)>;
    static CACHE: std::sync::OnceLock<std::sync::Mutex<Cache>> = std::sync::OnceLock::new();
    let Ok(modified) = std::fs::metadata(path).and_then(|metadata| metadata.modified()) else {
        return Value::Null;
    };
    let cache = CACHE.get_or_init(Default::default);
    if let Some((at, value)) = cache.lock().unwrap_or_else(|e| e.into_inner()).get(path) {
        if *at == modified {
            return value.clone();
        }
    }
    let value = std::fs::read(path)
        .ok()
        .and_then(|raw| parse(&raw))
        .unwrap_or(Value::Null);
    cache
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(path.to_path_buf(), (modified, value.clone()));
    value
}

/// Observe only an already running native owner. This never calls Start.
/// Tokens stay inside the transport endpoint and are never included in API data.
pub struct ClaudeObservation {
    pub record: CutexSessionRecord,
    pub endpoint: AppServerEndpoint,
    pub resume: crate::app_server::commands::ThreadResumeParams,
    pub schema: crate::app_server::journal::AppServerSchemaIdentity,
    pub diagnostic_path: PathBuf,
}

/// A confirmed inactive occurrence must wait for Start or a new runtime identity,
/// rather than repeatedly probing a stale cached session claim.
#[derive(Debug)]
pub enum ClaudeObservationOffline {
    RuntimeOffline,
    OccurrenceOffline,
}
impl std::fmt::Display for ClaudeObservationOffline {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::RuntimeOffline => "Claude runtime is offline",
            Self::OccurrenceOffline => "Claude native occurrence is not online",
        })
    }
}
impl std::error::Error for ClaudeObservationOffline {}

#[derive(Debug)]
pub struct ClaudeObservationRecovering { state: String, detail: String }
impl std::fmt::Display for ClaudeObservationRecovering {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f,"Claude native occurrence is temporarily {}: {}",self.state,self.detail)
    }
}
impl std::error::Error for ClaudeObservationRecovering {}

/// Validate a previously authenticated exact observer without another socket.
pub fn observe_connected(record: &CutexSessionRecord, handle: &crate::app_server::client::AppServerHandle) -> anyhow::Result<()> {
    let session = record.claude_session.as_ref().context("Claude session missing")?;
    let status = handle.request_with_timeout("claude/runtime/status", json!({"threadId":session.thread_id}), Duration::from_secs(3))?;
    validate_status(session, &status)?;
    validate_observation_occurrence(session.connection_id.as_deref(), record.runtime_pid,
        record.runtime_pid.context("Claude adapter PID missing")?, &status)?;
    if let Err(error) = refresh_observed_model_resolution(record, handle, &status) {
        eprintln!("Claude effort evidence for {} was not refreshed: {error:#}", record.cutex_session_id);
    }
    Ok(())
}

fn refresh_observed_model_resolution(
    record: &CutexSessionRecord,
    handle: &crate::app_server::client::AppServerHandle,
    status: &Value,
) -> anyhow::Result<()> {
    let handshake = crate::profiles::claude_models::ModelHandshake::from_runtime_status(status);
    let Some(handshake) = handshake else { return Ok(()) };
    let session = record.claude_session.as_ref().context("Claude session missing")?;
    let current_model = status["model"].as_str().unwrap_or(&session.model);
    let configured = status["effort"].as_str();
    let changed = record.claude_model_handshake.as_ref() != Some(&handshake);
    let saved = record.reasoning_resolution.as_ref();
    let observed = &status["reasoningResolution"];
    let effort_changed = saved.is_some_and(|saved| {
        saved.requested_model != current_model || saved.resolution.configured.as_deref() != configured
            || (configured.is_none() && observed["requestedModel"].as_str() == Some(current_model)
                && observed["effort"].as_str() != saved.resolution.value.as_deref())
    });
    let awaiting_host = configured.is_none() && (status["reasoningResolutionPending"] == true
        || status["reasoningResolutionUnreported"] == true);
    if !changed && !effort_changed && !awaiting_host {
        return Ok(());
    }

    let updated_record = if saved.is_some() && awaiting_host {
        // Withdraw the old target's effort even if profile reads fail or the
        // fallback is already streaming. This update needs only SDK evidence.
        let unreported = unreported_claude_effort(current_model, &handshake);
        if changed || saved != Some(&unreported) {
            if !persist_observed_model_resolution(record, &handshake, Some(&unreported))? {
                return Ok(());
            }
            let mut updated = record.clone();
            updated.claude_model_handshake = Some(handshake.clone());
            updated.reasoning_resolution = Some(unreported);
            Some(updated)
        } else {
            None
        }
    } else {
        None
    };
    if saved.is_some() && status["state"] != "waiting" {
        // A new setting can only be applied while the native child is idle.
        return Ok(());
    }

    let resolution = if saved.is_some() && adapter_features(&session.deployment.adapter_source)["resolvedReasoningEffort"] == true {
        let profile = record.profile.as_deref()
            .map(crate::profiles::store::account_by_key).transpose()?.flatten();
        Some(resolve_running_effort(handle, session, profile.as_ref(), status, Some(&handshake), true)?)
    } else {
        None
    };
    persist_observed_model_resolution(updated_record.as_ref().unwrap_or(record), &handshake, resolution.as_ref())?;
    Ok(())
}

fn unreported_claude_effort(
    model: &str,
    handshake: &crate::profiles::claude_models::ModelHandshake,
) -> crate::profiles::reasoning::SessionEffort {
    use crate::profiles::reasoning::{EffortResolution, EffortSource, SessionEffort};
    SessionEffort {
        requested_model: model.to_owned(),
        resolved_model: handshake.resolved_models.get(model).cloned(),
        resolution: EffortResolution {
            configured: None,
            value: None,
            source: EffortSource::Unreported,
            source_version: None,
            skipped: Vec::new(),
        },
    }
}

fn persist_observed_model_resolution(
    expected: &CutexSessionRecord,
    handshake: &crate::profiles::claude_models::ModelHandshake,
    resolution: Option<&crate::profiles::reasoning::SessionEffort>,
) -> anyhow::Result<bool> {
    let path = cutex_sessions_path()?;
    let wrote = crate::session::store::update_session_row(&path, &expected.cutex_session_id, |current| {
        // This exact runtime generation and metadata still own the update.
        if current.runtime_generation != expected.runtime_generation
            || current.runtime_pid != expected.runtime_pid
            || current.claude_session != expected.claude_session
            || current.profile != expected.profile
            || current.claude_model_handshake != expected.claude_model_handshake
            || current.reasoning_resolution != expected.reasoning_resolution
        {
            return Ok(false);
        }
        current.claude_model_handshake = Some(handshake.clone());
        if let Some(resolution) = resolution {
            current.reasoning_resolution = Some(resolution.clone());
        }
        Ok(true)
    })?;
    Ok(wrote.unwrap_or(false))
}

/// A fixed diagnostic tag for counting cold visits. Keep the underlying
/// transport error available for typed checks, never include it in this log.
#[derive(Debug)]
pub struct ColdObservationTimeout;

impl std::fmt::Display for ColdObservationTimeout {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Claude cold observation RPC timed out")
    }
}

fn classify_cold_error(error: anyhow::Error) -> anyhow::Error {
    use crate::app_server::client::AppServerClientError;
    if matches!(error.downcast_ref::<AppServerClientError>(), Some(AppServerClientError::Timeout { .. })) {
        error.context(ColdObservationTimeout)
    } else {
        error
    }
}

// The observer visits sessions serially. Charge initialize, capabilities
// and status to one deadline, without changing interactive launch timeouts
// or treating an unresponsive adapter as proof of a dead occurrence.
fn observation_rpcs<T>(started: Instant, probe: impl FnOnce() -> T) -> T {
    crate::app_server::client::with_rpc_deadline(started + Duration::from_secs(3), probe)
}

pub fn observation(id: &str) -> anyhow::Result<ClaudeObservation> {
    let record = record(id)?;
    if crate::agent_management::agent_execution_blocked(&record) || record.runtime_pid.is_none() {
        return Err(ClaudeObservationOffline::RuntimeOffline.into());
    }
    let session = record.claude_session.as_ref().unwrap();
    let (_client, ready, status) = observation_rpcs(Instant::now(), || -> anyhow::Result<_> {
        let (client, ready) = connect(session)?;
        let status = client.handle().request(
            "claude/runtime/status",
            json!({"threadId":session.thread_id}),
        )?;
        Ok((client, ready, status))
    }).map_err(classify_cold_error)?;
    validate_status(session, &status)?;
    validate_observation_occurrence(session.connection_id.as_deref(), record.runtime_pid, ready.pid, &status)?;
    let endpoint = AppServerEndpoint::LoopbackWebSocket {
        url: ready.endpoint,
        bearer_token: Some(
            std::fs::read_to_string(session.state_dir.join("rpc-token"))?
                .trim()
                .into(),
        ),
    };
    let schema = crate::app_server::journal::AppServerSchemaIdentity {
        version: ADAPTER_SCHEMA_VERSION.into(),
        sha256: crate::agent_management::file_sha256(
            &session
                .deployment
                .adapter_source
                .join("src/cute_claude/protocol.py"),
        )?
        .as_str()
        .to_string(),
    };
    let resume = crate::app_server::commands::ThreadResumeParams {
        thread_id: session.thread_id.clone(),
        model: Some(session.model.clone()),
        model_provider: Some("cute-claude".into()),
        ..Default::default()
    };
    Ok(ClaudeObservation {
        endpoint,
        resume,
        schema,
        diagnostic_path: session.state_dir.join("management-events.jsonl"),
        record,
    })
}

fn validate_observation_occurrence(
    connection_id: Option<&str>, recorded_pid: Option<u32>, adapter_pid: u32, status: &Value,
) -> anyhow::Result<()> {
    // Reconnect only the recorded occurrence, never adopt a replacement.
    if status["connectionId"].as_str() != connection_id || recorded_pid != Some(adapter_pid) {
        return Err(ClaudeObservationOffline::OccurrenceOffline.into());
    }
    match status["state"].as_str() {
        Some("waiting" | "working" | "interrupting") => Ok(()),
        // The SDK can replace a failed child under this same adapter lease.
        // Suspending here permanently strands a recovered, still-live runtime:
        // the observer only reactivates a suspended entry on identity change.
        Some("starting" | "reconnecting") => Err(ClaudeObservationRecovering {
            state:status["state"].as_str().unwrap().into(),
            detail:status["lastError"].as_str().unwrap_or("recovery in progress").into()
        }.into()),
        _ => Err(ClaudeObservationOffline::OccurrenceOffline.into()),
    }
}

pub fn attach(id: &str) -> anyhow::Result<()> {attach_status(id).map(|_|())}

pub fn attach_status(id: &str) -> anyhow::Result<std::process::ExitStatus> {
    let runtime_reference = crate::runtime::reference_guard::acquire_shared()?;
    let live = status(id)?;
    ensure!(
        matches!(
            live["state"].as_str(),
            Some("waiting" | "working" | "interrupting")
        ),
        "Claude runtime is offline; start it first"
    );
    let record = record(id)?;
    let session = record.claude_session.as_ref().unwrap();
    let (_, ready) = connect(session)?;
    let accounts: crate::profiles::model::AccountsStore = serde_json::from_slice(&std::fs::read(crate::config::paths::accounts_path()?)?)?;
    let profile_id = record.profile.as_deref().map(|name| crate::profiles::lookup::find_account(&accounts, name))
        .transpose()?.flatten().map(|account| account.id.as_str());
    let (preferences_path, preferences) = crate::config::status_line::load(profile_id)?;
    let order: Vec<String> = preferences.get("tui").and_then(|t| t.get("status_line"))
        .map(|v| v.clone().try_into()).transpose()?.unwrap_or_else(||
            ["model-with-reasoning","current-dir","cutex_welcome","cutex_profile","cutex_notification"].into_iter().map(String::from).collect());
    let config = crate::config::store::load_codez_config_checked()?;
    let catalog = crate::profiles::materialize::custom_status_items_catalog_json(&config)?.context("status catalog missing")?;
    let status_file = crate::launch::selected_status::materialize_session_display(catalog.as_bytes(), &order, record.profile.as_deref().unwrap_or("Claude"))?;
    let ui = session.state_dir.join("tui-launch.json");
    write_private_pretty_json_atomic(&ui, &json!({"statusLine":order,"statusFile":status_file,
        "useColors":preferences.get("tui").and_then(|t|t.get("status_line_use_colors")).and_then(|v|v.as_bool()).unwrap_or(true),
        "preferencesPath":preferences_path,"cutexBinary":std::env::current_exe()?}), "Claude frontend settings")?;
    let mut child = checked_operation!(ProcessStart, crate::launch::command::adapter_command(&session.deployment.python)
        .envs(super::privacy::CLAUDE.iter().copied())
        .env("CUTEX_AGENT_STATUS", crate::launch::agent_status::for_record(&record))
        .arg("-u")
        .arg(
            session
                .deployment
                .adapter_source
                .join("scripts/connect_tui.py"),
        )
        .arg("--binary")
        .arg(&session.deployment.tui_binary)
        .arg("--endpoint")
        .arg(ready.endpoint)
        .arg("--model")
        .arg(live["model"].as_str().unwrap_or(&session.model))
        .arg("--workspace")
        .arg(&record.cwd)
        .arg("--token-file")
        .arg(session.state_dir.join("rpc-token"))
        .arg("--ui-config")
        .arg(ui)
        .arg("--resume")
        .arg(&session.thread_id)
        .spawn())?;
    drop(runtime_reference);
    let status = checked_operation!(ProcessWait, child.wait())?;
    ensure!(
        status.success(),
        "Claude foreground TUI exited {status}; backend was not restarted"
    );
    Ok(status)
}

#[cfg(test)]
mod tests {
    #[test]
    fn failed_restart_discards_its_replacement_connection() {
        use super::*;

        for (adapter_pid, started, current, expected) in [
            (2, "new", "new", vec!["claude/runtime/status", "claude/runtime/close"]),
            (1, "original", "original", vec![]),
            (2, "new", "another", vec!["claude/runtime/status"]),
            (1, "new", "new", vec!["claude/runtime/status", "claude/runtime/close"]),
        ] {
            let mut requests = Vec::new();
            let candidate = uncommitted_start_connection(Some(1), Some("original"), adapter_pid, started);
            let committed: anyhow::Result<()> = Err(anyhow::anyhow!("injected binding commit failure"));
            let error = finish_start(committed, candidate.as_deref(), |connection| {
                close_uncommitted_start(connection, |method| {
                    requests.push(method.to_owned());
                    Ok(json!({"connectionId": current}))
                })
            }).unwrap_err();
            assert_eq!(error.to_string(), "injected binding commit failure");
            assert_eq!(requests, expected);
        }
    }

    #[test]
    fn fallback_projects_unreported_effort_with_the_new_alias_target() {
        use super::*;
        let handshake = crate::profiles::claude_models::ModelHandshake {
            resolved_models: [("opus".into(), "claude-opus-5-5".into())].into(),
            ..Default::default()
        };
        let mut record = CutexSessionRecord::new(
            "cutex.fixture".into(), None, "host".into(), "/workspace".into(), None,
        ).unwrap();
        record.model_defaults = Some("opus".into());
        record.reasoning_resolution = Some(unreported_claude_effort("opus", &handshake));
        record.claude_model_handshake = Some(handshake);
        let defaults = crate::management::v2::session::runtime_defaults_resource(&record);
        let effort = &defaults["reasoningResolution"];
        assert_eq!(effort["source"], "unreported");
        assert!(effort["value"].is_null());
        assert!(effort["configured"].is_null());
        assert_eq!(effort["resolvedModel"], "claude-opus-5-5");
    }

    #[test]
    fn cold_observer_timeout_diagnostic_is_fixed_and_does_not_prove_offline() {
        use super::*;
        use crate::app_server::client::AppServerClientError;
        let error = classify_cold_error(anyhow::Error::new(
            AppServerClientError::Timeout { method: "private-method".into() }
        ).context("private-context"));
        let tag = error.downcast_ref::<ColdObservationTimeout>().unwrap();
        assert_eq!(tag.to_string(), "Claude cold observation RPC timed out");
        assert!(error.downcast_ref::<ClaudeObservationOffline>().is_none());
        assert!(error.downcast_ref::<AppServerClientError>().is_some());
        let unrelated = classify_cold_error(anyhow::anyhow!("timed out"));
        assert!(unrelated.downcast_ref::<ColdObservationTimeout>().is_none());
    }

    #[test]
    fn cold_observer_stalled_rpc_exhausts_one_shared_budget_without_proving_offline() {
        use super::*;
        use crate::app_server::client::{saturated_event_client_for_test, AppServerClientError};
        let (client, ready) = saturated_event_client_for_test();
        ready.recv_timeout(Duration::from_secs(2)).unwrap();
        let handle = client.handle();
        // Simulate most of the visit already spent on initialization. This
        // actor accepts commands but will never answer a request.
        let now = Instant::now();
        let started = now - Duration::from_millis(2900);
        observation_rpcs(started, || {
            for method in ["claude/capabilities", "claude/runtime/status"] {
                let error = handle.request(method, json!({})).unwrap_err();
                assert!(matches!(error, AppServerClientError::Timeout { .. }));
            }
        });
        assert!(now.elapsed() < Duration::from_millis(800));
        assert_eq!(handle.request_timeout(), Duration::from_secs(1));
    }

    #[test]
    fn observer_retries_transient_recovery_without_losing_the_occurrence_fence() {
        use super::*;
        use crate::management::v2::claude_observer::{ObserverState, RuntimeIdentity};
        let identity = RuntimeIdentity { generation: 16, pid: 42, connection_id: Some("same".into()) };
        let now = std::time::Instant::now();
        let mut schedule = ObserverState::default();
        schedule.activate("agent", identity.clone(), now);
        for state in ["starting", "reconnecting"] {
            let status = json!({"state":state,"connectionId":"same","lastError":"socket reset"});
            let error = validate_observation_occurrence(Some("same"), Some(42), 42, &status).unwrap_err();
            assert!(error.downcast_ref::<ClaudeObservationOffline>().is_none(), "transient recovery must not suspend observation");
            assert!(error.to_string().contains("socket reset"));
            schedule.complete("agent", &identity, Some(("observe", &error.to_string())), now);
        }
        let later = now + Duration::from_secs(10);
        assert!(schedule.due("agent", later));
        let recovered = json!({"state":"waiting","connectionId":"same"});
        validate_observation_occurrence(Some("same"), Some(42), 42, &recovered).unwrap();
        schedule.complete("agent", &identity, None, later);
        assert_eq!(schedule.snapshot(later)["sessions"][0]["state"], "observing");
        for status in [
            json!({"state":"closed","connectionId":"same"}),
            json!({"state":"reconnecting","connectionId":"different"}),
        ] {
            assert!(validate_observation_occurrence(Some("same"), Some(42), 42, &status)
                .unwrap_err().downcast_ref::<ClaudeObservationOffline>().is_some());
        }
        assert!(validate_observation_occurrence(Some("same"), Some(41), 42, &recovered)
            .unwrap_err().downcast_ref::<ClaudeObservationOffline>().is_some());
    }

    #[test]
    fn approval_wait_only_for_adapters_that_declare_it() {
        let path = std::path::Path::new("/x/cutex-mcp");
        let old = super::mcp_tools_descriptor(path, json!([]), &json!({"externalInput": true}));
        assert!(old.get("approvalWaitSecs").is_none(), "{old}");
        let new = super::mcp_tools_descriptor(path, json!([{"name": "service_register"}]), &json!({"approvalWait": true}));
        assert_eq!(new["approvalWaitSecs"], 120);
        assert_eq!(new["tools"][0]["name"], "service_register");
        assert_eq!(new["executable"], "/x/cutex-mcp");
    }

    #[test]
    fn launch_permission_modes_follow_the_adapter_in_display_order() {
        let features = json!({"claudePermissionModes": ["bypassPermissions", "plan", "default", "bogus"]});
        assert_eq!(super::permission_modes_of(&features), ["default", "plan", "bypassPermissions"]);
        assert!(super::permission_modes_of(&json!({})).is_empty());
        assert!(super::permission_modes_of(&Value::Null).is_empty());
    }

    #[test]
    fn initial_mode_patches_are_the_adapter_mapping() {
        let patch = |mode| super::initial_mode_patch("t1", mode).unwrap();
        assert_eq!(patch("bypassPermissions")["approvalPolicy"], "never");
        assert_eq!(patch("auto")["approvalsReviewer"], "auto_review");
        assert_eq!(patch("acceptEdits")["sandboxPolicy"]["type"], "workspaceWrite");
        assert_eq!(patch("acceptEdits")["approvalsReviewer"], "user");
        assert_eq!(patch("default")["sandboxPolicy"]["type"], "readOnly");
        let plan = patch("plan");
        assert_eq!(plan["collaborationMode"]["mode"], "plan");
        assert!(plan.get("approvalPolicy").is_none(), "plan keeps the mode underneath");
        assert!(["default", "acceptEdits", "plan", "auto", "bypassPermissions"].iter().all(|m| patch(m)["threadId"] == "t1"));
        assert!(super::initial_mode_patch("t1", "dontAsk").is_err());
    }

    #[test]
    fn initial_permission_mode_is_omitted_when_unset() {
        let session: super::ClaudeSession = serde_json::from_value(json!({
            "deployment": {"python": "p", "adapter_source": "a", "claude_cli": "c", "claude_home": "h", "tui_binary": "t"},
            "thread_id": "t", "state_dir": "s", "model": "m"
        })).unwrap();
        assert!(session.initial_permission_mode.is_none());
        let saved = serde_json::to_value(&session).unwrap();
        assert!(saved.get("initial_permission_mode").is_none());
    }

    use super::*;

    #[cfg(unix)]
    #[test]
    fn archive_replay_accepts_an_already_missing_adapter_pid() {
        let root = std::env::temp_dir().join(format!(
            "cutex-claude-archive-replay-{}",
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&root).unwrap();
        let mut child = Command::new("sleep").arg("0").spawn().unwrap();
        let pid = child.id();
        child.wait().unwrap();
        std::fs::write(
            root.join("server.json"),
            json!({"endpoint":"ws://127.0.0.1:1","runtimeId":"runtime","pid":pid}).to_string(),
        )
        .unwrap();
        std::fs::write(root.join("rpc-token"), "test-token").unwrap();
        let session = ClaudeSession {
            deployment: ClaudeDeployment {
                python: "/python".into(),
                adapter_source: "/adapter".into(),
                claude_cli: "/claude".into(),
                claude_home: "/claude-home".into(),
                tui_binary: "/claude-tui".into(),
            },
            thread_id: "adapter-thread".into(),
            state_dir: root.clone(),
            model: "sonnet".into(),
            effort: None,
            instructions: String::new(),
            allow_write: false,
            allow_exec: false, write_explicit: false, exec_explicit: false,
            native_session_id: Some("native-session".into()),
            connection_id: Some("connection".into()),
            initial_permission_mode: None,
        };
        let mut record = CutexSessionRecord::new_at(
            "cutex.archive-replay".into(),
            None,
            crate::platform::host::current_host_name(),
            "/tmp".into(),
            None,
            "2026-09-28T00:00:00Z".into(),
        )
        .unwrap();
        record.runtime_backend = CutexSessionRuntimeBackend::ClaudeSubscription;
        record.runtime_pid = Some(pid);
        record.claude_session = Some(session);

        let mut runtime = ClaudeArchiveRuntime::prepare(&record).unwrap();
        assert_eq!(runtime.adapter_pid, Some(pid));
        assert_eq!(runtime.adapter_started_at, None);
        runtime.stop_and_verify(&record).unwrap();
        runtime.verify_offline(&record).unwrap();
        let _ = std::fs::remove_dir_all(root);
    }

    #[cfg(unix)]
    fn dead_pid() -> u32 {
        let mut child = Command::new("true").spawn().unwrap();
        let pid = child.id();
        child.wait().unwrap();
        pid
    }

    /// A Claude record whose adapter died days ago: PID gone, `server.json`
    /// still names a loopback endpoint that refuses (live 2026-10-15 report).
    #[cfg(unix)]
    fn stale_claude_record(id: &str, state_dir: &Path, pid: u32) -> CutexSessionRecord {
        std::fs::create_dir_all(state_dir).unwrap();
        std::fs::write(
            state_dir.join("server.json"),
            json!({"endpoint":"ws://127.0.0.1:1","runtimeId":"runtime","pid":pid}).to_string(),
        )
        .unwrap();
        std::fs::write(state_dir.join("rpc-token"), "test-token").unwrap();
        let mut record = CutexSessionRecord::new_at(
            id.into(),
            None,
            crate::platform::host::current_host_name(),
            "/tmp".into(),
            Some("rowan-browser".into()),
            "2026-10-11T00:00:00Z".into(),
        )
        .unwrap();
        record.runtime_backend = CutexSessionRuntimeBackend::ClaudeSubscription;
        record.registration_class = crate::agent_bus::model::AgentRegistrationClass::Persistent;
        record.runtime_pid = Some(pid);
        record.runtime_generation = 1;
        record.current_runtime_agent_id = Some("claude.connection".into());
        record.claude_session = Some(ClaudeSession {
            deployment: ClaudeDeployment {
                python: "/python".into(),
                adapter_source: "/adapter".into(),
                claude_cli: "/claude".into(),
                claude_home: "/claude-home".into(),
                tui_binary: "/claude-tui".into(),
            },
            thread_id: "adapter-thread".into(),
            state_dir: state_dir.to_path_buf(),
            model: "sonnet".into(),
            effort: None,
            instructions: String::new(),
            allow_write: false,
            allow_exec: false, write_explicit: false, exec_explicit: false,
            native_session_id: Some("native-session".into()),
            connection_id: Some("connection".into()),
            initial_permission_mode: None,
        });
        record
    }

    #[cfg(unix)]
    #[test]
    fn dead_adapter_claim_is_cleared_only_for_the_exact_dead_occurrence() {
        use crate::session::store::{load_cutex_session_store_from_path, save_cutex_session_store_to_path};
        let root = std::env::temp_dir().join(format!("cutex-claude-dead-{}", uuid::Uuid::new_v4()));
        let path = root.join("sessions.json");
        let pid = dead_pid();
        let record = stale_claude_record("cutex.dead", &root.join("state"), pid);
        let mut store = crate::session::model::CutexSessionStore::default();
        store.sessions.insert("cutex.dead".into(), record.clone());
        save_cutex_session_store_to_path(&path, &store).unwrap();
        let load = || load_cutex_session_store_from_path(&path).unwrap().sessions["cutex.dead"].clone();

        // A live (or unknown) PID is never cleared.
        assert!(!clear_dead_adapter_claim(&path, "cutex.dead", &record, |_| true).unwrap());
        // A Start rebound the session meanwhile: its new claim stays.
        let mut rebound = record.clone();
        rebound.runtime_generation = 2;
        assert!(!clear_dead_adapter_claim(&path, "cutex.dead", &rebound, |_| false).unwrap());
        assert_eq!(load().runtime_pid, Some(pid));

        assert!(clear_dead_adapter_claim(&path, "cutex.dead", &record, |_| false).unwrap());
        let cleared = load();
        assert_eq!(cleared.runtime_pid, None);
        assert_eq!(cleared.current_runtime_agent_id, None);
        // Identity and configuration stay: the next Start resumes the same
        // native session on the configured profile.
        assert_eq!(cleared.runtime_generation, 1);
        assert_eq!(cleared.profile.as_deref(), Some("rowan-browser"));
        assert_eq!(cleared.claude_session, record.claude_session);
        // Idempotent: the observed occurrence is gone now.
        assert!(!clear_dead_adapter_claim(&path, "cutex.dead", &record, |_| false).unwrap());
        let _ = std::fs::remove_dir_all(root);
    }

    /// Owner report 2026-10-15: stopping / switching / deleting a Claude agent
    /// whose adapter died failed with `failed to connect app-server loopback
    /// websocket … Connection refused`. The close now settles the stale claim
    /// and reports offline; the dead-adapter observer reconciliation too.
    #[cfg(unix)]
    #[test]
    fn close_and_observer_settle_a_dead_adapter_as_offline() {
        let _guard = crate::config::paths::test_home_env_lock();
        let home = std::env::temp_dir().join(format!("cutex-claude-close-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(home.join(".cutex")).unwrap();
        let previous = std::env::var_os("HOME");
        unsafe { std::env::set_var("HOME", &home) };
        let run = || {
            let path = cutex_sessions_path().unwrap();
            let mut store = crate::session::model::CutexSessionStore::default();
            let close = stale_claude_record("cutex.close", &home.join("close"), dead_pid());
            let observed = stale_claude_record("cutex.observed", &home.join("observed"), dead_pid());
            let mut live = stale_claude_record("cutex.live", &home.join("live"), std::process::id());
            live.runtime_generation = 3;
            for record in [close, observed, live] {
                store.sessions.insert(record.cutex_session_id.clone(), record);
            }
            crate::session::store::save_cutex_session_store_to_path(&path, &store).unwrap();

            let status = close_expected("cutex.close", Some(1)).unwrap();
            assert_eq!(status["state"], "offline");
            assert_eq!(status["staleRuntimeCleared"], true);
            let after = record("cutex.close").unwrap();
            assert_eq!((after.runtime_pid, after.current_runtime_agent_id), (None, None));
            // A second close is the ordinary offline no-op.
            assert_eq!(close_expected("cutex.close", Some(1)).unwrap()["state"], "offline");

            assert!(reconcile_dead_adapter("cutex.observed").unwrap());
            assert_eq!(record("cutex.observed").unwrap().runtime_pid, None);
            assert!(!reconcile_dead_adapter("cutex.observed").unwrap());

            // Alive but unreachable: fail closed, the claim stays.
            assert!(!reconcile_dead_adapter("cutex.live").unwrap());
            assert!(close_expected("cutex.live", Some(3)).is_err());
            assert_eq!(record("cutex.live").unwrap().runtime_pid, Some(std::process::id()));
        };
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(run));
        unsafe {
            match previous {
                Some(value) => std::env::set_var("HOME", value),
                None => std::env::remove_var("HOME"),
            }
        }
        let _ = std::fs::remove_dir_all(&home);
        if let Err(panic) = result {
            std::panic::resume_unwind(panic);
        }
    }

    // r290 P13
    #[test]
    fn context_percent_only_requires_actual_adapter_marker() {
        let home = crate::profiles::lifecycle::tests::TestHome::new();
        let root = home.root();
        let unmarked = root.join("adapter-without-context-marker");
        let legacy = root.join("adapter-legacy-context");
        let supported = root.join("adapter-model-context");
        for source in [&legacy, &supported] {
            std::fs::create_dir_all(source.join("src/cute_claude")).unwrap();
            std::fs::create_dir_all(source.join("scripts")).unwrap();
            std::fs::write(source.join("scripts/connect_tui.py"), b"# fixture").unwrap();
            std::fs::write(source.join("src/cute_claude/__main__.py"), b"# fixture").unwrap();
        }
        // Upgrades select a different adapter source. Give each fixture its
        // own path so these checks don't depend on timestamp granularity.
        std::fs::write(
            legacy.join("src/cute_claude/features.json"),
            r#"{"version":1,"features":{}}"#,
        )
        .unwrap();
        std::fs::write(
            supported.join("src/cute_claude/features.json"),
            r#"{"version":1,"features":{"modelContextSettingsV1":true}}"#,
        )
        .unwrap();
        let percent=crate::profiles::claude_compaction::ClaudeCompaction {auto_compact_window:None,auto_compact_percent:75};
        assert!(validate_model_context_adapter(Some(percent), None, &unmarked).is_err());
        let fixed=crate::profiles::claude_compaction::ClaudeCompaction {auto_compact_window:Some(533000),auto_compact_percent:75};
        validate_model_context_adapter(Some(fixed), None, &unmarked).unwrap();
        validate_model_context_adapter(Some(percent), None, &supported).unwrap();
        let models=[("opus".into(),percent)].into();
        validate_model_context_adapter(None, Some(&models), &supported).unwrap();
        assert!(validate_model_context_adapter(None, Some(&models), &legacy).is_err());
        let executable=root.join("fixture-executable"); std::fs::write(&executable,b"fixture data, never executed").unwrap();
        let claude_home=root.join("claude-login");std::fs::create_dir_all(&claude_home).unwrap();
        let mut deployment = ClaudeDeployment {
            python: executable.clone(),
            adapter_source: legacy,
            claude_cli: executable.clone(),
            claude_home,
            tui_binary: executable,
        };
        deployment.install().unwrap();
        assert!(!selected_model_context_supported());
        use crate::profiles::{lifecycle::{create_profile,NewProfile,NewProfileKind},settings_api::{update_profile,ProfileApiPatch}};
        let account=create_profile(&NewProfile {name:"Claude percent".into(),kind:NewProfileKind::Claude,
            preset:None,base_url:None,model:None,api_key:None}).unwrap();
        let patch=ProfileApiPatch {claude_compaction:crate::config::global_settings::ConfigValueUpdate::Set(percent),..Default::default()};
        assert!(update_profile(&account.id,&patch).is_err());
        assert_eq!(crate::profiles::model_context::support(&account)["reason"],"claudeModelContextSettingsV1Required");
        deployment.adapter_source = supported;
        deployment.install().unwrap();
        assert!(selected_model_context_supported());
        assert_eq!(crate::profiles::model_context::support(&account)["supported"],true);
        update_profile(&account.id,&patch).unwrap();
        assert_eq!(crate::profiles::claude_compaction::read_id(&account.id).unwrap(),Some(percent));
    }

    #[test]
    fn profile_compaction_validates_and_passes_native_environment() {
        use crate::profiles::claude_compaction::ClaudeCompaction;
        let settings: ClaudeCompaction = serde_json::from_str(
            r#"{"auto_compact_window":300000,"auto_compact_percent":80}"#).unwrap();
        settings.validate().unwrap();
        let mut command = Command::new("unused-test-command");
        command.envs(settings.envs());
        let env: std::collections::BTreeMap<_, _> = command.get_envs()
            .map(|(k,v)| (k.to_str().unwrap(),v.unwrap().to_str().unwrap())).collect();
        assert_eq!(env["CLAUDE_CODE_AUTO_COMPACT_WINDOW"], "300000");
        assert_eq!(env["CLAUDE_AUTOCOMPACT_PCT_OVERRIDE"], "80");
        for (window,percent) in [(99999,80),(1000001,80),(300000,0),(300000,101)] {
            assert!(ClaudeCompaction { auto_compact_window:Some(window), auto_compact_percent:percent }.validate().is_err());
        }
    }

    #[test]
    fn claude_process_carries_the_agent_child_defaults_after_the_profile() {
        let mut command = Command::new("unused-test-command");
        command.env("DOTNET_NOLOGO", "0");
        apply_profile_and_child_env(None, &mut command, Path::new("unused-adapter")).unwrap();
        let env: std::collections::BTreeMap<String, String> = command.get_envs()
            .filter_map(|(k, v)| Some((k.to_str()?.to_owned(), v?.to_str()?.to_owned()))).collect();
        for (key, value) in crate::launch::child_defaults::agent_child_env_defaults() {
            let expected = if key == "DOTNET_NOLOGO" { "0".to_owned() } else { value };
            assert_eq!(env.get(&key), Some(&expected), "{key}");
        }
    }

    #[test]
    fn checkpointing_flag_defaults_on_and_is_compatible_with_old_adapters() {
        assert!(crate::profiles::settings_api::DEFAULT_CLAUDE_FILE_CHECKPOINTING);
        assert_eq!(file_checkpointing_args(&json!({"fileCheckpointing": true}), true),
            ["--file-checkpointing", "enabled"]);
        assert_eq!(file_checkpointing_args(&json!({"fileCheckpointing": true}), false),
            ["--file-checkpointing", "disabled"]);
        for older in [json!(null), json!({}), json!({"fileCheckpointing": false})] {
            assert!(file_checkpointing_args(&older, true).is_empty());
        }
        let shipped: Value = serde_json::from_str(include_str!(
            "../../components/claude-runtime/src/cute_claude/features.json"
        )).unwrap();
        assert_eq!(shipped["features"]["fileCheckpointing"], true);
    }

    #[test]
    fn agent_turn_questions_flag_only_for_adapters_that_declare_it() {
        let declared = json!({"agentTurnQuestions": true});
        assert_eq!(
            agent_turn_questions_args(&declared, AgentTurnQuestions::Decide),
            ["--agent-turn-questions", "decide"]
        );
        assert_eq!(
            agent_turn_questions_args(&declared, AgentTurnQuestions::Wait),
            ["--agent-turn-questions", "wait"]
        );
        for older in [json!(null), json!({}), json!({"agentTurnQuestions": false})] {
            assert!(agent_turn_questions_args(&older, AgentTurnQuestions::Wait).is_empty());
        }
        let shipped: Value = serde_json::from_str(include_str!(
            "../../components/claude-runtime/src/cute_claude/features.json"
        ))
        .unwrap();
        assert_eq!(shipped["features"]["agentTurnQuestions"], true);
    }

    #[test]
    fn system_append_file_only_for_adapters_that_declare_it() {
        use crate::config::instance::{scoped_test_selection, Selection};

        let root = std::env::temp_dir().join(format!("cutex-claude-append-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&root).unwrap();
        let _selection = scoped_test_selection(Selection::Custom(root.join("instance")));
        // Exercise the Claude append with a browser-enabled host launch default.
        // Both renders use the same private Profile store.
        let profiles = serde_json::from_value(json!({
            "version": crate::profiles::model::STORE_VERSION,
            "accounts": [
                {"id": "browser-default", "name": "Browser Default", "browser_tools": true, "browser_tool_surface": "command"},
                {"id": "append-profile", "name": "New Profile Label", "cli_kind": "claude", "browser_tools": false}
            ]
        })).unwrap();
        crate::profiles::store::save_store(&profiles).unwrap();
        let config = crate::profiles::model::CodezConfig {
            default_profile: Some("Browser Default".into()),
            ..Default::default()
        };
        crate::config::atomic::write_pretty_json_atomic(
            &crate::config::paths::config_path().unwrap(),
            &config,
            "Claude append test config",
        ).unwrap();
        let session = ClaudeSession {
            deployment: ClaudeDeployment {
                python: "/python".into(),
                adapter_source: root.join("adapter"),
                claude_cli: "/claude".into(),
                claude_home: "/claude-home".into(),
                tui_binary: "/claude-tui".into(),
            },
            thread_id: "adapter-thread".into(),
            state_dir: root.clone(),
            model: "sonnet".into(),
            effort: None,
            instructions: String::new(),
            allow_write: false,
            allow_exec: false, write_explicit: false, exec_explicit: false,
            native_session_id: None,
            connection_id: None,
            initial_permission_mode: None,
        };
        let mut record = CutexSessionRecord::new(
            "cutex.append-test".into(),
            None,
            crate::platform::host::current_host_name(),
            root.to_string_lossy().into_owned(),
            None,
        )
        .unwrap();
        record.runtime_backend = CutexSessionRuntimeBackend::ClaudeSubscription;
        record.claude_session = Some(session.clone());
        record.formal_agent_name = Some("Appender".into());
        record.agent_enabled = true;
        for older in [json!(null), json!({}), json!({"systemAppend": false})] {
            assert!(write_system_append(&record, &session, &older).unwrap().is_none());
        }
        assert!(!root.join(SYSTEM_APPEND_FILE).exists());
        let path = write_system_append(&record, &session, &json!({"systemAppend": true}))
            .unwrap()
            .expect("declared");
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(text.starts_with("# Cutex\n") && text.contains("`cutex-agent-identity`"));
        assert!(!text.contains("Appender"));
        assert!(!text.contains("When you need to view a web page yourself"));
        assert!(text.contains("# File references"));
        record.formal_agent_name = Some("Renamed Appender".into());
        record.profile = Some("New Profile Label".into());
        let second = write_system_append(&record, &session, &json!({"systemAppend": true}))
            .unwrap().expect("declared");
        assert_eq!(text, std::fs::read_to_string(second).unwrap());
        let shipped: Value = serde_json::from_str(include_str!(
            "../../components/claude-runtime/src/cute_claude/features.json"
        ))
        .unwrap();
        assert_eq!(shipped["features"]["systemAppend"], true);
        assert_eq!(shipped["features"]["systemAppendFile"], true);
        std::fs::write(root.join("AGENTS.md"), format!("{}\nAGENTS_END\n", "rule\n".repeat(4000))).unwrap();
        for file_append in [false, true] {
            let mut pin = session.clone();
            pin.deployment.adapter_source = root.join(format!("adapter-{file_append}"));
            let feature_path = pin.deployment.adapter_source.join("src/cute_claude/features.json");
            std::fs::create_dir_all(feature_path.parent().unwrap()).unwrap();
            let flags = json!({"systemAppend":true,"systemAppendFile":file_append});
            std::fs::write(&feature_path, json!({"features":flags}).to_string()).unwrap();
            record.claude_session = Some(pin.clone());
            let path = write_system_append(&record, &pin, &flags).unwrap().unwrap();
            let text = std::fs::read_to_string(path).unwrap();
            assert_eq!(text.contains("AGENTS_END"), file_append || !cfg!(windows));
            let preview = crate::management::v2::agent_harness::harness_view(&record, true);
            assert_eq!(preview["text"], text, "preview follows the actual component pin's transport budget");
        }
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn turn_steer_is_projected_only_when_the_live_adapter_steers() {
        let session = format!("cutex.steer-{}", uuid::Uuid::new_v4().simple());
        assert_eq!(live_same_turn_steering(&session, 3), None);
        note_live_capabilities(&session, 3, &json!({"input": {"sameTurnSteering": false}}));
        assert_eq!(live_same_turn_steering(&session, 3), Some(false));
        assert_eq!(live_same_turn_steering(&session, 4), None, "another generation is unknown");
        note_live_capabilities(&session, 4, &json!({"input": {"sameTurnSteering": true}}));
        assert_eq!(live_same_turn_steering(&session, 4), Some(true));
        // Static claim and live report: either one saying no wins.
        assert!(projected_turn_steer(&json!(true), None));
        assert!(projected_turn_steer(&json!(true), Some(true)));
        assert!(!projected_turn_steer(&json!(true), Some(false)));
        assert!(!projected_turn_steer(&json!(false), Some(true)));
        assert!(!projected_turn_steer(&Value::Null, None));
    }

    #[test]
    fn native_schema_reports_the_deployed_adapter_features() {
        use sha2::Digest;
        let root = std::env::temp_dir().join(format!("cutex-claude-schema-{}", uuid::Uuid::new_v4()));
        let source = root.join("src/cute_claude");
        std::fs::create_dir_all(&source).unwrap();
        std::fs::write(source.join("protocol.py"), "PROTOCOL = 1
").unwrap();
        let session: ClaudeSession = serde_json::from_value(json!({
            "deployment":{"python":"/python","adapter_source":root,"claude_cli":"/claude","claude_home":"/home","tui_binary":"/tui"},
            "thread_id":"adapter-thread", "state_dir":"/state", "model":"sonnet"
        })).unwrap();
        // An adapter that predates features.json: unknown, never guessed.
        let schema = native_schema(&session);
        assert_eq!(schema["protocol"], "claude-app-server-subset");
        assert_eq!(schema["version"], ADAPTER_SCHEMA_VERSION);
        assert_eq!(schema["capabilities"]["features"], Value::Null);
        assert_eq!(
            schema["sha256"],
            format!("{:x}", sha2::Sha256::digest(b"PROTOCOL = 1
"))
        );
        let features = source.join("features.json");
        std::fs::write(&features, r#"{"version":1,"features":{"turnSteer":false,"approvals":true}}"#).unwrap();
        assert_eq!(
            native_schema(&session)["capabilities"]["features"],
            json!({"turnSteer": false, "approvals": true})
        );
        // A redeployed file is re-read (cache keyed by modification time).
        std::fs::write(&features, r#"{"version":1,"features":{"turnSteer":true,"skillInput":true}}"#).unwrap();
        std::fs::File::options()
            .write(true)
            .open(&features)
            .unwrap()
            .set_modified(std::time::SystemTime::now() + Duration::from_secs(60))
            .unwrap();
        assert_eq!(
            native_schema(&session)["capabilities"]["features"],
            json!({"turnSteer": true, "skillInput": false})
        );
        assert_eq!(adapter_features(&root)["skillInput"], true, "native TUI catalog remains enabled");
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn status_cannot_rebind_a_different_thread_or_native_session() {
        let session: ClaudeSession = serde_json::from_value(json!({
            "deployment":{"python":"/python","adapter_source":"/adapter","claude_cli":"/claude","claude_home":"/home","tui_binary":"/tui"},
            "thread_id":"adapter-thread", "state_dir":"/state", "model":"sonnet", "native_session_id":"native-session"
        })).unwrap();
        assert!(validate_status(
            &session,
            &json!({"threadId":"other","sessionId":"native-session"})
        )
        .is_err());
        assert!(validate_status(
            &session,
            &json!({"threadId":"adapter-thread","sessionId":"other"})
        )
        .is_err());
        assert!(validate_status(
            &session,
            &json!({"threadId":"adapter-thread","sessionId":"native-session"})
        )
        .is_ok());
        assert!(validate_status(
            &session,
            &json!({"threadId":"adapter-thread","state":"offline"})
        )
        .is_ok());
    }
}

#[cfg(test)]
mod occurrence_reconciliation_tests {
    use super::*;
    use serde_json::json;
    fn sample(root: &Path) -> CutexSessionRecord {
        let mut record = CutexSessionRecord::new("cutex.terminal".into(), None,
            crate::platform::host::current_host_name(), root.to_string_lossy().into_owned(), None).unwrap();
        record.runtime_backend = CutexSessionRuntimeBackend::ClaudeSubscription;
        record.runtime_pid = Some(std::process::id()); record.runtime_generation = 1;
        record.current_runtime_agent_id = Some("claude.original".into());
        record.claude_session = Some(serde_json::from_value(json!({
            "deployment":{"python":"unused","adapter_source":"unused","claude_cli":"unused","claude_home":"unused","tui_binary":"unused"},
            "thread_id":"thread", "state_dir":root, "model":"sonnet", "instructions":"", "connection_id":"original", "allow_write":false,"allow_exec":false
        })).unwrap()); record
    }
    #[test]
    fn authenticated_owner_status_distinguishes_live_terminal_and_uncertain() {
        use ClaudeOccurrenceCheck::*;
        let record=sample(Path::new("unused"));
        let base=json!({"threadId":"thread","connectionId":"original","ownerTaskAlive":true,"state":"waiting","nativeConnectionGeneration":1});
        assert_eq!(classify_occurrence_status(&record,&base),Live);
        for generation in [2,3,100] { let mut child=base.clone();child["nativeConnectionGeneration"]=json!(generation);assert_eq!(classify_occurrence_status(&record,&child),Live); }
        for state in ["starting","reconnecting","closing","offline","future"] {
            let mut unknown=base.clone();unknown["state"]=json!(state);assert_eq!(classify_occurrence_status(&record,&unknown),Unknown);
        }
        let mut terminal=base.clone();terminal["ownerTaskAlive"]=json!(false);terminal["state"]=json!("closed");
        assert_eq!(classify_occurrence_status(&record,&terminal),Ended);
        terminal["state"]=json!("close_unverified");terminal["processExitConfirmed"]=json!(true);
        assert_eq!(classify_occurrence_status(&record,&terminal),EndedUnverified);
        for key in ["connectionId","threadId","ownerTaskAlive"] {
            let mut missing=terminal.clone();missing.as_object_mut().unwrap().remove(key);assert_eq!(classify_occurrence_status(&record,&missing),Unknown);
        }
        terminal["connectionId"]=json!("replacement");assert_eq!(classify_occurrence_status(&record,&terminal),Unknown);
    }
    #[test]
    fn terminal_settlement_cas_cannot_clear_a_replacement_or_advance_generation() {
        use crate::session::store::{load_cutex_session_store_from_path,save_cutex_session_store_to_path};
        let root=std::env::temp_dir().join(format!("claude-terminal-cas-{}",uuid::Uuid::new_v4()));
        for field in ["none","generation","pid","runtime","thread","connection"] {
            let path=root.join(field).join("sessions.json");let original=sample(&root);
            let mut store=crate::session::model::CutexSessionStore::default();store.sessions.insert(original.cutex_session_id.clone(),original.clone());
            save_cutex_session_store_to_path(&path,&store).unwrap();
            if field != "none" {
                let mut replacement=load_cutex_session_store_from_path(&path).unwrap();let record=replacement.sessions.get_mut(&original.cutex_session_id).unwrap();
                match field {"generation"=>record.runtime_generation+=1,"pid"=>record.runtime_pid=Some(1),"runtime"=>record.current_runtime_agent_id=Some("claude.replacement".into()),
                    "thread"=>record.claude_session.as_mut().unwrap().thread_id="other-thread".into(), _=>record.claude_session.as_mut().unwrap().connection_id=Some("replacement".into())}
                save_cutex_session_store_to_path(&path,&replacement).unwrap();
                assert!(!clear_ended_claim(&path,&original).unwrap(),"late terminal after {field}");
                assert!(load_cutex_session_store_from_path(&path).unwrap().sessions[&original.cutex_session_id].runtime_pid.is_some());
            } else {
                assert!(clear_ended_claim(&path,&original).unwrap());
                let cleared=load_cutex_session_store_from_path(&path).unwrap();let row=&cleared.sessions[&original.cutex_session_id];
                assert_eq!(row.runtime_generation,1);assert!(row.runtime_pid.is_none() && row.current_runtime_agent_id.is_none());
                assert_eq!(row.claude_session,original.claude_session);
            }
        }
        std::fs::remove_dir_all(root).unwrap();
    }
}

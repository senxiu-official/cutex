//! Per-`cutex_session` app-server endpoint layout and persisted runtime binding.

use crate::platform::lock_accounting::checked_operation;
use std::fs;
use std::io;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;

use anyhow::Context;
use uuid::Uuid;

use crate::agent_bus::identity::fnv1a_hex;
use crate::agent_bus::identity::sanitize_session_component;
use crate::config::paths::runtime_dir;
use crate::launch::command::LaunchCommand;
use crate::runtime::args::{effective_permission_alias, effective_runtime_permission_defaults};
use crate::session::model::normalize_runtime_token;
use crate::session::model::CutexAppServerRuntimeBinding;
use crate::session::model::CutexAppServerTransport;
use crate::session::model::CutexSessionRecord;
use crate::session::service::cutex_session_launch_cwd;

use super::client::AppServerEndpoint;
use super::commands::{ThreadResumeParams, ThreadStartParams};
use super::journal::APP_SERVER_EXPERIMENTAL_SCHEMA_SHA256;
use super::journal::APP_SERVER_SCHEMA_VERSION;

pub const CUTEX_APP_SERVER_AUTH_TOKEN_ENV_VAR: &str = "CUTEX_APP_SERVER_AUTH_TOKEN";
pub const ACP_ROLLBACK_MARKER: &str = "acp-daemon-rollback-token";

/// r329 needs a readable token path to clean a dead binding. The marker
/// satisfies its layout reader without disclosing a valid credential.
pub fn is_acp_daemon_binding(binding: &CutexAppServerRuntimeBinding) -> bool {
    binding.transport == CutexAppServerTransport::LoopbackWebSocket
        && binding.auth_token_path.as_deref().is_none_or(|path| {
            Path::new(path).file_name().is_some_and(|name| name == ACP_ROLLBACK_MARKER)
        })
}

struct AcpDaemonTransport {
    session_id: String,
    pid: u32,
    token: String,
    _lease: AcpDaemonLease,
}

#[cfg(windows)]
pub(crate) type AcpDaemonLease = fs::File;
#[cfg(not(windows))]
pub(crate) type AcpDaemonLease = io::PipeWriter;

#[path = "acp_transports.rs"]
mod acp_transports;

static ACP_DAEMON_TRANSPORTS: acp_transports::Registry = acp_transports::Registry::new();

pub fn begin_acp_daemon_shutdown() {
    ACP_DAEMON_TRANSPORTS.begin_shutdown();
}

pub fn acp_daemon_stopping() -> bool {
    ACP_DAEMON_TRANSPORTS.stopping()
}

pub(crate) fn register_acp_daemon_transport(
    session_id: &str,
    binding: &CutexAppServerRuntimeBinding,
    token: String,
    lease: AcpDaemonLease,
    commit_binding: impl FnOnce() -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    ACP_DAEMON_TRANSPORTS.register(
        &binding.endpoint,
        AcpDaemonTransport {
            session_id: session_id.to_owned(),
            pid: binding.pid,
            token,
            _lease: lease,
        },
        commit_binding,
    )
}

/// Published sessions only. Shutdown must also account for pending commits.
pub fn owned_acp_daemon_sessions() -> anyhow::Result<std::collections::BTreeSet<String>> {
    ACP_DAEMON_TRANSPORTS.sessions()
}

/// After closing registration, drain ready sessions and then recheck the
/// sessions that had admitted but unfinished commits at the snapshot.
pub fn for_each_acp_shutdown_session(cleanup: impl FnMut(String)) -> anyhow::Result<()> {
    ACP_DAEMON_TRANSPORTS.shutdown_sessions(cleanup)
}

pub fn forget_acp_daemon_transport(endpoint: &str, pid: u32) {
    ACP_DAEMON_TRANSPORTS.forget(endpoint, pid);
}

pub fn owns_acp_daemon_transport(binding: &CutexAppServerRuntimeBinding) -> bool {
    is_acp_daemon_binding(binding) && ACP_DAEMON_TRANSPORTS.owns(binding)
}

pub fn require_unclaimed_acp_transport(binding: &CutexAppServerRuntimeBinding) -> anyhow::Result<()> {
    ACP_DAEMON_TRANSPORTS.require_unclaimed(binding)
}

const APP_SERVER_RUNTIME_DIR_NAME: &str = "app-server";
const APP_SERVER_JOURNAL_DIR_NAME: &str = "app-server-journal";
#[cfg(unix)]
const MAX_UNIX_SOCKET_PATH_BYTES: usize = 100;

#[derive(Debug, Clone)]
pub struct AppServerRuntimeLayout {
    runtime_dir: PathBuf,
    endpoint: AppServerEndpoint,
    listen_url: String,
    auth_token_path: Option<PathBuf>,
    auth_token: Option<String>,
    diagnostic_journal_path: PathBuf,
}

impl AppServerRuntimeLayout {
    pub fn prepare(cutex_session_id: &str) -> anyhow::Result<Self> {
        Self::prepare_under(&runtime_dir()?, cutex_session_id)
    }

    /// Same private managed root, compact Unix path for explicit stock owners.
    pub fn prepare_stock(cutex_session_id: &str) -> anyhow::Result<Self> {
        Self::prepare_layout(&runtime_dir()?, cutex_session_id, true)
    }

    fn prepare_under(runtime_root: &Path, cutex_session_id: &str) -> anyhow::Result<Self> {
        Self::prepare_layout(runtime_root, cutex_session_id, false)
    }

    fn prepare_layout(
        runtime_root: &Path,
        cutex_session_id: &str,
        compact: bool,
    ) -> anyhow::Result<Self> {
        let session_key = runtime_session_key(cutex_session_id);
        let launch_key = Uuid::new_v4().simple().to_string();
        let launch_key = &launch_key[..8];
        let endpoint_key = fnv1a_hex(cutex_session_id);
        let parent = runtime_root.join(APP_SERVER_RUNTIME_DIR_NAME);
        let ordinary = parent.join(format!("{}-{launch_key}", &endpoint_key[..10]));
        // Longer instance roots can exhaust the Unix socket budget. Keep the
        // same private parent and reuse the stock layout only when necessary.
        #[cfg(unix)]
        let compact = compact
            || ordinary.join("app.sock").as_os_str().as_encoded_bytes().len()
                > MAX_UNIX_SOCKET_PATH_BYTES;
        let runtime_dir = if compact {
            parent.join(&Uuid::new_v4().simple().to_string()[..12])
        } else {
            ordinary
        };
        create_private_dir(&runtime_dir)?;
        let journal_dir = runtime_root.join(APP_SERVER_JOURNAL_DIR_NAME);
        create_private_dir(&journal_dir)?;
        let diagnostic_journal_path = journal_dir.join(format!("{session_key}.jsonl"));

        #[cfg(unix)]
        {
            use std::os::unix::ffi::OsStrExt;

            let socket_path = runtime_dir.join(if compact { "s" } else { "app.sock" });
            if socket_path.as_os_str().as_bytes().len() > MAX_UNIX_SOCKET_PATH_BYTES {
                let _ = fs::remove_dir(&runtime_dir);
                anyhow::bail!(
                    "app-server Unix socket path is too long: {}",
                    socket_path.display()
                );
            }
            let listen_url = format!("unix://{}", socket_path.display());
            return Ok(Self {
                runtime_dir,
                endpoint: AppServerEndpoint::UnixSocket { socket_path },
                listen_url,
                auth_token_path: None,
                auth_token: None,
                diagnostic_journal_path,
            });
        }

        #[cfg(windows)]
        {
            let listener = std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
                .context("failed to reserve loopback app-server port")?;
            let port = listener.local_addr()?.port();
            drop(listener);
            let token = format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
            let token_path = runtime_dir.join("capability-token");
            write_private_file(&token_path, token.as_bytes())?;
            let listen_url = loopback_websocket_listen_url(port);
            return Ok(Self {
                runtime_dir,
                endpoint: AppServerEndpoint::LoopbackWebSocket {
                    url: listen_url.clone(),
                    bearer_token: Some(token.clone()),
                },
                listen_url,
                auth_token_path: Some(token_path),
                auth_token: Some(token),
                diagnostic_journal_path,
            });
        }

        #[allow(unreachable_code)]
        Err(anyhow::anyhow!(
            "app-server runtime endpoints are unsupported on this platform"
        ))
    }

    pub fn from_binding(binding: &CutexAppServerRuntimeBinding) -> anyhow::Result<Self> {
        Self::from_binding_under(binding, &runtime_dir()?)
    }

    fn from_binding_under(
        binding: &CutexAppServerRuntimeBinding,
        runtime_root: &Path,
    ) -> anyhow::Result<Self> {
        let endpoint = endpoint_from_runtime_binding_under(binding, runtime_root)?;
        let auth_token = match &endpoint {
            #[cfg(unix)]
            AppServerEndpoint::UnixSocket { .. } => None,
            AppServerEndpoint::LoopbackWebSocket { bearer_token, .. } => bearer_token.clone(),
        };
        Ok(Self {
            runtime_dir: PathBuf::from(&binding.runtime_dir),
            endpoint,
            listen_url: binding.endpoint.clone(),
            auth_token_path: binding.auth_token_path.as_deref().map(PathBuf::from),
            auth_token,
            diagnostic_journal_path: PathBuf::from(&binding.diagnostic_journal_path),
        })
    }

    pub fn endpoint(&self) -> AppServerEndpoint {
        self.endpoint.clone()
    }

    pub fn diagnostic_journal_path(&self) -> &Path {
        &self.diagnostic_journal_path
    }

    pub fn endpoint_ready(&self) -> bool {
        match &self.endpoint {
            #[cfg(unix)]
            AppServerEndpoint::UnixSocket { socket_path } => socket_path
                .metadata()
                .map(|metadata| {
                    use std::os::unix::fs::FileTypeExt;

                    metadata.file_type().is_socket()
                })
                .unwrap_or(false),
            AppServerEndpoint::LoopbackWebSocket { url, .. } => loopback_listener_is_reachable(url),
        }
    }

    pub fn app_server_args(&self) -> Vec<String> {
        let mut args = vec![
            "app-server".to_string(),
            "--listen".to_string(),
            self.listen_url.clone(),
        ];
        if let Some(token_path) = self.auth_token_path.as_ref() {
            args.extend([
                "--ws-auth".to_string(),
                "capability-token".to_string(),
                "--ws-token-file".to_string(),
                token_path.display().to_string(),
            ]);
        }
        args
    }

    pub fn remote_tui_args(&self) -> Vec<String> {
        let mut args = vec!["--remote".to_string(), self.listen_url.clone()];
        if self.auth_token.is_some() {
            args.extend([
                "--remote-auth-token-env".to_string(),
                CUTEX_APP_SERVER_AUTH_TOKEN_ENV_VAR.to_string(),
            ]);
        }
        args
    }

    pub fn apply_remote_tui_auth(&self, launch: LaunchCommand) -> LaunchCommand {
        // A launch plan can already contain explicit overrides. Clear those
        // as well as inherited values before setting the CLI's wire key.
        let launch = crate::config::env::names(CUTEX_APP_SERVER_AUTH_TOKEN_ENV_VAR)
            .into_iter()
            .fold(launch, |plan, key| plan.env_unset(key));
        match self.auth_token.as_ref() {
            Some(token) => launch.env(CUTEX_APP_SERVER_AUTH_TOKEN_ENV_VAR, token.clone()),
            None => launch,
        }
    }

    pub fn binding(&self, pid: u32, started_at: String) -> CutexAppServerRuntimeBinding {
        CutexAppServerRuntimeBinding {
            transport: match &self.endpoint {
                #[cfg(unix)]
                AppServerEndpoint::UnixSocket { .. } => CutexAppServerTransport::UnixSocket,
                AppServerEndpoint::LoopbackWebSocket { .. } => {
                    CutexAppServerTransport::LoopbackWebSocket
                }
            },
            endpoint: self.listen_url.clone(),
            pid,
            runtime_dir: self.runtime_dir.display().to_string(),
            launched_profile: None,
            launched_profile_id: None,
            launch_profile_source: None,
            linux_scope: false,
            auth_token_path: self
                .auth_token_path
                .as_ref()
                .map(|path| path.display().to_string()),
            diagnostic_journal_path: self.diagnostic_journal_path.display().to_string(),
            schema_version: APP_SERVER_SCHEMA_VERSION.to_string(),
            schema_sha256: APP_SERVER_EXPERIMENTAL_SCHEMA_SHA256.to_string(),
            started_at,
        }
    }

    pub fn cleanup_files(&self) -> anyhow::Result<()> {
        cleanup_runtime_binding_files(&self.binding(0, String::new()))
    }
}

pub fn thread_resume_params_for_session(
    record: &CutexSessionRecord,
) -> anyhow::Result<ThreadResumeParams> {
    thread_resume_params_for_session_with_model_provider(record, None)
}

pub fn thread_resume_params_for_session_with_model_provider(
    record: &CutexSessionRecord,
    model_provider: Option<&str>,
) -> anyhow::Result<ThreadResumeParams> {
    let thread_id = record
        .app_server_thread_id()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .context("cutex session has no Codex session id")?;
    if record.dsh_session.is_some() {
        return Ok(ThreadResumeParams { thread_id: thread_id.to_string(), ..Default::default() });
    }
    let cwd = PathBuf::from(cutex_session_launch_cwd(record));
    if !cwd.is_absolute() {
        anyhow::bail!("app-server thread cwd must be absolute: {}", cwd.display());
    }
    let permissions = native_permission_profile_id(effective_permission_alias(record).as_deref());
    let (mut sandbox_mode, approval_policy) = effective_runtime_permission_defaults(record);
    if permissions.is_some() {
        sandbox_mode = None;
    }
    let mut config = std::collections::BTreeMap::new();
    if let Some(reasoning) = nonempty(record.reasoning_defaults.as_deref()) {
        config.insert(
            "model_reasoning_effort".to_string(),
            serde_json::Value::String(reasoning.to_string()),
        );
    }
    let permissions = apply_workspace_extras(record, &mut sandbox_mode, permissions, &mut config);
    Ok(ThreadResumeParams {
        thread_id: thread_id.to_string(),
        model: nonempty(record.model_defaults.as_deref()).map(str::to_string),
        model_provider: nonempty(model_provider).map(str::to_string),
        service_tier: session_service_tier(record),
        cwd: Some(cwd),
        approval_policy: approval_policy.map(serde_json::Value::String),
        approvals_reviewer: nonempty(record.approvals_reviewer.as_deref()).map(str::to_string),
        sandbox: sandbox_mode,
        permissions,
        config: (!config.is_empty()).then_some(config),
        ..Default::default()
    })
}

/// `session-fast-mode`: the session's own service tier, sent on thread start /
/// resume (the native restores model and effort on resume, not the tier).
/// Omitted when unset so the profile config still decides.
pub fn session_service_tier(record: &CutexSessionRecord) -> Option<Option<String>> {
    nonempty(record.service_tier.as_deref()).map(|tier| Some(tier.to_string()))
}

pub fn thread_start_params_for_session(
    record: &CutexSessionRecord,
    developer_instructions: Option<String>,
) -> anyhow::Result<ThreadStartParams> {
    if record.codex_session_id.is_some() {
        anyhow::bail!("new-thread session already has a Codex session id");
    }
    let cwd = PathBuf::from(cutex_session_launch_cwd(record));
    if !cwd.is_absolute() {
        anyhow::bail!("app-server thread cwd must be absolute: {}", cwd.display());
    }
    let permissions = native_permission_profile_id(effective_permission_alias(record).as_deref());
    let (mut sandbox_mode, approval_policy) = effective_runtime_permission_defaults(record);
    if permissions.is_some() {
        sandbox_mode = None;
    }
    let mut config = std::collections::BTreeMap::new();
    if let Some(reasoning) = nonempty(record.reasoning_defaults.as_deref()) {
        config.insert(
            "model_reasoning_effort".to_string(),
            serde_json::Value::String(reasoning.to_string()),
        );
    }
    let permissions = apply_workspace_extras(record, &mut sandbox_mode, permissions, &mut config);
    Ok(ThreadStartParams {
        model: nonempty(record.model_defaults.as_deref()).map(str::to_string),
        service_tier: session_service_tier(record),
        cwd: Some(cwd),
        approval_policy: approval_policy.map(serde_json::Value::String),
        approvals_reviewer: nonempty(record.approvals_reviewer.as_deref()).map(str::to_string),
        sandbox: sandbox_mode,
        permissions,
        config: (!config.is_empty()).then_some(config),
        developer_instructions,
        ephemeral: Some(false),
        session_start_source: Some("startup".to_string()),
        ..Default::default()
    })
}

/// workspace-write extras (network, writable roots) through the legacy
/// `[sandbox_workspace_write]` table: an explicit `sandbox` override selects
/// legacy permission syntax, whereas a built-in `permissions` profile would
/// ignore the table.
fn apply_workspace_extras(
    record: &CutexSessionRecord,
    sandbox_mode: &mut Option<String>,
    permissions: Option<String>,
    config: &mut std::collections::BTreeMap<String, serde_json::Value>,
) -> Option<String> {
    let (effective_sandbox, _) = effective_runtime_permission_defaults(record);
    let network = record.sandbox_network_access.unwrap_or(false);
    if effective_sandbox.as_deref() != Some("workspace-write")
        || (!network && record.sandbox_writable_roots.is_empty())
    {
        return permissions;
    }
    *sandbox_mode = Some("workspace-write".to_string());
    config.insert(
        "sandbox_workspace_write".to_string(),
        serde_json::json!({
            "network_access": network,
            "writable_roots": record.sandbox_writable_roots,
        }),
    );
    None
}

pub fn native_permission_profile_id(permission: Option<&str>) -> Option<String> {
    let permission = nonempty(permission)?;
    let profile = match normalize_runtime_token(permission).as_str() {
        "full-access" | "danger-full-access" | "danger" => ":danger-full-access",
        "workspace" | "workspace-write" | "ask-for-approval" => ":workspace",
        "read-only" | "readonly" | "read" => ":read-only",
        _ => permission,
    };
    Some(profile.to_string())
}

fn nonempty(value: Option<&str>) -> Option<&str> {
    value.map(str::trim).filter(|value| !value.is_empty())
}

fn loopback_websocket_addr(url: &str) -> Option<std::net::SocketAddr> {
    use std::net::ToSocketAddrs;

    let url = url::Url::parse(url).ok()?;
    let host = url.host_str()?;
    if !matches!(host, "127.0.0.1" | "::1" | "localhost") {
        return None;
    }
    let port = url.port_or_known_default()?;
    (host, port)
        .to_socket_addrs()
        .ok()?
        .find(|address| address.ip().is_loopback())
}

/// A liveness probe uses TCP only. It never reconstructs or sends credentials
/// for a prior daemon's ACP occurrence.
pub fn loopback_listener_is_reachable(url: &str) -> bool {
    loopback_websocket_addr(url).is_some_and(|address| {
        checked_operation!(Http, std::net::TcpStream::connect_timeout(
            &address, std::time::Duration::from_millis(100),
        )).is_ok()
    })
}

#[cfg(any(windows, test))]
fn loopback_websocket_listen_url(port: u16) -> String {
    format!("ws://127.0.0.1:{port}")
}

pub fn endpoint_from_runtime_binding(
    binding: &CutexAppServerRuntimeBinding,
) -> anyhow::Result<AppServerEndpoint> {
    endpoint_from_runtime_binding_under(binding, &runtime_dir()?)
}

#[cfg(windows)]
fn physical_binding(
    binding: &CutexAppServerRuntimeBinding,
    root: &crate::config::paths::windows::ManagedRoot,
) -> anyhow::Result<CutexAppServerRuntimeBinding> {
    let resolve = |path: &str| -> anyhow::Result<String> {
        Ok(root.resolve(Path::new(path))?.display().to_string())
    };
    let mut result = binding.clone();
    result.runtime_dir = resolve(&binding.runtime_dir)?;
    result.auth_token_path = binding.auth_token_path.as_deref().map(resolve).transpose()?;
    if let Some(path) = binding.endpoint.strip_prefix("unix://") {
        result.endpoint = format!("unix://{}", resolve(path)?);
    }
    Ok(result)
}

fn endpoint_from_runtime_binding_under(
    binding: &CutexAppServerRuntimeBinding,
    runtime_root: &Path,
) -> anyhow::Result<AppServerEndpoint> {
    #[cfg(windows)]
    let root = crate::config::paths::windows::ManagedRoot::open(runtime_root)?;
    #[cfg(windows)]
    let (binding, runtime_root) = (&physical_binding(binding, &root)?, root.path());
    #[cfg(windows)]
    let _runtime = crate::config::paths::windows::hold_below(
        Some(runtime_root), Path::new(&binding.runtime_dir),
    )?.context("runtime directory unavailable")?;
    validate_runtime_binding_paths_under(binding, runtime_root)?;
    match binding.transport {
        CutexAppServerTransport::UnixSocket => {
            #[cfg(unix)]
            {
                let socket_path = binding
                    .endpoint
                    .strip_prefix("unix://")
                    .filter(|path| !path.is_empty())
                    .map(PathBuf::from)
                    .context("app-server Unix binding has an invalid endpoint")?;
                Ok(AppServerEndpoint::UnixSocket { socket_path })
            }
            #[cfg(not(unix))]
            anyhow::bail!("Unix app-server binding cannot be used on this platform");
        }
        CutexAppServerTransport::LoopbackWebSocket => {
            if is_acp_daemon_binding(binding) {
                return Ok(AppServerEndpoint::LoopbackWebSocket {
                    url: binding.endpoint.clone(),
                    bearer_token: Some(ACP_DAEMON_TRANSPORTS.token(binding)?),
                });
            }
            let token_path = binding
                .auth_token_path
                .as_deref()
                .context("loopback app-server binding omitted auth_token_path")?;
            let token = fs::read_to_string(token_path)
                .with_context(|| format!("failed to read app-server token file {token_path}"))?;
            let token = token.trim().to_string();
            if token.is_empty() {
                anyhow::bail!("app-server token file is empty: {token_path}");
            }
            Ok(AppServerEndpoint::LoopbackWebSocket {
                url: binding.endpoint.clone(),
                bearer_token: Some(token),
            })
        }
    }
}

pub fn cleanup_runtime_binding_files(binding: &CutexAppServerRuntimeBinding) -> anyhow::Result<()> {
    cleanup_runtime_binding_files_under(binding, &runtime_dir()?)
}

fn cleanup_runtime_binding_files_under(
    binding: &CutexAppServerRuntimeBinding,
    runtime_root: &Path,
) -> anyhow::Result<()> {
    #[cfg(windows)]
    if !runtime_root.try_exists()? {
        return Ok(());
    }
    #[cfg(windows)]
    let root = crate::config::paths::windows::ManagedRoot::open(runtime_root)?;
    #[cfg(windows)]
    let (binding, runtime_root) = (&physical_binding(binding, &root)?, root.path());
    validate_runtime_binding_paths_under(binding, runtime_root)?;
    let runtime_path = PathBuf::from(&binding.runtime_dir);
    #[cfg(windows)]
    let Some(_parents) = crate::config::paths::windows::hold_below(
        Some(runtime_root), runtime_path.parent().context("missing runtime parent")?,
    )? else {
        return Ok(());
    };
    #[cfg(windows)]
    let runtime_id;
    {
        #[cfg(windows)]
        let Some(runtime) = crate::config::paths::windows::hold_below(Some(runtime_root), &runtime_path)? else {
            return Ok(());
        };
        #[cfg(windows)]
        {
            validate_runtime_binding_paths_under(binding, runtime_root)?;
            runtime_id = crate::platform::private_fs::identity(runtime.last().context("missing runtime leaf")?)?;
        }
        for file in [binding.auth_token_path.as_deref(), binding.endpoint.strip_prefix("unix://")]
            .into_iter()
            .flatten()
        {
            let file = Path::new(file);
            // Only use the pinned directory after the parent identity check.
            #[cfg(windows)]
            let file = &runtime_path.join(file.file_name().context("missing runtime file name")?);
            remove_file_if_present(file)?;
        }
    }
    #[cfg(windows)]
    let removed = crate::platform::private_fs::remove_same_empty_directory(&runtime_path, runtime_id);
    #[cfg(not(windows))]
    let removed = fs::remove_dir(&runtime_path);
    match removed {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error).with_context(|| {
            format!(
                "failed to remove app-server runtime directory {}",
                runtime_path.display()
            )
        }),
    }
}

fn validate_runtime_binding_paths_under(
    binding: &CutexAppServerRuntimeBinding,
    runtime_root: &Path,
) -> anyhow::Result<()> {
    let runtime_path = PathBuf::from(&binding.runtime_dir);
    let expected_root = runtime_root.join(APP_SERVER_RUNTIME_DIR_NAME);
    if !runtime_child_under(runtime_root, &runtime_path, &expected_root)? {
        anyhow::bail!(
            "app-server runtime directory is outside the managed root: {}",
            runtime_path.display()
        );
    }
    if let Some(token_path) = binding.auth_token_path.as_deref() {
        ensure_path_is_within(runtime_root, Path::new(token_path), &runtime_path, "token")?;
    }
    if let Some(socket_path) = binding.endpoint.strip_prefix("unix://") {
        ensure_path_is_within(runtime_root, Path::new(socket_path), &runtime_path, "socket")?;
    }
    Ok(())
}

fn runtime_child_under(_root: &Path, path: &Path, parent: &Path) -> anyhow::Result<bool> {
    #[cfg(windows)]
    return crate::config::paths::windows::child_of_under(Some(_root), path, parent);
    #[cfg(not(windows))]
    Ok(path.starts_with(parent)
        && path != parent
        && !path
            .components()
            .any(|c| c == std::path::Component::ParentDir))
}

fn ensure_path_is_within(root: &Path, path: &Path, parent: &Path, label: &str) -> anyhow::Result<()> {
    if !runtime_child_under(root, path, parent)? {
        anyhow::bail!(
            "app-server {label} path is outside its runtime directory: {}",
            path.display()
        );
    }
    Ok(())
}

fn runtime_session_key(cutex_session_id: &str) -> String {
    let label = sanitize_session_component(cutex_session_id, 20, "session");
    let hash = fnv1a_hex(cutex_session_id);
    format!("{label}-{}", &hash[..10])
}

fn create_private_dir(path: &Path) -> anyhow::Result<()> {
    fs::create_dir_all(path)
        .with_context(|| format!("failed to create app-server directory {}", path.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        fs::set_permissions(path, fs::Permissions::from_mode(0o700))
            .with_context(|| format!("failed to secure app-server directory {}", path.display()))?;
    }
    #[cfg(windows)]
    crate::platform::private_fs::secure_directory(path)
        .with_context(|| format!("failed to secure app-server directory {}", path.display()))?;
    Ok(())
}

#[cfg(windows)]
pub(crate) fn write_private_file(path: &Path, contents: &[u8]) -> anyhow::Result<()> {
    let parent = path.parent().context("app-server token parent missing")?;
    let name = path.file_name().and_then(|name| name.to_str())
        .context("invalid app-server token name")?;
    let (_directory, identity) = crate::platform::private_fs::open_validated_directory(parent)?;
    let mut file = crate::platform::private_fs::open_child(
        parent, identity, name, libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL, false,
    ).with_context(|| format!("failed to create private app-server token file {}", path.display()))?;
    file.write_all(contents)?;
    file.flush()?;
    Ok(())
}

#[cfg(unix)]
pub(crate) fn write_private_file(path: &Path, contents: &[u8]) -> anyhow::Result<()> {
    use std::os::unix::fs::OpenOptionsExt;

    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .with_context(|| format!("failed to create private app-server token file {}", path.display()))?;
    file.write_all(contents)?;
    file.flush()?;
    Ok(())
}

fn remove_file_if_present(path: &Path) -> anyhow::Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error)
            .with_context(|| format!("failed to remove app-server file {}", path.display())),
    }
}

#[cfg(test)]
#[path = "acp_transport_tests.rs"]
mod acp_transport_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;

    #[derive(Debug, Deserialize, PartialEq, Eq)]
    #[serde(rename_all = "snake_case")]
    enum CompatibleThreadStartSource {
        Startup,
        Clear,
    }

    #[test]
    fn remote_tui_auth_replaces_staged_and_inherited_aliases() {
        let [current, old] = crate::config::env::names(CUTEX_APP_SERVER_AUTH_TOKEN_ENV_VAR);
        for token in [None, Some("fresh")] {
            let layout = AppServerRuntimeLayout {
                runtime_dir: PathBuf::new(),
                endpoint: AppServerEndpoint::LoopbackWebSocket {
                    url: String::new(),
                    bearer_token: None,
                },
                listen_url: String::new(),
                auth_token_path: None,
                auth_token: token.map(str::to_owned),
                diagnostic_journal_path: PathBuf::new(),
            };
            let launch = LaunchCommand::new("unused")
                .env(&current, "stale")
                .env(&old, "stale")
                .env("KEEP", "other");
            let cmd = layout.apply_remote_tui_auth(launch).to_command();
            let vars = cmd.get_envs().collect::<std::collections::BTreeMap<_, _>>();
            assert_eq!(vars[std::ffi::OsStr::new(&current)], None);
            assert_eq!(vars[std::ffi::OsStr::new(&old)], token.map(std::ffi::OsStr::new));
            assert_eq!(vars[std::ffi::OsStr::new("KEEP")], Some(std::ffi::OsStr::new("other")));
        }
    }

    #[cfg(windows)]
    #[test]
    fn windows_runtime_token_has_private_acl_and_is_not_overwritten() {
        let root = std::env::temp_dir().join(format!("cutex-runtime-acl-{}", Uuid::new_v4()));
        let layout = AppServerRuntimeLayout::prepare_under(&root, "test-session").unwrap();
        crate::platform::private_fs::open_validated_directory(&layout.runtime_dir).unwrap();
        let path = layout.auth_token_path.as_ref().unwrap();
        let file = std::fs::File::open(path).unwrap();
        crate::platform::private_fs::validate_private_file(&file).unwrap();
        drop(file);
        let original = std::fs::read(path).unwrap();
        assert!(write_private_file(path, b"replacement").is_err());
        assert_eq!(std::fs::read(path).unwrap(), original);
        assert_eq!(layout.auth_token.as_ref().unwrap().as_bytes(), original);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn unix_runtime_token_is_private_and_is_not_overwritten() {
        use std::os::unix::fs::PermissionsExt;

        let root = short_test_root("cas-token");
        create_private_dir(&root).unwrap();
        let path = root.join("rpc-token");
        write_private_file(&path, b"original").unwrap();
        assert_eq!(fs::metadata(&path).unwrap().permissions().mode() & 0o777, 0o600);
        assert!(write_private_file(&path, b"replacement").is_err());
        assert_eq!(fs::read(&path).unwrap(), b"original");
        fs::remove_dir_all(root).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn unix_layout_is_private_reconnectable_and_cleanup_safe() {
        use std::os::unix::fs::PermissionsExt;

        let root = short_test_root("cas-layout");
        let layout = AppServerRuntimeLayout::prepare_under(&root, "cutex/session A")
            .expect("prepare runtime layout");
        assert_eq!(
            fs::metadata(&layout.runtime_dir)
                .expect("runtime metadata")
                .permissions()
                .mode()
                & 0o777,
            0o700
        );
        assert_eq!(layout.app_server_args()[0], "app-server");
        assert_eq!(layout.app_server_args()[1], "--listen");
        assert!(layout.app_server_args()[2].starts_with("unix://"));
        assert_eq!(layout.remote_tui_args()[0], "--remote");
        assert_eq!(layout.remote_tui_args().len(), 2);

        let binding = layout.binding(123, "2026-07-10T00:00:00Z".to_string());
        assert_eq!(binding.transport, CutexAppServerTransport::UnixSocket);
        assert!(binding.auth_token_path.is_none());
        assert_eq!(binding.schema_sha256, APP_SERVER_EXPERIMENTAL_SCHEMA_SHA256);
        let endpoint = endpoint_from_runtime_binding_under(&binding, &root)
            .expect("binding should reconstruct endpoint");
        assert_eq!(endpoint, layout.endpoint());
        let reconstructed = AppServerRuntimeLayout::from_binding_under(&binding, &root)
            .expect("binding should reconstruct layout");
        assert!(reconstructed.endpoint_ready() == layout.endpoint_ready());
        assert_eq!(reconstructed.remote_tui_args(), layout.remote_tui_args());

        cleanup_runtime_binding_files_under(&binding, &root).expect("cleanup runtime layout");
        assert!(!layout.runtime_dir.exists());
        fs::remove_dir_all(root).expect("remove test root");
    }

    #[cfg(unix)]
    #[test]
    fn unix_layout_shortens_only_over_budget_and_preserves_the_private_root() {
        let base = short_test_root("us");
        let sample = base.join(APP_SERVER_RUNTIME_DIR_NAME).join("0123456789-01234567/app.sock");
        let bytes = sample.as_os_str().as_encoded_bytes().len();
        for extra in [0, 5, 14, 15] {
            // A platform-provided temporary parent may itself be long.
            let padding = (MAX_UNIX_SOCKET_PATH_BYTES + extra)
                .saturating_sub(bytes + 1 + "界".len());
            let root = base.join(format!("界{}", "a".repeat(padding)));
            let ordinary_bytes = bytes + 1 + "界".len() + padding;
            let result = AppServerRuntimeLayout::prepare_under(&root, "long-home");
            if ordinary_bytes > MAX_UNIX_SOCKET_PATH_BYTES + 14 {
                assert!(result.unwrap_err().to_string().contains("too long"));
                continue;
            }
            let layout = result.unwrap();
            let binding = layout.binding(123, "2026-07-10T00:00:00Z".to_string());
            let socket = Path::new(binding.endpoint.strip_prefix("unix://").unwrap());
            assert_eq!(socket.file_name().unwrap(), if ordinary_bytes <= MAX_UNIX_SOCKET_PATH_BYTES { "app.sock" } else { "s" });
            assert!(socket.starts_with(root.join(APP_SERVER_RUNTIME_DIR_NAME)));
            let listener = std::os::unix::net::UnixListener::bind(socket).unwrap();
            assert_eq!(endpoint_from_runtime_binding_under(&binding, &root).unwrap(), layout.endpoint());
            drop(listener);
            cleanup_runtime_binding_files_under(&binding, &root).unwrap();
        }
    }

    #[cfg(windows)]
    #[test]
    fn windows_runtime_paths_accept_mixed_spellings_but_not_redirects() -> anyhow::Result<()> {
        use crate::config::paths::windows::child_of as runtime_child;
        let root = short_test_root("binding");
        let parent = root.join(APP_SERVER_RUNTIME_DIR_NAME);
        let runtime = parent.join("session");
        fs::create_dir_all(&runtime)?;
        let verbatim = runtime.canonicalize()?;
        let ordinary = crate::config::paths::windows::external_directory(verbatim.clone())?;
        assert!(runtime_child(&verbatim, ordinary.parent().unwrap())?);
        assert!(runtime_child(&ordinary.join("token"), &verbatim)?);
        assert!(crate::config::paths::same_managed_directory(
            &verbatim, &ordinary
        )?);
        assert!(!runtime_child(&parent, &parent)?);
        assert!(!runtime_child(
            &root.join("app-server-other").join("session"),
            &parent
        )?);
        assert!(runtime_child(&ordinary.join("../other"), &parent).is_err());
        let outside = root.join("other");
        fs::create_dir(&outside)?;
        let redirected = parent.join("redirected");
        crate::platform::shared_assets::link_directory(&outside, &redirected)?;
        assert!(runtime_child(&redirected, &parent).is_err());
        assert!(runtime_child(&redirected.join("token"), &outside).is_err());
        fs::remove_dir(&redirected)?;
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_cleanup_accepts_a_configured_root_alias_but_not_an_internal_junction() -> anyhow::Result<()> {
        let root = short_test_root("root-alias");
        let real = root.join("real");
        let alias = root.join("alias");
        fs::create_dir_all(&real)?;
        crate::platform::shared_assets::link_directory(&real, &alias)?;
        let runtime = alias.join("instance/runtime");
        let layout = AppServerRuntimeLayout::prepare_under(&runtime, "session")?;
        let mut binding = layout.binding(123, String::new());
        let marker = layout.auth_token_path.as_ref().unwrap();
        binding.auth_token_path = Some(marker.canonicalize()?.display().to_string());
        let parent = runtime.join(APP_SERVER_RUNTIME_DIR_NAME);
        let moved = runtime.join("moved");
        fs::rename(&parent, &moved)?;
        crate::platform::shared_assets::link_directory(&moved.canonicalize()?, &parent)?;
        assert!(cleanup_runtime_binding_files_under(&binding, &runtime).is_err());
        assert!(marker.is_file());
        fs::remove_dir(&parent)?;
        fs::rename(&moved, &parent)?;
        {
            let held = crate::config::paths::windows::ManagedRoot::open(&runtime)?;
            assert!(fs::rename(&alias, root.join("changed")).is_err());
            let physical = held.resolve(&layout.runtime_dir)?;
            let _chain = crate::config::paths::windows::hold_below(Some(held.path()), &physical)?
                .expect("runtime exists");
            assert!(fs::rename(&physical, parent.join("replaced")).is_err());
        }
        let replacement = parent.join("replacement");
        fs::create_dir(&replacement)?;
        let original_id = crate::platform::private_fs::identity(
            &crate::platform::private_fs::hold_direct_directory(&layout.runtime_dir)?,
        )?;
        assert!(crate::platform::private_fs::remove_same_empty_directory(&replacement, original_id).is_err());
        assert!(replacement.is_dir());
        cleanup_runtime_binding_files_under(&binding, &runtime)?;
        assert!(!layout.runtime_dir.exists());
        cleanup_runtime_binding_files_under(&binding, &runtime)?;
        fs::remove_dir(&alias)?;
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_cleanup_rejects_an_ancestor_junction_even_with_the_same_parent_identity() -> anyhow::Result<()> {
        let root = short_test_root("ancestor");
        let real = root.join("real");
        let alias = root.join("alias");
        let runtime = real.join("runtime");
        let layout = AppServerRuntimeLayout::prepare_under(&runtime, "session")?;
        let mut binding = layout.binding(123, String::new());
        {
            let held = crate::config::paths::windows::hold_directory_chain(&layout.runtime_dir)?
                .expect("managed runtime exists");
            assert!(fs::rename(&real, root.join("moved")).is_err());
            drop(held);
        }
        let token = layout.runtime_dir.join("private-test-file");
        fs::write(&token, b"keep")?;
        crate::platform::shared_assets::link_directory(&real, &alias)?;
        let redirected = alias.join(layout.runtime_dir.strip_prefix(&real)?);
        assert!(crate::config::identity::same_root(&redirected, &layout.runtime_dir)?);
        binding.auth_token_path = Some(redirected.join("private-test-file").display().to_string());
        assert!(cleanup_runtime_binding_files_under(&binding, &runtime).is_err());
        assert_eq!(fs::read(&token)?, b"keep");
        binding.runtime_dir = redirected.display().to_string();
        assert!(cleanup_runtime_binding_files_under(&binding, &runtime).is_err());
        assert_eq!(fs::read(&token)?, b"keep");
        assert!(crate::config::paths::same_managed_directory(&redirected, &layout.runtime_dir).is_err());
        fs::remove_dir(&alias)?;
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn cleanup_rejects_paths_outside_managed_runtime_root() {
        let root = short_test_root("cas-reject");
        let layout = AppServerRuntimeLayout::prepare_under(&root, "session")
            .expect("prepare runtime layout");
        let mut binding = layout.binding(123, "2026-07-10T00:00:00Z".to_string());
        binding.runtime_dir = root.join("outside").display().to_string();

        assert!(validate_runtime_binding_paths_under(&binding, &root).is_err());
        fs::remove_dir_all(root).expect("remove test root");
    }

    #[test]
    fn workspace_extras_use_legacy_table_instead_of_builtin_profile() {
        let mut record = CutexSessionRecord::new_at(
            "cutex-1".to_string(),
            Some("018f0000-0000-7000-8000-000000000001".to_string()),
            "host".to_string(),
            std::env::temp_dir().display().to_string(),
            Some("profile".to_string()),
            "2026-07-10T00:00:00Z".to_string(),
        )
        .expect("session record");
        record.permission_defaults = Some("workspace-write".to_string());
        record.approval_policy = Some("on-request".to_string());
        let plain = thread_resume_params_for_session(&record).unwrap();
        assert_eq!(plain.permissions.as_deref(), Some(":workspace"));
        assert!(plain.config.is_none());
        record.sandbox_network_access = Some(true);
        record.sandbox_writable_roots = vec!["/extra".to_string()];
        let params = thread_resume_params_for_session(&record).unwrap();
        assert_eq!(params.permissions, None);
        assert_eq!(params.sandbox.as_deref(), Some("workspace-write"));
        assert_eq!(
            params.config.as_ref().unwrap()["sandbox_workspace_write"],
            serde_json::json!({"network_access": true, "writable_roots": ["/extra"]})
        );
        record.permission_defaults = Some("danger-full-access".to_string());
        let danger = thread_resume_params_for_session(&record).unwrap();
        assert_eq!(danger.permissions.as_deref(), Some(":danger-full-access"));
        assert!(danger.config.is_none());
    }

    #[test]
    fn stale_alias_follows_explicit_sandbox() {
        // A running-thread sandbox change once left the alias stale; the
        // explicit sandbox is the owner's latest choice.
        let mut record = CutexSessionRecord::new_at(
            "cutex-1".to_string(),
            Some("018f0000-0000-7000-8000-000000000001".to_string()),
            "host".to_string(),
            std::env::temp_dir().display().to_string(),
            Some("profile".to_string()),
            "2026-07-10T00:00:00Z".to_string(),
        )
        .expect("session record");
        record.permission_defaults = Some("workspace-write".to_string());
        record.sandbox_mode = Some("danger-full-access".to_string());
        record.approval_policy = Some("never".to_string());
        let params = thread_resume_params_for_session(&record).unwrap();
        assert_eq!(params.permissions.as_deref(), Some(":danger-full-access"));
        assert_eq!(params.sandbox, None);
        let start = {
            record.codex_session_id = None;
            thread_start_params_for_session(&record, None).unwrap()
        };
        assert_eq!(start.permissions.as_deref(), Some(":danger-full-access"));
    }

    #[test]
    fn session_resume_params_restore_runtime_defaults() {
        let mut record = CutexSessionRecord::new_at(
            "cutex-1".to_string(),
            Some("018f0000-0000-7000-8000-000000000001".to_string()),
            "host".to_string(),
            std::env::temp_dir().display().to_string(),
            Some("profile".to_string()),
            "2026-07-10T00:00:00Z".to_string(),
        )
        .expect("session record");
        record.permission_defaults = Some("workspace-write".to_string());
        record.approval_policy = Some("on-request".to_string());
        record.model_defaults = Some("gpt-test".to_string());
        record.reasoning_defaults = Some("high".to_string());

        let params = thread_resume_params_for_session(&record).expect("resume params");
        assert_eq!(params.model.as_deref(), Some("gpt-test"));
        assert_eq!(params.model_provider, None);
        assert_eq!(params.sandbox, None);
        assert_eq!(params.permissions.as_deref(), Some(":workspace"));
        assert_eq!(
            params.approval_policy,
            Some(serde_json::Value::String("on-request".to_string()))
        );
        assert_eq!(
            params
                .config
                .as_ref()
                .and_then(|config| config.get("model_reasoning_effort")),
            Some(&serde_json::Value::String("high".to_string()))
        );
    }

    #[test]
    fn session_service_tier_is_sent_on_resume_and_start_only_when_set() {
        let mut record = CutexSessionRecord::new_at(
            "cutex-1".to_string(),
            Some("018f0000-0000-7000-8000-000000000001".to_string()),
            "host".to_string(),
            std::env::temp_dir().display().to_string(),
            None,
            "2026-10-15T00:00:00Z".to_string(),
        )
        .expect("session record");
        let resume = thread_resume_params_for_session(&record).expect("resume params");
        assert_eq!(resume.service_tier, None);
        assert!(serde_json::to_value(&resume).unwrap().get("serviceTier").is_none());

        record.service_tier = Some("priority".to_string());
        let resume = thread_resume_params_for_session(&record).expect("resume params");
        assert_eq!(resume.service_tier, Some(Some("priority".to_string())));
        assert_eq!(serde_json::to_value(&resume).unwrap()["serviceTier"], "priority");

        record.codex_session_id = None;
        record.service_tier = Some("default".to_string());
        let start = thread_start_params_for_session(&record, None).expect("start params");
        assert_eq!(start.service_tier, Some(Some("default".to_string())));
    }

    #[test]
    fn approvals_reviewer_is_sent_on_resume_and_start_only_when_set() {
        let mut record = CutexSessionRecord::new_at(
            "cutex-1".to_string(),
            Some("018f0000-0000-7000-8000-000000000001".to_string()),
            "host".to_string(),
            std::env::temp_dir().display().to_string(),
            None,
            "2026-10-16T00:00:00Z".to_string(),
        )
        .expect("session record");
        record.permission_defaults = Some("workspace-write".to_string());
        record.approval_policy = Some("on-request".to_string());
        let resume = thread_resume_params_for_session(&record).expect("resume params");
        assert!(serde_json::to_value(&resume).unwrap().get("approvalsReviewer").is_none());

        record.approvals_reviewer = Some("auto_review".to_string());
        let resume = thread_resume_params_for_session(&record).expect("resume params");
        assert_eq!(serde_json::to_value(&resume).unwrap()["approvalsReviewer"], "auto_review");
        record.codex_session_id = None;
        let start = thread_start_params_for_session(&record, None).expect("start params");
        assert_eq!(serde_json::to_value(&start).unwrap()["approvalsReviewer"], "auto_review");
    }

    #[test]
    fn session_resume_params_override_thread_provider_with_launch_profile_provider() {
        let record = CutexSessionRecord::new_at(
            "cutex-1".to_string(),
            Some("018f0000-0000-7000-8000-000000000001".to_string()),
            "host".to_string(),
            std::env::temp_dir().display().to_string(),
            None,
            "2026-09-02T00:00:00Z".to_string(),
        )
        .expect("session record");

        let params = thread_resume_params_for_session_with_model_provider(&record, Some("openai"))
            .expect("resume params");

        assert_eq!(params.model_provider.as_deref(), Some("openai"));
    }

    #[test]
    fn new_thread_start_serializes_protocol_valid_startup_source() {
        let record = CutexSessionRecord::new_at(
            "cutex-new-thread".to_string(),
            None,
            "host".to_string(),
            std::env::temp_dir().display().to_string(),
            Some("release".to_string()),
            "2026-08-26T00:00:00Z".to_string(),
        )
        .expect("session record");

        let params = thread_start_params_for_session(&record, Some("verified role".to_string()))
            .expect("new thread params");
        assert_eq!(params.session_start_source.as_deref(), Some("startup"));

        let serialized = serde_json::to_value(&params).expect("serialize thread start params");
        assert_eq!(serialized["sessionStartSource"], "startup");
        let compatible: CompatibleThreadStartSource =
            serde_json::from_value(serialized["sessionStartSource"].clone())
                .expect("installed protocol accepts startup");
        assert_eq!(compatible, CompatibleThreadStartSource::Startup);
        assert_eq!(
            serde_json::from_str::<CompatibleThreadStartSource>("\"clear\"")
                .expect("installed protocol accepts clear"),
            CompatibleThreadStartSource::Clear
        );
    }

    #[test]
    fn loopback_websocket_listen_url_has_no_path() {
        let url = loopback_websocket_listen_url(12345);

        assert_eq!(url, "ws://127.0.0.1:12345");
        assert!(!url.ends_with('/'));
        assert_eq!(loopback_websocket_addr(&url).unwrap().port(), 12345);
    }

    fn short_test_root(label: &str) -> PathBuf {
        let key = Uuid::new_v4().simple().to_string();
        std::env::temp_dir().join(format!("{label}-{}", &key[..8]))
    }
}

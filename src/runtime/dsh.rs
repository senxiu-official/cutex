//! Managed DSH ACP runtime. The debug-only spike entry remains isolated.
use crate::platform::lock_accounting::checked_operation;
mod controller;
mod credential;
mod product;
#[cfg(test)]
pub(crate) use product::instructions as test_launch_instructions;
mod windows_shell;
pub use product::{create_profile, create_profile_variant, create_profile_variant_before_commit, create_profile_variant_with, DshCreateOverrides, deployment_path, native_schema, require_control, require_session, permission_knobs, DshDeployment};
/// The native schema of an ACP-adapter session (DSH or Kimi Code).
pub fn acp_native_schema(session: &DshSession) -> serde_json::Value {
    match session.flavor {
        AcpFlavor::Dsh => native_schema(),
        AcpFlavor::Kimi => crate::runtime::kimi::native_schema(),
        AcpFlavor::Antigravity => crate::runtime::antigravity::native_schema(),
    }
}
/// The revert swap intent a crash may leave in a DSH state directory
/// (`cli_app::dsh_structure`). A start never reads half-swapped files.
pub const REVERT_INTENT_FILE: &str = "revert-intent.json";

/// The provider key this agent's next start would use (C3's resolver: stored
/// profile key or the bound env variable), for redaction only; `None` when
/// unresolvable. Never logged.
pub fn credential_for_redaction(record: &CutexSessionRecord) -> Option<String> {
    let session = record.dsh_session.as_ref()?;
    if session.flavor == AcpFlavor::Kimi {
        return crate::runtime::kimi::credential::for_redaction(record);
    }
    if session.spike || session.flavor == AcpFlavor::Antigravity {
        return None;
    }
    credential::secret_env(record, session).ok().map(|(_, value)| value).filter(|value| !value.trim().is_empty())
}

/// Earlier keys of the agent's bound profile (replaced or removed; kept in
/// its key file for redaction only): native logs written while one of them
/// was current must stay redacted when projected again after a rotation.
pub fn retired_credentials_for_redaction(record: &CutexSessionRecord) -> Vec<String> {
    match (&record.dsh_session, &record.profile_binding) {
        (Some(session), Some(binding)) if !session.spike && session.flavor != AcpFlavor::Antigravity => crate::profiles::stored_keys::retired_values(&binding.profile_id),
        _ => Vec::new(),
    }
}

/// Everything redaction of this agent's output must cover: the current key
/// and every retired one.
pub fn credentials_for_redaction(record: &CutexSessionRecord) -> Vec<String> {
    let mut values = retired_credentials_for_redaction(record);
    values.extend(credential_for_redaction(record));
    values
}
use crate::config::atomic::write_private_pretty_json_atomic;
use crate::session::model::{
    CutexAppServerRuntimeBinding, CutexAppServerTransport, CutexSessionRecord,
    CutexSessionRuntimeBackend,
};
use anyhow::{ensure, Context};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::Digest;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};


/// Kimi's rg comes from this session's frozen options, never the current deployment.
/// Canonicalize the PATH key because Windows treats `Path` and `PATH` as one key.
pub(super) fn prepend_kimi_rg_path(session: &DshSession, env: &mut BTreeMap<String, String>) -> anyhow::Result<()> {
    if session.flavor != AcpFlavor::Kimi {
        return Ok(());
    }
    let Some(rg) = session.kimi.as_ref().and_then(|options| options.rg.as_deref()) else {
        return Ok(());
    };
    ensure!(rg.is_absolute(), "session-pinned Kimi rg must be absolute");
    let parent = rg.parent().context("session-pinned Kimi rg has no parent")?;
    let inherited = env.get("PATH").or_else(|| env.get("Path"));
    let mut paths = vec![parent.to_path_buf()];
    if let Some(path) = inherited {
        paths.extend(std::env::split_paths(path));
    }
    let joined = std::env::join_paths(paths).context("build session-pinned Kimi rg PATH")?;
    let joined = joined.into_string().map_err(|_| anyhow::anyhow!("Kimi rg PATH must be Unicode"))?;
    env.remove("Path");
    env.insert("PATH".into(), joined);
    Ok(())
}

struct LaunchScopeGuard {
    id: String,
    armed: bool,
}
impl Drop for LaunchScopeGuard {
    fn drop(&mut self) {
        if self.armed {
            let _ = crate::runtime::process_scope::terminate_managed_agent_scope(&self.id, true);
        }
    }
}

/// Which ACP runtime a cutex ACP-adapter session drives. The adapter protocol
/// (launch file, `dsh/*` control methods, history reader, session operations)
/// is shared; DSH was its first user, Kimi Code (r266) the second.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AcpFlavor {
    #[default]
    Dsh,
    Kimi,
    Antigravity,
}
impl AcpFlavor {
    pub fn is_dsh(&self) -> bool { *self == AcpFlavor::Dsh }
    /// The runtime name cutex shows (`agentParty.runtime`, summaries, Bus).
    pub fn runtime_name(self) -> &'static str { match self { AcpFlavor::Dsh => "dsh", AcpFlavor::Kimi => "kimi", AcpFlavor::Antigravity => "antigravity" } }
    /// `runtime/<root>/<cutex id>` holds a session's private state.
    pub fn state_root(self) -> &'static str { self.runtime_name() }
    pub fn backend(self) -> CutexSessionRuntimeBackend { match self { AcpFlavor::Dsh => CutexSessionRuntimeBackend::Dsh, AcpFlavor::Kimi => CutexSessionRuntimeBackend::Kimi, AcpFlavor::Antigravity => CutexSessionRuntimeBackend::Antigravity } }
    pub fn display(self) -> &'static str { match self { AcpFlavor::Dsh => "DSH", AcpFlavor::Kimi => "Kimi Code", AcpFlavor::Antigravity => "Google Antigravity" } }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DshSession {
    /// Absent (DSH) in every record written before r266.
    #[serde(default, skip_serializing_if = "AcpFlavor::is_dsh")]
    pub flavor: AcpFlavor,
    /// Kimi Code launch options (flavor `kimi` only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kimi: Option<crate::runtime::kimi::KimiOptions>,
    pub thread_id: String,
    pub state_dir: PathBuf,
    pub node: PathBuf,
    pub adapter: PathBuf,
    pub dsh_cli: PathBuf,
    pub patch: PathBuf,
    pub install_root: PathBuf,
    /// The app-server conversation id above differs from the native ACP id.
    #[serde(default)]
    pub native_session_id: Option<String>,
    #[serde(default)]
    pub deployment_version: String,
    #[serde(default)]
    pub model: String,
    #[serde(default)]
    pub reasoning_effort: Option<String>,
    #[serde(default)]
    pub api_key_env: String,
    /// Old records were explicitly private debug spikes, never product launches.
    #[serde(default = "is_spike_default")]
    pub spike: bool,
}
fn is_spike_default() -> bool { true }

pub(super) fn supports_tool_permissions(record: &CutexSessionRecord) -> bool {
    record.dsh_session.as_ref().and_then(|session| session.adapter.parent())
        .is_some_and(|dir| dir.join("toolPermissions.mjs").is_file())
}

fn add_debug_home_boundary(env: &mut BTreeMap<String, String>, mcp_env: &mut Vec<Value>, home: &std::path::Path, debug_build: bool) {
    // Release cutex-mcp deliberately refuses CUTEX_TEST_PRIVATE_HOME. HOME /
    // USERPROFILE and the explicit scoped Bus credentials are ordinary runtime
    // configuration; only a debug child needs the marked test-home override.
    if debug_build {
        env.insert("CUTEX_TEST_PRIVATE_HOME".into(), home.to_string_lossy().into_owned());
    }
    // cutex-mcp is cutex's own process, not DSH's: like the cute-codex and
    // Claude runtimes it runs in the cutex user's home (and instance), so the
    // tools that read local cutex state (alarm_set's creator mapping) see the
    // agent. Only DSH itself keeps the isolated home.
    let daemon = |name: &str| crate::config::env::var_os(name).map(|value| value.to_string_lossy().into_owned());
    for name in ["HOME", "USERPROFILE", "CUTEX_HOME"] {
        if let Some(value) = daemon(name) {
            mcp_env.retain(|entry| entry["name"] != name);
            mcp_env.push(json!({"name": name, "value": value}));
        }
    }
    if debug_build {
        for name in ["CUTEX_TEST_PRIVATE_HOME", crate::config::paths::FORBID_REAL_HOME_ENV] {
            if let Some(value) = daemon(name) {
                mcp_env.push(json!({"name": name, "value": value}));
            }
        }
    }
}

fn startup_wait() -> anyhow::Result<Duration> {
    if cfg!(debug_assertions) {
        if let Ok(value) = crate::config::env::var("CUTEX_DSH_TEST_STARTUP_DEADLINE_SECONDS") {
            require_private_test()?;
            let seconds: u64 = value.parse().context("invalid private DSH startup deadline")?;
            ensure!((1..=180).contains(&seconds), "private DSH startup deadline must be 1..180 seconds");
            return Ok(Duration::from_secs(seconds));
        }
    }
    Ok(Duration::from_secs(150))
}

#[cfg(windows)]
fn create_reclaimed_job(id: &str) -> anyhow::Result<std::os::windows::io::OwnedHandle> {
    // An emptied Job can retain its name briefly while Windows finishes
    // closing the terminated root's handles. Never join a populated Job.
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        match crate::platform::windows_job::create_agent_job(
            &crate::runtime::process_scope::managed_agent_job_name(id),
        ) {
            Ok(job) => return Ok(job),
            Err(error) => {
                if Instant::now() >= deadline || !crate::runtime::process_scope::managed_agent_scope_is_absent(id)? {
                    return Err(error);
                }
                std::thread::sleep(Duration::from_millis(20));
            }
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Create {
    pub name: String,
    pub cwd: PathBuf,
    pub node: PathBuf,
    pub adapter: PathBuf,
    pub dsh_cli: PathBuf,
    pub patch: PathBuf,
    pub install_root: PathBuf,
}

/// This surface cannot run in release builds or against an ordinary home.
pub fn require_spike() -> anyhow::Result<()> {
    ensure!(
        cfg!(windows),
        "DSH spike controller currently requires Windows process containment"
    );
    require_private_test()
}

fn require_private_test() -> anyhow::Result<()> {
    ensure!(cfg!(debug_assertions), "DSH test overrides are debug-only");
    ensure!(
        crate::config::env::var("CUTEX_DSH_SPIKE").as_deref() == Ok("1"),
        "DSH spike disabled"
    );
    let home = PathBuf::from(
        crate::config::env::var("CUTEX_TEST_PRIVATE_HOME").context("private test home required")?,
    );
    ensure!(
        home.is_absolute() && home.join(".cutex-test-private-home").is_file(),
        "marked private home required"
    );
    ensure!(
        crate::config::paths::config_dir()?.starts_with(&home),
        "DSH spike refuses non-private config root"
    );
    Ok(())
}

pub fn create(request: Create) -> anyhow::Result<CutexSessionRecord> {
    let _runtime_reference = crate::runtime::reference_guard::reserve_acp_lifecycle()?;
    require_spike()?;
    ensure!(
        !request.name.trim().is_empty() && request.name.len() <= 128,
        "name required"
    );
    ensure!(
        request.cwd.is_absolute() && request.cwd.is_dir(),
        "absolute working directory required"
    );
    for path in [
        &request.node,
        &request.adapter,
        &request.dsh_cli,
        &request.patch,
    ] {
        ensure!(
            path.is_absolute() && path.is_file(),
            "absolute runtime file missing"
        );
    }
    ensure!(
        request.install_root.is_absolute() && request.install_root.is_dir(),
        "absolute install root required"
    );
    let id = format!("cutex.{}", uuid::Uuid::new_v4());
    let state_dir = crate::config::paths::runtime_dir()?.join("dsh").join(&id);
    std::fs::create_dir_all(&state_dir)?;
    let mut record = CutexSessionRecord::new(
        id.clone(),
        None,
        crate::platform::host::current_host_name(),
        request.cwd.to_string_lossy().into_owned(),
        None,
    )?;
    record.runtime_backend = CutexSessionRuntimeBackend::Dsh;
    record.formal_agent_name = Some(request.name.clone());
    record.thread_name = Some(request.name);
    record.registration_class = crate::agent_bus::model::AgentRegistrationClass::Persistent;
    record.agent_enabled = true;
    record.exposed_to_backend = true;
    record.dsh_session = Some(DshSession {
        flavor: Default::default(), kimi: None,
        thread_id: String::new(),
        state_dir,
        node: request.node,
        adapter: request.adapter,
        dsh_cli: request.dsh_cli,
        patch: request.patch,
        install_root: request.install_root,
        native_session_id: None, deployment_version: String::new(), model: String::new(),
        reasoning_effort: None, api_key_env: String::new(), spike: true,
    });
    crate::session::store::with_locked_session_rows(
        &crate::session::store::cutex_sessions_path()?,
        |rows| {
            ensure!(
                !rows.sessions().any(|(_, other)| !other.is_retired()
                    && other.formal_agent_name == record.formal_agent_name),
                "DSH agent name already exists"
            );
            rows.insert_session(id, record.clone());
            rows.commit().map(drop)
        },
    )?;
    start(&record.cutex_session_id)
}

pub fn uses_daemon_transport(session: &DshSession) -> bool {
    let flavor = session.flavor;
    release_uses_daemon_transport(flavor, &super::acp_pin::Pin::current(session).release(flavor))
}

pub fn release_uses_daemon_transport(flavor: AcpFlavor, release: &str) -> bool {
    let (prefix, minimum) = match flavor {
        AcpFlavor::Dsh => ("dsh-r", 9),
        AcpFlavor::Kimi => ("kimi-r", 13),
        AcpFlavor::Antigravity => ("antigravity-r", 9),
    };
    crate::components::adapter_round(release, prefix)
        .is_some_and(|round| round >= minimum)
}

// A management operation can now overlap changes to other sessions. Compare
// this occurrence, not the whole-store revision, at both publication points.
fn same_acp_claim(current: &CutexSessionRecord, observed: &CutexSessionRecord) -> bool {
    current.cutex_session_id == observed.cutex_session_id
        && current.host_id == observed.host_id
        && current.runtime_backend == observed.runtime_backend
        && current.runtime_generation == observed.runtime_generation
        && current.runtime_pid == observed.runtime_pid
        && current.current_runtime_agent_id == observed.current_runtime_agent_id
        && current.app_server_runtime == observed.app_server_runtime
        && current.dsh_session == observed.dsh_session
        && current.workspace_migration_id == observed.workspace_migration_id
        && current.cwd == observed.cwd
}

pub fn start(id: &str) -> anyhow::Result<CutexSessionRecord> {
    let _runtime_reference = crate::runtime::reference_guard::reserve_acp_lifecycle()?;
    let store = crate::session::store::load_cutex_session_store()?;
    let record = store
        .sessions
        .get(id)
        .context("DSH session missing")?
        .clone();
    let session = record.dsh_session.as_ref().context("not a DSH session")?;
    let _account_admission = crate::profiles::cleanup_admission::admit_record(&record)?;
    crate::agent_management::creator_paths::before_start(&record)?;
    let flavor = session.flavor;
    let private_transport = uses_daemon_transport(session);
    ensure!(!private_transport || !crate::app_server::runtime::acp_daemon_stopping(), "acp_daemon_stopping");
    crate::agent_management::outside_host_fence("validate pinned ACP runtime", || require_session(&record))??;
    let startup_wait = startup_wait()?;
    let generation = record
        .runtime_generation
        .checked_add(1)
        .context("generation overflow")?;
    let controller = controller::ControllerClaim::acquire(&session.state_dir, generation)?;
    ensure!(
        !session.state_dir.join(REVERT_INTENT_FILE).exists(),
        "a DSH history revert of this agent is unfinished; start it through cutex/runtime/online, which finishes the swap first"
    );
    let latest = crate::session::store::load_cutex_session_store()?;
    ensure!(
        latest.sessions.get(id) == Some(&record),
        "DSH record changed before lifecycle claim; retry after resync"
    );
    let cutex_tools = if flavor != AcpFlavor::Antigravity && !session.spike {
        let catalog = crate::agent_bus::tool_policy::tools_list_for_session(&record.cutex_session_id);
        catalog["tools"].as_array().into_iter().flatten()
            .filter_map(|tool| tool["name"].as_str())
            .filter(|name| !name.is_empty() && !name.contains("__") && name.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'_'))
            .map(|name| format!("mcp__cutex__{name}"))
            .collect::<Vec<_>>()
    } else {
        Vec::new()
    };
    let kimi = match flavor {
        AcpFlavor::Dsh | AcpFlavor::Antigravity => None,
        AcpFlavor::Kimi => Some(crate::runtime::kimi::write_home(&record, &cutex_tools)?),
    };
    let (antigravity_instructions, instruction_sources) = match flavor {
        AcpFlavor::Dsh => (None, product::write_patch(&record)?),
        AcpFlavor::Kimi => (None, kimi.as_ref().unwrap().instruction_sources.clone()),
        AcpFlavor::Antigravity => product::instructions(&record),
    };
    ensure!(
        record
            .app_server_runtime
            .as_ref()
            .is_none_or(|b| !crate::platform::process::process_is_running(b.pid)),
        "DSH runtime already running"
    );
    // A daemon may have died after spawn but before its binding CAS. The
    // session-owned scope still identifies that exact orphan occurrence.
    crate::agent_management::verify_claim_outside_host_fence(
        "retire previous ACP runtime scope",
        || crate::session::store::shared_session_row(id),
        || {
            let stopped = crate::runtime::process_scope::terminate_managed_agent_scope(id, true)?;
            ensure!(stopped.stopped, "DSH previous process scope did not stop");
            ensure!(crate::runtime::process_scope::managed_agent_scope_is_absent(id)?, "DSH previous process scope is still populated");
            Ok(())
        },
    )?;
    let runtime_id = format!("{}.{}", flavor.runtime_name(), uuid::Uuid::new_v4());
    let token = format!(
        "{}{}",
        uuid::Uuid::new_v4().simple(),
        uuid::Uuid::new_v4().simple()
    );
    let home = session.state_dir.join("home");
    std::fs::create_dir_all(&home)?;
    if cfg!(debug_assertions) {
        std::fs::write(home.join(".cutex-test-private-home"), format!("{} isolated child\n", flavor.display()))?;
    }
    let mut env = BTreeMap::<String, String>::new();
    for key in ["PATH", "Path", "SystemRoot", "WINDIR", "COMSPEC", "PATHEXT", "XDG_RUNTIME_DIR", "DBUS_SESSION_BUS_ADDRESS"] {
        if let Ok(value) = std::env::var(key) {
            env.insert(key.into(), value);
        }
    }
    for (key, value) in [
        ("HOME", home.clone()),
        ("USERPROFILE", home.clone()),
        ("TEMP", home.clone()),
        ("TMP", home.clone()),
        ("APPDATA", home.join("appdata")),
        ("LOCALAPPDATA", home.join("local")),
    ] {
        env.insert(key.into(), value.to_string_lossy().into_owned());
    }
    let sessions_root = if flavor == AcpFlavor::Antigravity {
        env.insert("CUTEX_ACP_NODE_ROOT".into(), session.install_root.to_string_lossy().into_owned());
        #[cfg(target_os = "linux")]
        if let Some(address) = crate::runtime::antigravity::linux_session_bus_address() {
            env.insert("DBUS_SESSION_BUS_ADDRESS".into(), address);
        }
        crate::runtime::antigravity::gemini_directory(session)
    } else { match &kimi {
        None => {
            for (key, value) in [
                ("DSH_HOME", home.join("dsh")),
                ("DSH_SPIKE_INSTALL_ROOT", session.install_root.clone()),
                ("DSH_SPIKE_SESSIONS_ROOT", home.join("sessions")),
                ("DSH_INSTALL_ROOT", session.install_root.clone()),
                ("DSH_SESSION_LOG_ROOT", home.join("sessions")),
            ] {
                env.insert(key.into(), value.to_string_lossy().into_owned());
            }
            home.join("sessions")
        }
        Some(kimi) => {
            prepend_kimi_rg_path(session, &mut env)?;
            // Kimi Code: a private KIMI_CODE_HOME, XDG dirs and temp dir per
            // agent, and its background features off (Phase-0 facts).
            let tmp = home.join("tmp");
            std::fs::create_dir_all(&tmp)?;
            for (key, value) in [
                ("KIMI_CODE_HOME", kimi.kimi_home.clone()),
                ("XDG_CONFIG_HOME", home.join(".config")),
                ("XDG_DATA_HOME", home.join(".local/share")),
                ("XDG_CACHE_HOME", home.join(".cache")),
                ("XDG_STATE_HOME", home.join(".local/state")),
                ("TMPDIR", tmp.clone()),
                ("TEMP", tmp.clone()),
                ("TMP", tmp),
                ("KIMI_INSTALL_ROOT", session.install_root.clone()),
            ] {
                env.insert(key.into(), value.to_string_lossy().into_owned());
            }
            crate::runtime::kimi::sessions_root(session)
        }
    }};
    // r265 (C3): stored profile key or explicit env variable, per the frozen binding.
    let secret = match &kimi {
        Some(kimi) => kimi.secret_env.clone(),
        None if session.spike || flavor == AcpFlavor::Antigravity => None,
        None => Some(credential::secret_env(&record, session)?),
    };
    // profile-relay-runtimes (B4): the profile's DSH address, relays included.
    if flavor == AcpFlavor::Dsh && !session.spike {
        env.extend(credential::endpoint_env(&record)?);
    }
    let config = crate::config::store::load_codez_config_checked()?;
    let bus_token = crate::agent_bus::agent_auth::launch_credential(&config, &runtime_id, id)
        .context("private Bus token required")?;
    let bus_port = crate::agent_bus::service::agent_bus_port(&config);
    ensure!(
        !session.spike || ![24270, 24260, 25370, 25360].contains(&bus_port),
        "DSH spike refuses live Bus port"
    );
    let mcp = std::env::current_exe()?.with_file_name(if cfg!(windows) {
        "cutex-mcp.exe"
    } else {
        "cutex-mcp"
    });
    ensure!(mcp.is_file(), "cutex-mcp must be installed beside cutex");
    let mut mcp_env = vec![
        json!({"name":"CUTEX_AGENT_ID","value":runtime_id}),
        json!({"name":"CUTEX_RUNTIME_GENERATION","value":generation.to_string()}),
        json!({"name":"CUTEX_AGENT_BUS_URL","value":format!("http://127.0.0.1:{bus_port}/")}),
        json!({"name":"CUTEX_AGENT_BUS_TOKEN","value":bus_token}),
    ];
    add_debug_home_boundary(&mut env, &mut mcp_env, &home, cfg!(debug_assertions));
    let ready_file = session.state_dir.join("ready.json");
    if ready_file.exists() {
        std::fs::remove_file(&ready_file)?;
    }
    let launch_file = session.state_dir.join("launch.json");
    let endpoint_dir = crate::config::paths::runtime_dir()?.join("app-server").join(format!("dsh-{}", &uuid::Uuid::new_v4().simple().to_string()[..12]));
    std::fs::create_dir_all(&endpoint_dir)?;
    #[cfg(windows)]
    crate::platform::private_fs::secure_directory(&endpoint_dir).context("secure DSH endpoint directory")?;
    #[cfg(unix)] {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&endpoint_dir, std::fs::Permissions::from_mode(0o700))?;
    }
    let mut arguments = match flavor {
        AcpFlavor::Dsh => vec![session.dsh_cli.to_string_lossy().into_owned(), "--profile".into(), "acp".into(), "--patch".into(), session.patch.to_string_lossy().into_owned()],
        AcpFlavor::Kimi => vec![session.dsh_cli.to_string_lossy().into_owned(), "acp".into()],
        AcpFlavor::Antigravity => super::privacy::GEMINI_ACP.map(String::from).into_iter()
            .chain([sessions_root.to_string_lossy().into_owned(), "--log-file".into(),
                    session.state_dir.join("agy.log").to_string_lossy().into_owned()]).collect(),
    };
    // Explicit offline fixtures only: release builds never honor this overlay.
    if flavor == AcpFlavor::Dsh && !session.spike && cfg!(debug_assertions) {
        if let Ok(overlay) = crate::config::env::var("CUTEX_DSH_TEST_PATCH") {
            require_private_test()?;
            let private = PathBuf::from(crate::config::env::var("CUTEX_TEST_PRIVATE_HOME")?);
            let path = PathBuf::from(overlay);
            ensure!(path.is_file() && path.canonicalize()?.starts_with(private.canonicalize()?), "test patch must stay inside private home");
            arguments.extend(["--patch".into(), path.to_string_lossy().into_owned()]);
        }
    }
    finish_runtime_env(&mut env, flavor);
    let agy_approval = super::acp_approval::configure_launch(session, &mut arguments)?;
    let mut launch = json!({
        "command":session.node,"args":arguments,"cwd":record.cwd,"env":env,"database":session.state_dir.join("timeline.sqlite"),
        "mcpServers":[{"name":"cutex","command":mcp,"args":[],"env":mcp_env}],
        "readyFile":ready_file,"token":token,"runtimeId":runtime_id,"sessionsRoot":sessions_root
    });
    if private_transport {
        launch.as_object_mut().expect("launch object").remove("token");
    }
    let (sandbox, approval) = product::permission_knobs(&record);
    launch["sandboxMode"] = json!(sandbox);
    launch["approvalPolicy"] = json!(approval);
    if flavor != AcpFlavor::Antigravity {
        launch["cutexTools"] = json!(cutex_tools);
    }
    if flavor == AcpFlavor::Antigravity {
        if agy_approval.is_some() {
            launch.as_object_mut().expect("launch object").remove("token");
            launch["agyApprovalSettingsFile"] = json!(session.state_dir.join(super::acp_approval::SETTINGS_FILE));
            launch["agyApprovalObservedFile"] = json!(session.state_dir.join(super::acp_approval::OBSERVED_FILE));
        }
        launch["command"] = json!(session.dsh_cli);
        launch["threadId"] = json!(session.thread_id);
        launch["nativeSessionId"] = json!(session.native_session_id);
        launch["model"] = json!((!session.model.is_empty()).then_some(&session.model));
        launch["reasoningEffort"] = json!(session.reasoning_effort);
        launch["mode"] = json!("default");
        launch["instructions"] = json!(antigravity_instructions);
        launch["instructionSources"] = json!(instruction_sources);
    } else if let Some(kimi) = &kimi {
        launch["threadId"] = json!(session.thread_id);
        launch["nativeSessionId"] = json!(session.native_session_id);
        launch["model"] = json!(kimi.model);
        launch["reasoningEffort"] = json!(kimi.reasoning_effort);
        launch["kimiHome"] = json!(kimi.kimi_home);
        launch["mode"] = json!(kimi.mode);
        launch["approvalPolicy"] = json!(kimi.approval_policy);
        launch["imageModels"] = json!(kimi.image_models);
        if kimi.read_only {
            launch["sandboxReadOnly"] = json!(true);
        }
        // Kimi accounts: where the adapter re-reads the OAuth tokens and the
        // rotated values' fingerprints for redaction (paths, never values).
        if let Some(paths) = kimi.redaction.as_ref().filter(|paths| !paths.is_empty()) {
            launch["redaction"] = serde_json::to_value(paths)?;
        }
        if let Some((name, _)) = &secret {
            launch["secretEnvMappings"] = json!([{"source":name,"target":crate::runtime::kimi::KIMI_KEY_ENV}]);
        }
        launch["instructionSources"] = json!(instruction_sources);
    } else if !session.spike {
        launch["requiredPermissionPreset"] = json!("cutex-agent");
        launch["threadId"] = json!(session.thread_id);
        launch["nativeSessionId"] = json!(session.native_session_id);
        launch["model"] = json!(session.model);
        launch["reasoningEffort"] = json!(session.reasoning_effort);
        launch["secretEnvMappings"] = json!([{"source":session.api_key_env,"target":"DEEPSEEK_API_KEY"}]);
        launch["instructionSources"] = json!(instruction_sources);
    }
    #[cfg(target_os = "linux")] if !private_transport {
        let socket = endpoint_dir.join("s");
        use std::os::unix::ffi::OsStrExt;
        ensure!(socket.as_os_str().as_bytes().len() < 104, "DSH Unix socket path too long; use a shorter private home");
        launch["socketPath"] = json!(socket);
    }
    write_private_pretty_json_atomic(
        &launch_file,
        &launch,
        "DSH spike launch",
    )?;
    let log = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(session.state_dir.join("adapter.log"))?;
    let mut command = Command::new(&session.node);
    // The Windows detached-spawn helper intentionally ignores env_clear.
    // Explicit removals are represented in Command::get_envs on every host.
    for (key, _) in std::env::vars_os() {
        command.env_remove(key);
    }
    command
        .arg(&session.adapter)
        .envs(&env)
        .env(if flavor == AcpFlavor::Kimi { "KIMI_CUTEX_CONFIG" } else { "DSH_CUTEX_CONFIG" }, &launch_file)
        .current_dir(&record.cwd)
        .stdin(Stdio::null())
        .stdout(Stdio::from(log.try_clone()?))
        .stderr(Stdio::from(log.try_clone()?));
    if agy_approval.is_some() && !private_transport { command.env("DSH_CUTEX_TOKEN", &token); }
    if private_transport { command.arg("--cutex-daemon-pipe"); }
    if let Some((name, value)) = &secret { command.env(name, value); }
    // Earlier keys of the profile, for the adapter's redaction only (its DSH
    // child gets an explicit environment without them; never in launch.json).
    let retired = retired_credentials_for_redaction(&record);
    if !retired.is_empty() { command.env("DSH_CUTEX_REDACT", serde_json::to_string(&retired)?); }
    crate::agent_management::recheck_automatic_runtime_start(id)?;
    #[cfg(windows)]
    let mut bootstrap = if private_transport {
        let pipe = crate::platform::windows_acp_pipe::Bootstrap::new()?;
        command.arg(&pipe.name);
        Some(pipe)
    } else {
        None
    };
    #[cfg(windows)]
    let mut bootstrap_write = None;
    #[cfg(not(windows))]
    let (mut bootstrap_read, mut bootstrap_write) = if private_transport {
        let (reader, writer) = std::io::pipe()?;
        (Some(reader), Some(writer))
    } else {
        (None, None)
    };
    // The controller claim excludes another start/close for this agent while
    // the controller file lock is free. Recovery can retire an orphan through
    // its owned scope.
    let (mut child, mut scope_guard, facade, native, binding) = crate::agent_management::outside_host_fence(
        "ACP runtime launch and readiness", || -> anyhow::Result<_> {
        #[cfg(windows)]
        let mut child = {
            let job = create_reclaimed_job(id)?;
            crate::platform::windows_spawn::spawn_detached_in_job(&command, &log, &job)?
        };
        #[cfg(target_os = "linux")]
        let mut child = {
            use crate::runtime::process_scope::{managed_agent_launch_plan, ManagedAgentProcessIsolation};
            let mut launch = crate::launch::command::LaunchCommand::new(session.node.to_string_lossy().into_owned()).arg(session.adapter.to_string_lossy().into_owned());
            if private_transport { launch = launch.arg("--cutex-daemon-pipe"); }
            for (key, value) in command.get_envs() {
                launch = match value { Some(value) => launch.env(key.to_string_lossy().into_owned(), value.to_string_lossy().into_owned()), None => launch.env_remove(key.to_string_lossy().into_owned()) };
            }
            let plan = managed_agent_launch_plan(id, launch);
            ensure!(matches!(plan.isolation, ManagedAgentProcessIsolation::SystemdScope { .. }), "DSH requires a usable systemd user scope on Linux");
            crate::runtime::lifecycle::spawn_detached_session_with_stdin(
                &plan.launch, &record.cwd, &session.state_dir.join("adapter.log"),
                bootstrap_read.take().map(Stdio::from).unwrap_or_else(Stdio::null),
            )?
        };
        #[cfg(not(any(windows, target_os = "linux")))]
        let mut child = checked_operation!(ProcessStart, command.stdin(
            bootstrap_read.take().map(Stdio::from).unwrap_or_else(Stdio::null),
        ).spawn())?;
        let scope_guard = LaunchScopeGuard {
            id: id.into(),
            armed: true,
        };
        let deadline = Instant::now() + startup_wait;
        #[cfg(windows)]
        if let Some(pipe) = bootstrap.take() {
            bootstrap_write = Some(pipe.authenticate(child.id(), token.as_bytes(), deadline)?);
        }
        #[cfg(not(windows))]
        if let Some(lease) = bootstrap_write.as_mut() {
            use std::io::Write as _;
            lease.write_all(token.as_bytes())?;
        }
        let ready: Value = loop {
            if let Some(status) = child.try_wait()? {
                anyhow::bail!("DSH adapter exited: {status}; see isolated adapter.log");
            }
            if let Ok(bytes) = std::fs::read(&ready_file) {
                if let Ok(value) = serde_json::from_slice::<Value>(&bytes) {
                    break value;
                }
            }
            if Instant::now() >= deadline {
                let _ = crate::runtime::process_scope::terminate_managed_agent_scope(id, true);
                #[cfg(not(windows))]
                let _ = checked_operation!(ProcessStop, child.kill());
                anyhow::bail!("DSH ready timeout");
            }
            std::thread::sleep(Duration::from_millis(30));
        };
        let facade = ready["threadId"]
            .as_str()
            .context("DSH app-server thread id missing")?;
        let native = ready["nativeSessionId"].as_str().unwrap_or(facade);
        ensure!(
            ready["pid"].as_u64() == Some(child.id() as u64) && ready["runtimeId"] == runtime_id,
            "DSH ready occurrence mismatch"
        );
        ensure!(
            (session.thread_id.is_empty() || session.thread_id == facade) && session.native_session_id.as_deref().is_none_or(|saved| saved == native),
            "DSH app-server/native identity changed"
        );
        let endpoint = ready["endpoint"].as_str().context("DSH endpoint missing")?;
        ensure!(!private_transport || !crate::app_server::runtime::acp_daemon_stopping(), "acp_daemon_stopping");
        ensure!(!private_transport || endpoint.starts_with("ws://127.0.0.1:"), "ACP private transport requires an authenticated loopback endpoint");
        ensure!(
            endpoint.starts_with("ws://127.0.0.1:") || (cfg!(target_os = "linux") && endpoint.starts_with("unix://")),
            "DSH endpoint must be private loopback"
        );
        // Ephemeral connection capability follows the existing managed endpoint
        // layout. Durable native/projection logs stay outside its cleanup scope.
        let token_path = if private_transport {
            let marker = endpoint_dir.join(crate::app_server::runtime::ACP_ROLLBACK_MARKER);
            crate::app_server::runtime::write_private_file(&marker, b"acp-daemon-bearer-unavailable")?;
            marker
        } else {
            let path = endpoint_dir.join("rpc-token");
            crate::app_server::runtime::write_private_file(&path, token.as_bytes())?;
            path
        };
        let started_at = crate::platform::process::process_started_at(child.id())?.to_rfc3339();
        let binding = CutexAppServerRuntimeBinding {
            transport: if endpoint.starts_with("unix://") { CutexAppServerTransport::UnixSocket } else { CutexAppServerTransport::LoopbackWebSocket },
            endpoint: endpoint.into(),
            pid: child.id(),
            runtime_dir: endpoint_dir.to_string_lossy().into_owned(),
            launched_profile: None,
            launched_profile_id: None,
            launch_profile_source: None,
            linux_scope: false,
            auth_token_path: Some(token_path.to_string_lossy().into_owned()),
            diagnostic_journal_path: session
                .state_dir
                .join("diagnostics.jsonl")
                .to_string_lossy()
                .into_owned(),
            schema_version: match flavor { AcpFlavor::Dsh => "dsh-acp-v1".into(), AcpFlavor::Kimi => "kimi-acp-v1".into(), AcpFlavor::Antigravity => "antigravity-acp-v1".into() },
            schema_sha256: match flavor {
                AcpFlavor::Dsh => format!("{:x}", sha2::Sha256::digest(include_bytes!("dsh-contract.json"))),
                AcpFlavor::Kimi => crate::runtime::kimi::contract_sha256(),
                AcpFlavor::Antigravity => crate::runtime::antigravity::contract_sha256(),
            },
            started_at,
        };
        Ok((child, scope_guard, facade.to_owned(), native.to_owned(), binding))
    })??;
    let committed = (|| -> anyhow::Result<()> {
        controller.check_generation(generation)?;
        crate::agent_management::recheck_automatic_runtime_start(id)?;
        crate::agent_management::ensure_agent_not_permanently_retired(&record)?;
        crate::session::store::with_locked_session_rows(
            &crate::session::store::cutex_sessions_path()?,
            |rows| {
                let current = rows.session_mut(id).context("DSH session disappeared")?;
                ensure!(
                    same_acp_claim(current, &record) && !current.is_retired(),
                    "DSH lifecycle conflict"
                );
                current.dsh_session.as_mut().unwrap().thread_id = facade.into();
                current.dsh_session.as_mut().unwrap().native_session_id = Some(native.into());
                current.runtime_generation = generation;
                current.current_runtime_agent_id = Some(runtime_id);
                current.runtime_pid = Some(binding.pid);
                current.app_server_runtime = Some(binding.clone());
                if let Some(lease) = bootstrap_write {
                    crate::app_server::runtime::register_acp_daemon_transport(
                        id, &binding, token, lease, || rows.commit().map(drop),
                    )
                } else {
                    rows.commit().map(drop)
                }
            },
        )
    })();
    if let Err(error) = committed {
        crate::agent_management::outside_host_fence("discard uncommitted ACP scope", || drop(scope_guard))?;
        return Err(error);
    }
    scope_guard.armed = false;
    // The adapter is this process's child (a systemd scope execs in place):
    // reap it when it exits, so a stopped adapter never lingers as a zombie
    // that still answers `kill(pid, 0)`.
    #[cfg(any(unix, windows))]
    std::thread::spawn(move || {
        let _ = checked_operation!(ProcessWait, child.wait());
        if private_transport { crate::app_server::runtime::forget_acp_daemon_transport(&binding.endpoint, binding.pid); }
    });
    crate::session::store::load_cutex_session_store()?
        .sessions
        .get(id)
        .cloned()
        .context("DSH record disappeared")
}

pub fn close(id: &str, expected_generation: u64) -> anyhow::Result<()> {
    crate::runtime::reference_guard::convert_held_acp_lifecycle()?;
    let store = crate::session::store::load_cutex_session_store()?;
    let record = store.sessions.get(id).context("DSH session missing")?;
    match record.dsh_session.as_ref().map(|session| session.flavor) {
        Some(AcpFlavor::Kimi) => crate::runtime::kimi::require_control(record)?,
        Some(AcpFlavor::Antigravity) => crate::runtime::antigravity::require_control(record)?,
        _ => require_control(record)?,
    }
    ensure!(
        record.dsh_session.is_some() && record.runtime_generation == expected_generation,
        "DSH generation conflict"
    );
    let session = record.dsh_session.as_ref().unwrap();
    let controller = controller::ControllerClaim::acquire(&session.state_dir, expected_generation)?;
    ensure!(
        crate::session::store::load_cutex_session_store()?
            .sessions
            .get(id)
            == Some(record),
        "DSH close record changed"
    );
    crate::session::runtime_stop::RequestedStop::run(id, expected_generation, || {
    let private_binding = record.app_server_runtime.as_ref()
        .filter(|binding| crate::app_server::runtime::is_acp_daemon_binding(binding));
    if let Some(binding) = private_binding {
        crate::app_server::runtime::forget_acp_daemon_transport(&binding.endpoint, binding.pid);
    }
    if let Some(binding) = &record.app_server_runtime {
        if !crate::app_server::runtime::is_acp_daemon_binding(binding)
            && crate::platform::process::process_is_running(binding.pid) {
            let graceful = (|| -> anyhow::Result<()> {
                let mut options = crate::app_server::client::AppServerClientOptions::new(
                    crate::app_server::runtime::endpoint_from_runtime_binding(binding)?,
                );
                options.request_timeout = Duration::from_secs(2);
                options.connect_timeout = Duration::from_secs(2);
                let client = crate::app_server::client::AppServerClient::connect(options)?;
                client.handle().request("dsh/server/shutdown", json!({}))?;
                Ok(())
            })();
            if graceful.is_ok() {
                let deadline = Instant::now() + Duration::from_secs(2);
                while crate::platform::process::process_is_running(binding.pid) && Instant::now() < deadline {
                    std::thread::sleep(Duration::from_millis(30));
                }
            }
        }
    }
    // Broken RPC and an absent pre-CAS binding must not bypass scope cleanup.
    let stopped = crate::runtime::process_scope::terminate_managed_agent_scope(id, true)?;
    ensure!(stopped.stopped, "DSH process scope not stopped");
    ensure!(crate::runtime::process_scope::managed_agent_scope_is_absent(id)?, "DSH process scope is still populated");
    controller.check_generation(expected_generation)?;
    crate::session::store::with_locked_session_rows(
        &crate::session::store::cutex_sessions_path()?,
        |rows| {
            let current = rows.session_mut(id).context("DSH session missing")?;
            ensure!(
                same_acp_claim(current, record),
                "DSH close claim changed"
            );
            current.app_server_runtime = None;
            current.runtime_pid = None;
            current.current_runtime_agent_id = None;
            // r290 P9: repeated owner stops invalidate an older kit restore.
            current.updated_at = chrono::Utc::now().to_rfc3339();
            rows.commit().map(drop)
        },
    )
    ?;
    if let Some(binding) = private_binding {
        if let Err(error) = crate::app_server::runtime::cleanup_runtime_binding_files(binding) {
            eprintln!("ACP binding files could not be removed ({id}): {error:#}");
        }
    }
    Ok(())
    }, |_| true)
}

/// The last layers of an ACP runtime's environment (written to the adapter's launch.json and given to its node), in
/// this order: the agent child defaults only where nothing set them yet (child_defaults: tool shells inherit them, so
/// no .NET first run writes to the owner's user PATH), then the runtime's privacy defaults, which replace any earlier
/// value. A key in both would take the privacy value.
fn finish_runtime_env(env: &mut BTreeMap<String, String>, flavor: AcpFlavor) {
    crate::launch::child_defaults::fill_missing(env);
    let defaults = match flavor {
        AcpFlavor::Dsh => super::privacy::DSH,
        AcpFlavor::Kimi => super::privacy::KIMI_SWITCHES,
        AcpFlavor::Antigravity => super::privacy::GEMINI,
    };
    env.extend(defaults.iter().map(|&(key, value)| (key.to_owned(), value.to_owned())));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_acp_flavor_carries_the_agent_child_defaults_after_its_own_values() {
        for flavor in [AcpFlavor::Dsh, AcpFlavor::Kimi, AcpFlavor::Antigravity] {
            let mut env = BTreeMap::from([("DOTNET_NOLOGO".to_owned(), "0".to_owned())]);
            finish_runtime_env(&mut env, flavor);
            for (key, value) in crate::launch::child_defaults::agent_child_env_defaults() {
                let expected = if key == "DOTNET_NOLOGO" { "0".to_owned() } else { value };
                assert_eq!(env.get(&key), Some(&expected), "{flavor:?}: {key}");
            }
        }
    }

    #[test]
    fn release_children_keep_scoped_bus_env_without_the_rejected_test_home_flag() {
        let home = std::env::temp_dir().join("dsh-child-env-fixture");
        let mut env = BTreeMap::from([("HOME".into(), home.to_string_lossy().into_owned())]);
        let mut mcp = vec![json!({"name":"CUTEX_AGENT_BUS_TOKEN","value":"scoped-fixture"})];
        add_debug_home_boundary(&mut env, &mut mcp, &home, false);
        assert!(!env.contains_key("CUTEX_TEST_PRIVATE_HOME"));
        assert!(mcp.iter().all(|entry| entry["name"] != "CUTEX_TEST_PRIVATE_HOME"));
        assert_eq!(mcp[0]["value"], "scoped-fixture");
        add_debug_home_boundary(&mut env, &mut mcp, &home, true);
        assert_eq!(env["CUTEX_TEST_PRIVATE_HOME"], home.to_string_lossy());
        assert_eq!(env["HOME"], home.to_string_lossy(), "DSH keeps its isolated home");
        // cutex-mcp runs in the daemon's (cutex user's) home, never DSH's.
        let mcp_home = mcp.iter().find(|entry| entry["name"] == "HOME").map(|entry| entry["value"].clone());
        assert_eq!(mcp_home, std::env::var("HOME").ok().map(Value::from));
        assert_ne!(mcp_home, Some(Value::from(home.to_string_lossy().into_owned())));
    }

    #[test]
    fn l3rt01_acp_publication_rejects_changed_occurrence_and_migration() {
        let mut before = CutexSessionRecord::new_at(
            "cutex.l3rt01".into(), None, "host".into(), "workspace".into(),
            None, "2026-10-25T00:00:00Z".into(),
        ).unwrap();
        before.runtime_backend = CutexSessionRuntimeBackend::Dsh;
        before.runtime_generation = 3;
        before.runtime_pid = Some(23);
        before.current_runtime_agent_id = Some("old".into());
        assert!(same_acp_claim(&before, &before));
        let changes: [fn(&mut CutexSessionRecord); 6] = [
            |row| row.runtime_generation += 1,
            |row| row.runtime_pid = Some(42),
            |row| row.current_runtime_agent_id = Some("new".into()),
            |row| row.workspace_migration_id = Some(uuid::Uuid::new_v4()),
            |row| row.host_id = "other".into(),
            |row| row.cwd = "moved".into(),
        ];
        for change in changes {
            let mut current = before.clone();
            change(&mut current);
            assert!(!same_acp_claim(&current, &before));
        }
    }

    #[test]
    fn native_identity_is_not_a_codex_rollout_and_round_trips() {
        let mut record = CutexSessionRecord::new_at(
            "cutex.dsh-test".into(),
            None,
            "host".into(),
            "D:/fixture".into(),
            None,
            "2026-10-25T00:00:00Z".into(),
        )
        .unwrap();
        record.runtime_backend = CutexSessionRuntimeBackend::Dsh;
        record.dsh_session = Some(DshSession {
        flavor: Default::default(), kimi: None,
            thread_id: "native-dsh-id".into(),
            state_dir: "D:/fixture/state".into(),
            node: "D:/fixture/node.exe".into(),
            adapter: "D:/fixture/server.mjs".into(),
            dsh_cli: "D:/fixture/dsh.js".into(),
            patch: "D:/fixture/offline.yml".into(),
            install_root: "D:/fixture/install".into(),
            native_session_id: None, deployment_version: String::new(), model: String::new(),
            reasoning_effort: None, api_key_env: String::new(), spike: true,
        });
        assert!(record.codex_session_id.is_none());
        assert_eq!(record.app_server_thread_id(), Some("native-dsh-id"));
        let wire = serde_json::to_value(&record).unwrap();
        assert_eq!(wire["runtime_backend"], "dsh");
        assert_eq!(
            serde_json::from_value::<CutexSessionRecord>(wire).unwrap(),
            record
        );
        let resume = crate::app_server::runtime::thread_resume_params_for_session(&record).unwrap();
        assert_eq!(resume.thread_id, "native-dsh-id");
        assert!(
            resume.permissions.is_none()
                && resume.sandbox.is_none()
                && resume.approval_policy.is_none()
        );
        record.runtime_generation = 3;
        record.runtime_pid = Some(1234);
        record.current_runtime_agent_id = Some("dsh.runtime".into());
        record.app_server_runtime = Some(serde_json::from_value(json!({
            "transport":"loopback_web_socket","endpoint":"ws://127.0.0.1:24391","pid":1234,
            "runtime_dir":"D:/fixture/endpoint","diagnostic_journal_path":"D:/fixture/diag",
            "schema_version":"dsh-v1","schema_sha256":"dsh-v1","started_at":"2026-10-25T00:00:00Z"
        })).unwrap());
        let id = record.cutex_session_id.clone();
        let mut store = crate::session::model::CutexSessionStore::default();
        store.sessions.insert(id.clone(), record);
        let mut agent: crate::agent_bus::model::AgentBusAgent = serde_json::from_value(json!({
            "id":"dsh.runtime","name":"dsh","session_id":"native-dsh-id","profile":"-",
            "cwd":"D:/fixture","pid":1234,"last_seen_epoch_secs":0
        }))
        .unwrap();
        let reconcile =
            crate::session::runtime_reconciliation::reconcile_cutex_session_store_for_registration(
                &mut store,
                &agent,
                "host",
                "2026-10-25T00:00:01Z",
            )
            .unwrap();
        assert!(reconcile.outcome.is_none() && reconcile.store_fence_required);
        crate::session::runtime_reconciliation::reconcile_cutex_session_store_from_agent(
            &mut store,
            &agent,
            "host",
            "2026-10-25T00:00:02Z",
        )
        .unwrap();
        assert_eq!(
            store.sessions.len(),
            1,
            "DSH registration must not import a Codex session"
        );
        assert!(store.sessions[&id].codex_session_id.is_none());
        assert_eq!(store.sessions[&id].runtime_generation, 3);
        assert_eq!(
            store.sessions[&id].current_runtime_agent_id.as_deref(),
            Some("dsh.runtime")
        );
        agent.id = "dsh.stale".into();
        assert!(
            crate::session::runtime_reconciliation::reconcile_cutex_session_store_for_registration(
                &mut store,
                &agent,
                "host",
                "2026-10-25T00:00:03Z"
            )
            .is_err()
        );
    }
}

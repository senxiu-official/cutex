//! Per-managed-Agent process isolation for manager-owned runtime cores.
//!
//! On Linux with a usable systemd user manager, the app-server process is
//! launched through a transient scope. `systemd-run --scope` execs the target
//! in place, so the PID recorded by the durable runtime binding remains the
//! app-server PID while all tool/build descendants inherit the Agent cgroup.
//! On Windows (`windows_job_object:<name>`) the runtime is created suspended
//! inside its own named Job object with `KILL_ON_JOB_CLOSE`, whose last handle
//! lives in the runtime root itself (`platform::windows_job`): the runtime
//! survives management restarts like a scope does, its descendants die with
//! the root, and stop terminates the whole job.
//! Platforms without that boundary keep the existing direct launch and expose
//! a precise fallback reason in the child environment and service log. On
//! macOS (`direct:macos_process_group`) the runtime is started with setsid()
//! and the PID-based stop signals its whole process family
//! (`platform::process::terminate_process_and_wait`).

use crate::platform::lock_accounting::checked_operation;
use std::fmt;
#[cfg(any(target_os = "linux", windows))]
use std::time::Duration;
#[cfg(target_os = "linux")]
use std::path::{Path, PathBuf};
#[cfg(target_os = "linux")]
use std::process::{Command, Stdio};
#[cfg(target_os = "linux")]
use std::thread;
#[cfg(target_os = "linux")]
use std::time::Instant;

#[cfg(target_os = "linux")]
use anyhow::Context;
use sha2::{Digest, Sha256};

use crate::agent_bus::identity::sanitize_session_component;
use crate::launch::command::LaunchCommand;
#[cfg(target_os = "linux")]
use crate::platform::command::command_exists_in_path;

#[cfg(target_os = "linux")]
mod linux_stop;

pub const CUTEX_MANAGED_AGENT_ISOLATION_ENV_VAR: &str = "CUTEX_MANAGED_AGENT_ISOLATION";
pub const CUTEX_MANAGED_AGENT_SCOPE_UNIT_ENV_VAR: &str = "CUTEX_MANAGED_AGENT_SCOPE_UNIT";

const MANAGED_AGENT_SLICE: &str = "cutex-agents.slice";
/// Windows kernel object namespace of managed Agent jobs: `Global` so that a
/// stop issued from another logon session (SSH, service) finds the same job;
/// the job's DACL admits only the current user.
const WINDOWS_JOB_NAMESPACE: &str = "Global\\";
#[cfg(windows)]
const JOB_STOP_WAIT: Duration = Duration::from_secs(2);
#[cfg(target_os = "linux")]
const SCOPE_POLL_INTERVAL: Duration = Duration::from_millis(50);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ManagedAgentIsolationFallback {
    /// macOS: no systemd; the runtime is its own session / process group
    /// leader and stop signals its whole family (platform::process).
    MacosProcessGroup,
    UnsupportedPlatform,
    SystemdNotBooted,
    CgroupV2Unavailable,
    SystemdUserManagerUnavailable,
    SystemdRunUnavailable,
    SystemctlUnavailable,
    SystemdRunMissingRequiredOptions,
}

impl ManagedAgentIsolationFallback {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::MacosProcessGroup => "macos_process_group",
            Self::UnsupportedPlatform => "unsupported_platform",
            Self::SystemdNotBooted => "systemd_not_booted",
            Self::CgroupV2Unavailable => "cgroup_v2_unavailable",
            Self::SystemdUserManagerUnavailable => "systemd_user_manager_unavailable",
            Self::SystemdRunUnavailable => "systemd_run_unavailable",
            Self::SystemctlUnavailable => "systemctl_unavailable",
            Self::SystemdRunMissingRequiredOptions => "systemd_run_missing_required_options",
        }
    }
}

impl ManagedAgentProcessIsolation {
    /// Value of `CUTEX_MANAGED_AGENT_ISOLATION` in the runtime environment
    /// and of the service log line: `systemd_scope:<unit>`,
    /// `windows_job_object:<job>` or `direct:<reason>`.
    pub fn env_value(&self) -> String {
        match self {
            Self::SystemdScope { unit_name } => format!("systemd_scope:{unit_name}"),
            Self::WindowsJobObject { job_name } => format!("windows_job_object:{job_name}"),
            Self::Direct { reason } => format!("direct:{reason}"),
        }
    }
}

impl fmt::Display for ManagedAgentIsolationFallback {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ManagedAgentProcessIsolation {
    SystemdScope {
        unit_name: String,
    },
    /// Windows: a named Job object per Agent (`platform::windows_job`).
    WindowsJobObject {
        job_name: String,
    },
    Direct {
        reason: ManagedAgentIsolationFallback,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManagedAgentLaunchPlan {
    pub launch: LaunchCommand,
    pub isolation: ManagedAgentProcessIsolation,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManagedAgentScopeStopOutcome {
    pub found: bool,
    pub stopped: bool,
    pub forced: bool,
    pub detail: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum SystemdScopeSupport {
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    Available(SystemdUserManager),
    /// Windows: no systemd; a per-Agent Job object is the boundary.
    #[cfg_attr(not(windows), allow(dead_code))]
    WindowsJobObject,
    #[cfg_attr(windows, allow(dead_code))]
    Unavailable(ManagedAgentIsolationFallback),
}

/// The local user-manager address selected by the capability probe.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SystemdUserManager {
    runtime_dir: String,
}

impl SystemdUserManager {
    #[cfg(target_os = "linux")]
    pub fn detect() -> Option<Self> {
        let configured = std::env::var_os("XDG_RUNTIME_DIR");
        let conventional = format!("/run/user/{}", unsafe { libc::geteuid() });
        // A private test home is not a separate login. Never fall through
        // to the owner's user manager, even when XDG is absent or unusable.
        #[cfg(any(test, debug_assertions))]
        if crate::config::paths::real_home_forbidden() {
            return Self::detect_for_test(
                crate::config::env::var_os("CUTEX_TEST_PRIVATE_HOME").as_deref(),
                configured.as_deref(),
                Path::new(&conventional),
            );
        }
        configured.into_iter()
            .chain([conventional.into()])
            .filter_map(|dir| dir.into_string().ok())
            .find_map(Self::from_runtime_dir)
    }

    #[cfg(all(target_os = "linux", any(test, debug_assertions)))]
    fn detect_for_test(
        boundary: Option<&std::ffi::OsStr>,
        configured: Option<&std::ffi::OsStr>,
        conventional: &Path,
    ) -> Option<Self> {
        use std::os::unix::fs::MetadataExt;

        let boundary = Path::new(boundary?);
        let configured = Path::new(configured?);
        let uid = unsafe { libc::geteuid() };
        if !boundary.is_absolute() || !configured.starts_with(boundary)
            || conventional.starts_with(boundary) || boundary.canonicalize().ok()? != boundary
            || crate::config::paths::is_real_user_home(boundary)
        {
            return None;
        }
        let root = boundary.symlink_metadata().ok()?;
        if !root.is_dir() || root.uid() != uid || root.mode() & 0o7777 != 0o700 {
            return None;
        }
        let marker = boundary.join(crate::config::paths::PRIVATE_HOME_MARKER).symlink_metadata().ok()?;
        if !marker.is_file() || marker.uid() != uid || marker.mode() & 0o022 != 0 {
            return None;
        }
        // Reject traversal and any linked ancestor before probing the socket.
        // The ordinary ownership, mode and socket checks still apply.
        let mut path = boundary.to_path_buf();
        for part in configured.strip_prefix(boundary).ok()?.components()
            .chain(Path::new("systemd").components())
        {
            let std::path::Component::Normal(name) = part else { return None };
            path.push(name);
            let dir = path.symlink_metadata().ok()?;
            if !dir.is_dir() || dir.uid() != uid || dir.mode() & 0o022 != 0 {
                return None;
            }
        }
        Self::from_runtime_dir(configured.to_str()?.to_owned())
    }

    #[cfg(target_os = "linux")]
    pub fn from_runtime_dir(runtime_dir: String) -> Option<Self> {
        use std::os::unix::fs::{FileTypeExt, MetadataExt};

        let path = Path::new(&runtime_dir);
        let uid = unsafe { libc::geteuid() };
        if !path.is_absolute() {
            return None;
        }
        let dir = path.symlink_metadata().ok()?;
        if !dir.is_dir() || dir.uid() != uid || dir.mode() & 0o7777 != 0o700 {
            return None;
        }
        let socket = path.join("systemd/private").symlink_metadata().ok()?;
        (socket.file_type().is_socket() && socket.uid() == uid).then_some(Self { runtime_dir })
    }

    pub fn configure_scope_launch(
        &self,
        mut launch: LaunchCommand,
        inherited_bus: Option<String>,
    ) -> LaunchCommand {
        const BUS: &str = "DBUS_SESSION_BUS_ADDRESS";
        let explicit_bus = launch.envs.iter().rev().find(|(key, _)| key == BUS);
        let bus = explicit_bus.map(|(_, value)| value.as_str()).or_else(|| {
            if launch.env_removes.iter().any(|key| key == BUS) {
                return None;
            }
            inherited_bus.as_deref()
        });
        if let Some(bus) = bus {
            // systemd-run connects with the local manager address and restores
            // the target's original session bus just before it execs the Agent.
            launch.args.insert(0, format!("--setenv={BUS}={bus}"));
        }
        launch.env_unset(BUS)
            .env_unset("XDG_RUNTIME_DIR")
            .env("XDG_RUNTIME_DIR", &self.runtime_dir)
    }

    #[cfg(target_os = "linux")]
    pub fn configure_command(&self, command: &mut Command) {
        command.env_remove("DBUS_SESSION_BUS_ADDRESS")
            .env("XDG_RUNTIME_DIR", &self.runtime_dir);
    }
}

#[cfg(target_os = "linux")]
#[derive(Debug)]
struct SystemdScopeState {
    control_group: String,
    cgroup_path: PathBuf,
    populated: bool,
}

/// Stable, human-recognizable transient unit name for one durable Agent.
///
/// The readable component is diagnostic only. The SHA-256 prefix keeps two
/// long or similarly sanitized durable identities from sharing a stop target.
pub fn managed_agent_scope_unit_name(cutex_session_id: &str) -> String {
    scope_unit_name_for(crate::config::instance::current_name().as_deref(), cutex_session_id)
}

/// Slice of managed Agents; an independent instance (`CUTEX_HOME`) uses its own.
pub fn managed_agent_slice() -> String {
    slice_name_for(crate::config::instance::current_name().as_deref())
}

/// Stable per-Agent Windows Job object name (`Global\cutex-agent-…`), with
/// the same readable label, identity digest and instance qualification as
/// the Linux scope unit.
pub fn managed_agent_job_name(cutex_session_id: &str) -> String {
    job_name_for(crate::config::instance::current_name().as_deref(), cutex_session_id)
}

fn job_name_for(instance: Option<&str>, cutex_session_id: &str) -> String {
    let unit = scope_unit_name_for(instance, cutex_session_id);
    let base = unit.strip_suffix(".scope").unwrap_or(&unit);
    format!("{WINDOWS_JOB_NAMESPACE}{base}")
}

fn slice_name_for(instance: Option<&str>) -> String {
    match instance {
        Some(name) => format!("cutex-{name}-agents.slice"),
        None => MANAGED_AGENT_SLICE.to_string(),
    }
}

/// Instance names (`[a-z0-9-]`) qualify the unit so two instances never
/// share a stop target.
fn scope_unit_name_for(instance: Option<&str>, cutex_session_id: &str) -> String {
    let prefix = match instance {
        Some(name) => format!("cutex-{name}-agent"),
        None => "cutex-agent".to_string(),
    };
    let label = sanitize_session_component(cutex_session_id, 48, "session");
    let digest = Sha256::digest(cutex_session_id.as_bytes());
    let identity = digest[..12]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    format!("{prefix}-{label}-{identity}.scope")
}

pub fn managed_agent_launch_plan(
    cutex_session_id: &str,
    launch: LaunchCommand,
) -> ManagedAgentLaunchPlan {
    managed_agent_launch_plan_with_support(
        cutex_session_id,
        launch,
        current_systemd_scope_support(true),
    )
}

pub fn managed_agent_process_isolation(cutex_session_id: &str) -> ManagedAgentProcessIsolation {
    managed_agent_launch_plan(cutex_session_id, LaunchCommand::new("true")).isolation
}

fn managed_agent_launch_plan_with_support(
    cutex_session_id: &str,
    launch: LaunchCommand,
    support: SystemdScopeSupport,
) -> ManagedAgentLaunchPlan {
    match support {
        SystemdScopeSupport::Available(manager) => {
            let unit_name = managed_agent_scope_unit_name(cutex_session_id);
            let launch = launch
                .env_unset(CUTEX_MANAGED_AGENT_SCOPE_UNIT_ENV_VAR)
                .env(CUTEX_MANAGED_AGENT_SCOPE_UNIT_ENV_VAR, &unit_name)
                .env_unset(CUTEX_MANAGED_AGENT_ISOLATION_ENV_VAR)
                .env(
                    CUTEX_MANAGED_AGENT_ISOLATION_ENV_VAR,
                    format!("systemd_scope:{unit_name}"),
                );
            ManagedAgentLaunchPlan {
                launch: manager.configure_scope_launch(
                    wrap_in_systemd_scope(launch, cutex_session_id, &unit_name),
                    std::env::var("DBUS_SESSION_BUS_ADDRESS").ok(),
                ),
                isolation: ManagedAgentProcessIsolation::SystemdScope { unit_name },
            }
        }
        SystemdScopeSupport::WindowsJobObject => {
            // The program is launched as is; the spawner creates the job and
            // assigns the suspended runtime to it (`spawn_managed_agent_runtime_launch`).
            let isolation = ManagedAgentProcessIsolation::WindowsJobObject {
                job_name: managed_agent_job_name(cutex_session_id),
            };
            ManagedAgentLaunchPlan {
                launch: launch
                    .env_unset(CUTEX_MANAGED_AGENT_SCOPE_UNIT_ENV_VAR)
                    .env_unset(CUTEX_MANAGED_AGENT_ISOLATION_ENV_VAR)
                    .env(CUTEX_MANAGED_AGENT_ISOLATION_ENV_VAR, isolation.env_value()),
                isolation,
            }
        }
        SystemdScopeSupport::Unavailable(reason) => {
            let isolation = ManagedAgentProcessIsolation::Direct { reason };
            ManagedAgentLaunchPlan {
                launch: launch
                    .env_unset(CUTEX_MANAGED_AGENT_SCOPE_UNIT_ENV_VAR)
                    .env_unset(CUTEX_MANAGED_AGENT_ISOLATION_ENV_VAR)
                    .env(CUTEX_MANAGED_AGENT_ISOLATION_ENV_VAR, isolation.env_value()),
                isolation,
            }
        }
    }
}

fn wrap_in_systemd_scope(
    launch: LaunchCommand,
    cutex_session_id: &str,
    unit_name: &str,
) -> LaunchCommand {
    let LaunchCommand {
        program,
        args,
        envs,
        env_removes,
    } = launch;
    let mut wrapped = LaunchCommand::new("systemd-run")
        .args(systemd_scope_args(unit_name))
        .arg(format!("--description=Cutex managed Agent {cutex_session_id}"))
        .args(["--".to_string(), program]);
    wrapped.args.extend(args);
    wrapped.envs = envs;
    wrapped.env_removes = env_removes;
    wrapped
}

fn systemd_scope_args(unit_name: &str) -> Vec<String> {
    vec![
        "--user".into(),
        "--scope".into(),
        "--quiet".into(),
        "--collect".into(),
        "--expand-environment=no".into(),
        format!("--unit={unit_name}"),
        format!("--slice={}", managed_agent_slice()),
        "--property=KillMode=control-group".into(),
    ]
}

/// A Linux scope for one stock publication or a Claude adapter state directory.
/// The key is private runtime state, so independent homes and successive stock
/// publications cannot reuse one another's stop target.
#[cfg(target_os = "linux")]
#[derive(Debug, Clone)]
pub struct LinuxRuntimeScope {
    unit: String,
}

#[cfg(target_os = "linux")]
impl LinuxRuntimeScope {
    pub fn new(session_id: &str, backend: &str, runtime_path: &Path) -> Self {
        use std::os::unix::ffi::OsStrExt;
        let digest = Sha256::new()
            .chain_update(backend.as_bytes())
            .chain_update([0])
            .chain_update(session_id.as_bytes())
            .chain_update([0])
            .chain_update(runtime_path.as_os_str().as_bytes())
            .finalize();
        let identity = digest[..12].iter().map(|b| format!("{b:02x}")).collect::<String>();
        let label = sanitize_session_component(session_id, 32, "session");
        Self { unit: format!("cutex-agent-{backend}-{label}-{identity}.scope") }
    }

    pub fn launcher(session_id: &str) -> Result<(PathBuf, SystemdUserManager), ManagedAgentIsolationFallback> {
        let manager = match current_systemd_scope_support(true) {
            SystemdScopeSupport::Available(manager) => manager,
            SystemdScopeSupport::Unavailable(reason) => {
                eprintln!("managed Agent process isolation fallback: cutex_session_id={session_id} mode=direct reason={reason}");
                return Err(reason);
            }
            SystemdScopeSupport::WindowsJobObject => unreachable!("Linux does not select a Windows job"),
        };
        use std::os::unix::fs::PermissionsExt;
        let launcher = std::env::var_os("PATH").and_then(|path| {
            std::env::split_paths(&path).map(|dir| dir.join("systemd-run")).find(|candidate| {
                candidate.metadata().is_ok_and(|meta| meta.is_file() && meta.permissions().mode() & 0o111 != 0)
            })
        });
        // Resolve now: the stock gate calls execve with a clean environment.
        let Some(launcher) = launcher.and_then(|path| path.canonicalize().ok()) else {
            let reason = ManagedAgentIsolationFallback::SystemdRunUnavailable;
            eprintln!("managed Agent process isolation fallback: cutex_session_id={session_id} mode=direct reason={reason}");
            return Err(reason);
        };
        Ok((launcher, manager))
    }

    pub fn arguments(&self) -> anyhow::Result<Vec<String>> {
        let mut args = systemd_scope_args(&self.unit);
        args.push("--property=OOMPolicy=kill".into());
        for (key, property) in [
            ("CUTEX_LINUX_SCOPE_MEMORY_HIGH_BYTES", "MemoryHigh"),
            ("CUTEX_LINUX_SCOPE_MEMORY_MAX_BYTES", "MemoryMax"),
            ("CUTEX_LINUX_SCOPE_TASKS_MAX", "TasksMax"),
        ] {
            if let Some(value) = crate::config::env::var_os(key) {
                let value = value.to_str()
                    .with_context(|| format!("{key} must be a positive decimal integer"))?;
                args.push(scope_limit_argument(key, property, value)?);
            }
        }
        args.push("--".into());
        Ok(args)
    }

    pub fn unit(&self) -> &str {
        &self.unit
    }

    pub fn contains_pid(&self, pid: u32) -> anyhow::Result<bool> {
        linux_pid_in_scope(pid, &self.unit)
    }

    pub fn is_empty(&self) -> anyhow::Result<bool> {
        query_scope_state(&self.unit)
            .map(|state| state.is_none_or(|state| !state.populated))
            .map_err(|error| self.operator_error(error))
    }

    pub fn terminate(&self, force: bool) -> anyhow::Result<ManagedAgentScopeStopOutcome> {
        terminate_systemd_scope(&self.unit, force).map_err(|error| self.operator_error(error))
    }

    fn operator_error(&self, error: anyhow::Error) -> anyhow::Error {
        anyhow::anyhow!(
            "Unable to confirm the recorded Linux scope {}: {error:#}. If the systemd user manager or its socket is unavailable, restore it for the Cutex service account and retry before starting or downgrading this Agent.",
            self.unit
        )
    }
}

#[cfg(target_os = "linux")]
fn scope_limit_argument(key: &str, property: &str, value: &str) -> anyhow::Result<String> {
    let value = value.parse::<std::num::NonZeroU64>()
        .with_context(|| format!("{key} must be a positive decimal integer"))?;
    Ok(format!("--property={property}={value}"))
}

#[cfg(target_os = "linux")]
pub(crate) fn linux_pid_in_scope(pid: u32, unit: &str) -> anyhow::Result<bool> {
    let groups = std::fs::read_to_string(format!("/proc/{pid}/cgroup"))
        .with_context(|| format!("could not verify PID {pid} in scope {unit}"))?;
    Ok(groups.lines().any(|line| {
        line.strip_prefix("0::")
            .is_some_and(|path| path.split('/').any(|part| part == unit))
    }))
}

/// Return the populated cgroup for this Agent's active scope, if any.
///
/// This is primarily an observability/test seam. Absence is not an error on a
/// platform using the documented direct fallback.
#[cfg(target_os = "linux")]
pub fn managed_agent_scope_control_group(cutex_session_id: &str) -> anyhow::Result<Option<String>> {
    match current_systemd_scope_support(false) {
        SystemdScopeSupport::Unavailable(_) | SystemdScopeSupport::WindowsJobObject => Ok(None),
        SystemdScopeSupport::Available(_) => Ok(query_scope_state(&managed_agent_scope_unit_name(
            cutex_session_id,
        ))?
        .filter(|state| state.populated)
        .map(|state| state.control_group)),
    }
}

/// Authoritative absence check for recovery of a *known systemd scope*.
/// Unlike the launch fallback probe, unavailable systemd is not absence.
pub fn managed_agent_scope_is_absent(cutex_session_id: &str) -> anyhow::Result<bool> {
    #[cfg(target_os = "linux")]
    {
        match current_systemd_scope_support(false) {
            SystemdScopeSupport::Available(_) => Ok(query_scope_state(
                &managed_agent_scope_unit_name(cutex_session_id),
            )?
            .is_none_or(|state| !state.populated)),
            SystemdScopeSupport::Unavailable(reason) => {
                anyhow::bail!("managed Agent scope observation unavailable: {reason}")
            }
            SystemdScopeSupport::WindowsJobObject => unreachable!("Linux never reports a Windows job"),
        }
    }
    #[cfg(windows)]
    {
        use crate::platform::windows_job;
        Ok(
            match windows_job::open_agent_job(&managed_agent_job_name(cutex_session_id))? {
                None => true,
                Some(job) => windows_job::active_processes(&job)? == 0,
            },
        )
    }
    #[cfg(not(any(target_os = "linux", windows)))]
    {
        let _ = cutex_session_id;
        anyhow::bail!("systemd scope recovery is unsupported on this platform")
    }
}

#[cfg(not(target_os = "linux"))]
pub fn managed_agent_scope_control_group(
    _cutex_session_id: &str,
) -> anyhow::Result<Option<String>> {
    Ok(None)
}

/// Gracefully terminate every process in one managed Agent scope, escalating
/// to SIGKILL only when the caller's existing `force` contract permits it.
///
/// A missing scope is normal for legacy, Windows, and non-systemd launches;
/// callers continue through the established PID-based lifecycle path.
#[cfg(target_os = "linux")]
pub fn terminate_managed_agent_scope(
    cutex_session_id: &str,
    force: bool,
) -> anyhow::Result<ManagedAgentScopeStopOutcome> {
    let support = current_systemd_scope_support(false);
    let SystemdScopeSupport::Available(_) = support else {
        let SystemdScopeSupport::Unavailable(reason) = support else {
            unreachable!("Linux reports a systemd scope or a fallback")
        };
        return Ok(ManagedAgentScopeStopOutcome {
            found: false,
            stopped: true,
            forced: false,
            detail: format!("scope_fallback:{reason}"),
        });
    };

    terminate_systemd_scope(&managed_agent_scope_unit_name(cutex_session_id), force)
}

#[cfg(target_os = "linux")]
fn terminate_systemd_scope(
    unit_name: &str,
    force: bool,
) -> anyhow::Result<ManagedAgentScopeStopOutcome> {
    let Some(state) = query_scope_state(unit_name)? else {
        return Ok(ManagedAgentScopeStopOutcome {
            found: false,
            stopped: true,
            forced: false,
            detail: "scope_not_found".to_string(),
        });
    };
    if !state.populated {
        wait_for_scope_collection(unit_name, linux_stop::COLLECTION_GRACE)?;
        return Ok(ManagedAgentScopeStopOutcome {
            found: false,
            stopped: true,
            forced: false,
            detail: "scope_empty".to_string(),
        });
    }

    use linux_stop::{Outcome, Signal};
    let outcome = linux_stop::stop(force, |signal| {
        let name = match signal { Signal::Term => "TERM", Signal::Kill => "KILL" };
        signal_scope(unit_name, name, &state.cgroup_path)
    }, |grace| wait_for_scope_empty(&state.cgroup_path, grace), |grace| wait_for_scope_collection(unit_name, grace))?;
    let (stopped, forced, detail) = match outcome {
        Outcome::Terminated => (true, false, "scope_terminated"),
        Outcome::ForceKilled => (true, true, "scope_force_killed"),
        Outcome::TermTimeout => (false, false, "scope_terminate_timeout"),
        Outcome::KillTimeout => (false, true, "scope_force_kill_timeout"),
    };
    Ok(ManagedAgentScopeStopOutcome {
        found: true,
        stopped,
        forced,
        detail: detail.into(),
    })
}

/// Windows: terminate every process of the Agent's Job object.
///
/// Windows has no graceful signal for a process tree; the graceful part of a
/// stop (turn interrupt, manager disconnect) happened before this call, and
/// the PID path it replaces already ended in a forced kill. `forced` echoes
/// the caller's `force` so results read as on Linux.
#[cfg(windows)]
pub fn terminate_managed_agent_scope(
    cutex_session_id: &str,
    force: bool,
) -> anyhow::Result<ManagedAgentScopeStopOutcome> {
    use crate::platform::windows_job;
    let job_name = managed_agent_job_name(cutex_session_id);
    let Some(job) = windows_job::open_agent_job(&job_name)? else {
        return Ok(ManagedAgentScopeStopOutcome {
            found: false,
            stopped: true,
            forced: false,
            detail: "job_not_found".to_string(),
        });
    };
    if windows_job::active_processes(&job)? == 0 {
        return Ok(ManagedAgentScopeStopOutcome {
            found: false,
            stopped: true,
            forced: false,
            detail: "job_empty".to_string(),
        });
    }
    windows_job::terminate_job(&job)?;
    let stopped = windows_job::wait_for_job_empty(&job, JOB_STOP_WAIT)?;
    Ok(ManagedAgentScopeStopOutcome {
        found: true,
        stopped,
        forced: force,
        detail: if stopped {
            "job_terminated".to_string()
        } else {
            "job_terminate_timeout".to_string()
        },
    })
}

#[cfg(not(any(target_os = "linux", windows)))]
pub fn terminate_managed_agent_scope(
    _cutex_session_id: &str,
    _force: bool,
) -> anyhow::Result<ManagedAgentScopeStopOutcome> {
    let SystemdScopeSupport::Unavailable(reason) = current_systemd_scope_support(false) else {
        unreachable!("this platform exposes no process boundary")
    };
    Ok(ManagedAgentScopeStopOutcome {
        found: false,
        stopped: true,
        forced: false,
        detail: format!("scope_fallback:{reason}"),
    })
}

#[cfg(target_os = "linux")]
fn current_systemd_scope_support(require_launcher: bool) -> SystemdScopeSupport {
    if !Path::new("/run/systemd/system").is_dir() {
        return SystemdScopeSupport::Unavailable(ManagedAgentIsolationFallback::SystemdNotBooted);
    }
    if !Path::new("/sys/fs/cgroup/cgroup.controllers").is_file() {
        return SystemdScopeSupport::Unavailable(
            ManagedAgentIsolationFallback::CgroupV2Unavailable,
        );
    }
    let Some(manager) = SystemdUserManager::detect() else {
        return SystemdScopeSupport::Unavailable(
            ManagedAgentIsolationFallback::SystemdUserManagerUnavailable,
        );
    };
    if !command_exists_in_path("systemctl") {
        return SystemdScopeSupport::Unavailable(
            ManagedAgentIsolationFallback::SystemctlUnavailable,
        );
    }
    if !require_launcher {
        return SystemdScopeSupport::Available(manager);
    }
    if !command_exists_in_path("systemd-run") {
        return SystemdScopeSupport::Unavailable(
            ManagedAgentIsolationFallback::SystemdRunUnavailable,
        );
    }
    if !systemd_run_has_required_options() {
        return SystemdScopeSupport::Unavailable(
            ManagedAgentIsolationFallback::SystemdRunMissingRequiredOptions,
        );
    }
    SystemdScopeSupport::Available(manager)
}

#[cfg(windows)]
fn current_systemd_scope_support(_require_launcher: bool) -> SystemdScopeSupport {
    SystemdScopeSupport::WindowsJobObject
}

#[cfg(target_os = "macos")]
fn current_systemd_scope_support(_require_launcher: bool) -> SystemdScopeSupport {
    SystemdScopeSupport::Unavailable(ManagedAgentIsolationFallback::MacosProcessGroup)
}

#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
fn current_systemd_scope_support(_require_launcher: bool) -> SystemdScopeSupport {
    SystemdScopeSupport::Unavailable(ManagedAgentIsolationFallback::UnsupportedPlatform)
}

#[cfg(target_os = "linux")]
fn systemd_run_has_required_options() -> bool {
    let output = checked_operation!(ProcessStart, Command::new("systemd-run")
        .arg("--help")
        .stdin(Stdio::null())
        .output());
    let Ok(output) = output else {
        return false;
    };
    if !output.status.success() {
        return false;
    }
    let help = String::from_utf8_lossy(&output.stdout);
    [
        "--user",
        "--scope",
        "--collect",
        "--expand-environment",
        "--setenv",
        "--slice",
        "--property",
    ]
    .iter()
    .all(|option| help.contains(option))
}

#[cfg(target_os = "linux")]
fn scope_systemctl() -> anyhow::Result<Command> {
    let manager = SystemdUserManager::detect().context("systemd user manager socket is missing")?;
    let mut command = Command::new("systemctl");
    manager.configure_command(&mut command);
    Ok(command)
}

#[cfg(target_os = "linux")]
fn query_scope_state(unit_name: &str) -> anyhow::Result<Option<SystemdScopeState>> {
    let (load_state, control_group) = query_scope_properties(unit_name)?;
    if load_state == "not-found" {
        return Ok(None);
    }
    if load_state != "loaded" {
        anyhow::bail!("managed Agent scope {unit_name} has unexpected LoadState={load_state}");
    }
    let control_group = control_group
        .filter(|value| !value.is_empty())
        .with_context(|| format!("managed Agent scope {unit_name} omitted ControlGroup"))?;
    let cgroup_path = cgroup_fs_path(unit_name, &control_group)?;
    let populated = cgroup_is_populated(&cgroup_path)?;
    Ok(Some(SystemdScopeState { control_group, cgroup_path, populated }))
}

#[cfg(target_os = "linux")]
fn query_scope_properties(unit_name: &str) -> anyhow::Result<(String, Option<String>)> {
    let output = scope_systemctl()?
        .args([
            "--user",
            "show",
            "--no-pager",
            "--property=LoadState",
            "--property=ControlGroup",
            unit_name,
        ])
        .env("LC_ALL", "C")
        .stdin(Stdio::null())
        .output()
        .with_context(|| format!("failed to inspect managed Agent scope {unit_name}"))?;
    if !output.status.success() {
        anyhow::bail!(
            "failed to inspect managed Agent scope {unit_name}: status={} stderr={}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }
    let stdout = String::from_utf8(output.stdout)
        .context("systemctl returned non-UTF-8 managed Agent scope state")?;
    let mut load_state = None;
    let mut control_group = None;
    for line in stdout.lines() {
        if let Some(value) = line.strip_prefix("LoadState=") {
            load_state = Some(value.trim());
        } else if let Some(value) = line.strip_prefix("ControlGroup=") {
            control_group = Some(value.trim());
        }
    }
    let load_state = load_state.filter(|value| !value.is_empty())
        .with_context(|| format!("managed Agent scope {unit_name} omitted LoadState"))?;
    Ok((load_state.to_string(), control_group.map(str::to_owned)))
}

#[cfg(target_os = "linux")]
fn cgroup_fs_path(unit_name: &str, control_group: &str) -> anyhow::Result<PathBuf> {
    let relative = Path::new(control_group)
        .strip_prefix("/")
        .context("systemd scope ControlGroup is not absolute")?;
    if relative
        .components()
        .any(|component| matches!(component, std::path::Component::ParentDir))
        || relative.file_name().and_then(|value| value.to_str()) != Some(unit_name)
    {
        anyhow::bail!("systemd returned an invalid managed Agent ControlGroup: {control_group}");
    }
    Ok(Path::new("/sys/fs/cgroup").join(relative))
}

#[cfg(target_os = "linux")]
fn cgroup_is_populated(cgroup_path: &Path) -> anyhow::Result<bool> {
    let events_path = cgroup_path.join("cgroup.events");
    let events = match std::fs::read_to_string(&events_path) {
        Ok(events) => events,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => {
            return Err(error).with_context(|| {
                format!(
                    "failed to inspect managed Agent cgroup {}",
                    events_path.display()
                )
            })
        }
    };
    events
        .lines()
        .find_map(|line| line.strip_prefix("populated "))
        .map(|value| match value.trim() {
            "0" => Ok(false),
            "1" => Ok(true),
            other => anyhow::bail!("invalid cgroup populated value: {other}"),
        })
        .transpose()?
        .context("managed Agent cgroup.events omitted populated")
}

#[cfg(target_os = "linux")]
fn signal_scope(unit_name: &str, signal: &str, cgroup_path: &Path) -> anyhow::Result<()> {
    let output = scope_systemctl()?
        .args([
            "--user",
            "kill",
            "--kill-whom=all",
            &format!("--signal={signal}"),
            unit_name,
        ])
        .env("LC_ALL", "C")
        .stdin(Stdio::null())
        .output()
        .with_context(|| format!("failed to signal managed Agent scope {unit_name}"))?;
    if output.status.success() || !cgroup_is_populated(cgroup_path)? {
        return Ok(());
    }
    anyhow::bail!(
        "failed to signal managed Agent scope {unit_name}: status={} stderr={}",
        output.status,
        String::from_utf8_lossy(&output.stderr).trim()
    )
}

#[cfg(target_os = "linux")]
fn wait_for_scope_empty(cgroup_path: &Path, timeout: Duration) -> anyhow::Result<bool> {
    let started = Instant::now();
    while started.elapsed() < timeout {
        if !cgroup_is_populated(cgroup_path)? {
            return Ok(true);
        }
        thread::sleep(SCOPE_POLL_INTERVAL);
    }
    Ok(!cgroup_is_populated(cgroup_path)?)
}

#[cfg(target_os = "linux")]
fn wait_for_scope_collection(unit_name: &str, timeout: Duration) -> anyhow::Result<()> {
    let deadline = Instant::now() + timeout;
    loop {
        // During collection the manager can still report `loaded` after
        // dropping ControlGroup. Only `not-found` proves the unit was removed.
        if query_scope_properties(unit_name)?.0 == "not-found" {
            return Ok(());
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            anyhow::bail!("managed Agent scope stopped but was not collected: {unit_name}");
        }
        thread::sleep(remaining.min(SCOPE_POLL_INTERVAL));
    }
}

/// After stopping legacy PIDs, finish the Linux scope confirmation instead
/// of treating process exit as proof that systemd has released the unit name.
#[cfg(target_os = "linux")]
pub fn confirm_managed_agent_scope_stop(cutex_session_id: &str) -> anyhow::Result<bool> {
    let unit = managed_agent_scope_unit_name(cutex_session_id);
    let (load_state, group) = query_scope_properties(&unit)?;
    match load_state.as_str() {
        "not-found" => return Ok(true),
        "loaded" => {
            if let Some(group) = group.filter(|value| !value.is_empty()) {
                if cgroup_is_populated(&cgroup_fs_path(&unit, &group)?)? {
                    return Ok(false);
                }
            }
        }
        _ => anyhow::bail!("managed Agent scope {unit} has unexpected LoadState={load_state}"),
    }
    wait_for_scope_collection(&unit, linux_stop::COLLECTION_GRACE)?;
    Ok(true)
}

#[cfg(not(target_os = "linux"))]
pub fn confirm_managed_agent_scope_stop(cutex_session_id: &str) -> anyhow::Result<bool> {
    managed_agent_scope_is_absent(cutex_session_id)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(target_os = "linux")]
    #[test]
    fn scope_limits_emit_decimal_systemd_properties_and_reject_invalid_values() {
        assert_eq!(scope_limit_argument("LIMIT", "MemoryHigh", "1048576").unwrap(),
            "--property=MemoryHigh=1048576");
        assert_eq!(scope_limit_argument("LIMIT", "TasksMax", "64").unwrap(),
            "--property=TasksMax=64");
        for invalid in ["", "0", "-1", "1M", "1\n--quiet", "18446744073709551616"] {
            assert!(scope_limit_argument("LIMIT", "MemoryMax", invalid).is_err(), "{invalid}");
        }
    }

    #[test]
    fn instance_scopes_and_slices_are_qualified_by_the_instance_name() {
        let id = "cutex.018e0000-0000-7000-8000-0002a0001f93";
        let default = scope_unit_name_for(None, id);
        let instance = scope_unit_name_for(Some("kutex"), id);
        assert!(default.starts_with("cutex-agent-cutex.018e0000-"));
        assert!(instance.starts_with("cutex-kutex-agent-cutex.018e0000-"));
        assert_eq!(default.rsplit('-').next(), instance.rsplit('-').next());
        assert_eq!(slice_name_for(None), "cutex-agents.slice");
        assert_eq!(slice_name_for(Some("kutex")), "cutex-kutex-agents.slice");
        assert_eq!(managed_agent_scope_unit_name(id), default);
    }

    #[test]
    fn scope_unit_name_is_stable_readable_safe_and_identity_bound() {
        let first = managed_agent_scope_unit_name("cutex.018e0000-0000-7000-8000-0002a0001f93");
        let repeated = managed_agent_scope_unit_name("cutex.018e0000-0000-7000-8000-0002a0001f93");
        let second = managed_agent_scope_unit_name("cutex.018e0000-0000-7000-8000-0002a0001f94");

        assert_eq!(first, repeated);
        assert_ne!(first, second);
        assert!(first.starts_with("cutex-agent-cutex.018e0000-"));
        assert!(first.ends_with(".scope"));
        assert!(first
            .chars()
            .all(|value| value.is_ascii_alphanumeric() || matches!(value, '.' | '-' | '_')));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn private_manager_detection_never_escapes_to_a_valid_conventional_socket() {
        use std::os::unix::{fs::{DirBuilderExt, PermissionsExt, symlink}, net::UnixListener};
        let _guard = crate::config::paths::test_home_env_lock();
        let base = std::env::temp_dir().canonicalize().unwrap()
            .join(format!("sm-{}", &uuid::Uuid::new_v4().simple().to_string()[..8]));
        std::fs::DirBuilder::new().mode(0o700).create(&base).unwrap();
        let boundary = base.join("private");
        let xdg = boundary.join("xdg");
        let other = base.join("login");
        let socket = |dir: &Path| {
            std::fs::create_dir_all(dir.join("systemd")).unwrap();
            std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700)).unwrap();
            std::fs::set_permissions(dir.join("systemd"), std::fs::Permissions::from_mode(0o700)).unwrap();
            UnixListener::bind(dir.join("systemd/private")).unwrap()
        };
        let _conventional = socket(&other);
        let _fixture = socket(&xdg);
        let private = Some(boundary.as_os_str());
        let detect = |candidate: &Path| {
            SystemdUserManager::detect_for_test(private, Some(candidate.as_os_str()), &other)
        };
        std::fs::set_permissions(&boundary, std::fs::Permissions::from_mode(0o700)).unwrap();
        assert!(detect(&xdg).is_none(), "missing marker");
        let marker = boundary.join(crate::config::paths::PRIVATE_HOME_MARKER);
        std::fs::write(&marker, b"fixture").unwrap();
        std::fs::set_permissions(&marker, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert_eq!(detect(&xdg).unwrap().runtime_dir, xdg.to_str().unwrap());
        assert!(SystemdUserManager::detect_for_test(private, None, &other).is_none());
        assert!(SystemdUserManager::detect_for_test(None, Some(xdg.as_os_str()), &other).is_none());
        assert!(SystemdUserManager::detect_for_test(private, Some(xdg.as_os_str()), &xdg).is_none());
        assert!(detect(Path::new("")).is_none());
        assert!(detect(Path::new("xdg")).is_none());
        assert!(detect(&other).is_none());
        assert!(detect(&boundary.join("../login")).is_none());
        assert!(detect(&boundary.join("missing")).is_none());
        symlink(&other, boundary.join("alias")).unwrap();
        assert!(detect(&boundary.join("alias")).is_none());
        let indirect = boundary.join("indirect");
        std::fs::create_dir(&indirect).unwrap();
        symlink(other.join("systemd"), indirect.join("systemd")).unwrap();
        assert!(detect(&indirect).is_none());
        std::fs::set_permissions(&boundary, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert!(detect(&xdg).is_none(), "shared boundary");
        std::fs::set_permissions(&boundary, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::remove_file(&marker).unwrap();
        symlink(other.join("systemd/private"), &marker).unwrap();
        assert!(detect(&xdg).is_none(), "linked marker");
        std::fs::remove_dir_all(base).unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn systemd_manager_requires_private_runtime_and_real_socket() {
        use std::os::unix::{fs::PermissionsExt, net::UnixListener};

        let dir = std::env::temp_dir().join(format!("sm-{}", uuid::Uuid::new_v4().simple()));
        let manager = dir.join("systemd");
        let socket = manager.join("private");
        std::fs::create_dir_all(&manager).unwrap();
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        let runtime_dir = dir.to_str().unwrap().to_owned();
        std::fs::write(&socket, []).unwrap();
        assert!(SystemdUserManager::from_runtime_dir(runtime_dir.clone()).is_none());
        std::fs::remove_file(&socket).unwrap();
        let _listener = UnixListener::bind(&socket).unwrap();
        assert!(SystemdUserManager::from_runtime_dir(runtime_dir.clone()).is_some());
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o750)).unwrap();
        assert!(SystemdUserManager::from_runtime_dir(runtime_dir).is_none());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn systemd_scope_plan_preserves_target_environment_and_exact_arguments() {
        let target = LaunchCommand::new("cute-codex")
            .args(["app-server", "literal-$HOME", "literal-$$"])
            .env("CUTEX_AGENT_ID", "runtime-agent")
            .env_remove("STALE_VALUE")
            .env("XDG_RUNTIME_DIR", "/wrong/runtime")
            .env("DBUS_SESSION_BUS_ADDRESS", "unix:path=/wrong/bus");
        let plan = managed_agent_launch_plan_with_support(
            "cutex.scope-test",
            target,
            SystemdScopeSupport::Available(SystemdUserManager { runtime_dir: "/run/user/1000".into() }),
        );
        let ManagedAgentProcessIsolation::SystemdScope { unit_name } = &plan.isolation else {
            panic!("expected systemd scope");
        };

        assert_eq!(plan.launch.program, "systemd-run");
        assert!(plan.launch.args.iter().any(|arg| arg == "--scope"));
        assert!(plan
            .launch
            .args
            .iter()
            .any(|arg| arg == "--expand-environment=no"));
        assert!(plan
            .launch
            .args
            .iter()
            .any(|arg| arg == &format!("--unit={unit_name}")));
        assert!(plan
            .launch
            .args
            .windows(4)
            .any(|args| args == ["--", "cute-codex", "app-server", "literal-$HOME"]));
        assert!(plan.launch.args.iter().any(|arg| arg == "literal-$$"));
        assert_eq!(
            plan.launch.envs.iter().filter(|(key, _)| key == "XDG_RUNTIME_DIR")
                .map(|(_, value)| value.as_str()).collect::<Vec<_>>(),
            ["/run/user/1000"],
        );
        assert_eq!(plan.launch.args[0], "--setenv=DBUS_SESSION_BUS_ADDRESS=unix:path=/wrong/bus");
        assert!(!plan.launch.envs.iter().any(|(key, _)| key == "DBUS_SESSION_BUS_ADDRESS"));
        assert!(plan.launch.env_removes.iter().any(|key| key == "DBUS_SESSION_BUS_ADDRESS"));
        assert!(plan
            .launch
            .envs
            .iter()
            .any(|(key, value)| key == "CUTEX_AGENT_ID" && value == "runtime-agent"));
        assert!(plan.launch.envs.iter().any(|(key, value)| {
            key == CUTEX_MANAGED_AGENT_SCOPE_UNIT_ENV_VAR && value == unit_name
        }));
        assert!(plan
            .launch
            .env_removes
            .iter()
            .any(|key| key == "STALE_VALUE"));
    }

    #[test]
    fn windows_job_names_mirror_scope_identity_in_the_global_namespace() {
        let id = "cutex.018e0000-0000-7000-8000-0002a0001f93";
        let default = job_name_for(None, id);
        let instance = job_name_for(Some("kutex"), id);
        let other = job_name_for(None, "cutex.018e0000-0000-7000-8000-0002a0001f94");

        assert_eq!(default, job_name_for(None, id));
        assert_eq!(managed_agent_job_name(id), default);
        assert_ne!(default, other);
        assert_ne!(default, instance);
        assert!(default.starts_with("Global\\cutex-agent-cutex.018e0000-"));
        assert!(instance.starts_with("Global\\cutex-kutex-agent-cutex.018e0000-"));
        // Same identity digest as the Linux scope unit, without the unit suffix.
        let scope = scope_unit_name_for(None, id);
        assert_eq!(
            default.strip_prefix("Global\\"),
            scope.strip_suffix(".scope")
        );
        // Kernel object names: one namespace separator, no other backslash,
        // well below MAX_PATH.
        let name = default.strip_prefix("Global\\").unwrap();
        assert!(!name.contains('\\'));
        assert!(default.len() < 260);
        let long = job_name_for(Some("kutex"), &"x".repeat(500));
        assert!(long.len() < 260, "{long}");
    }

    #[test]
    fn windows_job_plan_launches_the_target_directly_and_reports_the_job() {
        let target = LaunchCommand::new("C:\\cutex\\cute-codex.exe")
            .args(["app-server", "--listen", "literal-%PATH%"])
            .env("CUTEX_AGENT_ID", "runtime-agent")
            .env(CUTEX_MANAGED_AGENT_SCOPE_UNIT_ENV_VAR, "inherited-unit")
            .env(CUTEX_MANAGED_AGENT_ISOLATION_ENV_VAR, "stale")
            .env_remove("STALE_VALUE")
            .env("XDG_RUNTIME_DIR", "/wrong/runtime")
            .env("DBUS_SESSION_BUS_ADDRESS", "unix:path=/wrong/bus");
        let plan = managed_agent_launch_plan_with_support(
            "cutex.job-test",
            target.clone(),
            SystemdScopeSupport::WindowsJobObject,
        );
        let ManagedAgentProcessIsolation::WindowsJobObject { job_name } = &plan.isolation else {
            panic!("expected a Windows job object: {:?}", plan.isolation);
        };

        assert_eq!(job_name, &managed_agent_job_name("cutex.job-test"));
        assert_eq!(plan.launch.program, target.program);
        assert_eq!(plan.launch.args, target.args);
        let isolation: Vec<_> = plan
            .launch
            .envs
            .iter()
            .filter(|(key, _)| key == CUTEX_MANAGED_AGENT_ISOLATION_ENV_VAR)
            .map(|(_, value)| value.as_str())
            .collect();
        assert_eq!(isolation, [format!("windows_job_object:{job_name}").as_str()]);
        assert!(plan
            .launch
            .envs
            .iter()
            .all(|(key, _)| key != CUTEX_MANAGED_AGENT_SCOPE_UNIT_ENV_VAR));
        assert!(plan
            .launch
            .env_removes
            .iter()
            .any(|key| key == CUTEX_MANAGED_AGENT_SCOPE_UNIT_ENV_VAR));
        assert!(plan
            .launch
            .envs
            .iter()
            .any(|(key, value)| key == "CUTEX_AGENT_ID" && value == "runtime-agent"));
        assert!(plan
            .launch
            .env_removes
            .iter()
            .any(|key| key == "STALE_VALUE"));
    }

    #[test]
    fn isolation_env_values_name_the_boundary() {
        assert_eq!(
            ManagedAgentProcessIsolation::SystemdScope {
                unit_name: "u.scope".into()
            }
            .env_value(),
            "systemd_scope:u.scope"
        );
        assert_eq!(
            ManagedAgentProcessIsolation::WindowsJobObject {
                job_name: "Global\\j".into()
            }
            .env_value(),
            "windows_job_object:Global\\j"
        );
        assert_eq!(
            ManagedAgentProcessIsolation::Direct {
                reason: ManagedAgentIsolationFallback::MacosProcessGroup
            }
            .env_value(),
            "direct:macos_process_group"
        );
    }

    #[cfg(windows)]
    #[test]
    fn windows_reports_a_job_object_boundary() {
        assert!(matches!(
            managed_agent_process_isolation("cutex.windows-job-probe"),
            ManagedAgentProcessIsolation::WindowsJobObject { .. }
        ));
    }

    #[test]
    fn unsupported_systemd_boundary_is_an_explicit_direct_fallback() {
        let plan = managed_agent_launch_plan_with_support(
            "cutex.scope-fallback",
            LaunchCommand::new("cute-codex"),
            SystemdScopeSupport::Unavailable(
                ManagedAgentIsolationFallback::SystemdUserManagerUnavailable,
            ),
        );

        assert_eq!(
            plan.isolation,
            ManagedAgentProcessIsolation::Direct {
                reason: ManagedAgentIsolationFallback::SystemdUserManagerUnavailable,
            }
        );
        assert_eq!(plan.launch.program, "cute-codex");
        assert!(plan.launch.envs.iter().any(|(key, value)| {
            key == CUTEX_MANAGED_AGENT_ISOLATION_ENV_VAR
                && value == "direct:systemd_user_manager_unavailable"
        }));
        assert!(plan
            .launch
            .env_removes
            .iter()
            .any(|key| key == CUTEX_MANAGED_AGENT_SCOPE_UNIT_ENV_VAR));
    }
}

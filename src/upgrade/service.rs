//! `cutex service install | uninstall | status` for the new-install layout
//! (RFC §4.1, §4.3, §4.4) and the service control the upgrade runner uses.
//!
//! Existing installations retain the original controller and service names.
//! New Linux installs register two systemd user units under tethys-une.
//! ExecStart uses the current selector and both units use KillMode=process
//! (the agent runtimes the Management API or the Agent Bus started survive a
//! restart of either: reload upgrades re-adopt them; units written before r248
//! had it on the Management API only and are patched before the next stop,
//! [`keep_bus_children`]), `Restart=on-failure`. Run `loginctl enable-linger` to keep them after
//! logout.
//!
//! Windows: no runtime-host for colleague installs (lead decision,
//! 2026-10-15). A per-user task uses the recorded Task Scheduler name
//! (logon trigger for this user, least privilege, no time limit, restart
//! on failure) runs `<base>\bin\cutex.exe service run`, the supervisor in
//! [`super::supervisor`]. The desktop may start the same command when the
//! Management API does not answer (single instance by lock).
//!
//! Notifications: neither manager runs a separate `cutex notify run`. The
//! Management API of a managed install embeds the notification worker
//! (state collector + webhook outbox, `notify::outbound::spawn_embedded_worker`),
//! guarded by the same worker lock as `cutex notify run`, so a host that
//! also runs `cutex notify run` still delivers each notification once. An
//! existing managed install gets it with the next backend update (new
//! binary, same units / task); `status` reports its heartbeat.
//!
//! Safety: install checks both registration families, effective definitions,
//! selectors and physical file identity. It refuses a published runtime-host, so
//! the owner's hand-deployed hosts are never changed. With `--unit-dir`
//! (tests, staging) nothing is started and `systemctl` is never called.

use crate::platform::lock_accounting::checked_operation;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{ensure, Context};
use serde_json::{json, Value};

#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
use super::layout::FACADE_EXE;
use super::layout::{InstallRecord, Layout, CUTEX_EXE, INSTALL_SCHEMA};
use super::service_identity as identity;

// Historical defaults belong to records predating explicit service names.
pub const NEW_BUS_UNIT: &str = "tethys-une-agent-bus.service";
pub const NEW_MANAGEMENT_UNIT: &str = "tethys-une-management-api.service";
pub const NEW_TASK_NAME: &str = r"\TethysUNE\tethys-une-supervisor";
pub const BUS_UNIT: &str = "cutex-agent-bus.service";
pub const MANAGEMENT_UNIT: &str = "cutex-management-api.service";
pub const UNIT_MARKER: &str = "# Managed by `cutex service install`; edits are overwritten.";
pub const TASK_NAME: &str = "\\Cutex\\cutex-supervisor";
/// Debug builds only: install under drill names (`cutex-<label>-agent-bus.service`,
/// `cutex-<label>-management-api.service`, task `\\Cutex-<label>\\cutex-supervisor`)
/// so an end-to-end test on a developer machine never registers, starts or
/// stops the real service names. Release builds ignore it.
pub const TEST_SERVICE_NAME_ENV: &str = "CUTEX_SERVICE_TEST_NAME";

/// The service names an install uses (recorded in `install.json`; the
/// runner, `status` and `uninstall` read them from there).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServiceNames {
    pub bus_unit: String,
    pub management_unit: String,
    pub task_name: String,
}

impl Default for ServiceNames {
    fn default() -> Self {
        Self { bus_unit: BUS_UNIT.into(), management_unit: MANAGEMENT_UNIT.into(), task_name: TASK_NAME.into() }
    }
}

impl ServiceNames {
    pub fn for_test_label(label: &str) -> Self {
        Self {
            bus_unit: format!("cutex-{label}-agent-bus.service"),
            management_unit: format!("cutex-{label}-management-api.service"),
            task_name: format!("\\Cutex-{label}\\cutex-supervisor"),
        }
    }

    /// The names a new install gets: the real ones, or (debug builds only)
    /// the drill names of `CUTEX_SERVICE_TEST_NAME`.
    pub fn for_install() -> anyhow::Result<Self> {
        if cfg!(debug_assertions) {
            if let Some(label) = crate::config::env::var_os(TEST_SERVICE_NAME_ENV).filter(|v| !v.is_empty()) {
                let label = label.into_string().map_err(|_| anyhow::anyhow!("invalid service test label"))?;
                ensure!(
                    super::layout::valid_label(&label) && label.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-'),
                    "{TEST_SERVICE_NAME_ENV} must be [A-Za-z0-9-]"
                );
                return Ok(Self::for_test_label(&label));
            }
        }
        Ok(Self::fresh())
    }

    pub(crate) fn fresh() -> Self {
        Self {
            bus_unit: NEW_BUS_UNIT.into(),
            management_unit: NEW_MANAGEMENT_UNIT.into(),
            task_name: NEW_TASK_NAME.into(),
        }
    }

    // Windows records contain only taskName. Unix records contain only the two
    // unit fields. Complete the unused fields from the same family, never from
    // an environment override or a product name inferred from the executable.
    pub fn checked(record: &InstallRecord) -> anyhow::Result<Self> {
        let names = Self::of(record);
        for key in ["busUnit", "managementUnit"] {
            ensure!(record.extra.get(key).is_none_or(Value::is_string), "invalid recorded {key}");
        }
        let mut allowed = vec![Self::default(), Self::fresh()];
        if cfg!(debug_assertions) {
            let tag = names.bus_unit.strip_prefix("cutex-").and_then(|v| v.strip_suffix("-agent-bus.service")).or_else(
                || names.task_name.strip_prefix(r"\Cutex-").and_then(|v| v.strip_suffix(r"\cutex-supervisor")),
            );
            if let Some(tag) = tag
                .filter(|v| super::layout::valid_label(v) && v.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-'))
            {
                allowed.push(Self::for_test_label(tag));
            }
        }
        let family = allowed.into_iter().find(|candidate| {
            let unix = record.os != "windows"
                || record.extra.contains_key("busUnit")
                || record.extra.contains_key("managementUnit");
            (!unix || (candidate.bus_unit == names.bus_unit && candidate.management_unit == names.management_unit))
                && ((record.os != "windows" && record.task_name.is_none()) || candidate.task_name == names.task_name)
        });
        family.context("unrecognized or mixed service names in install record")
    }

    pub fn for_layout(layout: &Layout) -> anyhow::Result<Self> {
        match std::fs::symlink_metadata(layout.install_record_path()) {
            Ok(meta) => {
                ensure!(meta.is_file(), "invalid or linked install record");
                Self::checked(&layout.read_install()?)
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Self::for_install(),
            Err(error) => Err(error.into()),
        }
    }

    /// The names an existing install recorded (older records: the real ones).
    pub fn of(record: &InstallRecord) -> Self {
        let defaults = Self::default();
        let field = |key: &str, default: String| {
            record.extra.get(key).and_then(serde_json::Value::as_str).map(str::to_string).unwrap_or(default)
        };
        Self {
            bus_unit: field("busUnit", defaults.bus_unit),
            management_unit: field("managementUnit", defaults.management_unit),
            task_name: record.task_name.clone().unwrap_or(defaults.task_name),
        }
    }
}

/// Runs external commands (systemctl / schtasks); a fake in tests.
pub trait Exec {
    fn run(&self, program: &str, args: &[String]) -> anyhow::Result<String>;
}

pub struct RealExec;

impl Exec for RealExec {
    fn run(&self, program: &str, args: &[String]) -> anyhow::Result<String> {
        let output = checked_operation!(ProcessStart, std::process::Command::new(program)
            .args(args)
            .stdin(std::process::Stdio::null())
            .output())
            .with_context(|| format!("cannot run {program}"))?;
        ensure!(
            output.status.success(),
            "{program} {} failed: {}",
            args.join(" "),
            String::from_utf8_lossy(&output.stderr).trim()
        );
        Ok(String::from_utf8_lossy(&output.stdout).into_owned())
    }
}

fn args(list: &[&str]) -> Vec<String> {
    list.iter().map(|s| s.to_string()).collect()
}

/// systemd quoting for ExecStart / Environment values.
pub(crate) fn systemd_quote(value: &str) -> String {
    if value.chars().all(|c| c.is_ascii_alphanumeric() || "/._-+=:@".contains(c)) {
        value.to_string()
    } else {
        format!("\"{}\"", value.replace('\\', "\\\\").replace('"', "\\\"").replace('%', "%%"))
    }
}

/// `Environment=` lines every unit carries: the service manager, the
/// install base and `CUTEX_HOME`: an independent instance's directory, or empty
/// for the default instance ([`InstallOptions::unit_home`]).
fn unit_environment(base: &Path, cutex_home: Option<&Path>) -> String {
    let mut lines = vec![
        format!("{}={}", super::service_manager::SERVICE_MANAGER_ENV, super::service_manager::SYSTEMD),
        format!("{}={}", super::layout::INSTALL_BASE_ENV, base.display()),
    ];
    // An empty value (the default home) overrides a CUTEX_HOME of the manager's environment.
    if let Some(home) = cutex_home {
        lines.push(format!("{}={}", crate::config::instance::HOME_ENV, home.display()));
    }
    let primary: Vec<_> = lines.iter().map(|line| line.replacen("CUTEX_", "TETHYS_UNE_", 1)).collect();
    lines.iter().chain(&primary).map(|line| format!("Environment={}\n", systemd_quote(line))).collect()
}

pub fn bus_unit(base: &Path) -> String {
    bus_unit_with(base, None)
}

pub fn bus_unit_with(base: &Path, cutex_home: Option<&Path>) -> String {
    bus_unit_for(base, cutex_home, CUTEX_EXE)
}

fn bus_unit_for(base: &Path, cutex_home: Option<&Path>, main: &str) -> String {
    let exe = base.join("current").join(main);
    format!(
        "{UNIT_MARKER}\n[Unit]\nDescription=cutex Agent Bus\n\n[Service]\nType=simple\n\
         {}ExecStart={} agent serve\nRestart=on-failure\nRestartSec=3\n\
         {BUS_KEEP_CHILDREN}\n\
         [Install]\nWantedBy=default.target\n",
        unit_environment(base, cutex_home),
        systemd_quote(&exe.display().to_string()),
    )
}

/// The bus unit's `[Service]` lines that keep the agent runtimes the bus
/// started (Claude adapters, Codex app-servers and their tools live in its
/// cgroup) alive across a stop: without them `systemctl --user stop` kills
/// every one (found on a Linux managed install, 2026-10-22).
pub(super) const BUS_KEEP_CHILDREN: &str = "# Agent runtimes the Agent Bus started live in its cgroup and must\n\
# survive its restart (reload upgrades re-adopt them).\nKillMode=process\nTimeoutStopSec=30\n";

/// Migration of a bus unit written before r248 (no `KillMode`): when `unit`
/// in `unit_dir` carries the `cutex service install` marker and sets no
/// `KillMode`, [`BUS_KEEP_CHILDREN`] is inserted at the end of its
/// `[Service]` section (atomic write; nothing else changes). Returns whether
/// the file changed (the caller then runs `systemctl --user daemon-reload`).
/// A unit without the marker (the owner's own) or with any `KillMode` is
/// left alone; a missing file is not an error.
pub fn keep_bus_children(unit_dir: &Path, unit: &str) -> anyhow::Result<bool> {
    let path = unit_dir.join(unit);
    let text = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error).with_context(|| format!("reading {}", path.display())),
    };
    if !text.starts_with(UNIT_MARKER) || text.lines().any(|line| line.trim_start().starts_with("KillMode=")) {
        return Ok(false);
    }
    let Some(service) = text.find("\n[Service]\n") else { return Ok(false) };
    let end = text[service + 1..].find("\n[").map(|i| service + 1 + i + 1).unwrap_or(text.len());
    let mut patched = text[..end].to_string();
    if !patched.ends_with('\n') {
        patched.push('\n');
    }
    // Keep the blank line that separated the sections.
    let blank = patched.ends_with("\n\n");
    if blank {
        patched.pop();
    }
    patched.push_str(BUS_KEEP_CHILDREN);
    if blank {
        patched.push('\n');
    }
    patched.push_str(&text[end..]);
    crate::config::atomic::write_private_bytes_atomic(&path, patched.as_bytes())?;
    Ok(true)
}

pub fn management_unit(base: &Path) -> String {
    management_unit_with(base, BUS_UNIT, None)
}

pub fn management_unit_with(base: &Path, bus: &str, cutex_home: Option<&Path>) -> String {
    management_unit_for(base, bus, cutex_home, CUTEX_EXE)
}

fn management_unit_for(base: &Path, bus: &str, cutex_home: Option<&Path>, main: &str) -> String {
    let exe = base.join("current").join(main);
    format!(
        "{UNIT_MARKER}\n[Unit]\nDescription=cutex Management API\nWants={bus}\nAfter={bus}\n\n[Service]\nType=simple\n\
         {}ExecStart={} management serve\nRestart=on-failure\nRestartSec=3\n\
         # Native app-servers are children of the Management API and must\n\
         # survive its restart (reload upgrades re-adopt them).\nKillMode=process\nTimeoutStopSec=30\n\n\
         [Install]\nWantedBy=default.target\n",
        unit_environment(base, cutex_home),
        systemd_quote(&exe.display().to_string()),
    )
}

/// Unit generation, repair and ownership checks must agree on the instance.
/// Only an existing, physically confirmed default can replace a nonempty
/// selector with an empty HOME. Keep independent paths byte-for-byte.
pub(super) fn instance_home(explicit: Option<&Path>) -> anyhow::Result<PathBuf> {
    use crate::config::{env, identity as roots, instance, paths};

    let home = env::pair_os(instance::HOME_ENV);
    let raw = explicit.or_else(|| home.iter().flatten().next().map(Path::new))
        .unwrap_or_else(|| Path::new(""));
    if cfg!(windows) || raw.as_os_str().is_empty() {
        return Ok(raw.to_owned());
    }
    ensure!(raw.to_str().is_some_and(|s| !s.chars().any(char::is_control)), "invalid service home");
    // Probe just the data selection. The installation and service identities
    // are separately verified by the caller, including during a pending swap.
    let facts = roots::probe(&roots::Request {
        user_home: paths::home_dir().context("missing OS user home")?,
        intent: roots::Intent::Install,
        home: home.clone(),
        base: [None, None],
        explicit_home: explicit.map(Path::to_owned),
        explicit_base: None,
        expected_instance: None,
        run_id: None,
    })?;
    ensure!(facts.blocked.is_none(), "conflicting service home");
    if facts.scope == roots::Scope::Default {
        let data = facts.data.context("missing default service home")?;
        ensure!(roots::Root::open(raw)? == data, "different default service home");
        return Ok(PathBuf::new());
    }
    Ok(raw.to_owned())
}

fn xml_escape(value: &str) -> String {
    value.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;").replace('"', "&quot;").replace('\'', "&apos;")
}

/// Task Scheduler definition (UTF-16 when written; `schtasks /Create /XML`).
/// `user` = `DOMAIN\name` of the installing user: a logon trigger limited to
/// that user and an interactive token need no administrator rights.
pub fn task_xml(base: &Path, user: &str) -> String {
    let exe = base.join("bin").join(CUTEX_EXE);
    format!(
        r#"<?xml version="1.0" encoding="UTF-16"?>
<Task version="1.2" xmlns="http://schemas.microsoft.com/windows/2004/02/mit/task">
  <RegistrationInfo>
    <Description>cutex supervisor: keeps the cutex Agent Bus and Management API running ({marker})</Description>
  </RegistrationInfo>
  <Triggers>
    <LogonTrigger>
      <Enabled>true</Enabled>
      <UserId>{user}</UserId>
    </LogonTrigger>
  </Triggers>
  <Principals>
    <Principal id="Author">
      <UserId>{user}</UserId>
      <LogonType>InteractiveToken</LogonType>
      <RunLevel>LeastPrivilege</RunLevel>
    </Principal>
  </Principals>
  <Settings>
    <MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy>
    <DisallowStartIfOnBatteries>false</DisallowStartIfOnBatteries>
    <StopIfGoingOnBatteries>false</StopIfGoingOnBatteries>
    <AllowHardTerminate>true</AllowHardTerminate>
    <StartWhenAvailable>true</StartWhenAvailable>
    <RunOnlyIfNetworkAvailable>false</RunOnlyIfNetworkAvailable>
    <IdleSettings>
      <StopOnIdleEnd>false</StopOnIdleEnd>
      <RestartOnIdle>false</RestartOnIdle>
    </IdleSettings>
    <AllowStartOnDemand>true</AllowStartOnDemand>
    <Enabled>true</Enabled>
    <Hidden>false</Hidden>
    <RunOnlyIfIdle>false</RunOnlyIfIdle>
    <ExecutionTimeLimit>PT0S</ExecutionTimeLimit>
    <Priority>5</Priority>
    <RestartOnFailure>
      <Interval>PT1M</Interval>
      <Count>999</Count>
    </RestartOnFailure>
  </Settings>
  <Actions Context="Author">
    <Exec>
      <Command>{exe}</Command>
      <Arguments>service run</Arguments>
      <WorkingDirectory>{base}</WorkingDirectory>
    </Exec>
  </Actions>
</Task>
"#,
        marker = xml_escape(UNIT_MARKER),
        user = xml_escape(user),
        exe = xml_escape(&exe.display().to_string()),
        base = xml_escape(&base.display().to_string()),
    )
}

#[cfg(all(test,target_os="linux"))]
fn utf16_with_bom(text: &str) -> Vec<u8> {
    let mut bytes = vec![0xFF, 0xFE];
    for unit in text.encode_utf16() {
        bytes.extend_from_slice(&unit.to_le_bytes());
    }
    bytes
}

/// Default systemd user unit directory.
pub fn default_unit_dir() -> Option<PathBuf> {
    let test = crate::config::env::var_os("CUTEX_TEST_PRIVATE_HOME").is_some();
    if !test {
        if let Some(config) = std::env::var_os("XDG_CONFIG_HOME").filter(|v| !v.is_empty()).map(PathBuf::from) {
            if config.is_absolute() {
                return Some(config.join("systemd/user"));
            }
        }
    }
    crate::config::paths::home_dir().map(|home| home.join(".config/systemd/user"))
}

#[derive(Clone, Debug)]
pub struct InstallOptions {
    pub base: PathBuf,
    /// Linux: where units go; `None` = the default user unit dir (then the
    /// units are enabled and started unless `no_start`).
    pub unit_dir: Option<PathBuf>,
    pub channel: String,
    pub no_start: bool,
    pub dry_run: bool,
    /// Retained for CLI compatibility. Never grants ownership of foreign services.
    pub force: bool,
    /// Directory holding the release's main executable and MCP facade
    /// (default: the running executable's directory).
    pub source_dir: PathBuf,
    /// Release label for that build.
    pub release: String,
    /// Unit / task names ([`ServiceNames::for_install`]).
    pub names: ServiceNames,
    /// The `CUTEX_HOME` the units set (systemd / launchd). `None`: this process's
    /// `CUTEX_HOME` if any ([`instance_home`]), else the default instance. An empty
    /// path is the default instance.
    pub cutex_home: Option<PathBuf>,
}

/// The label a build installs as: `r240`, else `dev-<commit7>`, else `dev`.
pub fn build_release_label() -> String {
    match (crate::build_info::RELEASE, crate::build_info::COMMIT) {
        (Some(release), _) if super::layout::valid_label(release) => release.to_string(),
        (_, Some(commit)) => format!("dev-{}", &commit[..commit.len().min(7)]),
        _ => "dev".into(),
    }
}

fn runtime_host_present() -> bool {
    std::env::var_os("LOCALAPPDATA")
        .map(|d| PathBuf::from(d).join("runtime-host").join("endpoint.json"))
        .is_some_and(|p| p.is_file())
}

#[cfg(all(test,target_os="linux"))]
fn parse_whoami_sid(output: &str) -> Option<String> {
    let line = output.lines().find(|line| !line.trim().is_empty())?;
    let sid = line.rsplit(',').next()?.trim().trim_matches('"');
    (sid.starts_with("S-1-") && sid.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')).then(|| sid.to_string())
}

impl InstallOptions {
    /// The `CUTEX_HOME` the units carry ([`InstallOptions::cutex_home`]). None
    /// means the selection failed validation. A valid unit always sets the key:
    /// empty for the default instance, so a `CUTEX_HOME` from the service manager's
    /// environment (systemd environment.d, `launchctl setenv`) cannot point the
    /// services at another home, also after a later `cutex service install`. Not the
    /// absolute default path: under another spelling of HOME the services would read
    /// it as an independent instance, which refuses the default ports.
    pub fn unit_home(&self) -> Option<PathBuf> {
        instance_home(self.cutex_home.as_deref()).ok()
    }
}

/// Plan (and unless `dry_run`, perform) an install. Returns the actions.
pub fn install(options: &InstallOptions, exec: &dyn Exec) -> anyhow::Result<Vec<String>> {
    install_with_id(options,exec,None)
}

pub fn install_with_id(
    options: &InstallOptions,
    exec: &dyn Exec,
    install_id: Option<&str>,
) -> anyhow::Result<Vec<String>> {
    install_with_payload(options, exec, install_id, None)
}

/// The CLI's manual/source installation, separate from signed bootstrap.
pub fn install_manual(options: &InstallOptions, exec: &dyn Exec) -> anyhow::Result<Vec<String>> {
    install_inner(options, exec, None, None, true)
}

pub(super) fn install_with_payload(
    options: &InstallOptions,
    exec: &dyn Exec,
    install_id: Option<&str>,
    payload: Option<&super::bootstrap::VerifiedPayload<'_>>,
) -> anyhow::Result<Vec<String>> {
    install_inner(options, exec, install_id, payload, false)
}

fn install_inner(
    options: &InstallOptions,
    exec: &dyn Exec,
    install_id: Option<&str>,
    payload: Option<&super::bootstrap::VerifiedPayload<'_>>,
    manual: bool,
) -> anyhow::Result<Vec<String>> {
    let pair = super::program_pair::ProgramPair::for_release(&options.release)?;
    let main = pair.main_name();
    let renamed = main != CUTEX_EXE;
    let verified = if renamed {
        let verified =
            payload.context("a renamed installation requires a verified bootstrap archive")?;
        ensure!(
            cfg!(any(windows, target_os = "linux")),
            "unsupported bootstrap platform"
        );
        verified.verify(&options.source_dir, &options.release)?;
        Some(verified)
    } else {
        None
    };
    let channel = crate::build_info::normalize_channel(&options.channel)
        .with_context(|| format!("unknown channel `{}` (release or main)", options.channel))?;
    let layout = Layout::at(&options.base);
    ensure!(options.base.is_absolute(), "install base must be absolute");
    let exe = options.source_dir.join(main);
    let facade = options.source_dir.join(pair.facade_name());
    ensure!(exe.is_file(), "{} not found", exe.display());
    ensure!(facade.is_file(), "{} not found (cutex-mcp must be next to cutex)", facade.display());
    let release_dir = layout.release_dir(&options.release);
    let mut actions = Vec::new();
    let same_dir = options.source_dir.canonicalize().ok() == release_dir.canonicalize().ok();
    if !same_dir {
        actions.push(format!("copy {} and {} to {}", exe.display(), facade.display(), release_dir.display()));
    }
    let linux = cfg!(target_os = "linux");
    let windows = cfg!(windows);
    let macos = cfg!(target_os = "macos");
    ensure!(linux || windows || macos, "cutex service install supports Linux, macOS and Windows");
    ensure!(
        options.base.to_str().is_some_and(|s| !s.chars().any(char::is_control))
            && !options.base.components().any(|c| c == std::path::Component::ParentDir),
        "invalid service install path"
    );
    let unit_home = instance_home(options.cutex_home.as_deref())?;
    ensure!(
        unit_home.to_str().is_some_and(|s| !s.chars().any(char::is_control))
            && (unit_home.as_os_str().is_empty() || unit_home.is_absolute()),
        "invalid service home"
    );
    if let Some(id) = install_id {
        ensure!(!id.trim().is_empty() && !id.chars().any(char::is_control), "invalid install ID");
    }
    if let Some(mut record) = identity::read_record(&layout)? {
        // Repair is never a second upgrade path. Keep the old controller,
        // release, enablement, unit directory, registration and unknown fields.
        let owned = identity::verify(&layout, exec)?;
        if let Some(dir) = &options.unit_dir {
            ensure!(!windows && *dir == identity::recorded_dir(&record)?, "refusing to relocate registered services");
        }
        ensure!(record.active_release == options.release, "use the upgrade runner to change the active release");
        ensure!(unit_home == instance_home(None)?, "refusing to change the service home");
        if let Some(id) = install_id {
            ensure!(record.extra.get("installId").is_none_or(|v| v.as_str() == Some(id)), "different install ID");
            record.extra.insert("installId".into(), json!(id));
        }
        if windows {
            record.task_name = Some(owned.names().task_name.clone());
        } else {
            record.extra.insert("busUnit".into(), json!(owned.names().bus_unit));
            record.extra.insert("managementUnit".into(), json!(owned.names().management_unit));
        }
        identity::recheck(&owned, exec)?;
        if !options.dry_run && record != layout.read_install()? {
            layout.write_install(&record)?;
        }
        return Ok(vec!["retain existing managed services and their startup settings".into()]);
    }
    let names = &options.names;
    let default_units = options.unit_dir.is_none();
    if default_units || windows {
        ensure!(*names == ServiceNames::for_install()?, "unexpected fresh service names");
    } else {
        let tag = names.bus_unit.strip_prefix("cutex-").and_then(|s| s.strip_suffix("-agent-bus.service"));
        ensure!(
            *names == ServiceNames::default()
                || *names == ServiceNames::fresh()
                || (cfg!(debug_assertions)
                    && tag.is_some_and(|tag| super::layout::valid_label(tag)
                        && tag.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-')
                        && *names == ServiceNames::for_test_label(tag))),
            "unexpected staging service names"
        );
    }
    let (bus_name, management_name, task_name) = (&names.bus_unit, &names.management_unit, &names.task_name);
    let unit_dir = match &options.unit_dir {
        Some(dir) => {
            ensure!(
                dir.is_absolute()
                    && !dir.components().any(|c| c == std::path::Component::ParentDir)
                    && *dir != identity::default_dir()?,
                "staging must use a separate absolute directory"
            );
            dir.clone()
        }
        None if windows => PathBuf::new(),
        None => identity::default_dir()?,
    };
    if !windows {
        identity::check_vacant(&unit_dir, names, default_units, exec)?;
    }
    // macOS: launchd agents named after the units (`super::launchd`).
    let (bus_label, management_label) =
        (super::launchd::label_for_unit(bus_name), super::launchd::label_for_unit(management_name));
    let (bus_plist, management_plist) = (
        unit_dir.join(super::launchd::plist_file_name(&bus_label)),
        unit_dir.join(super::launchd::plist_file_name(&management_label)),
    );
    let uid = super::launchd::current_uid();
    if linux {
        actions.push(format!("point {} at releases/{}", layout.current_link().display(), options.release));
        actions.push(format!(
            "write {} and {}",
            unit_dir.join(bus_name).display(),
            unit_dir.join(management_name).display()
        ));
        if default_units && !options.no_start {
            actions.push("systemctl --user daemon-reload".into());
            actions.push(format!("systemctl --user enable --now {bus_name} {management_name}"));
        }
    }
    if macos {
        actions.push(format!("point {} at releases/{}", layout.current_link().display(), options.release));
        actions.push(format!("write {} and {}", bus_plist.display(), management_plist.display()));
        if default_units && !options.no_start {
            actions.push(format!(
                "launchctl bootstrap {} {} {}",
                super::launchd::domain(uid),
                bus_plist.display(),
                management_plist.display()
            ));
        }
    }
    if windows {
        ensure!(!runtime_host_present(), "private runtime-host already installed");
        #[cfg(windows)]
        super::supervisor::task::preflight(&layout, task_name, exec)?;
        actions.push(format!(
            "copy {main} and {} to {}",
            pair.facade_name(),
            layout.bin_dir().display()
        ));
        actions.push(format!("stage disabled logon task {task_name}"));
        if !options.no_start {
            actions.push(format!("enable and start logon task {task_name}"));
        }
    }
    actions.push(format!("write {}", layout.install_record_path().display()));
    if options.dry_run {
        return Ok(actions);
    }

    // Publish identity before staging or enabling services. Repair, signed
    // bootstrap and dry runs never take this first-use path.
    if manual {
        super::identity::manual_install(&options.base, exec)?;
    }
    // Perform.
    if !same_dir {
        identity::create_service_dir(&release_dir)?;
        super::layout::copy_file_atomic(&exe, &release_dir.join(main))?;
        super::layout::copy_file_atomic(&facade, &release_dir.join(pair.facade_name()))?;
        for extra in [super::stage::MANIFEST_FILE, "manifest.json.minisig", "release-receipt.json"] {
            let source = options.source_dir.join(extra);
            if source.is_file() {
                super::layout::copy_file_atomic(&source, &release_dir.join(extra))?;
            }
        }
    }
    if let Some(verified) = verified {
        // A service-install receipt alone cannot authorize the new layout.
        // Bind both copied files to the verified manifest and archive before activation.
        verified.record(&layout, &options.release)?;
    } else {
        // The release file record (integrity.rs): rollback / runner starts of
        // this release check its executable against it.
        let manifest_bytes = std::fs::read(release_dir.join(super::stage::MANIFEST_FILE)).ok();
        super::integrity::record(
            &layout,
            &options.release,
            super::integrity::SOURCE_SERVICE_INSTALL,
            super::integrity::file_hashes(&layout, &options.release)?,
            manifest_bytes.as_deref(),
            None,
        )?;
    }
    ensure!(identity::read_record(&layout)?.is_none(), "installation claimed while staging");
    if !windows {
        identity::check_vacant(&unit_dir, names, default_units, exec)?;
    }
    if linux {
        #[cfg(unix)]
        super::layout::point_current(&layout, &options.release)?;
        identity::create_service_dir(&unit_dir)?;
        identity::publish_new(
            &unit_dir.join(bus_name),
            &bus_unit_for(&options.base, Some(&unit_home), main),
        )?;
        identity::publish_new(
            &unit_dir.join(management_name),
            &management_unit_for(&options.base, bus_name, Some(&unit_home), main),
        )?;
    }
    if macos {
        #[cfg(unix)]
        super::layout::point_current(&layout, &options.release)?;
        identity::create_service_dir(&unit_dir)?;
        identity::create_service_dir(&options.base.join("logs"))?;
        identity::publish_new(&bus_plist, &super::launchd::bus_agent(&options.base, names, Some(&unit_home)).plist())?;
        identity::publish_new(
            &management_plist,
            &super::launchd::management_agent(&options.base, names, Some(&unit_home)).plist(),
        )?;
    }
    if windows {
        let bin = layout.bin_dir();
        if renamed {
            // Fresh bootstrap only. Never replace an unrelated command or follow a bin junction.
            std::fs::create_dir(&bin)?;
        }
        for name in pair.names() {
            super::layout::copy_file_atomic(&release_dir.join(name), &bin.join(name))?;
        }
        if renamed {
            // Task Scheduler's stable command must be the same file as the active main.
            std::fs::hard_link(bin.join(main), bin.join(CUTEX_EXE))?;
        }
    }
    let record = InstallRecord {
        schema: INSTALL_SCHEMA.into(),
        os: std::env::consts::OS.into(),
        service_manager: if linux {
            super::service_manager::SYSTEMD
        } else if macos {
            super::service_manager::LAUNCHD
        } else {
            super::service_manager::SUPERVISOR
        }
        .into(),
        channel: channel.into(),
        created_at: chrono::Utc::now().to_rfc3339(),
        active_release: options.release.clone(),
        previous_release: None,
        unit_dir: (linux || macos).then(|| unit_dir.display().to_string()),
        task_name: windows.then(|| task_name.clone()),
        extra: {
            let mut extra = serde_json::Map::new();
            if let Some(id) = install_id {
                extra.insert("installId".into(), json!(id));
            }
            if linux || macos {
                extra.insert("busUnit".into(), json!(bus_name));
                extra.insert("managementUnit".into(), json!(management_name));
            }
            extra
        },
    };
    layout.write_install(&record)?;
    if linux && default_units && !options.no_start {
        exec.run("systemctl", &args(&["--user", "daemon-reload"]))?;
        let owned = identity::verify(&layout, exec)?;
        identity::recheck(&owned, exec)?;
        exec.run("systemctl", &args(&["--user", "enable", "--now", bus_name, management_name]))?;
    }
    if macos && default_units && !options.no_start {
        identity::start_fresh(&layout,exec)?;
    }
    #[cfg(windows)]
    super::supervisor::task::install(&layout, task_name, options.no_start, exec)?;
    Ok(actions)
}

/// Linger hint (Linux): services stop at logout without it.
pub fn linger_hint(exec: &dyn Exec) -> Option<String> {
    if !cfg!(target_os = "linux") {
        return None;
    }
    let user = std::env::var("USER").ok()?;
    let out = exec.run("loginctl", &["show-user".into(), user.clone(), "-p".into(), "Linger".into()]).ok()?;
    (!out.contains("Linger=yes")).then(|| format!("run `loginctl enable-linger {user}` to keep cutex running after you log out"))
}

/// Remove the units / task this install wrote (never data: releases,
/// natives, state and ~/.cutex stay). The install record is renamed.
pub fn uninstall(layout: &Layout, dry_run: bool, exec: &dyn Exec) -> anyhow::Result<Vec<String>> {
    let owned = identity::verify(layout, exec)?;
    let record = layout.read_install()?;
    let mut actions = Vec::new();
    if record.os == "linux" || record.os == "macos" {
        let dir = identity::recorded_dir(&record)?;
        if dir == identity::default_dir()? {
            if record.os == "linux" {
                identity::recheck(&owned, exec)?;
                actions.extend(crate::components::job_service::uninstall_unit(exec, dry_run)?);
                actions.push(format!(
                    "systemctl --user disable --now {} {}",
                    owned.names().management_unit,
                    owned.names().bus_unit
                ));
            } else {
                actions.push("bootout verified launchd agents".into());
            }
        }
        for unit in [&owned.names().management_unit, &owned.names().bus_unit] {
            actions.push(format!("remove {}", identity::path_for(&dir, unit).display()));
        }
        if !dry_run {
            identity::remove_unix(&owned, exec)?;
        }
    } else {
        actions.push(format!("disable and remove supervisor task {}", owned.names().task_name));
        #[cfg(windows)]
        {
            identity::recheck(&owned, exec)?;
            super::supervisor::task::uninstall(layout, &owned.names().task_name, dry_run, exec)?;
        }
    }
    let aside = layout.base.join(format!("install.json.uninstalled-{}", chrono::Utc::now().format("%Y%m%dT%H%M%SZ")));
    actions.push(format!("rename install.json to {}", aside.display()));
    if !dry_run {
        ensure!(layout.read_install()? == record, "installation changed during withdrawal");
        std::fs::rename(layout.install_record_path(), aside)?;
    }
    Ok(actions)
}

/// `cutex service status` (and `/v2/upgrade` `service`).
pub fn status(layout: &Layout, exec: &dyn Exec) -> Value {
    let record = layout.read_install().ok();
    let mut value = json!({
        "base": layout.base.display().to_string(),
        "managed": record.is_some(),
        "install": record,
        "activeRelease": layout.active_release().ok(),
        "releases": layout.installed_releases(),
    });
    let Some(record) = record else { return value };
    let Ok(names) = ServiceNames::checked(&record) else {
        value["serviceError"] = json!("invalid recorded service names");
        return value;
    };
    // The notification worker runs inside the Management API of a managed
    // install (no unit / child of its own): report its heartbeat.
    value["notificationWorker"] = match crate::notify::outbound::status() {
        Ok(outbound) => json!({
            "embeddedInManagement": true,
            "running": outbound["running"],
            "heartbeat": outbound["heartbeat"],
            "webhookEnabled": outbound["config"]["enabled"],
            "counts": outbound["counts"],
            "lastError": outbound["lastError"],
        }),
        Err(error) => json!({"embeddedInManagement": true, "error": format!("{error:#}")}),
    };
    if record.service_manager == super::service_manager::SYSTEMD {
        let mut units = serde_json::Map::new();
        for unit in [&names.bus_unit, &names.management_unit] {
            let show = exec
                .run("systemctl", &args(&["--user", "show", unit, "--property=LoadState,ActiveState,SubState,MainPID", "--no-pager"]))
                .unwrap_or_default();
            let mut fields = serde_json::Map::new();
            for line in show.lines() {
                if let Some((k, v)) = line.split_once('=') {
                    fields.insert(k.to_string(), json!(v));
                }
            }
            units.insert(unit.clone(), Value::Object(fields));
        }
        value["units"] = Value::Object(units);
    } else if record.service_manager == super::service_manager::LAUNCHD {
        let uid = super::launchd::current_uid();
        let mut agents = serde_json::Map::new();
        for unit in [&names.bus_unit, &names.management_unit] {
            let label = super::launchd::label_for_unit(unit);
            let fields = match exec.run("launchctl", &super::launchd::print_args(uid, &label)) {
                Ok(text) => super::launchd::parse_print(&text),
                Err(_) => serde_json::Map::from_iter([("state".to_string(), json!("not loaded"))]),
            };
            agents.insert(label, Value::Object(fields));
        }
        value["launchdAgents"] = Value::Object(agents);
    } else {
        value["supervisor"] = json!({
            "running": super::supervisor::running(layout),
            "status": super::supervisor::read_status(layout),
        });
    }
    value
}

// ------------------------------------------------------- runner control

/// What the upgrade runner needs from the service manager.
pub trait ServiceControl {
    fn stop_all(&self) -> anyhow::Result<()>;
    fn start_all(&self) -> anyhow::Result<()>;
}

/// Controls the units the install record names (never the real unit names
/// of another install on the same machine).
pub struct SystemdControl<'a> {
    pub exec: &'a dyn Exec,
    pub names: ServiceNames,
    /// Where the units are (install record `unitDir`, else the default user
    /// unit dir): an old bus unit there is patched before a stop
    /// ([`keep_bus_children`]). None: not checked.
    pub unit_dir: Option<PathBuf>,
}

impl ServiceControl for SystemdControl<'_> {
    fn stop_all(&self) -> anyhow::Result<()> {
        // A bus unit written before r248 would kill the runtimes in its cgroup
        // on this stop: patch it first so this very stop keeps them.
        if let Some(dir) = &self.unit_dir {
            if keep_bus_children(dir, &self.names.bus_unit)? {
                self.exec.run("systemctl", &args(&["--user", "daemon-reload"]))?;
            }
        }
        // Management first (it talks to the bus), then the bus.
        self.exec.run("systemctl", &args(&["--user", "stop", &self.names.management_unit]))?;
        self.exec.run("systemctl", &args(&["--user", "stop", &self.names.bus_unit]))?;
        Ok(())
    }
    fn start_all(&self) -> anyhow::Result<()> {
        self.exec.run("systemctl", &args(&["--user", "start", &self.names.bus_unit]))?;
        self.exec.run("systemctl", &args(&["--user", "start", &self.names.management_unit]))?;
        Ok(())
    }
}

pub struct SupervisorControl<'a> {
    pub layout: &'a Layout,
    pub timeout: Duration,
    /// The task the install registered (`install.json` `taskName`).
    pub task_name: String,
}

impl ServiceControl for SupervisorControl<'_> {
    fn stop_all(&self) -> anyhow::Result<()> {
        #[cfg(windows)]
        return super::supervisor::task::stop_for_upgrade(self.layout, &self.task_name, &RealExec, self.timeout);
        #[cfg(not(windows))]
        anyhow::bail!("Windows supervisor unavailable on this platform")
    }
    fn start_all(&self) -> anyhow::Result<()> {
        #[cfg(not(windows))]
        anyhow::bail!("Windows supervisor unavailable on this platform");
        #[cfg(windows)]
        {
            use super::supervisor::{self, task};
            // Restore login authorization even when the old supervisor still
            // holds its lock. An originally offline group stays offline.
            if !task::start_for_upgrade(self.layout, &self.task_name, &RealExec)? {
                return Ok(());
            }
            let deadline = std::time::Instant::now() + Duration::from_secs(30);
            while !supervisor::running_checked(self.layout)? {
                ensure!(std::time::Instant::now() < deadline, "the cutex supervisor did not start");
                std::thread::sleep(Duration::from_millis(200));
            }
            task::verify_live(self.layout)?;
            let seq = supervisor::request(self.layout, supervisor::Desired::Running, "upgrade")?;
            supervisor::wait_ack(self.layout, seq, self.timeout)?;
            Ok(())
        }
    }
}

#[cfg(test)]
pub(crate) mod fake {
    use super::*;
    use std::sync::Mutex;

    #[derive(Default)]
    pub struct FakeExec {
        pub calls: Mutex<Vec<String>>,
        pub fail: Mutex<Option<String>>,
    }

    impl Exec for FakeExec {
        fn run(&self, program: &str, args: &[String]) -> anyhow::Result<String> {
            let line = format!("{program} {}", args.join(" "));
            self.calls.lock().unwrap().push(line.clone());
            if let Some(fail) = self.fail.lock().unwrap().as_ref() {
                if line.contains(fail.as_str()) {
                    anyhow::bail!("fake failure: {line}");
                }
            }
            if line.contains("show") && line.contains("Linger") {
                return Ok("Linger=no\n".into());
            }
            Ok("ActiveState=active\nMainPID=42\n".into())
        }
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::fake::FakeExec;
    use super::*;

    fn temp(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("cutex-service-{tag}-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn build_dir() -> PathBuf {
        let dir = temp("build");
        std::fs::write(dir.join(CUTEX_EXE), b"#!/bin/sh\n").unwrap();
        std::fs::write(dir.join(FACADE_EXE), b"facade").unwrap();
        dir
    }

    fn options(base: &Path, unit_dir: Option<PathBuf>, source: &Path) -> InstallOptions {
        InstallOptions {
            base: base.to_path_buf(),
            unit_dir,
            channel: "release".into(),
            no_start: false,
            dry_run: false,
            force: false,
            source_dir: source.to_path_buf(),
            release: "r240".into(),
            names: ServiceNames::default(),
            cutex_home: None,
        }
    }

    #[test]
    fn service_names_are_record_first_and_complete() {
        let mut record: InstallRecord = serde_json::from_value(json!({
            "schema": INSTALL_SCHEMA, "os":"linux", "serviceManager":"systemd",
            "channel":"release", "activeRelease":"r1", "createdAt":"then"
        })).unwrap();
        let layout = Layout::at(temp("names"));
        let old = ServiceNames::default();
        let fresh = ServiceNames::fresh();
        assert_eq!(fresh.task_name, r"\TethysUNE\tethys-une-supervisor");
        assert_eq!(ServiceNames::for_layout(&layout).unwrap(), fresh);
        layout.write_install(&record).unwrap();
        assert_eq!(ServiceNames::for_layout(&layout).unwrap(), old);
        record.extra.insert("busUnit".into(), json!(NEW_BUS_UNIT));
        assert!(ServiceNames::checked(&record).is_err());
        record.extra.insert("managementUnit".into(), json!(NEW_MANAGEMENT_UNIT));
        assert_eq!(ServiceNames::checked(&record).unwrap(), fresh);
        for bad in [json!(null), json!("--all"), json!("../foreign.service"), json!(BUS_UNIT)] {
            record.extra.insert("busUnit".into(), bad);
            assert!(ServiceNames::checked(&record).is_err());
        }
        record.extra.clear();
        record.os = "windows".into();
        record.service_manager = super::super::service_manager::SUPERVISOR.into();
        assert_eq!(ServiceNames::checked(&record).unwrap(), old);
        record.task_name = Some(NEW_TASK_NAME.into());
        assert_eq!(ServiceNames::checked(&record).unwrap(), fresh);
        record.task_name = Some(NEW_TASK_NAME.replacen(r"\TethysUNE\", r"\Elsewhere\", 1));
        assert!(ServiceNames::checked(&record).is_err());
        std::fs::write(layout.install_record_path(), b"broken").unwrap();
        assert!(ServiceNames::for_layout(&layout).is_err());
        std::fs::remove_dir_all(layout.base).unwrap();
    }

    #[test]
    fn units_quote_paths_and_keep_native_children() {
        let unit = management_unit(Path::new("/home/a b/.local/share/cutex"));
        assert!(unit.starts_with(UNIT_MARKER));
        assert!(unit.contains("ExecStart=\"/home/a b/.local/share/cutex/current/cutex\" management serve"), "{unit}");
        assert!(unit.contains("KillMode=process"));
        assert!(unit.contains("Environment=CUTEX_SERVICE_MANAGER=systemd"));
        assert!(unit.contains("Environment=\"CUTEX_INSTALL_BASE=/home/a b/.local/share/cutex\""));
        assert!(unit.contains("After=cutex-agent-bus.service"));
        let bus = bus_unit(Path::new("/srv/cutex"));
        assert!(bus.contains("ExecStart=/srv/cutex/current/cutex agent serve"));
        // r248: the bus keeps the runtimes it started across a stop too.
        assert!(bus.contains("\nKillMode=process\nTimeoutStopSec=30\n\n[Install]\n"), "{bus}");
    }

    /// The bus unit text `cutex service install` wrote before r248 (0.1.0 - 0.1.5, r247).
    fn old_bus_unit(base: &str) -> String {
        format!(
            "{UNIT_MARKER}\n[Unit]\nDescription=cutex Agent Bus\n\n[Service]\nType=simple\n\
             Environment=CUTEX_SERVICE_MANAGER=systemd\nEnvironment=CUTEX_INSTALL_BASE={base}\n\
             ExecStart={base}/current/cutex agent serve\nRestart=on-failure\nRestartSec=3\n\n\
             [Install]\nWantedBy=default.target\n"
        )
    }

    #[test]
    fn an_old_bus_unit_is_patched_to_keep_its_children_once() {
        let dir = temp("units-migrate");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(BUS_UNIT), old_bus_unit("/srv/cutex")).unwrap();
        assert!(keep_bus_children(&dir, BUS_UNIT).unwrap());
        let patched = std::fs::read_to_string(dir.join(BUS_UNIT)).unwrap();
        // The patch only adds process preservation. Legacy environment stays untouched.
        let mut fresh = bus_unit(Path::new("/srv/cutex")).lines()
            .filter(|line| !line.starts_with("Environment=TETHYS_UNE_"))
            .map(|line|format!("{line}\n")).collect::<String>();
        fresh = fresh.replace("Environment=\"CUTEX_INSTALL_BASE=/srv/cutex\"", "Environment=CUTEX_INSTALL_BASE=/srv/cutex");
        assert_eq!(patched, fresh, "patched:\n{patched}\nfresh:\n{fresh}");
        assert!(!keep_bus_children(&dir, BUS_UNIT).unwrap(), "idempotent");
        // The owner's own unit (no marker) and a unit with any KillMode are never changed.
        let own = "[Service]\nExecStart=/x\n";
        std::fs::write(dir.join("own.service"), own).unwrap();
        assert!(!keep_bus_children(&dir, "own.service").unwrap());
        assert_eq!(std::fs::read_to_string(dir.join("own.service")).unwrap(), own);
        let chosen = old_bus_unit("/srv/cutex").replace("RestartSec=3\n", "RestartSec=3\nKillMode=mixed\n");
        std::fs::write(dir.join("chosen.service"), &chosen).unwrap();
        assert!(!keep_bus_children(&dir, "chosen.service").unwrap());
        assert_eq!(std::fs::read_to_string(dir.join("chosen.service")).unwrap(), chosen);
        assert!(!keep_bus_children(&dir, "missing.service").unwrap());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn systemd_stop_patches_an_old_bus_unit_and_reloads_before_stopping() {
        let dir = temp("units-stop");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(BUS_UNIT), old_bus_unit("/srv/cutex")).unwrap();
        let exec = FakeExec::default();
        let control = SystemdControl { exec: &exec, names: ServiceNames::default(), unit_dir: Some(dir.clone()) };
        control.stop_all().unwrap();
        control.stop_all().unwrap();
        assert_eq!(
            *exec.calls.lock().unwrap(),
            vec![
                "systemctl --user daemon-reload".to_string(),
                format!("systemctl --user stop {MANAGEMENT_UNIT}"),
                format!("systemctl --user stop {BUS_UNIT}"),
                format!("systemctl --user stop {MANAGEMENT_UNIT}"),
                format!("systemctl --user stop {BUS_UNIT}"),
            ]
        );
        assert!(std::fs::read_to_string(dir.join(BUS_UNIT)).unwrap().contains("KillMode=process"));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn whoami_sid_is_parsed() {
        assert_eq!(
            parse_whoami_sid("\"winbox\\pat\",\"S-1-5-21-111-222-333-1001\"\r\n").as_deref(),
            Some("S-1-5-21-111-222-333-1001")
        );
        assert_eq!(parse_whoami_sid("ActiveState=active\n"), None);
        assert_eq!(parse_whoami_sid(""), None);
    }

    #[test]
    fn task_xml_is_per_user_and_escaped() {
        let xml = task_xml(Path::new("C:\\Users\\a&b\\AppData\\Local\\cutex"), "EVA\\a&b");
        assert!(xml.contains("<UserId>EVA\\a&amp;b</UserId>"));
        assert!(xml.contains("<LogonType>InteractiveToken</LogonType>"));
        assert!(xml.contains("<RunLevel>LeastPrivilege</RunLevel>"));
        assert!(xml.contains("<ExecutionTimeLimit>PT0S</ExecutionTimeLimit>"));
        // Normal priority (4-6): the default 7 runs cutex and every agent below normal.
        assert!(xml.contains("<Priority>5</Priority>"));
        assert!(xml.contains("<Arguments>service run</Arguments>"));
        assert!(xml.contains("<Command>") && xml.contains("AppData\\Local\\cutex"));
        let bytes = utf16_with_bom(&xml);
        assert_eq!(&bytes[..2], &[0xFF, 0xFE]);
    }

    #[test]
    fn install_into_a_temp_unit_dir_never_calls_systemctl() {
        let base = temp("base");
        let units = temp("units");
        let source = build_dir();
        let exec = FakeExec::default();
        let dry = install(&InstallOptions { dry_run: true, ..options(&base, Some(units.clone()), &source) }, &exec).unwrap();
        assert!(dry.iter().any(|a| a.contains("write") && a.contains(BUS_UNIT)));
        assert!(!Layout::at(&base).is_managed(), "dry run changes nothing");
        assert!(!units.join(BUS_UNIT).exists());
        install(&options(&base, Some(units.clone()), &source), &exec).unwrap();
        assert!(exec.calls.lock().unwrap().is_empty(), "{:?}", exec.calls.lock().unwrap());
        let layout = Layout::at(&base);
        assert!(layout.is_managed());
        assert_eq!(layout.active_release().unwrap(), "r240");
        assert!(layout.service_executable().is_file());
        let record = layout.read_install().unwrap();
        assert_eq!((record.service_manager.as_str(), record.channel.as_str()), ("systemd", "release"));
        assert!(std::fs::read_to_string(units.join(MANAGEMENT_UNIT)).unwrap().contains(&base.display().to_string()));
        // The default instance: an empty CUTEX_HOME overrides the user manager's environment.
        for unit in [BUS_UNIT, MANAGEMENT_UNIT] {
            let text = std::fs::read_to_string(units.join(unit)).unwrap();
            assert!(text.lines().any(|l| l == "Environment=CUTEX_HOME="), "{text}");
        }
        // Re-install is idempotent.
        install(&options(&base, Some(units.clone()), &source), &exec).unwrap();
        // Status reads the units through systemctl show (fake).
        let status = status(&layout, &exec);
        assert_eq!(status["managed"], true);
        assert_eq!(status["activeRelease"], "r240");
        // Uninstall removes our units, keeps the release.
        uninstall(&layout, false, &exec).unwrap();
        assert!(!units.join(BUS_UNIT).exists());
        assert!(!layout.is_managed());
        assert!(layout.release_executable("r240").is_file());
        for dir in [base, units, source] {
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn install_refuses_foreign_units() {
        let base = temp("base");
        let units = temp("units");
        let source = build_dir();
        std::fs::write(units.join(MANAGEMENT_UNIT), "[Service]\nExecStart=/owner/cutex management serve --port 24270\n").unwrap();
        let error = install(&options(&base, Some(units.clone()), &source), &FakeExec::default()).unwrap_err();
        assert!(error.to_string().contains("not written by"), "{error}");
        assert!(std::fs::read_to_string(units.join(MANAGEMENT_UNIT)).unwrap().contains("/owner/cutex"));
        assert!(!Layout::at(&base).is_managed());
        for dir in [base, units, source] {
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn drill_names_are_recorded_and_controlled() {
        let base = temp("base");
        let units = temp("units");
        let source = build_dir();
        let exec = FakeExec::default();
        let names = ServiceNames::for_test_label("drill");
        install(&InstallOptions { names: names.clone(), ..options(&base, Some(units.clone()), &source) }, &exec).unwrap();
        assert!(!units.join(BUS_UNIT).exists() && !units.join(MANAGEMENT_UNIT).exists());
        let management = std::fs::read_to_string(units.join("cutex-drill-management-api.service")).unwrap();
        assert!(management.contains("After=cutex-drill-agent-bus.service"), "{management}");
        assert!(units.join("cutex-drill-agent-bus.service").is_file());
        let layout = Layout::at(&base);
        let recorded = ServiceNames::of(&layout.read_install().unwrap());
        assert_eq!(recorded.bus_unit, names.bus_unit);
        assert_eq!(recorded.management_unit, names.management_unit);
        let control = SystemdControl { exec: &exec, names: recorded, unit_dir: None };
        control.stop_all().unwrap();
        assert_eq!(
            *exec.calls.lock().unwrap(),
            vec![
                "systemctl --user stop cutex-drill-management-api.service".to_string(),
                "systemctl --user stop cutex-drill-agent-bus.service".to_string(),
            ]
        );
        let status = status(&layout, &exec);
        assert!(status["units"]["cutex-drill-agent-bus.service"].is_object());
        uninstall(&layout, false, &exec).unwrap();
        assert!(!units.join("cutex-drill-agent-bus.service").exists());
        // An older record without names means the real ones.
        let mut old = InstallOptions { names: ServiceNames::default(), ..options(&base, Some(units.clone()), &source) };
        old.release = "r241".into();
        install(&old, &exec).unwrap();
        let mut record = layout.read_install().unwrap();
        record.extra.clear();
        assert_eq!(ServiceNames::of(&record), ServiceNames::default());
        for dir in [base, units, source] {
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn instance_units_carry_cutex_home() {
        let unit = management_unit_with(Path::new("/srv/cutex"), "cutex-x-agent-bus.service", Some(Path::new("/srv/inst")));
        assert!(unit.contains("Environment=CUTEX_HOME=/srv/inst"), "{unit}");
        assert!(unit.contains("Wants=cutex-x-agent-bus.service"));
        assert!(!management_unit(Path::new("/srv/cutex")).contains("CUTEX_HOME"));
    }

    #[test]
    fn systemd_control_order() {
        let exec = FakeExec::default();
        let control = SystemdControl { exec: &exec, names: ServiceNames::default(), unit_dir: None };
        control.stop_all().unwrap();
        control.start_all().unwrap();
        assert_eq!(
            *exec.calls.lock().unwrap(),
            vec![
                format!("systemctl --user stop {MANAGEMENT_UNIT}"),
                format!("systemctl --user stop {BUS_UNIT}"),
                format!("systemctl --user start {BUS_UNIT}"),
                format!("systemctl --user start {MANAGEMENT_UNIT}"),
            ]
        );
        assert_eq!(linger_hint(&exec).is_some(), std::env::var("USER").is_ok());
    }
}

/// macOS (launchd). With `--unit-dir` nothing is bootstrapped and launchctl
/// is never called; the default-dir plan is checked as a dry run only.
#[cfg(all(test, target_os = "macos"))]
mod macos_tests {
    use super::fake::FakeExec;
    use super::*;

    fn temp(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("cutex-service-{tag}-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn build_dir() -> PathBuf {
        let dir = temp("build");
        std::fs::write(dir.join(CUTEX_EXE), b"#!/bin/sh\n").unwrap();
        std::fs::write(dir.join(FACADE_EXE), b"facade").unwrap();
        dir
    }

    fn options(base: &Path, unit_dir: Option<PathBuf>, source: &Path) -> InstallOptions {
        InstallOptions {
            base: base.to_path_buf(),
            unit_dir,
            channel: "release".into(),
            no_start: false,
            dry_run: false,
            force: false,
            source_dir: source.to_path_buf(),
            release: "r240".into(),
            names: ServiceNames::default(),
            cutex_home: None,
        }
    }

    #[test]
    fn install_into_a_temp_agents_dir_writes_plists_and_never_calls_launchctl() {
        let base = temp("base");
        let agents = temp("agents");
        let source = build_dir();
        let exec = FakeExec::default();
        let dry = install(&InstallOptions { dry_run: true, ..options(&base, Some(agents.clone()), &source) }, &exec).unwrap();
        assert!(dry.iter().any(|a| a.contains("write") && a.contains("dev.cutex.agent-bus.plist")), "{dry:?}");
        assert!(!dry.iter().any(|a| a.contains("launchctl")));
        assert!(!Layout::at(&base).is_managed());
        install(&options(&base, Some(agents.clone()), &source), &exec).unwrap();
        assert!(exec.calls.lock().unwrap().is_empty(), "{:?}", exec.calls.lock().unwrap());
        let layout = Layout::at(&base);
        let record = layout.read_install().unwrap();
        assert_eq!(record.service_manager, "launchd");
        assert_eq!(record.os, "macos");
        assert_eq!(record.unit_dir.as_deref(), Some(agents.display().to_string().as_str()));
        assert_eq!(layout.active_release().unwrap(), "r240");
        let plist = std::fs::read_to_string(agents.join("dev.cutex.management-api.plist")).unwrap();
        assert!(plist.contains(&format!("<string>{}/current/cutex</string>", base.display())));
        assert!(agents.join("dev.cutex.agent-bus.plist").is_file());
        // Status asks launchctl print (fake).
        let status = status(&layout, &exec);
        assert!(status["launchdAgents"]["dev.cutex.agent-bus"].is_object(), "{status}");
        // Uninstall of a non-default agents dir removes only our plists, no bootout.
        exec.calls.lock().unwrap().clear();
        uninstall(&layout, false, &exec).unwrap();
        assert!(exec.calls.lock().unwrap().is_empty());
        assert!(!agents.join("dev.cutex.agent-bus.plist").exists());
        assert!(!layout.is_managed());
        for dir in [base, agents, source] {
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn default_agents_dir_plan_bootstraps_in_the_gui_domain() {
        let base = temp("base");
        let source = build_dir();
        let exec = FakeExec::default();
        let plan = install(&InstallOptions { names: ServiceNames::fresh(),dry_run: true, ..options(&base, None, &source) }, &exec).unwrap();
        let uid = unsafe { libc::getuid() };
        assert!(plan.iter().any(|a| a.starts_with(&format!("launchctl bootstrap gui/{uid} ")) && a.contains("Library/LaunchAgents/dev.tethysune.agent-bus.plist")), "{plan:?}");
        assert!(exec.calls.lock().unwrap().iter().all(|call|call=="launchctl list"));
        assert!(!Layout::at(&base).is_managed());
        for dir in [base, source] {
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn install_refuses_foreign_plists() {
        let base = temp("base");
        let agents = temp("agents");
        let source = build_dir();
        std::fs::write(agents.join("dev.cutex.management-api.plist"), "<?xml version=\"1.0\"?>\n<plist version=\"1.0\"><dict/></plist>\n").unwrap();
        let error = install(&options(&base, Some(agents.clone()), &source), &FakeExec::default()).unwrap_err();
        assert!(error.to_string().contains("not written by"), "{error}");
        assert!(!Layout::at(&base).is_managed());
        for dir in [base, agents, source] {
            std::fs::remove_dir_all(dir).unwrap();
        }
    }
}

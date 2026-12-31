//! The official Antigravity CLI and its owner-subscription usage view.

use crate::platform::lock_accounting::checked_operation;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::config::proxy_outbound::OutboundProxy;
use crate::profiles::model::StoredAccount;
use crate::profiles::quota::Gauge;

pub(crate) mod setup;
#[cfg(windows)]
mod authenticode;
mod official;

pub const COMPONENT: &str = "antigravity-runtime";
pub const VERSION: &str = "1.5.20";

/// Windows executable from Google's stable manifest, with Google Authenticode.
const WINDOWS_X64_SHA256: &str = "60c16388d756f661f0286eef2a1911bda8d6e4ed82e810eee528803b2fed709d";
/// Linux executable extracted from the 1.5.20 archive after verification
/// against Google's published linux-x64/manifest.json SHA-512.
const LINUX_X64_SHA256: &str = "f4fd2a6b777d25a19f08a48c6959908fd1fbb3bd63d918d4937ae8f925e59b48";

const fn official_sha256() -> Option<&'static str> {
    if cfg!(all(windows, target_arch = "x86_64")) {
        Some(WINDOWS_X64_SHA256)
    } else if cfg!(all(target_os = "linux", target_arch = "x86_64")) {
        Some(LINUX_X64_SHA256)
    } else {
        None
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OfficialCli {
    pub executable: PathBuf,
    pub version: String,
    pub sha256: String,
}

impl OfficialCli {
    pub(crate) fn pinned(executable: PathBuf) -> Result<Self> {
        // New bindings point to an immutable per-digest copy. Pre-r11 sessions
        // store the original path and must continue to use the 1.5.20 identity.
        if let Some(pin) = official::stored(&executable)? { return Ok(pin); }
        let sha256 =
            official_sha256().context("Antigravity has no accepted CLI pin for this platform")?;
        Ok(Self {
            executable,
            version: VERSION.into(),
            sha256: sha256.into(),
        })
    }

    /// Called only by host setup. Authenticate the binary before any execution.
    pub fn bind(executable: &Path) -> Result<Self> {
        ensure!(
            executable.is_absolute(),
            "Antigravity CLI path must be absolute"
        );
        let cli = official::identify(executable)?.freeze()?;
        let cwd = state_path("version-probe")?;
        let mut command = cli.command(&cwd);
        private_cli_environment(&mut command, &cwd)?;
        command.env_remove("DBUS_SESSION_BUS_ADDRESS").env_remove("XDG_RUNTIME_DIR");
        command.args(super::privacy::GEMINI_ACP).arg(cwd.join("gemini"));
        let output = run_probe(&mut command, Some(official::INITIALIZE))?;
        official::check_initialize(&output, &cli.version)?;
        setup::remember_source(executable, &cli)?;
        Ok(cli)
    }

    pub fn verify(&self) -> Result<()> {
        ensure!(
            self.executable.is_absolute(),
            "Antigravity CLI path must be absolute"
        );
        ensure!(official::version(&self.sha256) == Some(self.version.as_str()),
            "agy_identity_untrusted: Antigravity CLI pin is not accepted");
        let mut file =
            std::fs::File::open(&self.executable).context("Antigravity CLI is missing")?;
        ensure!(
            file.metadata()?.is_file(),
            "Antigravity executable is not a regular file"
        );
        let mut hash = Sha256::new();
        std::io::copy(&mut file, &mut hash)?;
        ensure!(
            format!("{:x}", hash.finalize()) == self.sha256,
            "Antigravity CLI changed since the accepted pin"
        );
        Ok(())
    }

    pub fn command(&self, cwd: &Path) -> Command {
        let mut command = Command::new(&self.executable);
        configure_environment(&mut command, cwd);
        command
    }

    /// The official slash command is handled by the CLI. It does not send a
    /// user prompt or supply Google OAuth credentials to cutex.
    pub fn quota(&self, cwd: &Path, observed_at: i64, proxy: &OutboundProxy) -> Result<Vec<Gauge>> {
        self.verify()?;
        let mut command = self.quota_command(cwd, proxy)?;
        let output = run_bounded(&mut command)?;
        parse_usage(&output, observed_at)
    }

    fn quota_command(&self, cwd: &Path, proxy: &OutboundProxy) -> Result<Command> {
        let mut command = self.command(cwd);
        private_cli_environment(&mut command, cwd)?;
        if let Some(route) = proxy.resolve() {
            for key in ["HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy"] {
                command.env(key, &route.url);
            }
            for key in ["NO_PROXY", "no_proxy"] {
                command.env(key, &route.no_proxy);
            }
        }
        command.args([
            "-p",
            "/usage",
            "--model",
            "gemini-4-hydrogen",
            "--output-format",
            "json",
            "--print-timeout",
            "12s",
        ]);
        Ok(command)
    }
}

fn configure_environment(command: &mut Command, cwd: &Path) {
    command
        .env_clear()
        .current_dir(cwd)
        .envs(super::privacy::GEMINI.iter().copied());
    for key in [
        "PATH",
        "SystemRoot",
        "WINDIR",
        "COMSPEC",
        "PATHEXT",
        "XDG_RUNTIME_DIR",
        "DBUS_SESSION_BUS_ADDRESS",
    ] {
        if let Some(value) = std::env::var_os(key) {
            command.env(key, value);
        }
    }
    #[cfg(target_os = "linux")]
    if let Some(address) = linux_session_bus_address() {
        command.env("DBUS_SESSION_BUS_ADDRESS", address);
    }
}

/// User services need the same Secret Service as the owner's terminal, even
/// when systemd has not passed the bus address in their environment.
#[cfg(target_os = "linux")]
pub(super) fn linux_session_bus_address() -> Option<String> {
    use std::os::unix::fs::{FileTypeExt, MetadataExt};

    if let Ok(address) = std::env::var("DBUS_SESSION_BUS_ADDRESS") {
        return Some(address);
    }
    // SAFETY: geteuid takes no arguments and has no memory side effects.
    let uid = unsafe { libc::geteuid() };
    let path = format!("/run/user/{uid}/bus");
    let metadata = std::fs::symlink_metadata(&path).ok()?;
    (metadata.file_type().is_socket() && metadata.uid() == uid).then(|| format!("unix:path={path}"))
}

fn private_cli_environment(command: &mut Command, cwd: &Path) -> Result<()> {
    let private = cwd.join("profile");
    std::fs::create_dir_all(&private)?;
    command
        .env("HOME", &private)
        .env("USERPROFILE", &private)
        .env("APPDATA", private.join("appdata"))
        .env("LOCALAPPDATA", private.join("local"))
        .env("TEMP", &private)
        .env("TMP", &private);
    Ok(())
}
fn run_bounded(command: &mut Command) -> Result<String> {
    run_probe(command, None)
}
fn run_probe(command: &mut Command, input: Option<&[u8]>) -> Result<String> {
    #[cfg(windows)]
    let job = {
        use std::os::windows::process::CommandExt;
        use windows_sys::Win32::System::Threading::{CREATE_NO_WINDOW, CREATE_SUSPENDED};

        command.creation_flags(CREATE_NO_WINDOW | CREATE_SUSPENDED);
        crate::platform::windows_job::create_agent_job(&format!("cutex-agy-probe-{}", uuid::Uuid::new_v4()))?
    };
    let mut child = command
        .stdin(if input.is_some() { Stdio::piped() } else { Stdio::null() })
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .context("could not start the official Antigravity CLI")?;
    #[cfg(windows)]
    if let Err(error) = crate::platform::windows_job::assign_suspended_worker(&job, &child) {
        let _ = checked_operation!(ProcessStop, child.kill());
        let _ = checked_operation!(ProcessWait, child.wait());
        return Err(error.context("isolate the Antigravity probe"));
    }
    if let Some(bytes) = input {
        use std::io::Write;
        if let Err(e) = child.stdin.take().expect("piped probe stdin").write_all(bytes) {
            let _ = checked_operation!(ProcessStop, child.kill());
            let _ = checked_operation!(ProcessWait, child.wait());
            return Err(e).context("agy_acp_initialize_failed");
        }
    }
    let stdout = child.stdout.take().context("missing Antigravity stdout")?;
    let (output, reader) = std::sync::mpsc::sync_channel(1);
    std::thread::spawn(move || {
        let mut bytes = Vec::new();
        let result = stdout
            .take(64 * 1024 + 1)
            .read_to_end(&mut bytes)
            .map(|_| bytes);
        let _ = output.send(result);
    });
    let deadline = Instant::now() + Duration::from_secs(20);
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(25)),
            _ => {
                let _ = checked_operation!(ProcessStop, child.kill());
                let _ = checked_operation!(ProcessWait, child.wait());
                anyhow::bail!("official Antigravity CLI did not complete");
            }
        }
    };
    #[cfg(windows)]
    drop(job);
    ensure!(
        status.success(),
        "official Antigravity CLI returned an error"
    );
    let bytes = checked_operation!(ThreadWait, reader
        .recv_timeout(deadline.saturating_duration_since(Instant::now())))
        .context("Antigravity CLI did not close stdout")??;
    ensure!(
        bytes.len() <= 64 * 1024,
        "Antigravity CLI response exceeded its size limit"
    );
    String::from_utf8(bytes).context("Antigravity CLI response was not UTF-8")
}

#[derive(Deserialize)]
struct UsageEnvelope {
    status: String,
    response: String,
    usage: UsageCounters,
}

#[derive(Deserialize)]
struct UsageCounters {
    total_tokens: u64,
}

/// Only accept the observed vendor tabular quota format and fixed window
/// identifiers. Unknown or disabled windows produce no gauge.
pub fn parse_usage(output: &str, observed_at: i64) -> Result<Vec<Gauge>> {
    let envelope: UsageEnvelope = serde_json::from_str(output)
        .map_err(|_| anyhow::anyhow!("invalid official Antigravity usage envelope"))?;
    ensure!(
        envelope.status == "SUCCESS",
        "Antigravity usage query was unsuccessful"
    );
    ensure!(
        envelope.usage.total_tokens == 0,
        "Antigravity usage query ran a model"
    );
    let mut gauges = Vec::<Gauge>::new();
    for line in envelope.response.lines() {
        let columns: Vec<_> = line.split('\t').map(str::trim).collect();
        let [group, window, remaining, reset] = columns.as_slice() else {
            continue;
        };
        let (group_id, label) = match *group {
            "Gemini Models" => ("gemini", "Gemini"),
            "Claude and GPT models" => ("partner", "Claude and GPT"),
            _ => continue,
        };
        let (window_id, window_label) = match *window {
            "Five Hour Limit Remaining" => ("five-hour", "5h"),
            "Weekly Limit Remaining" => ("weekly", "Weekly"),
            _ => continue,
        };
        if *remaining == "disabled" {
            continue;
        }
        let Some(percent) = remaining
            .strip_suffix('%')
            .and_then(|value| value.parse::<f64>().ok())
            .filter(|value| (0.0..=100.0).contains(value))
        else {
            continue;
        };
        let reset_at = chrono::DateTime::parse_from_rfc3339(reset)
            .ok()
            .map(|time| time.timestamp());
        let id = format!("{group_id}-{window_id}");
        ensure!(
            !gauges.iter().any(|gauge| gauge.id == id),
            "duplicate Antigravity quota window"
        );
        let stale = reset_at.is_some_and(|time| time <= observed_at);
        gauges.push(Gauge {
            id,
            label: format!("{label} {window_label}"),
            display_label: None,
            kind: "window",
            remaining_percent: (!stale).then_some(percent),
            balance: None,
            reset_at,
            window_label: Some(window_label.into()),
            observed_at: Some(observed_at),
            stale,
            error: None,
            used_percent: None,
            source: Some("antigravity"),
        });
    }
    ensure!(
        !gauges.is_empty(),
        "no recognized Antigravity quota windows"
    );
    Ok(gauges)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_schema_hides_revert_for_antigravity() {
        assert_eq!(native_schema()["capabilities"]["features"]["threadRevert"], false);
    }

    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    #[test]
    fn restored_antigravity_cli_binding_uses_the_linux_pin() {
        let cli = OfficialCli::pinned(PathBuf::from("/owner/agy")).unwrap();
        assert_eq!(cli.sha256, LINUX_X64_SHA256);
    }

    #[test]
    fn quota_proxy_respects_profile_override_and_keeps_child_isolated() {
        use crate::profiles::model::{CliKind, CodezConfig, ProxyConfig};

        let cwd = std::env::temp_dir().join(format!("agy-{}", uuid::Uuid::new_v4()));
        let cli = OfficialCli {
            executable: cwd.join("agy"),
            version: VERSION.into(),
            sha256: String::new(),
        };
        let mut account = crate::profiles::lifecycle::base_account(
            "example", CliKind::Antigravity, "antigravity",
        );
        let config = CodezConfig {
            proxy: Some(ProxyConfig {
                enabled: true,
                url: Some("http://127.0.0.1:7890".into()),
                no_proxy: Some("example.org".into()),
            }),
            ..Default::default()
        };
        let inherited = cli
            .quota_command(&cwd, &OutboundProxy::for_profile(&account, &config))
            .unwrap();
        account.proxy = Some(ProxyConfig { enabled: false, url: None, no_proxy: None });
        let direct = cli
            .quota_command(&cwd, &OutboundProxy::for_profile(&account, &config))
            .unwrap();
        std::fs::remove_dir(cwd.join("profile")).unwrap();
        std::fs::remove_dir(&cwd).unwrap();

        let mut other = Command::new("agy");
        other.env("UNRELATED", "discard").env("ALL_PROXY", "discard");
        configure_environment(&mut other, &cwd);
        for command in [&other, &direct] {
            assert!(!command.get_envs().any(|(key, _)| {
                key == "UNRELATED" || key.to_string_lossy().to_ascii_lowercase().ends_with("_proxy")
            }));
        }
        assert!(inherited.get_args().any(|arg| arg == "/usage"));
        // Telemetry is an ACP-only flag. The non-ACP quota command rejects it.
        assert!(!inherited.get_args().any(|arg| arg == "--disable-telemetry"));
        assert!(crate::runtime::privacy::GEMINI_ACP.contains(&"--disable-telemetry"));
        let vars: std::collections::HashMap<_, _> = inherited.get_envs()
            .filter_map(|(key, value)| Some((key.to_str()?.to_ascii_lowercase(), value?)))
            .collect();
        assert_eq!(vars["agy_cli_disable_auto_update"], "true");
        assert_eq!(vars["home"], cwd.join("profile").as_os_str());
        assert_eq!(vars["userprofile"], vars["home"]);
        assert_eq!(vars["https_proxy"], "http://127.0.0.1:7890");
        assert_eq!(vars["http_proxy"], vars["https_proxy"]);
        assert_eq!(vars["no_proxy"], "example.org,127.0.0.1,localhost,::1");
        if cfg!(unix) {
            let actual: std::collections::HashMap<_, _> = inherited.get_envs().collect();
            for key in ["https_proxy", "http_proxy", "no_proxy"] {
                assert_eq!(actual[std::ffi::OsStr::new(key)], Some(vars[key]));
                assert_eq!(actual[std::ffi::OsStr::new(&key.to_ascii_uppercase())], Some(vars[key]));
            }
        }
    }

    #[test]
    fn malformed_usage_does_not_echo_proxy_details() {
        let output = r#"{"status":"SUCCESS","response":"","usage":{"total_tokens":"http://proxy.invalid"}}"#;
        let error = parse_usage(output, 0).unwrap_err();
        assert!(!format!("{error:#}").contains("proxy.invalid"));
    }

    fn envelope(text: &str, tokens: u64) -> String {
        serde_json::json!({
            "status": "SUCCESS", "response": text, "usage": {"total_tokens": tokens},
        })
        .to_string()
    }

    #[test]
    fn parses_observed_usage_without_gauges_for_disabled_windows() {
        let output = envelope(
            concat!(
                "Gemini Models\tWeekly Limit Remaining\t100%\t2026-12-08T07:58:26Z\n",
                "Gemini Models\tFive Hour Limit Remaining\t92%\t2026-12-01T12:58:26Z\n",
                "Claude and GPT models\tWeekly Limit Remaining\t0%\t2026-12-04T13:54:11Z\n",
                "Claude and GPT models\tFive Hour Limit Remaining\tdisabled\t\n",
            ),
            0,
        );
        let rows = parse_usage(&output, 1).unwrap();
        assert_eq!(
            rows.iter().map(|row| row.id.as_str()).collect::<Vec<_>>(),
            ["gemini-weekly", "gemini-five-hour", "partner-weekly"]
        );
        assert_eq!(rows[1].remaining_percent, Some(92.0));
        assert!(rows[1].reset_at.is_some());
        assert_eq!(rows[2].remaining_percent, Some(0.0));
    }

    #[test]
    fn rejects_model_output_and_marks_expired_values_unknown() {
        let text = "Gemini Models\tWeekly Limit Remaining\t100%\t2026-12-08T07:58:26Z";
        assert!(parse_usage(&envelope(text, 1), 0).is_err());
        assert!(parse_usage(&envelope("unexpected output", 0), 0).is_err());
        let row = &parse_usage(&envelope(text, 0), i64::MAX).unwrap()[0];
        assert!(row.stale);
        assert_eq!(row.remaining_percent, None);
    }
}

pub const ADAPTER_VERSION: &str = "antigravity-r11";
pub fn valid_adapter_version(version: &str) -> bool {
    let base = if let Some((base, digest)) = version.split_once("-source-") {
        if digest.len() != 12 || !digest.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return false;
        }
        base
    } else { version };
    matches!(base, "antigravity-r1" | "antigravity-r2" | "antigravity-r3" | "antigravity-r4"
        | "antigravity-r5" | "antigravity-r6" | "antigravity-r7" | "antigravity-r8" | "antigravity-r9"
        | "antigravity-r10" | ADAPTER_VERSION)
}

#[test]
fn accepts_existing_and_current_antigravity_adapter_pins() {
    assert!(valid_adapter_version("antigravity-r1"));
    assert!(valid_adapter_version("antigravity-r1-source-ec199bdf83c9"));
    assert!(valid_adapter_version("antigravity-r2"));
    assert!(valid_adapter_version(ADAPTER_VERSION));
    assert!(valid_adapter_version("antigravity-r2-source-0123456789ab"));
    assert!(!valid_adapter_version("antigravity-r2-source-0123456789ax"));
    assert!(!valid_adapter_version("antigravity-r2-source-0123456789abc"));
    assert!(valid_adapter_version("antigravity-r3-source-0123456789ab"));
    assert!(valid_adapter_version("antigravity-r4"));
    assert!(valid_adapter_version("antigravity-r5-source-0123456789ab"));
    assert!(valid_adapter_version("antigravity-r6-source-0123456789ab"));
    assert!(valid_adapter_version("antigravity-r7-source-0123456789ab"));
    assert!(valid_adapter_version("antigravity-r8-source-0123456789ab"));
    assert!(valid_adapter_version("antigravity-r9-source-0123456789ab"));
    assert!(valid_adapter_version("antigravity-r10-source-0123456789ab"));
    assert!(valid_adapter_version("antigravity-r11-source-0123456789ab"));
    assert!(!valid_adapter_version("antigravity-r12-source-0123456789ab"));
}
pub const CLI_ENV: &str = "CUTEX_ANTIGRAVITY_CLI";
pub const NODE_ENV: &str = "CUTEX_ANTIGRAVITY_NODE";
pub const MODULES_ENV: &str = "CUTEX_ANTIGRAVITY_NODE_ROOT";

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Deployment {
    pub node: PathBuf,
    pub adapter: PathBuf,
    pub node_root: PathBuf,
    pub cli: OfficialCli,
    pub adapter_version: String,
}

pub fn deployment_path() -> Result<PathBuf> {
    Ok(crate::config::paths::runtime_dir()?.join("antigravity/deployment.json"))
}

impl Deployment {
    pub fn read() -> Result<Self> {
        let path = deployment_path()?;
        serde_json::from_slice(
            &std::fs::read(&path).context("Antigravity component is not selected")?,
        )
        .context("invalid Antigravity deployment")
    }

    pub fn validate_install(&self) -> Result<()> {
        ensure!(
            valid_adapter_version(&self.adapter_version),
            "unsupported Antigravity adapter pin"
        );
        ensure!(
            self.cli.version == VERSION ||
            crate::components::adapter_round(&self.adapter_version, "antigravity-r").is_some_and(|round| round >= 11),
            "agy_adapter_incompatible: Antigravity adapters before r11 require Google CLI 1.5.20"
        );
        for path in [&self.node, &self.adapter] {
            ensure!(
                path.is_absolute() && path.is_file(),
                "Antigravity adapter dependency is missing"
            );
        }
        Self::validate_node_root(&self.node_root)
    }

    pub(crate) fn validate_node_root(node_root: &Path) -> Result<()> {
        ensure!(
            node_root.is_absolute(),
            "Antigravity Node dependency root must be absolute"
        );
        let package: serde_json::Value = serde_json::from_slice(
            &std::fs::read(node_root.join("node_modules/ws/package.json"))
                .context("Antigravity requires the pinned ws Node package")?,
        )?;
        ensure!(
            package["name"] == "ws" && package["version"] == "8.22.0",
            "Antigravity requires ws 8.22.0"
        );
        Ok(())
    }

    pub fn verify(&self) -> Result<()> {
        self.validate_install()?;
        crate::components::antigravity_runtime::verify_payload(&self.adapter)?;
        self.cli.verify()
    }

    pub fn install(&self) -> Result<()> {
        self.verify()?;
        let dir = deployment_path()?;
        crate::config::atomic::write_private_pretty_json_atomic(
            &dir,
            self,
            "Antigravity deployment",
        )
    }
}

pub fn require_control(record: &crate::session::model::CutexSessionRecord) -> Result<()> {
    ensure!(
        record.runtime_backend == crate::session::model::CutexSessionRuntimeBackend::Antigravity
            && record.dsh_session.as_ref().is_some_and(
                |session| session.flavor == crate::runtime::dsh::AcpFlavor::Antigravity
            )
            && !crate::agent_management::agent_execution_blocked(record),
        "not an active Antigravity session"
    );
    Ok(())
}

pub fn require_session(record: &crate::session::model::CutexSessionRecord) -> Result<()> {
    require_control(record)?;
    let session = record
        .dsh_session
        .as_ref()
        .context("Antigravity launch binding missing")?;
    ensure!(
        !session.spike
            && session.kimi.is_none()
            && session.api_key_env.is_empty()
            && session.state_dir.is_absolute()
            && session.patch == gemini_directory(session),
        "invalid Antigravity session configuration"
    );
    let pinned = Deployment {
        node: session.node.clone(),
        adapter: session.adapter.clone(),
        node_root: session.install_root.clone(),
        cli: OfficialCli::pinned(session.dsh_cli.clone())?,
        adapter_version: session.deployment_version.clone(),
    };
    pinned.verify()
}

pub fn gemini_directory(session: &crate::runtime::dsh::DshSession) -> PathBuf {
    session.state_dir.join("home").join("gemini")
}

pub fn native_schema() -> serde_json::Value {
    serde_json::json!({
        "protocol":"antigravity-acp-subset", "majorVersion":1, "version":"antigravity-acp-v1",
        "channel":"experimental", "sha256":contract_sha256(),
        "capabilities":{"experimentalApi":true,"features":{
            "turnInterrupt":true,"turnSteer":false,"threadFork":false,"threadRevert":false,
            "threadDelete":false,"contextOccupancy":true,"billingUsage":false,"imageInput":true,
            "textInputOnly":false,"threadSettingsUpdate":true,"osSandbox":false,
            "goals":false,"review":false,"skillInput":false,"memoryMode":false,
            "backgroundTerminals":false,"planMode":false,"compact":false,"sideChat":false
        }},
        "extensions":["antigravity-runtime-v1"]
    })
}

pub fn contract_sha256() -> String {
    use sha2::Digest;
    format!(
        "{:x}",
        sha2::Sha256::digest(include_bytes!("antigravity-contract.json"))
    )
}

pub fn create_profile_agent(
    name: &str,
    workspace: &Path,
    plan: &crate::profiles::runtime_variants::LaunchPlan,
    managed: bool,
    creator: Option<crate::session::model::SessionCreatedBy>,
    overrides: crate::runtime::dsh::DshCreateOverrides,
) -> Result<crate::session::model::CutexSessionRecord> {
    create_profile_agent_before_commit(name, workspace, plan, managed, creator, overrides, || Ok(()))
}

pub fn create_profile_agent_before_commit(
    name: &str, workspace: &Path, plan: &crate::profiles::runtime_variants::LaunchPlan,
    managed: bool, creator: Option<crate::session::model::SessionCreatedBy>,
    overrides: crate::runtime::dsh::DshCreateOverrides,
    before_commit: impl FnOnce() -> Result<()>,
) -> Result<crate::session::model::CutexSessionRecord> {
    use crate::runtime::dsh::{AcpFlavor, DshSession};
    use crate::session::model::CutexSessionRecord;

    let _runtime_reference = crate::runtime::reference_guard::acquire_shared()?;
    ensure!(
        !name.is_empty()
            && name.trim() == name
            && name.chars().count() <= 128
            && !name.chars().any(char::is_control),
        "valid Antigravity agent name required"
    );
    ensure!(
        workspace.is_absolute() && workspace.is_dir(),
        "absolute Antigravity workspace required"
    );
    let crate::runtime::dsh::DshCreateOverrides {
        model, reasoning_effort: effort, permissions, sandbox_mode, approval_policy,
    } = overrides;
    if let Some(model) = model.as_deref() {
        ensure!(
            crate::runtime::kimi::valid_model(model),
            "invalid Antigravity model"
        );
    }
    if let Some(effort) = effort.as_deref() {
        ensure!(
            matches!(
                effort,
                "low" | "medium" | "high" | "extra" | "xhigh" | "max"
            ),
            "invalid Antigravity thinking level"
        );
    }
    let deployment = Deployment::read()?;
    deployment.verify()?;
    let canonical = workspace.canonicalize()?;
    let cwd = crate::agent_management::strip_verbatim_prefix(
        canonical
            .to_str()
            .context("Antigravity workspace must be Unicode")?,
    )
    .to_owned();
    let id = format!("cutex.{}", uuid::Uuid::new_v4());
    let flavor = AcpFlavor::Antigravity;
    let state_dir = crate::config::paths::runtime_dir()?
        .join(flavor.state_root())
        .join(&id);
    std::fs::create_dir_all(&state_dir)?;
    #[cfg(windows)]
    crate::platform::private_fs::secure_directory(&state_dir)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&state_dir, std::fs::Permissions::from_mode(0o700))?;
    }
    let mut record = CutexSessionRecord::new(
        id.clone(),
        None,
        crate::platform::host::current_host_name(),
        cwd,
        None,
    )?;
    record.stamp_created_by_at_creation(creator.as_ref())?;
    record.runtime_backend = flavor.backend();
    record.formal_agent_name = managed.then(|| name.into());
    record.thread_name = Some(name.into());
    record.registration_class = if managed {
        crate::agent_bus::model::AgentRegistrationClass::Persistent
    } else {
        crate::agent_bus::model::AgentRegistrationClass::LocalOnly
    };
    record.agent_enabled = managed;
    record.exposed_to_backend = true;
    record.profile = Some(plan.account.name.clone());
    record.provider_family = Some("google-antigravity".into());
    record.agent_groups =
        crate::agent_bus::groups::normalize_registered_agent_groups(Vec::new(), None, &record.cwd);
    record.model_defaults = model.clone();
    record.reasoning_defaults = effort.clone();
    record.permission_defaults = permissions;
    record.sandbox_mode = sandbox_mode;
    record.approval_policy = approval_policy;
    record.profile_binding = Some(plan.binding(
        model.clone(),
        effort.clone(),
        Some(deployment.adapter_version.clone()),
    ));
    record.dsh_session = Some(DshSession {
        flavor,
        kimi: None,
        thread_id: uuid::Uuid::new_v4().to_string(),
        native_session_id: None,
        patch: state_dir.join("home/gemini"),
        state_dir,
        node: deployment.node,
        adapter: deployment.adapter,
        dsh_cli: deployment.cli.executable,
        install_root: deployment.node_root,
        deployment_version: deployment.adapter_version,
        model: model.unwrap_or_default(),
        reasoning_effort: effort,
        api_key_env: String::new(),
        spike: false,
    });
    let path = crate::session::store::cutex_sessions_path()?;
    before_commit()?;
    crate::session::store::with_locked_session_rows(
        &path,
        |rows| {
            ensure!(
                !managed
                    || !rows.sessions().any(|(_, other)| !other.is_retired()
                        && other.formal_agent_name == record.formal_agent_name),
                "agent name already exists"
            );
            rows.insert_session(id, record.clone());
            rows.commit().map(drop)
        },
    )?;
    Ok(record)
}

static STATUS_WRITE: std::sync::Mutex<()> = std::sync::Mutex::new(());
static QUOTA_REFRESH: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn state_path(file: &str) -> Result<PathBuf> {
    Ok(crate::config::paths::runtime_dir()?
        .join("antigravity")
        .join(file))
}

fn status_row(state: &str) -> serde_json::Value {
    serde_json::json!({"contractVersion":1,"status":state,"observedAt":null,"cliVersion":null,"tier":null,"models":[]})
}

pub fn cached_status() -> serde_json::Value {
    let deployment = Deployment::read();
    if official_sha256().is_none() || deployment.is_err() {
        return status_row(if crate::config::env::var_os(CLI_ENV).is_some() {
            "componentMissing"
        } else {
            "cliMissing"
        });
    }
    let deployment = deployment.unwrap();
    if !deployment.cli.executable.is_file() {
        return status_row("cliMissing");
    }
    state_path("status.json")
        .ok()
        .and_then(|path| std::fs::read(path).ok())
        .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok())
        .filter(|item| item["cliVersion"] == deployment.cli.version)
        .unwrap_or_else(|| status_row("unknown"))
}

pub fn refresh_status() -> Result<serde_json::Value> {
    let _refresh = STATUS_WRITE
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let deployment = match Deployment::read() {
        Ok(deployment) => deployment,
        Err(_) => return Ok(cached_status()),
    };
    deployment.verify()?;
    let cwd = state_path("probe")?;
    std::fs::create_dir_all(&cwd)?;
    let mut command = Command::new(&deployment.node);
    configure_environment(&mut command, &cwd);
    private_cli_environment(&mut command, &cwd)?;
    let raw = run_bounded(
        command
            .arg(deployment.adapter.with_file_name("probe.mjs"))
            .arg(&deployment.cli.executable)
            .arg(cwd.join("gemini")),
    )?;
    let mut result: serde_json::Value = serde_json::from_str(&raw)?;
    ensure!(
        matches!(
            result["status"].as_str(),
            Some("signedOut" | "ready" | "unavailable")
        ) && result["models"].is_array(),
        "invalid Antigravity probe response"
    );
    if result["status"] == "ready" && cached_status()["status"] == "verificationRequired" {
        result["status"] = "verificationRequired".into();
    }
    result["contractVersion"] = 1.into();
    result["observedAt"] = chrono::Utc::now().to_rfc3339().into();
    result["cliVersion"] = deployment.cli.version.into();
    crate::config::atomic::write_private_pretty_json_atomic(
        &state_path("status.json")?,
        &result,
        "Antigravity status",
    )?;
    Ok(result)
}

pub fn note_verification_required() -> Result<()> {
    let _write = STATUS_WRITE
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let mut result = cached_status();
    result["status"] = "verificationRequired".into();
    result["observedAt"] = chrono::Utc::now().to_rfc3339().into();
    result["cliVersion"] = Deployment::read()?.cli.version.into();
    crate::config::atomic::write_private_pretty_json_atomic(
        &state_path("status.json")?,
        &result,
        "Antigravity verification state",
    )
}

pub fn clear_verification_required() -> Result<()> {
    let _write = STATUS_WRITE
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let mut result = cached_status();
    if result["status"] != "verificationRequired" {
        return Ok(());
    }
    result["status"] = "ready".into();
    result["observedAt"] = chrono::Utc::now().to_rfc3339().into();
    crate::config::atomic::write_private_pretty_json_atomic(
        &state_path("status.json")?,
        &result,
        "Antigravity status",
    )
}

#[derive(Serialize, Deserialize)]
struct CachedQuota {
    observed_at: i64,
    // Only normalized, recognized rows. The CLI response can contain unrelated
    // text that has no value to the quota view.
    rows: Vec<CachedWindow>,
}
#[derive(Serialize, Deserialize)]
struct CachedWindow {
    id: String,
    label: String,
    remaining_percent: Option<f64>,
    reset_at: Option<i64>,
    window_label: Option<String>,
}
pub fn quota_gauges(account: &StoredAccount, refresh: bool) -> Result<Vec<Gauge>> {
    let path = state_path("usage.json")?;
    let now = chrono::Utc::now().timestamp();
    if refresh {
        let _refresh = QUOTA_REFRESH
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let old = read_quota(&path, now);
        if old
            .first()
            .and_then(|gauge| gauge.observed_at)
            .is_some_and(|at| now.saturating_sub(at) < 15)
        {
            return Ok(old);
        }
        let deployment = Deployment::read()?;
        let cwd = state_path("quota-probe")?;
        std::fs::create_dir_all(&cwd)?;
        let config = crate::config::store::load_codez_config();
        let proxy = OutboundProxy::for_profile(account, &config);
        let gauges = deployment.cli.quota(&cwd, now, &proxy)?;
        let rows = gauges
            .iter()
            .map(|gauge| CachedWindow {
                id: gauge.id.clone(),
                label: gauge.label.clone(),
                remaining_percent: gauge.remaining_percent,
                reset_at: gauge.reset_at,
                window_label: gauge.window_label.clone(),
            })
            .collect();
        crate::config::atomic::write_private_pretty_json_atomic(
            &path,
            &CachedQuota {
                observed_at: now,
                rows,
            },
            "Antigravity quota",
        )?;
        return Ok(gauges);
    }
    Ok(read_quota(&path, now))
}

fn read_quota(path: &Path, now: i64) -> Vec<Gauge> {
    let Ok(bytes) = std::fs::read(path) else {
        return Vec::new();
    };
    let Ok(cache) = serde_json::from_slice::<CachedQuota>(&bytes) else {
        return Vec::new();
    };
    cache
        .rows
        .into_iter()
        .map(|row| {
            let stale = now.saturating_sub(cache.observed_at) > 15 * 60
                || row.reset_at.is_some_and(|reset| reset <= now);
            Gauge {
                id: row.id,
                label: row.label,
                display_label: None,
                kind: "window",
                remaining_percent: if stale { None } else { row.remaining_percent },
                balance: None,
                reset_at: row.reset_at,
                window_label: row.window_label,
                observed_at: Some(cache.observed_at),
                stale,
                error: None,
                used_percent: None,
                source: Some("antigravity"),
            }
        })
        .collect()
}

pub fn component_status() -> (
    crate::profiles::runtime_variants::Status,
    Option<&'static str>,
) {
    use crate::profiles::runtime_variants::Status;
    if official_sha256().is_none() {
        return (Status::ComponentNotInstalled, Some("platformUnsupported"));
    }
    if Deployment::read()
        .is_ok_and(|deployment| deployment.cli.executable.is_file() && deployment.adapter.is_file())
    {
        (Status::Supported, None)
    } else {
        (Status::ComponentNotInstalled, Some("componentNotInstalled"))
    }
}

pub fn validate_defaults(
    defaults: &crate::profiles::runtime_variants::VariantDefaults,
) -> Result<()> {
    if let Some(model) = defaults.model.as_deref() {
        ensure!(
            crate::runtime::kimi::valid_model(model),
            "invalid Antigravity model"
        );
    }
    if let Some(effort) = defaults.reasoning_effort.as_deref() {
        ensure!(
            matches!(
                effort,
                "low" | "medium" | "high" | "extra" | "xhigh" | "max"
            ),
            "invalid Antigravity thinking level"
        );
    }
    Ok(())
}

pub fn launch_effort(explicit: Option<String>, default: Option<String>) -> Option<String> {
    explicit
        .or(default)
        .filter(|effort| !effort.is_empty() && !crate::profiles::reasoning::is_default(effort))
}

pub fn apply_profile_patch(
    account: &mut crate::profiles::model::StoredAccount,
    patch: &crate::profiles::settings_api::ProfileApiPatch,
) -> Result<()> {
    use crate::config::global_settings::ConfigValueUpdate as U;
    ensure!(
        patch.credential.is_none()
            && patch.api_key.is_none()
            && !patch.api_key_clear
            && matches!(patch.kimi_account, U::Unchanged)
            && matches!(patch.claude_account, U::Unchanged)
            && matches!(patch.dsh, U::Unchanged)
            && !matches!(patch.allow_session_switch, U::Set(true))
            && patch.search_tool.is_none()
            && patch.private_chatgpt_auth_file.is_none()
            && patch.proxy.is_none(),
        "Antigravity Profiles use only the host owner's official login"
    );
    let mut defaults = account
        .variants
        .antigravity_defaults
        .clone()
        .unwrap_or_default();
    let mut config = patch.codex_config.clone();
    match std::mem::take(&mut config.model) {
        U::Set(model) => defaults.model = Some(model),
        U::Clear => defaults.model = None,
        U::Unchanged => {}
    }
    match std::mem::take(&mut config.model_reasoning_effort) {
        U::Set(effort) => defaults.reasoning_effort = launch_effort(Some(effort), None),
        U::Clear => defaults.reasoning_effort = None,
        U::Unchanged => {}
    }
    ensure!(config.is_empty(), "unsupported Antigravity model setting");
    validate_defaults(&defaults)?;
    account.variants.antigravity_defaults = (defaults != Default::default()).then_some(defaults);
    Ok(())
}

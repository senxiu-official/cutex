use cutex::platform::lock_accounting::checked_operation;
use std::fs;
use std::fs::OpenOptions;
use std::io;
use std::net::{Ipv4Addr, TcpListener};
use std::process::{Command, Stdio};
use std::time::Duration;

use anyhow::Context;
#[cfg(unix)]
use std::os::unix::process::CommandExt;

use cutex::agent_bus::client::{agent_bus_healthy, agent_bus_update_agent_groups};
use cutex::agent_bus::model::AgentGroupUpdateMode;
use cutex::agent_bus::service::{
    agent_bus_health_url, agent_bus_port, validate_agent_bus_port, AGENT_BUS_BRIDGE_ID,
};
use cutex::agent_bus::service_identity::{probe, probe_daemon_peer, service_root, Probe};
use cutex::config::paths::runtime_dir;
use cutex::config::store::load_codez_config;
use cutex::platform::command::command_exists_in_path;
use cutex::platform::host::current_host_name;
use cutex::profiles::model::CodezConfig;

const LOCAL_STARTUP_WAIT: Duration = Duration::from_secs(2);
const COMPANION_STARTUP_WAIT: Duration = Duration::from_secs(60);

pub(crate) fn ensure_agent_bus_running(
    config: &CodezConfig,
    register_handoff_if_healthy: bool,
) -> anyhow::Result<()> {
    ensure_agent_bus_running_with_probe(config, register_handoff_if_healthy, probe, false)
}

pub(crate) fn ensure_management_agent_bus_running(config: &CodezConfig) -> anyhow::Result<()> {
    ensure_agent_bus_running_with_probe(config, true, probe_daemon_peer, true)
}

type IdentityProbe = fn(u16, &str, &std::path::Path) -> anyhow::Result<Probe>;

fn ensure_agent_bus_running_with_probe(
    config: &CodezConfig,
    register_handoff_if_healthy: bool,
    identity_probe: IdentityProbe,
    wait_for_owned_companion: bool,
) -> anyhow::Result<()> {
    let port = agent_bus_port(config);
    validate_agent_bus_port(port)?;
    let token = config.agent_bus_token.as_deref().filter(|value| !value.is_empty())
        .context("agent_bus_identity_mismatch: Agent Bus root credential is missing")?;
    let root = service_root()?;
    let initial = check_listener_with(port, token, &root, identity_probe)?;
    if initial == Probe::Verified {
        if register_handoff_if_healthy {
            register_agent_bus_handoff(port);
        }
        return Ok(());
    }
    // Under a service manager (`cutex service install` units / supervisor)
    // the bus is its own service: wait for it instead of starting an
    // unsupervised second one that would then hold its port.
    let managed = cutex::config::env::var_os(cutex::upgrade::service_manager::SERVICE_MANAGER_ENV).is_some();
    let started_here = !managed && initial == Probe::Vacant
        && !super::agent_bus_server::agent_bus_host_lock_held(&root)?;
    let owned_companion = !managed && wait_for_owned_companion
        && super::agent_bus_server::agent_bus_host_lock_held(&root)?;
    if started_here {
        start_agent_bus(port, token)?;
    }
    let wait = if managed || owned_companion { COMPANION_STARTUP_WAIT } else { LOCAL_STARTUP_WAIT };
    let deadline = std::time::Instant::now() + wait;
    while std::time::Instant::now() < deadline {
        checked_operation!(RetrySleep, std::thread::sleep(Duration::from_millis(100)));
        if check_listener_with(port, token, &root, identity_probe)? == Probe::Verified {
            if started_here || register_handoff_if_healthy {
                register_agent_bus_handoff(port);
            }
            return Ok(());
        }
    }
    if super::agent_bus_server::agent_bus_host_lock_held(&root)? {
        anyhow::bail!("agent_bus_unresponsive: this instance owns its Agent Bus lock but did not answer on port {port}");
    }
    anyhow::bail!("agent_bus_start_timeout: the expected Agent Bus did not start on port {port}");
}

fn check_listener_with(port: u16, token: &str, root: &std::path::Path, identity_probe: IdentityProbe) -> anyhow::Result<Probe> {
    let state = identity_probe(port, token, root)?;
    if matches!(
        state,
        Probe::ConnectTimedOut | Probe::Unresponsive | Probe::Unverified
    ) {
        if !super::agent_bus_server::agent_bus_host_lock_held(root)? {
            // Windows can time out before reporting ConnectionRefused for a
            // vacant loopback port. A successful bind distinguishes it from
            // an occupied port without increasing the credential probe budget.
            // A connected but silent listener is already proven to exist.
            if state == Probe::ConnectTimedOut {
                match TcpListener::bind((Ipv4Addr::LOCALHOST, port)) {
                    Ok(_) => return Ok(Probe::Vacant),
                    Err(error) if matches!(error.kind(), io::ErrorKind::AddrInUse | io::ErrorKind::PermissionDenied) => {}
                    Err(error) => return Err(error).context("check availability of the Agent Bus port"),
                }
            }
            anyhow::bail!("agent_bus_port_in_use: port {port} is occupied by an unverified listener");
        }
        if state == Probe::Unverified {
            anyhow::bail!("agent_bus_identity_mismatch: listener on port {port} did not prove this instance; check the configured port, credential and Bus version");
        }
    }
    Ok(state)
}

pub(crate) fn reject_legacy_bus(config: &CodezConfig) -> anyhow::Result<()> {
    let port = agent_bus_port(config);
    // A private first-start fixture without a saved port allocates one later.
    if port == 0 && cutex::config::instance::default_ports_forbidden() {
        return Ok(());
    }
    let root = service_root()?;
    check_compatible_listener(port, config.agent_bus_token.as_deref().unwrap_or_default(), &root)
}

fn check_compatible_listener(port: u16, token: &str, root: &std::path::Path) -> anyhow::Result<()> {
    validate_agent_bus_port(port)?;
    wait_for_compatible_listener(port, root, || probe_daemon_peer(port, token, root))
}

fn wait_for_compatible_listener(
    port: u16,
    root: &std::path::Path,
    mut probe: impl FnMut() -> anyhow::Result<Probe>,
) -> anyhow::Result<()> {
    let started = std::time::Instant::now();
    loop {
        let state = probe()?;
        match state {
            Probe::Verified => return Ok(()),
            Probe::Unverified => break,
            _ => (),
        }
        let has_owner = super::agent_bus_server::agent_bus_host_lock_held(root)?;
        if !has_owner {
            match state {
                Probe::Vacant => return Ok(()),
                Probe::ConnectTimedOut => match TcpListener::bind((Ipv4Addr::LOCALHOST, port)) {
                    Ok(_) => return Ok(()),
                    Err(error) if matches!(error.kind(), io::ErrorKind::AddrInUse | io::ErrorKind::PermissionDenied) => (),
                    Err(error) => return Err(error).context("check Agent Bus listener before management startup"),
                },
                _ => (),
            }
        }
        let wait = if has_owner { COMPANION_STARTUP_WAIT } else { LOCAL_STARTUP_WAIT };
        let remaining = wait.saturating_sub(started.elapsed());
        if remaining.is_zero() {
            break;
        }
        checked_operation!(RetrySleep, std::thread::sleep(Duration::from_millis(20).min(remaining)));
    }
    anyhow::bail!("agent_bus_daemon_conflict: listener on port {port} did not prove companion compatibility; stop the old Agent Bus before starting Management")
}

#[cfg(test)]
mod startup_tests {
    use super::*;

    #[test]
    fn management_waits_past_local_timeout_for_owned_bus_startup() {
        let _home = super::super::test_home::IsolatedTestHome::new("bus-startup-guard").unwrap();
        let root = service_root().unwrap();
        cutex::management::client_tokens::ensure_private_dir(&root).unwrap();
        let lock = cutex::platform::file_lock::open_private(&root.join(cutex::agent_bus::service_identity::HOST_LOCK), true).unwrap();
        fs2::FileExt::try_lock_exclusive(&lock).unwrap();
        let port = cutex::config::instance::allocate_isolated_port().unwrap();
        let started = std::time::Instant::now();
        wait_for_compatible_listener(port, &root, || {
            let elapsed = started.elapsed();
            Ok(if elapsed < LOCAL_STARTUP_WAIT {
                Probe::Vacant
            } else if elapsed < LOCAL_STARTUP_WAIT + Duration::from_millis(100) {
                Probe::Unresponsive
            } else {
                Probe::Verified
            })
        }).unwrap();
        assert!(started.elapsed() > LOCAL_STARTUP_WAIT);
        let rejected = wait_for_compatible_listener(port, &root, || Ok(Probe::Unverified));
        assert!(rejected.unwrap_err().to_string().contains("agent_bus_daemon_conflict"));
    }
}

fn start_agent_bus(port: u16, token: &str) -> anyhow::Result<()> {
    let exe = std::env::current_exe().context("Failed to resolve current TethysUNE Core executable")?;
    let log_dir = runtime_dir()?;
    fs::create_dir_all(&log_dir)
        .with_context(|| format!("Failed to create runtime dir: {}", log_dir.display()))?;
    let log_path = log_dir.join("agent-bus.log");
    let stdout = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&log_path)
        .with_context(|| format!("Failed to open log file: {}", log_path.display()))?;
    let stderr = stdout.try_clone().context("Failed to clone bus log file")?;

    let mut child = Command::new(exe);
    child
        .arg("agent")
        .arg("serve")
        .arg("--port")
        .arg(port.to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::from(stdout))
        .stderr(Stdio::from(stderr));
    // Never on the command line (`ps` shows it to every local user): the
    // child reads it from its environment (owner-only) and clears it.
    cutex::config::env::set_child_env(&mut child, cutex::agent_bus::service::AGENT_BUS_SERVE_TOKEN_ENV, token);
    #[cfg(unix)]
    unsafe {
        child.pre_exec(|| {
            if libc::setsid() == -1 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let child = checked_operation!(ProcessStart, child.spawn())
        .with_context(|| format!("Failed to start TethysUNE Core agent bus on port {port}"))?;
    eprintln!("started local Agent Bus PID {} on port {port}", child.id());
    Ok(())
}

pub(crate) fn maybe_patch_live_agent_groups(
    target: &str,
    groups: &[String],
    mode: AgentGroupUpdateMode,
) -> anyhow::Result<Option<String>> {
    let config = load_codez_config();
    let port = agent_bus_port(&config);
    if !agent_bus_healthy(port, config.agent_bus_token.as_deref()) {
        return Ok(None);
    }
    let response = agent_bus_update_agent_groups(&config, target, groups, mode)?;
    Ok(response.agent_id)
}

pub(crate) fn register_agent_bus_handoff(port: u16) {
    // Bridgeboard handoffs are machine-wide: never from an instance or a
    // test process (test port guard).
    if cutex::config::instance::uses_isolated_ports() {
        return;
    }
    if !command_exists_in_path("bridgeboard") {
        return;
    }
    let owner_host = bridgeboard_owner_host_name();
    register_agent_bus_handoff_id(AGENT_BUS_BRIDGE_ID, &owner_host, port);
}

fn register_agent_bus_handoff_id(id: &str, owner_host: &str, port: u16) {
    let id = id.to_string();
    let owner_host = owner_host.to_string();
    std::thread::spawn(move || {
        let _ = checked_operation!(ProcessStart, Command::new("bridgeboard")
            .arg("handoff")
            .arg("--id")
            .arg(id)
            .arg("--title")
            .arg("TethysUNE Core agent bus")
            .arg("--port")
            .arg(port.to_string())
            .arg("--owner-host")
            .arg(owner_host)
            .arg("--pid-from-port")
            .arg("--local-url")
            .arg(agent_bus_health_url(port))
            .arg("--open-url")
            .arg(agent_bus_health_url(port))
            .arg("--health-url")
            .arg(agent_bus_health_url(port))
            .arg("--tunnel-mode")
            .arg("local_forward")
            .arg("--require-healthy")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status());
    });
}

fn bridgeboard_owner_host_name() -> String {
    current_host_name().to_ascii_lowercase()
}

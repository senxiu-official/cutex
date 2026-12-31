use std::fs::{self, File};
use std::io::ErrorKind;
use std::net::{Ipv4Addr, SocketAddr, TcpListener};
use std::path::Path;

use anyhow::Context;
use fs2::FileExt;

use cutex::management::listeners::ListenSpec;
use cutex::management::service::management_port;
use cutex::platform::file_lock;

const DAEMON_LOCK_FILE: &str = "management-daemon.lock";

/// Admission before CLI migrations, directory setup and service workers.
/// The returned file stays open until the management command exits.
pub(crate) fn acquire_daemon_instance(port: Option<u16>, bind: &[String]) -> anyhow::Result<File> {
    let guard = acquire_instance_lock()?;
    let config = cutex::config::store::load_codez_config_checked()?;
    let configured_port = management_port(&config);
    let mut listeners = super::management_listen_specs(bind, config.management_listen.as_deref(), port.unwrap_or(configured_port))?;
    // Also check the saved endpoints when the incoming launcher overrides one
    // on its command line. Old management daemons have no instance file lock.
    if configured_port != 0 && (port.is_some_and(|port| port != configured_port) || !bind.is_empty()) {
        for spec in super::management_listen_specs(&[], config.management_listen.as_deref(), configured_port)? {
            if !listeners.contains(&spec) {
                listeners.push(spec);
            }
        }
    }
    reject_management_listeners(&listeners)?;
    super::agent_bus_runtime::reject_legacy_bus(&config)?;
    Ok(guard)
}

pub(crate) fn acquire_instance_lock() -> anyhow::Result<File> {
    acquire_at(&cutex::config::paths::runtime_dir()?)
}

fn acquire_at(runtime: &Path) -> anyhow::Result<File> {
    cutex::profiles::materialize::create_private_dir_all(runtime)?;
    anyhow::ensure!(fs::symlink_metadata(runtime)?.file_type().is_dir(), "management runtime must be a direct directory: {}", runtime.display());
    // Use the canonical target so two spellings of the same home take the
    // same OS lock, including a home reached through a parent-directory alias.
    let path = runtime.canonicalize()?.join(DAEMON_LOCK_FILE);
    let lock = file_lock::open_private(&path, true)
        .with_context(|| format!("open management daemon lock {}", path.display()))?;
    match lock.try_lock_exclusive() {
        Ok(()) => Ok(lock),
        Err(error) if file_lock::lock_contended(&error) => anyhow::bail!(
            "management_daemon_already_running: a Management daemon or offline command owns this TethysUNE Core home ({})",
            runtime.display(),
        ),
        Err(error) => Err(error).with_context(|| format!("acquire management daemon lock {}", path.display())),
    }
}

fn reject_management_listeners(specs: &[ListenSpec]) -> anyhow::Result<()> {
    for spec in specs {
        // Test bind availability directly. Connecting to a wildcard would
        // probe only one interface and would miss address-specific listeners.
        let endpoint = match spec {
            ListenSpec::Socket(addr) => *addr,
            ListenSpec::Tailscale { port } => SocketAddr::from((Ipv4Addr::UNSPECIFIED, *port)),
        };
        match TcpListener::bind(endpoint) {
            Ok(_) => (),
            // An optional concrete interface can be absent, as in the
            // normal listener startup. The loopback endpoint is still checked.
            Err(error) if error.kind() == ErrorKind::AddrNotAvailable && !endpoint.ip().is_loopback() => (),
            Err(error) if matches!(error.kind(), ErrorKind::AddrInUse | ErrorKind::PermissionDenied) => anyhow::bail!(
                "management_daemon_port_in_use: {endpoint} is unavailable; stop the previous Management daemon before starting this one",
            ),
            Err(error) => return Err(error).with_context(|| format!("check management listener {endpoint} before startup")),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::{Child, Command};
    use std::time::{Duration, Instant};

    #[test]
    fn daemon_instance_child() {
        let Some(runtime) = std::env::var_os("CUTEX_DAEMON_INSTANCE_TEST_CHILD") else { return };
        let runtime = std::path::PathBuf::from(runtime);
        let _owner = acquire_at(&runtime).unwrap();
        fs::write(runtime.join("ready"), []).unwrap();
        let deadline = Instant::now() + Duration::from_secs(15);
        while !runtime.join("exit").is_file() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        std::process::exit(23);
    }

    #[test]
    fn daemon_instance_refuses_the_same_home_until_process_exit() {
        struct OwnChild(Child);
        impl Drop for OwnChild {
            fn drop(&mut self) { let _ = self.0.kill(); let _ = self.0.wait(); }
        }
        let _home = super::super::super::test_home::IsolatedTestHome::new("daemon-instance").unwrap();
        let runtime = cutex::config::paths::runtime_dir().unwrap();
        let mut child = OwnChild(Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "cli_app::management::daemon_instance::tests::daemon_instance_child"])
            .env("CUTEX_DAEMON_INSTANCE_TEST_CHILD", &runtime).spawn().unwrap());
        let deadline = Instant::now() + Duration::from_secs(10);
        while !runtime.join("ready").is_file() {
            assert!(Instant::now() < deadline && child.0.try_wait().unwrap().is_none());
            std::thread::sleep(Duration::from_millis(10));
        }
        let error = acquire_at(&runtime.join(".")).unwrap_err();
        assert!(error.to_string().contains("management_daemon_already_running"), "{error:#}");
        let _independent = acquire_at(&runtime.join("other-home/runtime")).unwrap();
        fs::write(runtime.join("exit"), []).unwrap();
        assert_eq!(child.0.wait().unwrap().code(), Some(23));
        assert!(runtime.join(DAEMON_LOCK_FILE).is_file());
        drop(acquire_at(&runtime).unwrap());
    }

    #[test]
    fn daemon_instance_checks_saved_management_port_even_with_cli_override() {
        let _home = super::super::super::test_home::IsolatedTestHome::new("daemon-legacy-port").unwrap();
        let legacy = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let socket = legacy.local_addr().unwrap();
        let port = cutex::config::instance::allocate_isolated_port().unwrap();
        cutex::config::store::update_codez_config(|config| {
            config.management_port = Some(socket.port());
            Ok(())
        }).unwrap();
        let error = acquire_daemon_instance(Some(port), &["127.0.0.1".into()]).unwrap_err();
        assert!(error.to_string().contains(&format!("management_daemon_port_in_use: {socket}")), "{error:#}");
        drop(legacy);
        drop(acquire_daemon_instance(Some(port), &["127.0.0.1".into()]).unwrap());
    }
}

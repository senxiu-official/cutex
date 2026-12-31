//! Explicit Human service operations. Never invoked by runtime discovery.
use cutex::platform::lock_accounting::checked_operation;
use anyhow::{ensure, Context};
use std::process::Command;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Action { Status, Start, Stop, Restart }

#[derive(Clone, Copy, Debug)]
pub(super) enum Service { Bus, Management }

impl Service {
    pub(super) fn name(self) -> &'static str {
        match self { Self::Bus => "Agent Bus", Self::Management => "Management API" }
    }
    fn unit(self) -> &'static str {
        match self { Self::Bus => "cutex-agent-bus.service", Self::Management => "cutex-management-api.service" }
    }
    #[cfg(target_os = "linux")]
    fn managed_unit(self, layout: Option<&cutex::upgrade::layout::Layout>) -> anyhow::Result<String> {
        let Some(layout) = layout else { return Ok(self.unit().to_string()); };
        let record = layout.read_install()?;
        ensure!(record.os == "linux" && record.service_manager == cutex::upgrade::service_manager::SYSTEMD,
            "installation is not managed by systemd");
        if let Some(dir) = record.unit_dir.as_deref() {
            ensure!(Some(std::path::PathBuf::from(dir)) == cutex::upgrade::service::default_unit_dir(),
                "staged services have no user manager authority");
        }
        let names = cutex::upgrade::service::ServiceNames::checked(&record)?;
        Ok(match self { Self::Bus => names.bus_unit, Self::Management => names.management_unit })
    }
}

pub(super) fn run(service: Service, action: Action) -> anyhow::Result<String> {
    // These controls operate the default instance's machine-wide services.
    cutex::config::instance::refuse_in_instance("Service controls")?;
    if action == Action::Status { return run_inner(service, action); }
    #[cfg(target_os = "linux")]
    let _operation = {
        let layout = supervisor::managed_layout().context("cannot prove ownership of an unmanaged service")?;
        service.managed_unit(Some(&layout))?;
        cutex::upgrade::service_identity::verify(&layout, &cutex::upgrade::service::RealExec)?;
        cutex::upgrade::state::OperationLock::try_acquire(&layout)?.context("upgrade already in progress")?
    };
    let root = cutex::config::paths::runtime_dir()?.join("services");
    std::fs::create_dir_all(&root)?;
    let lock = std::fs::OpenOptions::new().create(true).truncate(false).read(true).write(true)
        .open(root.join(format!("{}.lock", service.unit())))?;
    fs2::FileExt::try_lock_exclusive(&lock).context("A service action is already running")?;
    run_inner(service, action)
}

fn run_inner(service: Service, action: Action) -> anyhow::Result<String> {
    #[cfg(target_os = "linux")]
    {
        let verb = match action { Action::Status => "show", Action::Start => "start", Action::Stop => "stop", Action::Restart => "restart" };
        let layout = supervisor::managed_layout();
        let unit = service.managed_unit(layout.as_ref())?;
        if action != Action::Status {
            let layout = layout.as_ref().context("service installation unavailable")?;
            let exec = &cutex::upgrade::service::RealExec;
            let group = cutex::upgrade::service_identity::verify(layout, exec)?;
            let group = if matches!(service, Service::Bus) && matches!(action, Action::Stop | Action::Restart) {
                cutex::upgrade::service_identity::prepare_stop(&group, exec)?
            } else { group };
            let expected = match service {
                Service::Bus => &group.names().bus_unit,
                Service::Management => &group.names().management_unit,
            };
            ensure!(&unit == expected, "service identity changed");
            cutex::upgrade::service_identity::recheck(&group, exec)?;
        }
        let mut command = Command::new("systemctl");
        command.args(["--user", verb, &unit]);
        if action == Action::Status {
            command.args(["--property=LoadState,ActiveState,SubState,MainPID", "--no-pager"]);
        }
        let output = checked_operation!(ProcessStart, command.output()).context("Cannot run systemctl --user")?;
        ensure!(output.status.success(), "{}: {}", service.name(), String::from_utf8_lossy(&output.stderr));
        if action != Action::Status { return run_inner(service, Action::Status); }
        Ok(format!("{}\n{}", service.name(), String::from_utf8_lossy(&output.stdout).trim()))
    }
    #[cfg(windows)]
    {
        ensure!(cutex::config::env::var_os("CUTEX_TEST_PRIVATE_HOME").is_none(), "real Windows controllers unavailable in a private test home");
        let timeout = std::time::Duration::from_secs(120);
        let config = cutex::config::store::load_codez_config_checked()?;
        let configured = config.windows_service_controller
            .as_deref().filter(|value| !value.trim().is_empty());
        let layout = supervisor::managed_layout();
        let private = cutex::upgrade::supervisor::task::private_host_present()?;
        ensure!(layout.is_none() || (!private && configured.is_none()), "conflicting Windows service controllers");
        if private || configured.is_some() {
            cutex::upgrade::supervisor::task::require_no_public_task(&cutex::upgrade::service::RealExec)?;
        }
        if private {
            let endpoint = runtime_host::endpoint()?.context("private runtime-host is offline")?;
            return runtime_host::run(&endpoint, service, action, timeout);
        }
        if let Some(executable) = configured {
            let logs = cutex::config::paths::runtime_dir()?.join("services");
            return controller::run(executable, &logs, service, action, timeout);
        }
        if let Some(layout) = layout {
            let _operation = if action == Action::Status { None } else {
                let names = cutex::upgrade::service::ServiceNames::checked(&layout.read_install()?)?;
                cutex::upgrade::supervisor::task::verify(&layout,&names.task_name,&cutex::upgrade::service::RealExec)?;
                Some(cutex::upgrade::state::OperationLock::try_acquire(&layout)?.context("upgrade already in progress")?)
            };
            return supervisor::run(&layout, service, action, timeout);
        }
        anyhow::bail!(
            "No Windows service manager found: run `cutex service install` (managed install), or start the runtime-host of a hand-deployed host"
        )
    }
    #[cfg(not(any(target_os = "linux", windows)))]
    anyhow::bail!("Service controls currently support Linux and Windows")
}


#[cfg(any(windows, test))]
#[path = "service_controller.rs"]
mod controller;

#[cfg(any(windows, target_os = "linux", test))]
#[path = "service_supervisor.rs"]
mod supervisor;

#[cfg(any(windows, test))]
#[path = "runtime_host_controller.rs"]
mod runtime_host;


#[cfg(all(test,target_os = "linux"))]
mod tests {
    use super::*;
    use cutex::upgrade::service::{BUS_UNIT, MANAGEMENT_UNIT, NEW_BUS_UNIT, NEW_MANAGEMENT_UNIT};

    #[test]
    fn reads_the_recorded_family_and_rejects_foreign_or_staged_units() {
        let dir = std::env::temp_dir().join(format!("service-family-{}",uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let layout = cutex::upgrade::layout::Layout::at(&dir);
        let write = |record: &serde_json::Value| std::fs::write(layout.install_record_path(), record.to_string()).unwrap();
        let mut record = serde_json::json!({
            "schema":"cutex/install/v1", "os":"linux", "serviceManager":"systemd",
            "channel":"release", "createdAt":"2026-10-16T00:00:00Z", "activeRelease":"r1"
        });
        write(&record);
        assert_eq!(Service::Bus.managed_unit(Some(&layout)).unwrap(), BUS_UNIT);
        assert_eq!(Service::Management.managed_unit(Some(&layout)).unwrap(), MANAGEMENT_UNIT);
        record["busUnit"] = NEW_BUS_UNIT.into();
        write(&record);
        assert!(Service::Bus.managed_unit(Some(&layout)).is_err());
        record["managementUnit"] = NEW_MANAGEMENT_UNIT.into();
        write(&record);
        assert_eq!(Service::Bus.managed_unit(Some(&layout)).unwrap(), NEW_BUS_UNIT);
        assert_eq!(Service::Management.managed_unit(Some(&layout)).unwrap(), NEW_MANAGEMENT_UNIT);
        record["unitDir"] = serde_json::json!(dir);
        write(&record);
        assert!(Service::Management.managed_unit(Some(&layout)).is_err());
        record["busUnit"] = "other.service".into();
        record["unitDir"] = serde_json::Value::Null;
        write(&record);
        assert!(Service::Management.managed_unit(Some(&layout)).is_err());
        assert!(!layout.upgrade_dir().exists());
        std::fs::remove_dir_all(dir).unwrap();
    }
}

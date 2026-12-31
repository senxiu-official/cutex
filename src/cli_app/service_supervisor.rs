//! Windows managed installs: the `cutex service run` supervisor (started by
//! the single logon task recorded by `cutex service install`)
//! owns the Agent Bus and the Management API as one unit. Start brings
//! both up (starting the task first when no supervisor runs); Stop and
//! Restart act on both, Management first.
use super::{Action, Service};
use cutex::upgrade::layout::Layout;
use cutex::upgrade::service::{RealExec, ServiceNames};
use anyhow::ensure;
use cutex::upgrade::supervisor::{self, ChildStatus};
use std::time::Duration;

#[cfg_attr(not(any(windows, test)), allow(dead_code))]
pub(super) fn run(layout: &Layout, service: Service, action: Action, timeout: Duration) -> anyhow::Result<String> {
    run_with(layout, service, action, timeout, |name, start| {
        if start {
            supervisor::task::start(layout, name, &RealExec)?;
        } else {
            let task = supervisor::task::verify(layout, name, &RealExec)?;
            ensure!(task.enabled, "supervisor task is disabled for maintenance");
            supervisor::task::verify_live(layout)?;
        }
        Ok(())
    })
}

fn run_with(
    layout: &Layout, service: Service, action: Action, timeout: Duration,
    check: impl Fn(&str, bool) -> anyhow::Result<()>,
) -> anyhow::Result<String> {
    let record = layout.read_install()?;
    ensure!(record.os == "windows" && record.service_manager == cutex::upgrade::service_manager::SUPERVISOR,
        "installation has a different service manager");
    let name = ServiceNames::checked(&record)?.task_name;
    // Human Stop leaves the supervisor in place. Only the upgrade runner
    // disables the task and exits the supervisor before replacing bin.
    let request = |desired| -> anyhow::Result<()> {
        check(&name, false)?;
        let seq = supervisor::request(layout, desired, "human service")?;
        let status = supervisor::wait_ack(layout, seq, timeout)?;
        ensure!(status.desired == desired, "unexpected supervisor acknowledgement");
        Ok(())
    };
    if matches!(action, Action::Stop | Action::Restart) {
        if supervisor::running_checked(layout)? {
            request(supervisor::Desired::Stopped)?;
        } else {
            supervisor::task::require_children_stopped(layout)?;
        }
    }
    if matches!(action, Action::Start | Action::Restart) {
        if !supervisor::running_checked(layout)? {
            check(&name, true)?;
            let deadline = std::time::Instant::now() + timeout;
            while !supervisor::running_checked(layout)? {
                ensure!(std::time::Instant::now() < deadline, "supervisor did not start");
                std::thread::sleep(Duration::from_millis(200));
            }
        }
        request(supervisor::Desired::Running)?;
    }
    summarize(layout, service, action)
}

#[cfg_attr(not(any(windows, test)), allow(dead_code))]
fn summarize(layout: &Layout, service: Service, action: Action) -> anyhow::Result<String> {
    let running = supervisor::running_checked(layout)?;
    let status = supervisor::read_status(layout);
    let child = status.as_ref().map(|status| match service {
        Service::Bus => &status.bus,
        Service::Management => &status.management,
    });
    let state = match (running, child) {
        (true, Some(child)) => child.state.clone(),
        // A supervisor that died leaves its children running (the next one
        // adopts them); without one nothing restarts them.
        (false, Some(ChildStatus { pid: Some(_), .. })) => "unsupervised".into(),
        _ => "stopped".into(),
    };
    let mut text = format!(
        "{} · TethysUNE Core supervisor ({})\nState: {state} · Supervisor: {}",
        service.name(),
        layout.base.display(),
        if running { "running" } else { "not running" }
    );
    if let Some(child) = child.filter(|_| running) {
        if let Some(pid) = child.pid {
            text.push_str(&format!("\nPID: {pid}"));
        }
        if child.restarts > 0 {
            text.push_str(&format!("\nRestarts: {}", child.restarts));
        }
        if let Some(exit) = &child.last_exit {
            text.push_str(&format!("\nLast exit: {exit}"));
        }
    }
    if matches!(action, Action::Stop | Action::Restart) {
        text.push_str("\nThe supervisor runs Agent Bus and Management API together: both were stopped");
        if action == Action::Restart {
            text.push_str(" and started again");
        }
        text.push('.');
    }
    if let Some(dir) = supervisor::log_dir_hint() {
        text.push_str(&format!("\nLogs: {}", dir.display()));
    }
    Ok(text)
}

/// A platform default on disk is insufficient to bind a hand-deployed CLI.
pub(super) fn managed_layout() -> Option<Layout> {
    Layout::detect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use cutex::upgrade::supervisor::{Control, Desired, Status, STATUS_SCHEMA};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    fn layout() -> Layout {
        let dir = std::env::temp_dir().join(format!("cutex-svc-supervisor-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(dir.join("run")).unwrap();
        std::fs::write(
            dir.join("install.json"),
            serde_json::json!({
                "schema": "cutex/install/v1", "os": "windows", "serviceManager": "cutex-supervisor",
                "channel": "release", "createdAt": "2026-10-16T00:00:00Z", "activeRelease": "r1",
                "taskName": "\\Cutex-test\\cutex-supervisor"
            })
            .to_string(),
        )
        .unwrap();
        Layout::at(dir)
    }

    fn run(layout: &Layout, service: Service, action: Action, timeout: Duration) -> anyhow::Result<String> {
        run_with(layout, service, action, timeout, |name,start| {
            assert_eq!(name, r"\Cutex-test\cutex-supervisor");
            assert!(!start, "the fixture holds the supervisor lock");
            Ok(())
        })
    }

    #[test]
    fn rejects_foreign_names_and_refuses_replaced_registration_before_control() {
        let layout = layout();
        let stop = Arc::new(AtomicBool::new(false));
        let handle = fake_supervisor(&layout, stop.clone());
        let err = run_with(&layout, Service::Bus, Action::Restart, Duration::ZERO, |_,_| anyhow::bail!("changed")).unwrap_err();
        assert!(err.to_string().contains("changed"));
        let mut record = layout.read_install().unwrap();
        record.task_name = Some(r"\Other\cutex-supervisor".into());
        layout.write_install(&record).unwrap();
        assert!(run(&layout, Service::Bus, Action::Stop, Duration::ZERO).is_err());
        stop.store(true, Ordering::SeqCst);
        assert!(handle.join().unwrap().is_empty());
        assert!(!supervisor::control_path(&layout).exists());
        std::fs::remove_dir_all(&layout.base).unwrap();
    }

    fn child(state: &str, pid: Option<u32>) -> ChildStatus {
        ChildStatus { state: state.into(), pid, ..Default::default() }
    }

    fn write_status(layout: &Layout, desired: Desired, ack_seq: u64) {
        let (bus, management) = if desired == Desired::Running {
            (child("running", Some(11)), child("running", Some(12)))
        } else {
            (child("stopped", None), child("stopped", None))
        };
        let status = Status {
            schema: STATUS_SCHEMA.into(),
            pid: std::process::id(),
            version: "test".into(),
            started_at: "t".into(),
            heartbeat_at: "t".into(),
            desired,
            ack_seq,
            bus,
            management,
        };
        cutex::config::atomic::write_private_pretty_json_atomic(&supervisor::status_path(layout), &status, "test").unwrap();
    }

    /// A stand-in supervisor: holds the lock and acknowledges control requests.
    fn fake_supervisor(layout: &Layout, stop: Arc<AtomicBool>) -> std::thread::JoinHandle<Vec<Desired>> {
        let layout = layout.clone();
        let lock = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(supervisor::lock_path(&layout))
            .unwrap();
        fs2::FileExt::lock_exclusive(&lock).unwrap();
        write_status(&layout, Desired::Running, 0);
        std::thread::spawn(move || {
            let _lock = lock;
            let mut seen = Vec::new();
            let mut acked = 0;
            while !stop.load(Ordering::SeqCst) {
                if let Some(Control { seq, desired, .. }) = supervisor::read_control(&layout) {
                    if seq > acked {
                        seen.push(desired);
                        acked = seq;
                        write_status(&layout, desired, seq);
                    }
                }
                std::thread::sleep(Duration::from_millis(20));
            }
            seen
        })
    }

    #[test]
    fn status_without_supervisor_reports_stopped_or_unsupervised() {
        let layout = layout();
        let text = run(&layout, Service::Bus, Action::Status, Duration::from_secs(5)).unwrap();
        assert!(text.contains("State: stopped") && text.contains("Supervisor: not running"), "{text}");
        // Stop with no supervisor: nothing to do, no schtasks call.
        assert!(run(&layout, Service::Management, Action::Stop, Duration::from_secs(5)).unwrap().contains("both were stopped"));
        write_status(&layout, Desired::Running, 0);
        let text = run(&layout, Service::Management, Action::Status, Duration::from_secs(5)).unwrap();
        assert!(text.contains("State: unsupervised"), "{text}");
        std::fs::remove_dir_all(&layout.base).unwrap();
    }

    #[test]
    fn stopping_with_an_old_child_receipt_does_not_control_the_reused_pid() {
        let layout = layout();
        write_status(&layout, Desired::Running, 0);
        let mut status = supervisor::read_status(&layout).unwrap();
        status.bus.pid = Some(std::process::id());
        status.management.pid = None;
        let save = |status: &Status| {
            cutex::config::atomic::write_private_pretty_json_atomic(&supervisor::status_path(&layout), status, "test").unwrap();
        };
        save(&status);
        assert!(run(&layout, Service::Bus, Action::Stop, Duration::ZERO).is_err());
        status.bus.process_started_at = Some("2000-01-01T00:00:00Z".into());
        save(&status);
        run(&layout, Service::Bus, Action::Stop, Duration::ZERO).unwrap();
        assert!(!supervisor::control_path(&layout).exists());
        std::fs::remove_dir_all(&layout.base).unwrap();
    }

    #[test]
    fn start_stop_restart_go_through_the_supervisor_control_file() {
        let layout = layout();
        let stop = Arc::new(AtomicBool::new(false));
        let handle = fake_supervisor(&layout, stop.clone());
        let text = run(&layout, Service::Management, Action::Status, Duration::from_secs(5)).unwrap();
        assert!(text.contains("State: running") && text.contains("PID: 12"), "{text}");
        let text = run(&layout, Service::Bus, Action::Stop, Duration::from_secs(5)).unwrap();
        assert!(text.contains("State: stopped") && text.contains("both were stopped"), "{text}");
        let text = run(&layout, Service::Bus, Action::Start, Duration::from_secs(5)).unwrap();
        assert!(text.contains("State: running") && text.contains("PID: 11"), "{text}");
        let text = run(&layout, Service::Management, Action::Restart, Duration::from_secs(5)).unwrap();
        assert!(text.contains("State: running") && text.contains("started again"), "{text}");
        stop.store(true, Ordering::SeqCst);
        let seen = handle.join().unwrap();
        assert_eq!(seen, vec![Desired::Stopped, Desired::Running, Desired::Stopped, Desired::Running]);
        std::fs::remove_dir_all(&layout.base).unwrap();
    }
}

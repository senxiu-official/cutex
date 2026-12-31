//! Local management and process observations for the real ledger, stop,
//! selector swap, unit changes, start, settlement and repeated resume paths.
use super::*;
use crate::upgrade::{
    control,
    host::RealHost,
    manifest::Migration,
    runner::{self, Host, Plan, Snapshot},
    state::{Busy, Phase, Run},
    swap,
};
use std::{
    cell::RefCell,
    collections::BTreeMap,
    time::{Duration, Instant},
};

thread_local! {
    static PROCESSES: RefCell<BTreeMap<u32, (String,PathBuf)>> = RefCell::new(BTreeMap::new());
}

pub(super) fn start(pid: u32, name: &str, exe: &Path) {
    PROCESSES.with(|entries| {
        assert!(entries
            .borrow_mut()
            .insert(pid, (name.into(), exe.canonicalize().unwrap()))
            .is_none());
    });
}

pub(super) fn stop(pid: u32) {
    PROCESSES.with(|entries| {
        assert!(entries.borrow_mut().remove(&pid).is_some());
    });
}

pub(super) fn count() -> usize {
    PROCESSES.with(|entries| entries.borrow().len())
}

pub(in crate::upgrade::service_identity) fn process(
    program: &Path,
    name: &str,
    pid: u32,
    cgroup: &str,
) -> Option<Result<String>> {
    PROCESSES.with(|entries| {
        let entries = entries.borrow();
        let (unit, exe) = entries.get(&pid)?;
        Some((|| {
            ensure!(
                name == unit
                    && *exe == program.canonicalize()?
                    && cgroup == format!("/fixture/{name}"),
                "wrong process group"
            );
            Ok(format!("birth-{pid}"))
        })())
    })
}

struct Managed<'a> {
    host: &'a RealHost,
    layout: &'a Layout,
    exec: &'a dyn Exec,
    stops: std::cell::Cell<usize>,
    ready: bool,
}

impl Host for Managed<'_> {
    fn stop_services(&self) -> Result<()> {
        self.stops.set(self.stops.get() + 1);
        self.host.stop_services_with(self.exec)?;
        ensure!(count() == 0, "target writers still running");
        Ok(())
    }
    fn start_services(&self) -> Result<()> {
        self.host.start_fenced_with(
            self.exec,
            &UnixControl {
                layout: self.layout,
                exec: self.exec,
            },
        )
    }
    fn activate(&self, release: &str) -> Result<String> {
        self.host.verify_fence_with(self.exec, false)?;
        let previous = swap::activate(self.layout, release)?;
        let run = crate::upgrade::state::State::try_load(self.layout)?
            .run
            .unwrap();
        crate::upgrade::aliases::rollback(self.layout, &run.run_id)?;
        Ok(previous)
    }
    fn verify_binding(&self, release: &str) -> Result<()> {
        ensure!(
            self.layout.verify_install()?.active_release == release
                && verify(self.layout, self.exec)?
                    .observations()
                    .iter()
                    .all(|o| o.running)
                && count() == 2,
            "wrong live service pair"
        );
        Ok(())
    }
    fn wait_ready(&self, _: Duration) -> Result<()> {
        ensure!(self.ready, "management readiness timed out");
        self.verify_binding(&self.layout.active_release()?)
    }
    fn snapshot(&self) -> Result<Snapshot> {
        Ok(Snapshot {
            release: Some(self.layout.active_release()?),
            ..Default::default()
        })
    }
    fn record(&self, run: &Run) -> Result<()> {
        let mut tx = self.host.take_transaction()?;
        tx.record(self.layout, run)?;
        self.host.attach_transaction(tx)
    }
    fn rollback_prep(&self, _: &str, _: &[Migration]) -> Result<Vec<String>> {
        Ok(vec![])
    }
    fn restore_selection(&self, _: &Path, _: &Path) -> Result<Vec<String>> {
        Ok(vec![])
    }
    fn busy(&self) -> Result<Vec<Busy>> {
        unreachable!()
    }
    fn set_offline(&self, _: &str) -> Result<()> {
        unreachable!()
    }
    fn set_online(&self, _: &str) -> Result<()> {
        unreachable!()
    }
    fn package_run_all(&self) -> Result<Option<String>> {
        unreachable!()
    }
    fn revert_package_run(&self, _: &str) -> Result<()> {
        unreachable!()
    }
    fn preflight_continuity(&self) -> Result<()> {
        unreachable!()
    }
    fn restore_withdrawn_login(&self, _: &Run) -> Result<()> {
        unreachable!()
    }
    fn restore_unswitched(&self, _: &str) -> Result<()> {
        unreachable!()
    }
    fn backup(&self, _: &Path) -> Result<()> {
        unreachable!()
    }
    fn select_runtime(&self, _: &str) -> Result<bool> {
        unreachable!()
    }
    fn move_aside(&self, _: &str, _: &Path) -> Result<bool> {
        unreachable!()
    }
    fn cancel_requested(&self, _: &str) -> bool {
        unreachable!()
    }
    fn sleep(&self, _: Duration) {
        unreachable!()
    }
    fn now(&self) -> Instant {
        Instant::now()
    }
}

pub(super) fn resume(
    request: &crate::config::identity::Request,
    layout: &Layout,
    active: &Run,
    exec: &dyn Exec,
) -> Result<()> {
    let run_id = &active.run_id;
    let dir = layout.run_dir(run_id);
    let selected = layout.verify_install()?.active_release;
    let predecessor = selected == active.from_release;
    let resume = || {
        control::resume_service_test(request, exec, layout, run_id, |mut run, tx, position| {
            assert_eq!(
                position == control::SwitchPosition::Predecessor,
                predecessor
            );
            let mut host =
                RealHost::for_service_test(layout, request.user_home.join(".cutex"), tx, &run)?;
            let tx = host.take_transaction()?;
            host.resume_switch(&run, tx, exec, position)?;
            let plan = Plan {
                to_release: run.to_release.clone(),
                to_commit: None,
                mode: run.mode,
                class: run.class,
                migrations: vec![],
                capabilities_added: vec![],
                capabilities_removed: vec![],
                package_run: run.package_run,
                max_wait: Duration::ZERO,
                ready_timeout: Duration::ZERO,
                run_dir: dir.clone(),
                selection_backup: None,
            };
            let managed = Managed {
                host: &host,
                layout,
                exec,
                stops: Default::default(),
                ready: true,
            };
            runner::rollback_interrupted(&mut run, &plan, &managed, position)?;
            assert_eq!(managed.stops.get(), usize::from(!predecessor));
            assert_eq!(run.phase, Phase::RolledBack, "{:?}", run.needs_owner);
            host.take_transaction()?.finish(layout, &run, &[])?;
            Ok(run)
        })
    };
    assert!(
        control::resume_service_test(request, exec, layout, "wrong-run", |_, _, _| panic!(
            "resumed an unrelated operation"
        ))
        .is_err()
    );
    let proof = dir.join("withdrawal.json");
    let original = fs::read(&proof)?;
    fs::write(&proof, b"{}")?;
    assert!(resume().is_err());
    assert_eq!(layout.active_release()?, selected);
    fs::write(proof, original)?;
    if predecessor {
        // Even a well-formed same-run startup receipt may not change which
        // of the original services are allowed to start.
        let path = dir.join("service-startup.json");
        let original = fs::read(&path)?;
        let mut edited: serde_json::Value = serde_json::from_slice(&original)?;
        edited["running"][1] = false.into();
        fs::write(&path, serde_json::to_vec(&edited)?)?;
        assert!(resume().is_err());
        assert_eq!(count(), 0);
        fs::write(path, original)?;
    }
    let result = resume()?;
    assert_eq!(result.phase, Phase::RolledBack);
    let repeated = control::resume_service_test(request, exec, layout, run_id, |_, _, _| {
        panic!("replayed a settled switch")
    })?;
    assert_eq!(result, repeated);
    Ok(())
}

pub(super) fn fail_readiness(host: &RealHost, layout: &Layout, exec: &dyn Exec) {
    let target = Managed {
        host,
        layout,
        exec,
        stops: Default::default(),
        ready: false,
    };
    target.verify_binding("0.3.1").unwrap();
    assert!(target.wait_ready(Duration::ZERO).is_err());
}

// Exercise the same template selector on launchd's POSIX definitions at
// each interruption boundary without starting or contacting launchd.
pub(super) fn assert_plists(layout: &Layout, names: &ServiceNames, converted: usize) {
    let home = Path::new("");
    let mut forward = layout.read_install().unwrap();
    forward.active_release = "0.3.1".into();
    forward.previous_release = Some("0.3.0".into());
    let mut reverse = forward.clone();
    reverse.active_release = "0.3.0".into();
    reverse.previous_release = Some("0.3.1".into());
    for i in 0..2 {
        let definition = Definition {
            layout,
            names,
            home,
            bus: i == 0,
            mac: true,
        };
        let original = expected(layout, names, Some(home), i == 0, true);
        let mut plist = original.clone();
        if i < converted {
            plist = definition
                .rebind(&plist, "tethys-une-core", Some("cutex"), true, &forward)
                .unwrap()
                .1
                .unwrap();
            assert_ne!(plist, original);
        }
        if let Some(next) = definition
            .rebind(&plist, "cutex", Some("tethys-une-core"), true, &reverse)
            .unwrap()
            .1
        {
            plist = next;
        }
        assert_eq!(plist.as_bytes(), original.as_bytes());
    }
}

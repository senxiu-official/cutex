//! Exercise the real reservation, withdrawal, resume and settlement. The
//! scheduler fixture supplies task observations without invoking PowerShell.
use super::*;
use crate::upgrade::{
    aliases, backup,
    host::RealHost,
    program_pair::ProgramPair,
    runner::{Host, Snapshot},
    service::{ServiceControl, ServiceNames},
    state::Busy,
    supervisor::task,
    swap,
};
use anyhow::{ensure, Result};
use std::{fs, time::Instant};

struct Predecessor<'a> {
    host: &'a RealHost,
    layout: &'a Layout,
    exec: &'a dyn Exec,
    keys: &'a [PublicKey],
    name: String,
}

impl ServiceControl for Predecessor<'_> {
    fn stop_all(&self) -> Result<()> {
        panic!("duplicate stop")
    }
    fn start_all(&self) -> Result<()> {
        ensure!(
            task::start_for_upgrade(self.layout, &self.name, self.exec)?,
            "expected the original running task"
        );
        Ok(())
    }
}

impl Host for Predecessor<'_> {
    fn record(&self, run: &Run) -> Result<()> {
        let mut tx = self.host.take_transaction()?;
        tx.record_with_keys(self.layout, run, self.keys)?;
        self.host.attach_transaction(tx)
    }
    fn start_services(&self) -> Result<()> {
        self.host.start_fenced_with(self.exec, self)
    }
    fn wait_ready(&self, _: Duration) -> Result<()> {
        self.verify_binding("0.3.1")
    }
    fn verify_binding(&self, release: &str) -> Result<()> {
        let task = task::verify(self.layout, &self.name, self.exec)?;
        ensure!(
            task.enabled && task.running && self.layout.verify_install()?.active_release == release,
            "original task unavailable"
        );
        Ok(())
    }
    fn snapshot(&self) -> Result<Snapshot> {
        Ok(Snapshot {
            release: Some(self.layout.active_release()?),
            ..Default::default()
        })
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
    fn stop_services(&self) -> Result<()> {
        panic!("duplicate stop")
    }
    fn restore_unswitched(&self, _: &str) -> Result<()> {
        unreachable!()
    }
    fn restore_withdrawn_login(&self, _: &Run) -> Result<()> {
        unreachable!()
    }
    fn backup(&self, _: &Path) -> Result<()> {
        unreachable!()
    }
    fn activate(&self, _: &str) -> Result<String> {
        panic!("selector already at predecessor")
    }
    fn select_runtime(&self, _: &str) -> Result<bool> {
        unreachable!()
    }
    fn restore_selection(&self, _: &Path, _: &Path) -> Result<Vec<String>> {
        unreachable!()
    }
    fn move_aside(&self, _: &str, _: &Path) -> Result<bool> {
        unreachable!()
    }
    fn rollback_prep(&self, _: &str, _: &[Migration]) -> Result<Vec<String>> {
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

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::upgrade) enum Interrupt {
    BeforeCopy,
    MainCopied,
    OldCommand,
    MissingCommand,
    ForeignCommand,
}

pub(in crate::upgrade) fn interrupt(
    request: &Request,
    layout: &Layout,
    home: &Path,
    exec: &dyn Exec,
    keys: &[PublicKey],
    point: Interrupt,
) -> Result<()> {
    let mut run = Run::new(
        RunKind::Apply,
        "0.3.1",
        "0.3.2",
        Mode::Full,
        MigrationClass::ReloadSafe,
        60,
        PackageRun::None,
    );
    run.requested_by = Some("bootstrap".into());
    let Claim::Execute(lease) = identity::reserve_runner_for(request, layout, &run, exec)? else {
        anyhow::bail!("expected an exclusive upgrade lease");
    };
    let dir = layout.run_dir(&run.run_id);
    let backup = dir.join("backup");
    let mut tx = Transaction::new(lease, layout, &run)?;
    state::record_run(layout, &run)?;
    aliases::snapshot_for_runner(layout, &run.run_id)?;
    tx.remember_previous(layout, &run)?;
    let host = RealHost::for_service_test(layout, home.into(), tx, &run)?;
    run.enter(Phase::Stopping, None);
    host.record(&run)?;
    host.stop_services_with(exec)?;
    run.enter(Phase::BackingUp, None);
    run.backup_dir = Some(backup.display().to_string());
    host.record(&run)?;
    host.verify_fence_with(exec, false)?;
    let fingerprint = crate::runtime::continuity::fingerprint_for_home(home)?;
    backup::backup(home, &backup)?;
    let mut tx = host.take_transaction()?;
    tx.snapshot(&fingerprint)?;
    host.attach_transaction(tx)?;
    run.enter(Phase::Swapping, None);
    host.record(&run)?;
    let install = fs::read(layout.install_record_path())?;
    let slot = layout
        .bin_dir()
        .join(ProgramPair::for_release(&run.to_release)?.main_name());
    if !matches!(point, Interrupt::BeforeCopy | Interrupt::MainCopied) {
        // The selector has committed, but aliases::apply has not rebound the task.
        swap::activate(layout, &run.to_release)?;
        let command = layout.bin_dir().join(crate::upgrade::layout::CUTEX_EXE);
        if point != Interrupt::OldCommand {
            fs::remove_file(&command)?;
        }
        if point == Interrupt::ForeignCommand {
            // Even byte-identical copies are not the managed hard link.
            fs::copy(&slot, &command)?;
        }
        drop(host);
        let stable = || -> Result<_> {
            let id = |path: &std::path::Path| crate::platform::private_fs::identity(&fs::File::open(path)?);
            Ok((
                fs::read(layout.install_record_path())?,
                id(&slot)?,
                command.try_exists()?.then(|| id(&command)).transpose()?,
            ))
        };
        let before = stable()?;
        let withdrawn = task::inspect(exec)?;
        assert_eq!(layout.verify_install()?.active_release, run.to_release);
        let result = resume_service_test(request, exec, layout, &run.run_id, |_, _, _| {
            panic!("incomplete supervisor command reached rollback")
        })?;
        assert_eq!(result.phase, Phase::NeedsOwner);
        let notice = result.needs_owner.as_ref().unwrap();
        assert!(notice.reason.contains("supervisor command"));
        assert_eq!(*notice, transaction::windows_switch_notice(&run.run_id, true));
        assert!(resume_service_test(request, exec, layout, &run.run_id, |_, _, _| {
            panic!("replayed interrupted switch")
        }).is_err());
        assert_eq!(State::try_load(layout)?.run.as_ref(), Some(&result));
        assert_eq!(stable()?, before);
        assert_eq!(task::inspect(exec)?, withdrawn);
        backup::verify_selection(&backup, home)?;
        return Ok(());
    }
    let copied = point == Interrupt::MainCopied;
    if copied {
        // A fresh install can already expose this name as a hard link.
        // Model BinSwap::copy moving that alias aside before the first copy.
        swap::verify_pre_activation_bin(layout, &run.from_release, &run.to_release)?;
        if slot.try_exists()? {
            fs::rename(&slot, slot.with_extension("exe.old-fixture"))?;
        }
        fs::copy(layout.release_executable(&run.to_release), &slot)?;
    }
    drop(host); // Runner died before publishing the target pair or install record.
    assert_eq!(layout.verify_install()?.active_release, run.from_release);
    assert_eq!(
        swap::verify_pre_activation_bin(layout, &run.from_release, &run.to_release).is_err(),
        copied
    );
    let result = resume_service_test(
        request,
        exec,
        layout,
        &run.run_id,
        |mut resumed, tx, position| {
            assert!(!copied, "partial copy authorized a restart");
            assert_eq!(position, SwitchPosition::Predecessor);
            let mut host = RealHost::for_service_test(layout, home.into(), tx, &resumed)?;
            let tx = host.take_transaction()?;
            host.resume_switch(&resumed, tx, exec, position)?;
            let plan = Plan {
                to_release: resumed.to_release.clone(),
                to_commit: None,
                mode: resumed.mode,
                class: resumed.class,
                migrations: vec![],
                capabilities_added: vec![],
                capabilities_removed: vec![],
                package_run: resumed.package_run,
                max_wait: Duration::ZERO,
                ready_timeout: Duration::ZERO,
                run_dir: dir.clone(),
                selection_backup: None,
            };
            let service = Predecessor {
                host: &host,
                layout,
                exec,
                keys,
                name: ServiceNames::for_layout(layout)?.task_name,
            };
            runner::rollback_interrupted(&mut resumed, &plan, &service, position)?;
            assert_eq!(
                resumed.phase,
                Phase::RolledBack,
                "{:?}",
                resumed.needs_owner
            );
            host.take_transaction()?.finish(layout, &resumed, keys)?;
            Ok(resumed)
        },
    )?;
    assert_eq!(fs::read(layout.install_record_path())?, install);
    assert_eq!(State::try_load(layout)?.run.as_ref(), Some(&result));
    if copied {
        assert_eq!(result.phase, Phase::NeedsOwner);
        assert_eq!(
            result.needs_owner,
            Some(transaction::windows_switch_notice(&run.run_id, false))
        );
        assert_eq!(
            fs::read(slot)?,
            fs::read(layout.release_executable(&run.to_release))?
        );
    } else {
        assert_eq!(result.phase, Phase::RolledBack);
        assert_eq!(result.error.as_ref().unwrap().code, "switch_interrupted");
        assert_eq!(
            resume_service_test(request, exec, layout, &run.run_id, |_, _, _| panic!(
                "replayed switch"
            ))?,
            result
        );
    }
    Ok(())
}

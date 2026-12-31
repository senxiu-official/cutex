use super::*;
use std::cell::{Cell, RefCell};

const SID: &str = "S-1-5-21-47";

#[derive(Default)]
pub(crate) struct Scheduler {
    pub actions: RefCell<Vec<String>>,
    pub fail_start: Cell<bool>,
    tasks: RefCell<Vec<Observation>>,
    reject_query: Cell<bool>,
    private: Cell<bool>,
    changed: Cell<bool>,
    changed_on_disable: Cell<bool>,
    disable_reply: Cell<Option<std::io::Result<String>>>,
    pub(crate) exit_on_disable: Cell<bool>,
    fail_enable: Cell<bool>,
}

fn registration(base: &Path, name: &str) -> Observation {
    Observation {
        name: name.into(),
        base: base.into(),
        enabled: false,
        running: false,
        sid: SID.into(),
        trigger: SID.into(),
        arguments: "service run".into(),
        command: base.join("bin").join(CUTEX_EXE),
        fingerprint: "managed-1".into(),
        definition: "stable-definition".into(),
        description: format!(
            "cutex supervisor: keeps the cutex Agent Bus and Management API running ({})",
            service::UNIT_MARKER
        ),
    }
}

impl Scheduler {
    /// Simulate the one registered task finishing independently of a request.
    pub(crate) fn exit(&self) {
        let mut tasks = self.tasks.borrow_mut();
        assert_eq!(tasks.len(), 1);
        tasks[0].running = false;
    }
}

impl Exec for Scheduler {
    fn run(&self, program: &str, args: &[String]) -> Result<String> {
        ensure!(program.ends_with("powershell.exe"), "unexpected program");
        let script = args.last().unwrap();
        let encoded = script.strip_prefix("$payload='").unwrap().split_once('\'').unwrap().0;
        let request: Value = serde_json::from_slice(&STANDARD.decode(encoded)?)?;
        let action = request["action"].as_str().unwrap();
        let mut tasks = self.tasks.borrow_mut();
        if action == "inspect" {
            ensure!(!self.reject_query.get(), "access denied");
            return Ok(serde_json::to_string(&Inventory {
                sid: SID.into(),
                tasks: tasks.clone(),
                private: self.private.get(),
            })?);
        }
        let name = request["name"].as_str().unwrap();
        assert_eq!(request["sid"], SID);
        if action == "create" {
            ensure!(tasks.is_empty(), "no overwrite");
            let xml = request["xml"].as_str().unwrap();
            assert!(xml.contains("<Enabled>false</Enabled>") && xml.contains("<Enabled>true</Enabled>"));
            tasks.push(registration(Path::new(request["base"].as_str().unwrap()), name));
        } else {
            ensure!(
                tasks.len() == 1
                    && tasks[0].name == name
                    && request["fingerprint"] == tasks[0].fingerprint
                    && !self.changed.get(),
                "task changed"
            );
            match action {
                "enable" => {
                    ensure!(!self.fail_enable.get(), "could not restore login");
                    tasks[0].enabled = true;
                    tasks[0].fingerprint = "enabled".into();
                }
                "disable" => {
                    tasks[0].enabled = false;
                    tasks[0].fingerprint = "disabled".into();
                    if self.changed_on_disable.get() {
                        tasks[0].definition = "changed".into();
                    }
                    if self.exit_on_disable.get() {
                        tasks[0].running = false;
                    }
                }
                "run" => {
                    ensure!(tasks[0].enabled && !self.fail_start.get(), "cannot run");
                    tasks[0].running = true;
                }
                "delete" => {
                    assert!(!tasks[0].enabled && !tasks[0].running);
                    tasks.clear();
                }
                _ => panic!("unexpected scheduler action"),
            }
        }
        self.actions.borrow_mut().push(action.into());
        if action == "disable" {
            if let Some(reply) = self.disable_reply.take() {
                return Ok(reply?);
            }
        }
        Ok(String::new())
    }
}

fn layout(name: &str) -> Layout {
    let base = std::env::temp_dir().join(format!("supervisor 字 & {}", uuid::Uuid::new_v4()));
    layout_at(base, name)
}

fn layout_at(base: PathBuf, name: &str) -> Layout {
    let layout = Layout::at(base);
    for dir in [layout.bin_dir(), layout.release_dir("r1")] {
        fs::create_dir_all(&dir).unwrap();
        for exe in [CUTEX_EXE, FACADE_EXE] {
            fs::write(dir.join(exe), exe).unwrap();
        }
    }
    fs::write(
        layout.install_record_path(),
        json!({
            "schema":"cutex/install/v1","os":"windows","serviceManager":"cutex-supervisor",
            "channel":"release","createdAt":"2026-10-16T00:00:00Z","activeRelease":"r1","taskName":name
        })
        .to_string(),
    )
    .unwrap();
    layout
}

use crate::upgrade::{
    manifest::{MigrationClass, Mode},
    state::{record_run, PackageRun, Phase, Run, RunKind},
};

fn begin_run(layout: &Layout) -> Run {
    let mut run = Run::new(
        RunKind::Apply,
        "r1",
        "r2",
        Mode::Reload,
        MigrationClass::ReloadSafe,
        60,
        PackageRun::None,
    );
    run.enter(Phase::Stopping, None);
    record_run(layout, &run).unwrap();
    run
}

#[test]
fn staged_task_is_unique_and_start_is_idempotent() {
    let exec = Scheduler::default();
    let name = NEW_TASK_NAME;
    let l = layout(name);
    preflight(&l, name, &exec).unwrap();
    install(&l, name, true, &exec).unwrap();
    assert!(!verify(&l, name, &exec).unwrap().enabled);
    start(&l, name, &exec).unwrap();
    start(&l, name, &exec).unwrap();
    assert_eq!(*exec.actions.borrow(), ["create", "enable", "run"]);
    // A Windows handle is still open. Restore login, but never launch
    // another process, acknowledge a stop or delete the task.
    begin_run(&l);
    assert!(stop_for_upgrade(&l, name, &exec, Duration::ZERO).is_err());
    assert_eq!(*exec.actions.borrow(), ["create", "enable", "run", "disable", "enable"]);
    assert!(verify(&l, name, &exec).unwrap().enabled);
    exec.exit();
    stop_for_upgrade(&l, name, &exec, Duration::ZERO).unwrap();
    uninstall(&l, name, true, &exec).unwrap();
    assert_eq!(exec.tasks.borrow().len(), 1);
    uninstall(&l, name, false, &exec).unwrap();
    assert!(exec.tasks.borrow().is_empty());
    assert_eq!(
        *exec.actions.borrow(),
        ["create", "enable", "run", "disable", "enable", "disable", "delete"]
    );
    fs::remove_dir_all(l.base).unwrap();
}

#[test]
fn preserves_the_legacy_task_in_place_and_recovers_failed_start() {
    let l = layout(TASK_NAME);
    let exec = Scheduler::default();
    let mut record = l.read_install().unwrap();
    record.task_name = None;
    l.write_install(&record).unwrap();
    let old = registration(&l.base, TASK_NAME);
    exec.tasks.borrow_mut().push(old.clone());
    preflight(&l, TASK_NAME, &exec).unwrap();
    install(&l, TASK_NAME, false, &exec).unwrap();
    assert_eq!(*exec.tasks.borrow(), [old]);
    assert!(exec.actions.borrow().is_empty());
    assert!(preflight(&l, NEW_TASK_NAME, &exec).is_err());
    exec.fail_start.set(true);
    assert!(start(&l, TASK_NAME, &exec).is_err());
    exec.fail_start.set(false);
    start(&l, TASK_NAME, &exec).unwrap();
    assert_eq!(*exec.actions.borrow(), ["enable", "run"]);
    assert_eq!(verify(&l, TASK_NAME, &exec).unwrap().name, TASK_NAME);
    fs::remove_dir_all(l.base).unwrap();
}

#[test]
fn foreign_unavailable_duplicate_or_changed_tasks_are_untouched() {
    let l = layout(TASK_NAME);
    let exec = Scheduler::default();
    let old = registration(&l.base, TASK_NAME);
    for bad in [
        Observation {
            sid: "S-1-5-22".into(),
            ..old.clone()
        },
        Observation {
            trigger: "S-1-5-22".into(),
            ..old.clone()
        },
        Observation {
            arguments: "service run --other".into(),
            ..old.clone()
        },
        Observation {
            command: l.base.join("desktop").join(CUTEX_EXE),
            ..old.clone()
        },
        Observation {
            description: String::new(),
            ..old.clone()
        },
        registration(&l.release_dir("r1"), TASK_NAME),
        registration(&l.base, &format!(r"\{}-runtime-host", "TethysUNE".to_ascii_lowercase())),
        registration(&l.base, r"\CutexR362-example"),
    ] {
        *exec.tasks.borrow_mut() = vec![bad];
        assert!(preflight(&l, TASK_NAME, &exec).is_err());
        assert!(uninstall(&l, TASK_NAME, false, &exec).is_err());
        assert!(start(&l, TASK_NAME, &exec).is_err());
    }
    *exec.tasks.borrow_mut() = vec![old.clone(), registration(&l.base, NEW_TASK_NAME)];
    assert!(install(&l, TASK_NAME, false, &exec).is_err());
    exec.tasks.borrow_mut().clear();
    exec.reject_query.set(true);
    assert!(install(&l, TASK_NAME, false, &exec).is_err());
    exec.reject_query.set(false);
    exec.private.set(true);
    assert!(preflight(&l, TASK_NAME, &exec).is_err());
    exec.private.set(false);
    exec.tasks.borrow_mut().push(old);
    exec.changed.set(true);
    assert!(start(&l, TASK_NAME, &exec).is_err());
    exec.changed.set(false);
    fs::write(l.bin_dir().join(FACADE_EXE), "half-swapped").unwrap();
    assert!(start(&l, TASK_NAME, &exec).is_err());
    assert!(exec.actions.borrow().is_empty());
    fs::remove_dir_all(l.base).unwrap();
}

#[test]
fn matching_task_name_and_program_bytes_cannot_authorize_another_installation() {
    let ours = layout(TASK_NAME);
    let other = layout(TASK_NAME);
    let exec = Scheduler::default();
    exec.tasks.borrow_mut().push(registration(&other.base, TASK_NAME));
    verify(&other, TASK_NAME, &exec).unwrap();
    assert!(verify(&ours, TASK_NAME, &exec).is_err());
    assert!(install(&ours, TASK_NAME, false, &exec).is_err());
    assert!(uninstall(&ours, TASK_NAME, false, &exec).is_err());
    assert!(exec.actions.borrow().is_empty());
    fs::remove_dir_all(ours.base).unwrap();
    fs::remove_dir_all(other.base).unwrap();
}

#[cfg(windows)]
#[test]
fn task_prefix_accepts_ascii_case_only_on_the_same_drive_or_unc_share() -> Result<()> {
    // Pure spelling checks. These paths are never opened.
    let registered = Path::new(r"\\HOST\Share\Install");
    assert!(same_task_prefix(registered, Path::new(r"\\?\UNC\host\sHARE\Install"))?);
    let drive = Path::new(r"c:\Install");
    assert!(same_task_prefix(drive, Path::new(r"\\?\C:\Install"))?);
    let unicode = Path::new(r"\\host\Å\Install");
    assert!(!same_task_prefix(unicode, Path::new(r"\\host\å\Install"))?);
    for foreign in [r"\\other\Share\Install", r"\\host\Share2\Install", r"C:\Install"] {
        assert!(!same_task_prefix(registered, Path::new(foreign))?);
    }
    assert!(same_task_prefix(registered, Path::new(r"\\HOST\Share\..\Install")).is_err());
    Ok(())
}

#[cfg(windows)]
#[test]
fn owned_rejects_another_drive_before_directory_lookup() {
    let layout = Layout::at(r"\\?\C:\Install");
    let task = registration(Path::new(r"D:\Install"), TASK_NAME);
    let error = owned(&layout, TASK_NAME, vec![task]).unwrap_err();
    assert!(error.to_string().contains("different drive or UNC share"));
}

#[cfg(windows)]
#[test]
fn owned_rejects_junctions_even_when_the_installation_identity_matches() -> Result<()> {
    use crate::platform::shared_assets::link_directory;

    let root = std::env::temp_dir().join(format!("task-junction-{}", uuid::Uuid::new_v4()));
    let parent = root.join("real");
    let direct = layout_at(parent.join("install"), TASK_NAME);
    let exec = Scheduler::default();
    exec.tasks.borrow_mut().push(registration(&direct.base, TASK_NAME));
    verify(&direct, TASK_NAME, &exec)?;

    for (source, leaf) in [(&parent, false), (&direct.base, true)] {
        let link = root.join("junction");
        link_directory(source, &link)?;
        let redirected = Layout::at(if leaf { link.clone() } else { link.join("install") });
        assert!(crate::config::identity::same_root(&direct.base, &redirected.base)?);
        for (registered, expected) in [(&redirected, &direct), (&direct, &redirected)] {
            *exec.tasks.borrow_mut() = vec![registration(&registered.base, TASK_NAME)];
            let error = verify(expected, TASK_NAME, &exec).unwrap_err();
            assert!(error.to_string().contains("redirected installation directory"));
            assert!(start(expected, TASK_NAME, &exec).is_err());
            assert!(uninstall(expected, TASK_NAME, false, &exec).is_err());
            assert!(exec.actions.borrow().is_empty());
        }
        fs::remove_dir(&link)?;
    }
    fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn offline_private_host_stays_private() {
    let l = layout(TASK_NAME);
    let state = l.base.join("runtime-host");
    assert!(!private_state(&state, None).unwrap());
    assert!(private_state(&state, Some(&l.base.join("custom"))).unwrap());
    assert!(private_state(&state, Some(Path::new(""))).is_err());
    fs::create_dir(&state).unwrap();
    assert!(private_state(&state, None).unwrap());
    fs::remove_dir_all(l.base).unwrap();
}

#[test]
fn next_release_requires_the_same_main_file_under_the_old_command() {
    let l = layout(TASK_NAME);
    let exec = Scheduler::default();
    exec.tasks.borrow_mut().push(registration(&l.base, TASK_NAME));
    let mut record = l.read_install().unwrap();
    record.active_release = "0.3.2".into();
    l.write_install(&record).unwrap();
    let pair = crate::upgrade::program_pair::ProgramPair::for_release("0.3.2").unwrap();
    let release = l.release_dir("0.3.2");
    fs::create_dir(&release).unwrap();
    fs::write(release.join(pair.main_name()), CUTEX_EXE).unwrap();
    fs::write(release.join(pair.facade_name()), FACADE_EXE).unwrap();
    let current = l.bin_dir().join(pair.main_name());
    fs::write(&current, CUTEX_EXE).unwrap();
    assert!(verify(&l, TASK_NAME, &exec).is_err(), "a copy is insufficient");
    fs::remove_file(&current).unwrap();
    fs::hard_link(l.bin_dir().join(CUTEX_EXE), &current).unwrap();
    verify(&l, TASK_NAME, &exec).unwrap();
    fs::write(release.join(CUTEX_EXE), CUTEX_EXE).unwrap();
    assert!(verify(&l, TASK_NAME, &exec).is_err(), "mixed release directory");
    assert!(exec.actions.borrow().is_empty());
    fs::remove_dir_all(l.base).unwrap();
}

#[cfg(windows)]
#[test]
fn rollback_before_supervisor_restart_requires_the_original_task_and_current_main() -> Result<()> {
    use crate::upgrade::{aliases, integrity, program_pair::ProgramPair, service_identity, swap};
    let l = layout(TASK_NAME);
    let exec = Scheduler::default();
    let mut old = registration(&l.base, TASK_NAME);
    old.enabled = true;
    old.running = true;
    exec.tasks.borrow_mut().push(old.clone());
    exec.exit_on_disable.set(true);
    let mut run = Run::new(
        RunKind::Apply,
        "0.3.1",
        "0.3.2",
        Mode::Full,
        MigrationClass::ReloadSafe,
        60,
        PackageRun::None,
    );
    fs::rename(l.release_dir("r1"), l.release_dir(&run.from_release))?;
    let mut record = l.read_install()?;
    record.active_release = run.from_release.clone();
    l.write_install(&record)?;
    let target = l.release_dir(&run.to_release);
    fs::create_dir(&target)?;
    for name in ProgramPair::for_release(&run.to_release)?.names() {
        fs::write(target.join(name), format!("new-{name}"))?;
    }
    for release in [&run.from_release, &run.to_release] {
        integrity::record(
            &l,
            release,
            integrity::SOURCE_SERVICE_INSTALL,
            integrity::file_hashes(&l, release)?,
            None,
            None,
        )?;
    }
    let home = l.base.join("user");
    fs::create_dir(&home)?;
    aliases::with_test_home(&home, || -> Result<()> {
        run.enter(Phase::Stopping, None);
        record_run(&l, &run)?;
        aliases::snapshot_for_runner(&l, &run.run_id)?;
        stop_for_upgrade(&l, TASK_NAME, &exec, Duration::ZERO)?;
        service_identity::verify_stopped(&l, &exec)?;
        let sealed = serde_json::to_vec(&service_identity::Withdrawal::capture(
            &service_identity::verify(&l, &exec)?,
            &run,
        )?)?;
        run.enter(Phase::Swapping, None);
        record_run(&l, &run)?;
        swap::activate(&l, &run.to_release)?;
        // The old supervisor command has not yet been rebound to the new binary.
        assert!(service_identity::verify_stopped(&l, &exec).is_err());
        aliases::apply(&l, &run.run_id)?;
        run.enter(Phase::Starting, None);
        record_run(&l, &run)?;
        let proof: service_identity::Withdrawal = serde_json::from_slice(&sealed)?;
        proof.verify_switch(&l, &run, &exec, None)?;
        run.fail(Phase::RollingBack, "start_failed", "before supervisor restart");
        record_run(&l, &run)?;
        stop_for_upgrade(&l, TASK_NAME, &exec, Duration::ZERO)?;
        service_identity::verify_stopped(&l, &exec)?;
        exec.tasks.borrow_mut()[0].definition = "another-definition".into();
        service_identity::verify(&l, &exec)?;
        assert!(proof.verify_switch(&l, &run, &exec, None).is_err());
        assert!(service_identity::verify_stopped(&l, &exec).is_err());
        assert!(stop_for_upgrade(&l, TASK_NAME, &exec, Duration::ZERO).is_err());
        exec.tasks.borrow_mut()[0].definition = old.definition;
        assert_eq!(*exec.actions.borrow(), ["disable"]);
        swap::activate(&l, &run.from_release)?;
        aliases::rollback(&l, &run.run_id)?;
        service_identity::verify_stopped(&l, &exec)?;
        assert!(start_for_upgrade(&l, TASK_NAME, &exec)?);
        assert_eq!(*exec.actions.borrow(), ["disable", "enable", "run"]);
        Ok(())
    })?;
    fs::remove_dir_all(l.base)?;
    Ok(())
}

#[test]
fn upgrade_reloads_original_login_and_runtime_after_a_retried_stop_and_rollback() {
    let l = layout(TASK_NAME);
    let exec = Scheduler::default();
    let mut old = registration(&l.base, TASK_NAME);
    old.enabled = true;
    old.running = true;
    exec.tasks.borrow_mut().push(old);
    exec.exit_on_disable.set(true);
    let mut run = begin_run(&l);
    stop_for_upgrade(&l, TASK_NAME, &exec, Duration::ZERO).unwrap();
    stop_for_upgrade(&l, TASK_NAME, &exec, Duration::ZERO).unwrap();
    assert_eq!(*exec.actions.borrow(), ["disable"]);
    run.enter(Phase::Starting, None);
    record_run(&l, &run).unwrap();
    assert!(start_for_upgrade(&l, TASK_NAME, &exec).unwrap());
    assert!(start_for_upgrade(&l, TASK_NAME, &exec).unwrap());
    assert_eq!(*exec.actions.borrow(), ["disable", "enable", "run"]);
    run.enter(Phase::RollingBack, None);
    record_run(&l, &run).unwrap();
    stop_for_upgrade(&l, TASK_NAME, &exec, Duration::ZERO).unwrap();
    assert!(start_for_upgrade(&l, TASK_NAME, &exec).unwrap());
    assert_eq!(
        *exec.actions.borrow(),
        ["disable", "enable", "run", "disable", "enable", "run"]
    );
    fs::remove_dir_all(l.base).unwrap();
}

#[test]
fn upgrade_preserves_disabled_and_offline_task_states() {
    for enabled in [true, false] {
        let l = layout(TASK_NAME);
        let exec = Scheduler::default();
        let mut old = registration(&l.base, TASK_NAME);
        old.enabled = enabled;
        exec.tasks.borrow_mut().push(old);
        begin_run(&l);
        stop_for_upgrade(&l, TASK_NAME, &exec, Duration::ZERO).unwrap();
        assert!(!start_for_upgrade(&l, TASK_NAME, &exec).unwrap());
        let task = verify(&l, TASK_NAME, &exec).unwrap();
        assert_eq!((task.enabled, task.running), (enabled, false));
        if enabled {
            assert_eq!(*exec.actions.borrow(), ["disable", "enable"]);
        } else {
            assert!(exec.actions.borrow().is_empty());
        }
        fs::remove_dir_all(l.base).unwrap();
    }
}

#[test]
fn confirmed_stop_restores_only_withdrawn_task_login_and_rejects_replacements() {
    for fault in ["checkpoint", "prestart", "definition", "receipt", "disabled"] {
        let l = layout(TASK_NAME);
        let exec = Scheduler::default();
        let mut old = registration(&l.base, TASK_NAME);
        old.enabled = fault != "disabled";
        old.running = old.enabled;
        exec.tasks.borrow_mut().push(old);
        exec.exit_on_disable.set(true);
        let mut run = begin_run(&l);
        let proof: Option<LoginRestore> = stop_with_receipt(&l, TASK_NAME, &exec, Duration::ZERO).unwrap();
        assert!(stop_with_receipt(&l, TASK_NAME, &exec, Duration::ZERO)
            .unwrap()
            .is_none());
        run.fail(Phase::RollingBack, "continuity_failed", "inventory failure");
        if fault != "checkpoint" {
            record_run(&l, &run).unwrap();
        }
        if fault == "disabled" {
            assert!(proof.is_none());
            assert!(exec.actions.borrow().is_empty());
        } else {
            if fault == "definition" {
                exec.tasks.borrow_mut()[0].definition = "replacement".into();
            }
            if fault == "receipt" {
                let path = l.run_dir(&run.run_id).join("service-startup.json");
                let mut saved: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
                saved["running"] = false.into();
                fs::write(&path, serde_json::to_vec(&saved).unwrap()).unwrap();
            }
            let result = proof.unwrap().restore(&l, &exec);
            if matches!(fault, "definition" | "receipt") {
                assert!(result.is_err());
                assert_eq!(*exec.actions.borrow(), ["disable"]);
            } else {
                result.unwrap();
                assert_eq!(*exec.actions.borrow(), ["disable", "enable"]);
            }
        }
        assert!(!exec.tasks.borrow()[0].running);
        fs::remove_dir_all(l.base).unwrap();
    }
}

#[test]
fn uncertain_disable_restores_login_without_launching_the_task() {
    for reply in [
        Err(std::io::ErrorKind::Other.into()),
        Err(std::io::ErrorKind::TimedOut.into()),
        Ok("corrupt".into()),
    ] {
        let l = layout(TASK_NAME);
        let exec = Scheduler::default();
        let mut old = registration(&l.base, TASK_NAME);
        old.enabled = true;
        exec.tasks.borrow_mut().push(old);
        begin_run(&l);
        exec.disable_reply.set(Some(reply));
        let error = stop_for_upgrade(&l, TASK_NAME, &exec, Duration::ZERO).unwrap_err();
        assert!(error.to_string().contains("disable"));
        assert_eq!(*exec.actions.borrow(), ["disable", "enable"]);
        let task = verify(&l, TASK_NAME, &exec).unwrap();
        assert!(task.enabled && !task.running);
        fs::remove_dir_all(l.base).unwrap();
    }
}

#[test]
fn uncertain_disable_does_not_reenable_a_replaced_task() {
    let l = layout(TASK_NAME);
    let exec = Scheduler::default();
    let mut old = registration(&l.base, TASK_NAME);
    old.enabled = true;
    exec.tasks.borrow_mut().push(old);
    begin_run(&l);
    exec.changed_on_disable.set(true);
    exec.disable_reply.set(Some(Err(std::io::ErrorKind::TimedOut.into())));
    let error = stop_for_upgrade(&l, TASK_NAME, &exec, Duration::ZERO).unwrap_err();
    assert!(error.to_string().contains("restore prior supervisor login"));
    assert!(error.root_cause().to_string().contains("disable"));
    assert_eq!(*exec.actions.borrow(), ["disable"]);
    fs::remove_dir_all(l.base).unwrap();
}

#[test]
fn failed_stop_recovery_rechecks_definition_and_never_starts_another_task() {
    let l = layout(TASK_NAME);
    let exec = Scheduler::default();
    let mut old = registration(&l.base, TASK_NAME);
    old.enabled = true;
    old.running = true;
    exec.tasks.borrow_mut().push(old);
    begin_run(&l);
    exec.fail_enable.set(true);
    let error = stop_for_upgrade(&l, TASK_NAME, &exec, Duration::ZERO).unwrap_err();
    assert!(error.to_string().contains("restore prior supervisor login"));
    exec.fail_enable.set(false);
    restore_after_failed_stop(&l, TASK_NAME, &exec).unwrap();
    restore_after_failed_stop(&l, TASK_NAME, &exec).unwrap();
    assert_eq!(*exec.actions.borrow(), ["disable", "enable"]);
    exec.changed_on_disable.set(true);
    assert!(stop_for_upgrade(&l, TASK_NAME, &exec, Duration::ZERO).is_err());
    assert!(start_for_upgrade(&l, TASK_NAME, &exec).is_err());
    assert_eq!(*exec.actions.borrow(), ["disable", "enable", "disable"]);
    fs::remove_dir_all(l.base).unwrap();
}

#[test]
fn missing_corrupt_or_unrelated_startup_receipt_never_grants_login() {
    let l = layout(TASK_NAME);
    let exec = Scheduler::default();
    let mut old = registration(&l.base, TASK_NAME);
    old.enabled = true;
    exec.tasks.borrow_mut().push(old);
    let first = begin_run(&l);
    stop_for_upgrade(&l, TASK_NAME, &exec, Duration::ZERO).unwrap();
    let path = |run: &Run| l.run_dir(&run.run_id).join("service-startup.json");
    let other = begin_run(&l);
    assert!(start_for_upgrade(&l, TASK_NAME, &exec).is_err());
    fs::copy(path(&first), path(&other)).unwrap();
    assert!(start_for_upgrade(&l, TASK_NAME, &exec).is_err());
    fs::write(path(&other), b"{").unwrap();
    assert!(start_for_upgrade(&l, TASK_NAME, &exec).is_err());
    assert!(stop_for_upgrade(&l, TASK_NAME, &exec, Duration::ZERO).is_err());
    assert_eq!(*exec.actions.borrow(), ["disable"]);
    fs::remove_dir_all(l.base).unwrap();
}

#[test]
fn disabled_manually_running_task_is_not_taken_down() {
    let l = layout(TASK_NAME);
    let exec = Scheduler::default();
    let mut old = registration(&l.base, TASK_NAME);
    old.running = true;
    exec.tasks.borrow_mut().push(old);
    begin_run(&l);
    assert!(stop_for_upgrade(&l, TASK_NAME, &exec, Duration::ZERO).is_err());
    assert!(exec.actions.borrow().is_empty());
    fs::remove_dir_all(l.base).unwrap();
}

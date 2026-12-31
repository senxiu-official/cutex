use super::*;

const RESTORE: &str = "pendingOnlineRestoration";

fn active() -> (Layout, Run, Run, OperationLock) {
    let layout = installed_layout("r240", 41);
    let lock = OperationLock::try_acquire(&layout).unwrap().unwrap();
    let mut queued = Run::new(
        state::RunKind::Apply,
        "r240",
        "0.3.0",
        Mode::Full,
        MigrationClass::ReloadSafe,
        60,
        PackageRun::None,
    );
    queued.requested_by = Some("bootstrap".into());
    let mut active = queued.clone();
    active.runner_pid = Some(std::process::id());
    active.enter(Phase::Quiescing, None);
    active.extra.insert("originalOnline".into(), serde_json::json!(["cutex.x"]));
    active.extra.insert(RESTORE.into(), serde_json::json!(["cutex.x"]));
    state::record_run(&layout, &active).unwrap();
    (layout, queued, active, lock)
}

#[test]
fn r3_online_only_observes_the_same_live_apply() {
    let (layout, queued, mut active, _lock) = active();
    let before = fs::read(layout.state_path()).unwrap();
    assert_eq!(read_update(&layout, &queued).unwrap(), active);
    assert_eq!(pending(&layout, &queued.to_release).unwrap(), Some(active.clone()));
    assert!(pending(&layout, "r242").is_err());
    assert_eq!(before, fs::read(layout.state_path()).unwrap());

    // state.json advances first. The previous per-run receipt may still
    // carry a legitimate restoration checkpoint during the commit.
    active.enter(Phase::Verifying, None);
    state::record_run(&layout, &active).unwrap();
    active.extra.remove(RESTORE);
    active.enter(Phase::Committed, None);
    State { run: Some(active.clone()), ..State::default() }.save(&layout).unwrap();
    assert_eq!(read_update(&layout, &queued).unwrap(), active);
}

#[test]
fn r3_online_rejects_a_replaced_run_or_plan_even_with_the_lock() {
    let (layout, queued, active, _lock) = active();
    let mut other = active.clone();
    other.run_id.push_str("-other");
    state::record_run(&layout, &other).unwrap();
    assert!(read_update(&layout, &queued).is_err());

    for change in ["id", "release", "kind", "package", "manifest"] {
        let mut bad = active.clone();
        match change {
            "id" => bad.run_id.push_str("-other"),
            "release" => bad.from_release = "r239".into(),
            "kind" => bad.kind = state::RunKind::Rollback,
            "package" => bad.package_run = PackageRun::During,
            _ => {
                bad.extra.insert("runnerManifestSha256".into(), "a".repeat(64).into());
            }
        }
        state::record_run(&layout, &active).unwrap();
        fs::write(layout.run_dir(&active.run_id).join("run.json"), serde_json::to_vec(&bad).unwrap()).unwrap();
        assert!(read_update(&layout, &queued).is_err(), "{change}");
        state::record_run(&layout, &bad).unwrap();
        assert!(read_update(&layout, &queued).is_err(), "{change}");
    }
}

#[test]
fn r3_online_never_excuses_terminal_residue_or_a_lost_executor() {
    for phase in [Phase::Committed, Phase::RolledBack, Phase::Failed, Phase::NeedsOwner] {
        // A run can only have one terminal history entry.
        let (layout, queued, mut stopped, _lock) = active();
        stopped.enter(phase, None);
        state::record_run(&layout, &stopped).unwrap();
        assert!(read_update(&layout, &queued).is_err(), "{phase:?}");
        assert!(pending(&layout, &queued.to_release).is_err(), "{phase:?}");
    }
    let (layout, queued, active, lock) = active();
    let mut malformed = active.clone();
    malformed.extra.insert(RESTORE.into(), true.into());
    state::record_run(&layout, &malformed).unwrap();
    assert!(read_update(&layout, &queued).is_err());
    let mut lost = active.clone();
    lost.runner_pid = Some(0);
    state::record_run(&layout, &lost).unwrap();
    assert!(read_update(&layout, &queued).is_err());
    state::record_run(&layout, &active).unwrap();
    drop(lock);
    assert!(read_update(&layout, &queued).is_err());
    assert!(pending(&layout, &queued.to_release).is_err());
    assert_eq!(State::try_load(&layout).unwrap().run, Some(active));
}

#[test]
fn r3_online_public_bootstrap_never_takes_over_a_private_r362_kit() {
    let layout = installed_layout("r362", 41);
    let files = integrity::file_hashes(&layout, "r362").unwrap();
    let bytes = serde_json::to_vec(&serde_json::json!({
        "schema": "cutex/private-kit-release-manifest/v1",
        "release": "r362",
        "version": "0.2.11-r362",
        "commit": "adb960770c3d413a419de81d0c926622da8b4fd8",
        "files": files
    })).unwrap();
    fs::write(layout.release_dir("r362").join(MANIFEST_FILE), &bytes).unwrap();
    integrity::record(&layout, "r362", integrity::SOURCE_SERVICE_INSTALL, files, Some(&bytes), None).unwrap();
    let before = fs::read(layout.install_record_path()).unwrap();
    fixture_for("0.3.0", |target, _, _, _| {
        let error = target.upgrade(&layout).unwrap_err();
        let blocked = error.downcast_ref::<stage::UpgradeError>().unwrap();
        assert_eq!(blocked.status, 409);
        assert_eq!(blocked.code, "upgrade_blocked");
        assert_eq!(blocked.details["reason"], "private_kit_install");
    });
    assert_eq!(before, fs::read(layout.install_record_path()).unwrap());
    assert!(!layout.state_path().exists());
    assert!(!layout.release_dir("0.3.0").exists());
}

#[test]
fn rv_r3_01_restoration_is_only_progress_for_a_followed_bootstrap_apply() {
    let (_layout, _queued, active, _lock) = active();
    assert!(check_run(&active, true).is_ok());
    // The resume path (following = false) still demands recovery.
    assert!(check_run(&active, false).is_err());
    for change in [
        "queued",
        "rollback",
        "reload",
        "requester",
        "finished",
        "empty",
        "blank",
        "number",
    ] {
        let mut bad = active.clone();
        match change {
            "queued" => bad.phase = Phase::Queued,
            "rollback" => bad.kind = state::RunKind::Rollback,
            "reload" => bad.mode = Mode::Reload,
            "requester" => bad.requested_by = Some("owner".into()),
            "finished" => bad.finished_at = Some("2026-12-30T00:00:00Z".into()),
            "empty" => {
                bad.extra.insert(RESTORE.into(), serde_json::json!([]));
            }
            "blank" => {
                bad.extra.insert(RESTORE.into(), serde_json::json!([""]));
            }
            _ => {
                bad.extra.insert(RESTORE.into(), serde_json::json!([1]));
            }
        }
        assert!(check_run(&bad, true).is_err(), "{change}");
    }
    // A package-driven full apply may carry the checkpoint too.
    let mut package = active.clone();
    package.requested_by = Some("owner".into());
    package.package_run = PackageRun::During;
    assert!(check_run(&package, true).is_ok());
}

#[cfg(unix)]
#[test]
fn rv_r3_01_a_live_foreign_pid_never_outlives_the_operation_lock() {
    let (layout, queued, mut active, lock) = active();
    // A crashed runner whose PID now belongs to an unrelated live process.
    let mut child = std::process::Command::new("sleep")
        .arg("60")
        .spawn()
        .unwrap();
    active.runner_pid = Some(child.id());
    state::record_run(&layout, &active).unwrap();
    // While some operation holds the lock this is treated as live (followed,
    // never resumed); once the lock is free it must demand recovery.
    assert!(read_update(&layout, &queued).is_ok());
    drop(lock);
    assert!(read_update(&layout, &queued).is_err());
    assert!(pending(&layout, &queued.to_release).is_err());
    child.kill().unwrap();
    child.wait().unwrap();
    assert!(read_update(&layout, &queued).is_err());
}

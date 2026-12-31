use super::super::{
    layout::{self, InstallRecord},
    manifest::{MigrationClass, Mode},
    service::{self, Exec, ServiceNames},
    state::{self, PackageRun, Run, RunKind, State},
};
use super::*;
use crate::config::identity::{self as roots, Decision, Intent, Request};
use std::{
    fs,
    os::unix::fs::{DirBuilderExt, PermissionsExt},
};

struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        let root = std::env::temp_dir().join(format!("journal-测试 {} ", uuid::Uuid::new_v4()));
        fs::create_dir(&root).unwrap();
        fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).unwrap();
        Self(root)
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
struct Vacant;
impl Exec for Vacant {
    fn run(&self, program: &str, args: &[String]) -> Result<String> {
        ensure!(
            program == "systemctl"
                && args
                    .iter()
                    .any(|s| s == "list-units" || s == "list-unit-files"),
            "unexpected manager request"
        );
        Ok(String::new())
    }
}
fn request(user: &Path, intent: Intent) -> Request {
    Request {
        intent,
        user_home: user.into(),
        explicit_base: None,
        explicit_home: None,
        base: [None, None],
        home: [None, None],
        expected_instance: None,
        run_id: None,
    }
}

pub(crate) fn test_install(user: &Path, release: &str) -> Result<(Request, Layout)> {
    let data = user.join(".cutex");
    fs::create_dir(&data)?;
    fs::write(data.join("instance-id"), "ci-journal-test")?;
    let layout = Layout::at(user.join(".local/share/cutex"));
    let dir = layout.release_dir(release);
    fs::create_dir_all(&dir)?;
    let pair = crate::upgrade::program_pair::ProgramPair::for_release(release)?;
    for name in pair.names() {
        fs::write(dir.join(name), name)?;
        fs::set_permissions(dir.join(name), fs::Permissions::from_mode(0o700))?;
    }
    layout::point_current(&layout, release)?;
    let units = user.join("units");
    fs::create_dir(&units)?;
    let names = ServiceNames::default();
    let home = Some(Path::new(""));
    fs::write(
        units.join(&names.bus_unit),
        service::bus_unit_with(&layout.base, home),
    )?;
    fs::write(
        units.join(&names.management_unit),
        service::management_unit_with(&layout.base, &names.bus_unit, home),
    )?;
    layout.write_install(&InstallRecord {
        schema: layout::INSTALL_SCHEMA.into(),
        os: "linux".into(),
        service_manager: "systemd".into(),
        channel: "release".into(),
        created_at: "2026-01-01T00:00:00Z".into(),
        active_release: release.into(),
        previous_release: None,
        unit_dir: Some(units.display().to_string()),
        task_name: None,
        extra: serde_json::from_value(serde_json::json!({"unknownKey":true}))?,
    })?;
    Ok((request(user, Intent::Upgrade), layout))
}

fn run() -> Run {
    Run::new(
        RunKind::Apply,
        "0.2.9",
        "0.3.0",
        Mode::Full,
        MigrationClass::RollbackSafe,
        600,
        PackageRun::None,
    )
}
fn execute(claim: Claim) -> Lease {
    match claim {
        Claim::Execute(l) => l,
        Claim::Blocked(b) => panic!("blocked {b:?}"),
        Claim::Follow(_) => panic!("unexpected follow"),
    }
}
fn fresh(id: &str) -> RunRef {
    RunRef {
        run_id: id.into(),
        from_release: String::new(),
        to_release: "0.3.0".into(),
        origin: Origin::Public,
        binding: None,
    }
}
#[test]
fn pure_discovery_and_exclusive_reservation() -> Result<()> {
    let temp = Temp::new();
    let req = request(&temp.0, Intent::Install);
    let Decision::Fresh(plan) = plan_with(&req, &Vacant)? else {
        panic!()
    };
    assert_eq!(fs::read_dir(&temp.0)?.count(), 0);
    assert_eq!(
        plan.install,
        Some(temp.0.join(".local/share/tethys-une-core"))
    );
    let op = fresh("upg-test");
    let mut lease = execute(claim_with(&req, &op, &Vacant)?);
    assert!(!plan.data.exists() && !plan.install.as_ref().unwrap().exists());
    assert!(matches!(claim_with(&req, &op, &Vacant)?, Claim::Follow(_)));
    assert!(
        matches!(claim_with(&req,&fresh("upg-second"),&Vacant)?,Claim::Follow(old) if old.run_id==op.run_id)
    );
    let mut conflict = op.clone();
    conflict.to_release = "0.3.1".into();
    assert!(matches!(
        claim_with(&req, &conflict, &Vacant)?,
        Claim::Blocked(_)
    ));
    let id = lease.instance_id().to_owned();
    let expected = Evidence::new("services", "install", "before");
    let observed = Evidence::new("services", "install", "after");
    assert!(lease.after(Step::Stage, &observed).is_err());
    lease.before(Step::Stage, &expected)?;
    drop(lease);
    let mut lease = execute(claim_with(&req, &op, &Vacant)?);
    assert_eq!(id, lease.instance_id());
    assert_eq!(
        lease.checkpoint(Step::Stage, "services", "install"),
        Some(Checkpoint::Intent)
    );
    lease.after(Step::Stage, &observed)?;
    assert!(lease.matches(Step::Stage, &observed));
    assert!(lease.before(Step::Stage, &expected).is_err());
    lease.mark_needs_owner()?;
    assert!(lease.finish().is_err());
    assert!(matches!(
        plan_with(&req, &Vacant)?,
        Decision::Blocked(Block::NeedsOwner)
    ));
    Ok(())
}

#[test]
fn queued_gap_rollback_and_terminal_replay() -> Result<()> {
    let temp = Temp::new();
    let (req, layout) = super::test_install(&temp.0, "0.2.9")?;
    let mut run = run();
    run.extra.insert(
        "runnerSourceSha256".into(),
        serde_json::json!(digest("source")),
    );
    let lease = execute(reserve_runner_for(&req, &layout, &run, &Vacant)?);
    let id = lease.install_id().unwrap().to_string();
    assert_eq!(reserved_runner_for(&req, &layout)?, Some(run.clone()));
    assert!(layout.read_install()?.extra.get("installId").is_none());
    drop(lease);
    let lease = execute(claim_runner_for(&req, &layout, &run, &Vacant)?);
    drop(lease);
    State {
        run: Some(run.clone()),
        ..State::default()
    }
    .save(&layout)?;
    let mut lease = execute(claim_runner_for(&req, &layout, &run, &Vacant)?);
    state::record_run(&layout, &run)?;
    let proof = Evidence::new("release", "rollback", "0.2.9");
    lease.finish_rollback(&proof)?;
    drop(lease);
    let record = layout.read_install()?;
    assert_eq!(record.extra["installId"], id);
    assert_eq!(record.extra["unknownKey"], true);
    let mut lease = execute(claim_runner_for(&req, &layout, &run, &Vacant)?);
    assert_eq!(lease.decision(), Some(Outcome::RolledBack));
    assert!(lease.commit(&proof).is_err());
    lease.finish_rollback(&proof)?;
    lease.finish()?;
    assert!(lease.finish().is_err());
    assert_eq!(store::read(&temp.0)?.completed.len(), 1);
    Ok(())
}

#[test]
fn device_drift_resumes_only_the_verified_pending_run_and_keeps_live_ids_strict() -> Result<()> {
    let temp = Temp::new();
    let (req, layout) = test_install(&temp.0, "0.2.9")?;
    let mut run = run();
    run.extra.insert(
        "runnerSourceSha256".into(),
        serde_json::json!(digest("source")),
    );
    roots::with_device(0, || -> Result<()> {
        let lease = execute(reserve_runner_for(&req, &layout, &run, &Vacant)?);
        lease.verify()?;
        assert!(roots::with_device(1, || lease.verify()).is_err());
        Ok(())
    })?;
    let before = store::recorded(&temp.0)?;
    roots::with_device(1, || -> Result<()> {
        assert_eq!(reserved_runner_for(&req, &layout)?, Some(run.clone()));
        assert_eq!(store::recorded(&temp.0)?, before);
        let lease = execute(claim_runner_for(&req, &layout, &run, &Vacant)?);
        assert_eq!(lease.run_id(), run.run_id);
        assert_eq!(lease.instance_id(), "ci-journal-test");
        lease.verify()?;
        drop(lease);
        fs::rename(&layout.base, temp.0.join("original-install"))?;
        fs::create_dir(&layout.base)?;
        assert!(reserved_runner_for(&req, &layout).is_err());
        Ok(())
    })
}

#[test]
fn recovery_rejects_replaced_lock_and_stale_generation() -> Result<()> {
    for replace in [false, true] {
        let temp = Temp::new();
        let req = request(&temp.0, Intent::Install);
        let mut lease = execute(claim_with(&req, &fresh("upg-durable"), &Vacant)?);
        let dir = roots::registry_root(&temp.0);
        if replace {
            fs::rename(dir.join("identity.lock"), dir.join("old"))?;
            fs::write(dir.join("identity.lock"), "")?;
        } else {
            let mut index = store::read(&temp.0)?;
            index.generation += 1;
            fs::write(dir.join("identity.json"), serde_json::to_vec(&index)?)?;
        }
        assert!(lease.abort().is_err());
    }
    Ok(())
}

#[test]
fn conflict_is_read_only_and_queued_legacy_reuses_id() -> Result<()> {
    let temp = Temp::new();
    let (req, layout) = super::test_install(&temp.0, "0.2.9")?;
    let second = temp.0.join(".tethys-une");
    fs::DirBuilder::new().mode(0o700).create(&second)?;
    fs::write(second.join("instance-id"), "ci-journal-test")?;
    assert!(matches!(
        plan_with(&req, &Vacant)?,
        Decision::Blocked(Block::Conflict)
    ));
    assert!(!roots::registry_root(&temp.0).exists() && !layout.upgrade_dir().exists());
    fs::remove_dir_all(second)?;
    let run = run();
    state::record_run(&layout, &run)?;
    assert!(matches!(plan_with(&req, &Vacant)?, Decision::Follow(_)));
    let lease = execute(claim_runner_for(&req, &layout, &run, &Vacant)?);
    assert_eq!(lease.run_id(), run.run_id);
    assert_eq!(lease.instance_id(), "ci-journal-test");
    assert!(matches!(
        claim_runner_for(&req, &layout, &run, &Vacant)?,
        Claim::Follow(_)
    ));
    Ok(())
}

#[test]
fn uninstall_preparation_failures_retire_only_the_unstarted_operation() -> Result<()> {
    let temp = Temp::new();
    let (mut req, layout) = test_install(&temp.0, "0.2.9")?;
    req.intent = Intent::Uninstall;
    let data = temp.0.join(".cutex");
    let record = layout.verify_install()?;
    let root = temp.0.join(".cutex-uninstall");
    let seal = digest("sealed plan");
    let before = store::read(&temp.0)?.default_binding;
    for stage in ["directory", "receipt", "helper"] {
        let id = uuid::Uuid::new_v4().to_string();
        let start =
            |resume| Removal::start_for(req.clone(), &layout, &data, &record, &id, &seal, resume);
        let preparation = start(false)?;
        let dir = root.join(&id);
        let result = preparation.prepare(|| {
            if stage != "directory" {
                fs::create_dir_all(&dir)?;
            }
            if stage == "helper" {
                fs::write(
                    dir.join("receipt.json"),
                    serde_json::to_vec(&serde_json::json!({
                        "schema":"cutex/uninstall/v1", "operationId":id, "status":"scheduled"
                    }))?,
                )?;
                fs::write(dir.join(layout::CUTEX_EXE), b"partial")?;
            }
            anyhow::bail!("injected {stage} error")
        });
        assert!(result.unwrap_err().to_string().contains(stage));
        let index = store::read(&temp.0)?;
        assert_eq!(index.default_binding, before);
        assert!(index.pending.is_none() && Removal::aborted(&index, &id));
        assert!(!claims::previous_uninstall(&temp.0)?);
        assert!(
            start(true).is_err(),
            "aborted helper must not re-claim its plan"
        );
        assert!(!OperationLock::try_held(&layout)?);
        assert_eq!(layout.verify_install()?, record);
        assert_eq!(fs::read(data.join("instance-id"))?, b"ci-journal-test");
        assert!(matches!(plan_with(&req, &Vacant)?, Decision::Existing(_)));
    }
    let unexpected = root.join(uuid::Uuid::new_v4().to_string());
    fs::create_dir(&unexpected)?;
    assert!(claims::previous_uninstall(&temp.0).is_err());
    Ok(())
}

#[test]
fn uninstall_crash_before_helper_requires_matching_unstarted_reservation() -> Result<()> {
    let temp = Temp::new();
    let (mut req, layout) = test_install(&temp.0, "0.2.9")?;
    req.intent = Intent::Uninstall;
    let data = temp.0.join(".cutex");
    let record = layout.verify_install()?;
    let seal = digest("original scope");
    let start = |id: &str, resume| {
        Removal::start_for(req.clone(), &layout, &data, &record, id, &seal, resume)
    };
    let id = uuid::Uuid::new_v4();
    let key = id.to_string();
    let lease = start(&key, false)?;
    let recover = |id: &str| {
        Removal::recover_preparation(&temp.0, &layout, id, |saved| {
            ensure!(saved == seal, "different seal");
            Ok(false)
        })
    };
    assert!(recover(&key).is_err(), "live preparation must retain R");
    drop(lease);
    assert_eq!(Removal::pending_id(&temp.0)?, Some(id));
    assert!(recover(&uuid::Uuid::new_v4().to_string()).is_err());
    assert!(
        Removal::recover_preparation(&temp.0, &layout, &key, |_| anyhow::bail!("helper ready"))
            .is_err()
    );
    fs::write(data.join("instance-id"), "ci-changed")?;
    assert!(recover(&key).is_err());
    fs::write(data.join("instance-id"), "ci-journal-test")?;
    recover(&key)?;
    assert!(Removal::pending_id(&temp.0)?.is_none());
    assert!(start(&key, true).is_err());
    // An unmarked legacy reservation might be an adopted receipt. Certify it
    // separately. A missing receipt alone is never sufficient for this case.
    let legacy = uuid::Uuid::new_v4().to_string();
    drop(start(&legacy, false)?);
    store::Guard::acquire(&temp.0)?.unwrap().update(|index| {
        index.pending.as_mut().unwrap().extra.clear();
        Ok(())
    })?;
    assert!(recover(&legacy).unwrap_err().to_string().contains(&legacy));
    Removal::recover_preparation(&temp.0, &layout, &legacy, |_| Ok(true))?;
    // A completed handoff cannot be cancelled, even with no removal intents.
    let next = uuid::Uuid::new_v4().to_string();
    start(&next, false)?.prepare(|| Ok(()))?;
    assert!(recover(&next).is_err());
    assert!(Removal::recover_preparation(&temp.0, &layout, &next, |_| Ok(true)).is_err());
    let mut lease = start(&next, true)?;
    lease.mark("services", false)?;
    drop(lease);
    // Simulate a pre-marker worker. Its first intent alone is conclusive,
    // even when somebody presents the original zero-progress receipt.
    store::Guard::acquire(&temp.0)?.unwrap().update(|index| {
        index.pending.as_mut().unwrap().extra.clear();
        Ok(())
    })?;
    assert!(Removal::recover_preparation(&temp.0, &layout, &next, |_| Ok(true)).is_err());
    assert!(recover(&next).is_err());
    let mut resumed = start(&next, true)?;
    resumed.mark("services", true)?;
    drop(resumed);
    assert!(recover(&next).is_err());
    assert!(start(&next, true)?.confirmed("services"));
    Ok(())
}

#[test]
fn uninstall_seal_retains_instance_for_reinstall() -> Result<()> {
    let temp = Temp::new();
    let (mut req, layout) = test_install(&temp.0, "0.2.9")?;
    req.intent = Intent::Uninstall;
    let data = temp.0.join(".cutex");
    let record = layout.verify_install()?;
    let id = uuid::Uuid::new_v4().to_string();
    let start = |seal: &str, resume: bool| {
        Removal::start_for(req.clone(), &layout, &data, &record, &id, seal, resume)
    };
    let mut removal = start("whole-plan", false)?;
    assert!(matches!(
        plan_with(&req, &Vacant)?,
        Decision::Blocked(Block::InProgress)
    ));
    assert!(OperationLock::try_held(&layout)?);
    removal.mark("services", false)?;
    drop(removal);
    assert!(start("altered-plan", true).is_err());
    let mut removal = start("whole-plan", true)?;
    assert!(removal.finish(false).is_err());
    removal.mark("services", true)?;
    removal.unlock_install()?;
    assert!(!OperationLock::try_held(&layout)?);
    assert!(store::Guard::acquire(&temp.0)?.is_none());
    fs::remove_dir_all(&layout.base)?;
    removal.finish(false)?;
    drop(removal);
    req.intent = Intent::Install;
    let Decision::Existing(bound) = plan_with(&req, &Vacant)? else {
        panic!()
    };
    assert!(bound.install.is_none() && bound.install_id.is_none());
    let lease = execute(claim_with(&req, &fresh("upg-reinstall"), &Vacant)?);
    assert_eq!(lease.instance_id(), "ci-journal-test");
    assert_eq!(lease.data_path(), data);
    Ok(())
}

#[test]
fn forget_missing_explains_legacy_external_parent_without_touching_the_link() -> Result<()> {
    use std::os::unix::fs::symlink;

    struct NoQuery;
    impl Exec for NoQuery {
        fn run(&self, _: &str, _: &[String]) -> Result<String> {
            panic!("an unverified external parent must block before querying services")
        }
    }

    let user = Temp::new();
    let volume = Temp::new();
    let offline = request(&user.0, Intent::Inspect);
    let alias = user.0.join(roots::LEGACY_DATA_NAME);
    let path = volume.0.join("data");
    let base = user.0.join("former-install");
    fs::create_dir(&path)?;
    fs::create_dir(&base)?;
    let old = Binding {
        scope: Scope::Default,
        data: Root::open(&path)?,
        instance_id: "ci-journal-test".into(),
        install: Some(Root::open(&base)?),
        install_id: None,
        origin: Origin::Public,
    };
    symlink(&old.data.path, &alias)?;
    fs::remove_dir(&path)?;
    fs::remove_dir(&base)?;
    let id = uuid::Uuid::new_v4().to_string();
    let mut guard = store::Guard::acquire(&user.0)?.unwrap();
    guard.update(|index| {
        index.legacy_data_link = Some((old.data.clone(), old.instance_id.clone()));
        index.default_binding = Some(Binding {
            install: None,
            origin: Origin::Unmanaged,
            ..old.clone()
        });
        index.completed.push(Completed {
            run: RunRef {
                run_id: id.clone(),
                from_release: "0.2.9".into(),
                to_release: "0.2.9".into(),
                origin: Origin::Public,
                binding: Some(old.clone()),
            },
            outcome: Outcome::Committed,
            verified: Some(Evidence::new("uninstall", "complete", &id)),
        });
        // Legacy receipts omit retained_parent entirely.
        Ok(())
    })?;
    drop(guard);
    let before = store::read(&user.0)?;
    assert!(before.retained_parent.is_none());
    for apply in [None, Some("stale-preview")] {
        let error = forget_with(&offline, &old.data.path, apply, &NoQuery).unwrap_err();
        let message = error.to_string();
        assert!(message.contains("uninstall record") && message.contains("external data parent"));
        assert!(message.contains("unavailable mount"));
        assert!(!message.contains(&old.data.path.display().to_string()));
        assert_eq!(store::read(&user.0)?, before);
        assert_eq!(fs::read_link(&alias)?, old.data.path);
        assert!(!path.try_exists()?);
    }
    Ok(())
}

#[test]
fn forget_missing_rejects_pending_installation_replacements_and_stale_confirmation() -> Result<()> {
    use std::os::unix::fs::symlink;

    let temp = Temp::new();
    let user = &temp.0;
    let _lock = crate::config::paths::test_home_env_lock();
    let _home = crate::upgrade::uninstall::renamed_tests::private_home(user);
    let (mut req, layout) = test_install(user, "0.2.9")?;
    let offline = request(user, Intent::Inspect);
    let data = user.join(roots::LEGACY_DATA_NAME);
    let alias = user.join(roots::DATA_NAME);
    let forget = |apply: Option<&str>| forget_with(&offline, &data, apply, &Vacant);
    req.intent = Intent::Uninstall;
    let id = uuid::Uuid::new_v4().to_string();
    let mut removal = Removal::start_for(
        req,
        &layout,
        &data,
        &layout.verify_install()?,
        &id,
        "plan",
        false,
    )?;
    assert!(forget(None).unwrap_err().to_string().contains("pending"));
    removal.unlock_install()?;
    removal.finish(false)?;
    drop(removal);
    fs::remove_dir_all(&data)?;
    assert!(forget(None)
        .unwrap_err()
        .to_string()
        .contains("installation directory"));
    fs::remove_dir_all(&layout.base)?;

    // Prior versions recorded the completed uninstall but not the data
    // parent. Direct home slots must remain recoverable for those users.
    let mut guard = store::Guard::acquire(user)?.unwrap();
    assert_eq!(guard.index.retained_parent, Some(Root::open(user)?));
    guard.update(|index| {
        index.retained_parent = Some(Root::open(&user.join("units"))?);
        Ok(())
    })?;
    assert!(forget(None).unwrap_err().to_string().contains("parent"));
    guard.update(|index| {
        index.retained_parent = None;
        Ok(())
    })?;
    drop(guard);
    let before = store::read(user)?;
    let receipt = user.join(".cutex-uninstall").join(&id);
    fs::create_dir_all(&receipt)?;
    let save = |status: &str| {
        fs::write(
            receipt.join("receipt.json"),
            serde_json::json!({
                "schema": "cutex/uninstall/v1", "operationId": id, "status": status,
            })
            .to_string(),
        )
    };
    save("scheduled")?;
    assert!(forget(None).is_err());
    save("completed")?;
    assert!(forget_with(&offline, &alias, None, &Vacant).is_err());
    symlink(roots::LEGACY_DATA_NAME, &alias)?;
    let digest = forget(None)?.confirmation;
    let apply = || forget(Some(&digest));
    let occupied = DaemonManager {
        home: user,
        observed: Default::default(),
        occupied: Some(true),
    };
    assert!(forget_with(&offline, &data, Some(&digest), &occupied).is_err());
    assert_eq!(occupied.observed.get(), (true, true));
    assert!(forget_with(&offline, &data, Some(&digest), &NoManager).is_err());
    let guard = store::Guard::acquire(user)?.unwrap();
    assert!(apply().is_err());
    drop(guard);
    symlink("missing", &data)?;
    assert!(apply().is_err());
    assert_eq!(fs::read_link(&data)?, Path::new("missing"));
    fs::remove_file(&data)?;
    fs::create_dir(&data)?;
    assert!(apply().is_err());
    fs::remove_dir(&data)?;
    let saved = user.join("saved");
    fs::rename(&alias, &saved)?;
    symlink(roots::LEGACY_DATA_NAME, &alias)?;
    assert!(apply().is_err());
    assert_eq!(fs::read_link(&alias)?, Path::new(roots::LEGACY_DATA_NAME));
    fs::remove_file(&alias)?;
    symlink("elsewhere", &alias)?;
    assert!(forget(None).is_err());
    assert_eq!(fs::read_link(&alias)?, Path::new("elsewhere"));
    fs::remove_file(&alias)?;
    fs::write(&alias, "keep")?;
    assert!(apply().is_err());
    assert_eq!(fs::read(&alias)?, b"keep");
    assert_eq!(store::read(user)?, before);
    fs::remove_file(&alias)?;
    assert!(apply().is_err());
    // Simulate a writer recreating the directory while the service manager
    // is queried after unlink. Publication must fail and allow a new preview.
    struct Recreate<'a>(&'a Path, &'a Path);
    impl Exec for Recreate<'_> {
        fn run(&self, program: &str, args: &[String]) -> Result<String> {
            if fs::symlink_metadata(self.0).is_err() {
                fs::create_dir_all(self.1)?;
            }
            Vacant.run(program, args)
        }
    }
    symlink(&data, &alias)?;
    let plan = forget(None)?;
    assert!(forget_with(
        &offline,
        &data,
        Some(&plan.confirmation),
        &Recreate(&alias, &data)
    )
    .is_err());
    assert_eq!(store::read(user)?, before);
    fs::remove_dir(&data)?;
    forget(Some(&forget(None)?.confirmation))?;
    let after = store::read(user)?;
    assert!(after.default_binding.is_none());
    assert_eq!(after.completed, before.completed);
    Ok(())
}

#[test]
fn fresh_bind_then_publish_one_decision() -> Result<()> {
    let temp = Temp::new();
    let req = request(&temp.0, Intent::Install);
    let op = fresh("upg-new");
    let mut lease = execute(claim_with(&req, &op, &Vacant)?);
    let layout = Layout::at(lease.install_path().unwrap());
    fs::create_dir_all(&layout.base)?;
    lease.attach_install(&layout)?;
    // Both candidate roots must be private so the first bind fails on the
    // competing directory, and the second can publish the compatibility link.
    fs::DirBuilder::new()
        .mode(0o700)
        .create(lease.data_path())?;
    let data = Root::open(lease.data_path())?;
    roots::publish_instance_id(&data, lease.instance_id())?;
    let binding = Binding {
        scope: Scope::Default,
        data,
        install: Some(Root::open(&layout.base)?),
        origin: Origin::Public,
        instance_id: lease.instance_id().into(),
        install_id: lease.install_id().map(str::to_owned),
    };
    let foreign = temp.0.join(".cutex");
    fs::DirBuilder::new().mode(0o700).create(&foreign)?;
    fs::write(foreign.join("instance-id"), &binding.instance_id)?;
    assert!(lease.bind(&binding).is_err());
    assert!(lease.binding().is_none());
    fs::rename(&foreign, temp.0.join("preserved"))?;
    lease.bind(&binding)?;
    let (stable, pending) = roots::projection(&temp.0)?;
    assert!(stable.is_none());
    assert_eq!(pending.unwrap().binding.as_ref(), Some(&binding));
    let release = "0.3.0";
    let dir = layout.release_dir(release);
    fs::create_dir_all(&dir)?;
    for exe in ["cutex", "cutex-mcp"] {
        fs::write(dir.join(exe), exe)?;
    }
    layout::point_current(&layout, release)?;
    layout.write_install(&InstallRecord {
        schema: layout::INSTALL_SCHEMA.into(),
        os: "linux".into(),
        service_manager: "systemd".into(),
        channel: "release".into(),
        created_at: "2026-01-01T00:00:00Z".into(),
        active_release: release.into(),
        previous_release: None,
        unit_dir: None,
        task_name: None,
        extra: Extra::new(),
    })?;
    let evidence = Evidence::new("instance", "verify", "ready");
    lease.commit(&evidence)?;
    let index = store::read(&temp.0)?;
    assert_eq!(index.default_binding, Some(binding.clone()));
    assert_eq!(index.pending.unwrap().outcome, Some(Outcome::Committed));
    drop(lease);
    let mut lease = execute(claim_with(&req, &op, &Vacant)?);
    assert_eq!(lease.decision(), Some(Outcome::Committed));
    assert!(lease.before(Step::Switch, &evidence).is_err());
    lease.commit(&evidence)?;
    lease.finish()?;
    assert_eq!(lease.instance_id(), binding.instance_id);
    assert_eq!(roots::projection(&temp.0)?, (Some(binding), None));
    Ok(())
}

#[test]
fn private_registry_rejects_links_versions_and_failed_install() -> Result<()> {
    let temp = Temp::new();
    let req = request(&temp.0, Intent::Install);
    let failed = temp.0.join(".cutex-failed-test");
    fs::create_dir(&failed)?;
    assert!(matches!(
        plan_with(&req, &Vacant)?,
        Decision::Blocked(Block::NeedsOwner)
    ));
    assert!(!roots::registry_root(&temp.0).exists());
    fs::remove_dir(failed)?;
    let reg = roots::registry_root(&temp.0);
    let redirect = temp.0.join("redirect");
    fs::create_dir(&redirect)?;
    std::os::unix::fs::symlink(&redirect, reg.parent().unwrap())?;
    assert!(plan_with(&req, &Vacant).is_err());
    assert_eq!(fs::read_dir(&redirect)?.count(), 0);
    fs::remove_file(reg.parent().unwrap())?;
    let mut guard = store::Guard::acquire(&temp.0)?.unwrap();
    guard.update(|i| {
        i.extra
            .insert("extension".into(), serde_json::json!({"a":2}));
        Ok(())
    })?;
    drop(guard);
    let mut index = store::read(&temp.0)?;
    assert_eq!(index.extra["extension"]["a"], 2);
    index.schema_version = 2;
    fs::write(reg.join("identity.json"), serde_json::to_vec(&index)?)?;
    assert!(plan_with(&req, &Vacant).is_err());
    assert!(!temp.0.join(".tethys-une").exists());
    Ok(())
}

#[test]
fn invalid_claim_and_busy_legacy_install_do_not_create_registry() -> Result<()> {
    let temp = Temp::new();
    let req = request(&temp.0, Intent::Install);
    let mut invalid = fresh("upg-stale");
    invalid.from_release = "0.2.9".into();
    assert!(claim_with(&req, &invalid, &Vacant).is_err());
    assert_eq!(fs::read_dir(&temp.0)?.count(), 0);
    let (req, layout) = test_install(&temp.0, "0.2.9")?;
    let mut wrong = run();
    wrong.from_release = "0.2.8".into();
    assert!(reserve_runner_for(&req, &layout, &wrong, &Vacant).is_err());
    assert!(!layout.upgrade_dir().exists());
    let _legacy = OperationLock::try_acquire(&layout)?.unwrap();
    assert!(matches!(
        reserve_runner_for(&req, &layout, &run(), &Vacant)?,
        Claim::Blocked(Block::InProgress)
    ));
    assert!(!roots::registry_root(&temp.0).parent().unwrap().exists());
    Ok(())
}

struct DaemonManager<'a> {
    home: &'a Path,
    observed: std::cell::Cell<(bool, bool)>,
    occupied: Option<bool>,
}

impl Exec for DaemonManager<'_> {
    fn run(&self, program: &str, args: &[String]) -> Result<String> {
        Vacant.run(program, args)?;
        let lock = roots::registry_root(self.home).join("identity.lock");
        let held = if lock.try_exists()? {
            let file = fs::File::open(lock)?;
            fs2::FileExt::try_lock_shared(&file).is_err()
        } else {
            false
        };
        let (a, b) = self.observed.get();
        self.observed.set((a || !held, b || held));
        if self.occupied == Some(held) {
            return Ok("cutex-management-api.service enabled\n".into());
        }
        Ok(String::new())
    }
}
struct NoManager;
impl Exec for NoManager {
    fn run(&self, _: &str, _: &[String]) -> Result<String> {
        anyhow::bail!("service inspection unavailable")
    }
}

#[test]
fn daemon_recovers_interrupted_first_use_and_deleted_link_under_identity_lock() -> Result<()> {
    let temp = Temp::new();
    let user = &temp.0;
    let data = user.join(roots::DATA_NAME);
    let old = user.join(roots::LEGACY_DATA_NAME);
    let mut req = request(user, Intent::Use);
    // Simulate a crash after publishing the initial ID but before map_legacy.
    let guard = store::Guard::acquire(user)?.unwrap();
    let id = roots::ensure_default_under_lock(user, &data)?;
    assert!(ensure_daemon_identity_with(&req, &NoManager).is_err());
    assert!(!old.is_symlink());
    drop(guard);
    req.expected_instance = Some("ci-different-id".into());
    assert!(ensure_daemon_identity_with(&req, &NoManager).is_err());
    assert!(!old.is_symlink());
    req.expected_instance = Some(id.clone());
    for _ in 0..2 {
        assert!(matches!(plan_with(&req, &Vacant)?, Decision::Existing(_)));
        assert!(fs::symlink_metadata(&old).is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound));
        ensure_daemon_identity_with(&req, &NoManager)?;
        assert!(roots::mapped_default(user, &Root::open(&data)?)?);
        assert_eq!(read_instance_id(&old)?.as_ref(), Some(&id));
        assert_eq!(projection(user)?, (None, None));
        fs::remove_file(&old)?;
    }
    Ok(())
}

#[test]
fn recovery_never_replaces_occupied_dangling_or_foreign_legacy_slots() -> Result<()> {
    let temp = Temp::new();
    let user = &temp.0;
    let data = user.join(roots::DATA_NAME);
    let old = user.join(roots::LEGACY_DATA_NAME);
    let req = request(user, Intent::Use);
    ensure_daemon_identity_with(&req, &Vacant)?;
    let id = read_instance_id(&data)?.unwrap();
    fs::remove_file(&old)?;
    fs::create_dir(&old)?;
    let occupied = Root::open(&old)?;
    assert!(ensure_daemon_identity_with(&req, &NoManager).is_err());
    assert_eq!(Root::open(&old)?, occupied);
    assert_eq!(fs::read_dir(&old)?.count(), 0);
    fs::write(old.join("instance-id"), &id)?;
    assert!(ensure_daemon_identity_with(&req, &NoManager).is_err());
    let other = user.join("other");
    fs::rename(&old, &other)?;
    for target in [user.join("gone"), other.clone()] {
        std::os::unix::fs::symlink(&target, &old)?;
        assert!(ensure_daemon_identity_with(&req, &NoManager).is_err());
        assert_eq!(fs::read_link(&old)?, target);
        fs::remove_file(&old)?;
    }
    fs::write(
        data.join("config.json"),
        br#"{"instance":{"name":"own","isolated":true}}"#,
    )?;
    assert!(ensure_daemon_identity_with(&req, &NoManager).is_err());
    assert!(!old.is_symlink());
    assert_eq!(read_instance_id(&data)?.as_ref(), Some(&id));
    assert_eq!(read_instance_id(&other)?, Some(id));
    Ok(())
}

#[test]
fn deleted_link_does_not_authorize_a_replaced_registered_root_or_marker() -> Result<()> {
    let temp = Temp::new();
    let user = &temp.0;
    let req = request(user, Intent::Use);
    ensure_daemon_identity_with(&req, &Vacant)?;
    let old = user.join(roots::LEGACY_DATA_NAME);
    let data = user.join(roots::DATA_NAME);
    let id = read_instance_id(&data)?.unwrap();
    let mut guard = store::Guard::acquire(user)?.unwrap();
    guard.update(|index| {
        index.default_binding = Some(Binding {
            scope: Scope::Default,
            data: Root::open(&data)?,
            instance_id: id.clone(),
            install: None,
            install_id: None,
            origin: Origin::Unmanaged,
        });
        Ok(())
    })?;
    drop(guard);
    let before = store::read(user)?;
    fs::remove_file(&old)?;
    fs::write(data.join("instance-id"), "ci-foreign-123")?;
    assert!(ensure_daemon_identity_with(&req, &NoManager).is_err());
    assert!(!old.is_symlink());
    fs::write(data.join("instance-id"), &id)?;
    fs::rename(&data, user.join("saved"))?;
    fs::create_dir(&data)?;
    fs::set_permissions(&data, fs::Permissions::from_mode(0o700))?;
    fs::write(data.join("instance-id"), &id)?;
    assert!(ensure_daemon_identity_with(&req, &NoManager).is_err());
    assert!(!old.is_symlink());
    assert_eq!(store::read(user)?, before);
    Ok(())
}

#[test]
fn supervisor_and_upgrade_restore_only_after_verified_admission() -> Result<()> {
    let temp = Temp::new();
    let user = &temp.0;
    let (mut req, layout) = test_install(user, "0.2.9")?;
    let old = user.join(roots::LEGACY_DATA_NAME);
    let data = user.join(roots::DATA_NAME);
    fs::rename(&old, &data)?;
    fs::set_permissions(&data, fs::Permissions::from_mode(0o700))?;
    req.intent = Intent::Use;
    req.explicit_base = Some(user.join("foreign"));
    assert!(daemon::supervisor_for(&req, &layout).is_err());
    assert!(!old.is_symlink());
    req.explicit_base = None;
    daemon::supervisor_for(&req, &layout)?;
    let root = Root::open(&data)?;
    assert!(roots::mapped_default(user, &root)?);
    fs::remove_file(&old)?;
    req.intent = Intent::Upgrade;
    assert!(matches!(plan_with(&req, &Vacant)?, Decision::Existing(_)));
    assert!(!old.is_symlink());
    let run = run();
    let lease = execute(reserve_runner_for(&req, &layout, &run, &Vacant)?);
    assert!(roots::mapped_default(user, &root)?);
    assert_eq!(lease.instance_id(), "ci-journal-test");
    drop(lease);
    fs::remove_file(&old)?;
    let resumed = execute(claim_runner_for(&req, &layout, &run, &Vacant)?);
    assert!(roots::mapped_default(user, &root)?);
    resumed.verify()
}

#[test]
fn daemon_first_use_lists_both_families_once_per_round_and_releases_lock_on_timeout() -> Result<()> {
    struct Count {
        queries: std::cell::RefCell<Vec<String>>,
        timeout: bool,
    }
    impl Exec for Count {
        fn run(&self, program: &str, args: &[String]) -> Result<String> {
            Vacant.run(program, args)?;
            let mut queries = self.queries.borrow_mut();
            queries.push(args[1].clone());
            ensure!(!self.timeout || queries.len() < 4, "simulated query timeout");
            Ok(String::new())
        }
    }
    let temp = Temp::new();
    let req = request(&temp.0, Intent::Use);
    for timeout in [true, false] {
        let exec = Count { queries: Default::default(), timeout };
        assert_eq!(ensure_daemon_identity_with(&req, &exec).is_err(), timeout);
        assert_eq!(
            *exec.queries.borrow(),
            ["list-unit-files", "list-units", "list-unit-files", "list-units"]
        );
        assert_eq!(temp.0.join(".tethys-une").exists(), !timeout);
        assert_eq!(temp.0.join(".cutex").exists(), !timeout);
        assert!(store::Guard::acquire(&temp.0)?.is_some());
    }
    Ok(())
}

#[test]
fn daemon_first_use_checks_services_inside_lock_and_preserves_manual_scope() -> Result<()> {
    let temp = Temp::new();
    let req = request(&temp.0, Intent::Use);
    let exec = DaemonManager {
        home: &temp.0,
        observed: Default::default(),
        occupied: None,
    };
    ensure_daemon_identity_with(&req, &exec)?;
    assert_eq!(exec.observed.get(), (true, true));
    let data = temp.0.join(".tethys-une");
    let id = read_instance_id(&data)?.unwrap();
    assert!(id.starts_with("ci-"));
    assert_eq!(projection(&temp.0)?, (None, None));
    assert!(!temp.0.join(".local").exists());
    let _outer = store::Guard::acquire(&temp.0)?.unwrap();
    ensure_daemon_identity_with(&req, &NoManager)?;
    assert_eq!(read_instance_id(&data)?, Some(id));
    Ok(())
}

#[test]
fn daemon_first_use_requires_confirmed_absence_in_both_observations() -> Result<()> {
    for occupied in [false, true] {
        let temp = Temp::new();
        let req = request(&temp.0, Intent::Use);
        let exec = DaemonManager {
            home: &temp.0,
            observed: Default::default(),
            occupied: Some(occupied),
        };
        assert!(ensure_daemon_identity_with(&req, &exec).is_err());
        assert!(!temp.0.join(".tethys-une").exists() && !temp.0.join(".cutex").exists());
        assert_eq!(exec.observed.get(), (true, occupied));
        if !occupied {
            assert_eq!(fs::read_dir(&temp.0)?.count(), 0);
        }
    }
    let temp = Temp::new();
    let req = request(&temp.0, Intent::Use);
    assert!(ensure_daemon_identity_with(&req, &NoManager).is_err());
    assert_eq!(fs::read_dir(&temp.0)?.count(), 0);
    fs::create_dir_all(temp.0.join(".local/share/cutex"))?;
    assert!(ensure_daemon_identity_with(&req, &Vacant).is_err());
    assert!(!temp.0.join(".tethys-une").exists());
    Ok(())
}

#[test]
fn daemon_existing_binding_does_not_wait_for_runner_or_enter_another_scope() -> Result<()> {
    let temp = Temp::new();
    let (mut req, layout) = test_install(&temp.0, "0.2.9")?;
    let lease = execute(reserve_runner_for(&req, &layout, &run(), &Vacant)?);
    req.intent = Intent::Use;
    ensure_daemon_identity_with(&req, &NoManager)?;
    assert_eq!(lease.instance_id(), "ci-journal-test");
    req.expected_instance = Some("ci-wrong-identity".into());
    assert!(ensure_daemon_identity_with(&req, &NoManager).is_err());
    req.expected_instance = None;
    let independent = temp.0.join("isolated");
    req.explicit_home = Some(independent.clone());
    assert!(ensure_daemon_identity_with(&req, &NoManager).is_err());
    assert!(!independent.exists());
    fs::create_dir(&independent)?;
    fs::write(independent.join("instance-id"), "ci-independent")?;
    ensure_daemon_identity_with(&req, &NoManager)?;
    assert_eq!(
        read_instance_id(&independent)?.as_deref(),
        Some("ci-independent")
    );
    lease.verify()
}

#[test]
fn daemon_one_empty_sibling_accepts_the_original_legacy_id_but_not_missing_ids() -> Result<()> {
    let temp = Temp::new();
    let req = request(&temp.0, Intent::Use);
    let old = temp.0.join(".cutex");
    let fresh = temp.0.join(".tethys-une");
    fs::create_dir(&old)?;
    assert!(ensure_daemon_identity_with(&req, &Vacant).is_err());
    assert_eq!(fs::read_dir(&old)?.count(), 0);
    fs::write(old.join("old-state"), "kept")?;
    assert!(ensure_daemon_identity_with(&req, &Vacant).is_err());
    assert!(!old.join("instance-id").exists());
    fs::create_dir(&fresh)?;
    fs::write(old.join("instance-id"), "legacy-host-2007\n")?;
    ensure_daemon_identity_with(&req, &NoManager)?;
    assert_eq!(
        fs::read_to_string(old.join("instance-id"))?,
        "legacy-host-2007\n"
    );
    assert_eq!(fs::read_dir(&fresh)?.count(), 0);
    assert!(!roots::registry_root(&temp.0).parent().unwrap().exists());
    Ok(())
}

#[test]
fn daemon_cannot_assign_an_id_in_an_unbound_bootstrap_reservation() -> Result<()> {
    let temp = Temp::new();
    let mut req = request(&temp.0, Intent::Install);
    let lease = execute(claim_with(&req, &fresh("upg-unbound"), &Vacant)?);
    req.intent = Intent::Use;
    assert!(ensure_daemon_identity_with(&req, &NoManager).is_err());
    assert!(!lease.data_path().exists());
    assert!(!lease.install_path().unwrap().exists());
    lease.verify()
}

#[test]
fn supervisor_never_initializes_a_missing_instance_or_adopts_another_layout() -> Result<()> {
    let temp = Temp::new();
    let (mut req, layout) = test_install(&temp.0, "0.2.9")?;
    req.intent = Intent::Use;
    daemon::supervisor_for(&req, &layout)?;
    req.explicit_base = Some(temp.0.join("elsewhere"));
    assert!(daemon::supervisor_for(&req, &layout).is_err());
    req.explicit_base = None;
    fs::remove_dir_all(temp.0.join(".cutex"))?;
    assert!(daemon::supervisor_for(&req, &layout).is_err());
    for name in [".cutex", ".tethys-une", ".tethys-une-registry"] {
        assert!(!temp.0.join(name).exists())
    }
    Ok(())
}

#[test]
fn manual267_prepared_default_and_missing_directory_publish_one_identity() -> Result<()> {
    for (name, prepare) in [(".tethys-une", false), (".tethys-une", true), (".cutex", true)] {
        let temp = Temp::new();
        let data = temp.0.join(name);
        let req = request(&temp.0, Intent::Use);
        let config = br#"{"agent_bus_enabled":true,"agent_bus_token":"bus","management_api_token":"management"}"#;
        if prepare {
            fs::create_dir_all(data.join("codex-home"))?;
            fs::write(data.join("codex-home/config.toml"), "")?;
            fs::write(data.join("config.json"), config)?;
            assert!(ensure_daemon_identity_with(&req, &NoManager).is_err());
        }
        let exec = DaemonManager { home: &temp.0, observed: Default::default(), occupied: None };
        daemon::manual_with(&req, &exec, false)?;
        assert_eq!(exec.observed.get(), (true, true));
        let id = read_instance_id(&data)?.unwrap();
        assert!(id.starts_with("ci-"));
        ensure_daemon_identity_with(&req, &NoManager)?;
        daemon::manual_with(&req, &NoManager, false)?;
        assert_eq!(read_instance_id(&data)?, Some(id));
        assert_eq!(projection(&temp.0)?, (None, None));
        if prepare { assert_eq!(fs::read(data.join("config.json"))?, config); }
    }
    Ok(())
}

#[test]
fn manual267_refuses_old_state_links_sibling_and_upgrade_without_original_id() -> Result<()> {
    for (name, text) in [
        ("sessions.db", ""), ("config.json", "{}"), ("instance-id", "bad"),
        ("config.json", r#"{"agent_bus_enabled":true,"agent_bus_token":"a","management_api_token":"b","profiles":[]}"#),
        ("codex-home/auth.json", ""), ("codex-home/config.toml", "[projects]"),
        ("link", ""), ("sibling", ""), ("legacy", ""),
    ] {
        let temp = Temp::new();
        let data = temp.0.join(".tethys-une");
        fs::create_dir(&data)?;
        match name {
            "link" => std::os::unix::fs::symlink(&temp.0, data.join("codex-home"))?,
            "sibling" => fs::create_dir(temp.0.join(".cutex"))?,
            "legacy" => fs::create_dir(temp.0.join(".codez-cli"))?,
            _ => {
                let path = data.join(name);
                fs::create_dir_all(path.parent().unwrap())?;
                fs::write(path, text)?;
            }
        }
        let req = request(&temp.0, Intent::Use);
        assert!(daemon::manual_with(&req, &Vacant, false).is_err(), "{name}");
        assert!(ensure_daemon_identity_with(&req, &NoManager).is_err(), "{name}");
        assert!(!matches!(plan_with(&request(&temp.0, Intent::Upgrade), &Vacant),
            Ok(Decision::Fresh(_) | Decision::Existing(_))));
        if name != "instance-id" { assert!(!data.join("instance-id").exists()); }
    }
    Ok(())
}

#[test]
fn manual267_empty_home_checks_both_service_snapshots_before_publication() -> Result<()> {
    for occupied in [Some(false), Some(true), None] {
        let temp = Temp::new();
        let data = temp.0.join(".tethys-une");
        fs::create_dir(&data)?;
        let req = request(&temp.0, Intent::Use);
        let exec = DaemonManager { home: &temp.0, observed: Default::default(), occupied };
        assert_eq!(daemon::manual_with(&req, &exec, false).is_ok(), occupied.is_none());
        assert_eq!(exec.observed.get(), (true, occupied != Some(false)));
        assert_eq!(data.join("instance-id").exists(), occupied.is_none());
    }
    Ok(())
}

#[test]
fn manual267_missing_id_in_an_installed_upgrade_copy_is_not_a_seed() -> Result<()> {
    let temp = Temp::new();
    let (mut req, layout) = test_install(&temp.0, "0.2.9")?;
    let data = temp.0.join(".cutex");
    fs::remove_file(data.join("instance-id"))?;
    req.intent = Intent::Use;
    assert!(daemon::manual_with(&req, &Vacant, false).is_err());
    assert!(ensure_daemon_identity_with(&req, &NoManager).is_err());
    assert!(daemon::supervisor_for(&req, &layout).is_err());
    req.intent = Intent::Upgrade;
    assert!(!matches!(plan_with(&req, &Vacant),
        Ok(Decision::Fresh(_) | Decision::Existing(_))));
    assert!(!data.join("instance-id").exists());
    Ok(())
}

#[test]
fn manual267_rechecks_content_and_physical_root_under_identity_lock() -> Result<()> {
    let temp = Temp::new();
    let data = temp.0.join(".tethys-une");
    fs::create_dir(&data)?;
    let seed = Root::open(&data)?;
    roots::check_manual_seed(&temp.0, &seed)?;
    let _lock = store::Guard::acquire(&temp.0)?.unwrap();
    fs::write(data.join("session.db"), "fixture")?;
    assert!(roots::ensure_manual_under_lock(&temp.0, &data, Some(&seed)).is_err());
    fs::rename(&data, temp.0.join("original"))?;
    assert!(roots::ensure_manual_under_lock(&temp.0, &data, Some(&seed)).is_err());
    assert!(!data.exists());
    fs::create_dir(&data)?;
    assert!(roots::ensure_manual_under_lock(&temp.0, &data, Some(&seed)).is_err());
    assert!(!data.join("instance-id").exists());
    Ok(())
}

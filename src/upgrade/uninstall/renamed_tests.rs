//! Run the normal preview and removal worker with the bootstrap test's service
//! simulator. No detached helper, real service manager or user profile.
use super::*;
use std::{env, ffi::OsString};

// The caller holds the shared home lock (also used by the Windows fixture).
pub(in crate::upgrade) fn private_home(root: &Path) -> impl Drop {
    struct Restore(Vec<(&'static str, Option<OsString>)>);
    impl Drop for Restore {
        fn drop(&mut self) {
            for (key, value) in &self.0 {
                match value {
                    Some(value) => env::set_var(key, value),
                    None => env::remove_var(key),
                }
            }
        }
    }

    let keys = [
        "HOME",
        "CUTEX_TEST_PRIVATE_HOME",
        "TETHYS_UNE_TEST_PRIVATE_HOME",
        "CUTEX_HOME",
        "TETHYS_UNE_HOME",
        "CUTEX_INSTALL_BASE",
        "TETHYS_UNE_INSTALL_BASE",
    ];
    fs::write(root.join(crate::config::paths::PRIVATE_HOME_MARKER), b"").unwrap();
    let guard = Restore(keys.iter().map(|&key| (key, env::var_os(key))).collect());
    for key in &keys[..3] {
        env::set_var(key, root);
    }
    for key in &keys[3..] {
        env::remove_var(key);
    }
    assert_eq!(crate::config::paths::home_dir().as_deref(), Some(root));
    guard
}

pub(in crate::upgrade) fn uninstall(layout: &Layout, exec: &dyn Exec) -> Result<()> {
    uninstall_with(layout, exec, |_, _| Ok(()))
}

#[cfg(windows)]
pub(in crate::upgrade) fn cancel_interrupted_preparation(
    layout: &Layout,
    exec: &dyn Exec,
) -> Result<()> {
    use crate::upgrade::{program_pair::ProgramPair, supervisor::task};

    let user = crate::config::paths::home_dir().unwrap();
    let record = layout.verify_install()?;
    let pair = ProgramPair::for_release(&record.active_release)?;
    let main = layout.bin_dir().join(pair.main_name());
    let alias = layout.bin_dir().join(CUTEX_EXE);
    let before = task::inspect(exec)?;
    assert_ne!(main, alias);
    for entry in [&alias, &main] {
        let plan = make_plan_with(layout, exec)?;
        let id = Uuid::new_v4();
        let path = receipt_location(id)?;
        let helper = path.with_file_name(CUTEX_EXE);
        let receipt = scheduled_receipt(plan, false, id, &helper, None);
        // Simulate an exit before the helper directory or receipt was created.
        drop(Removal::start(
            layout,
            &receipt.home,
            &record,
            &id.to_string(),
            &seal(&receipt)?,
            false,
        )?);
        if entry == &alias {
            let outside_dir = user.join("outside-install");
            fs::create_dir(&outside_dir)?;
            let outside = outside_dir.join(CUTEX_EXE);
            fs::hard_link(&main, &outside)?;
            let reject = |candidate: &Path| -> Result<()> {
                assert!(cancel_preparation(layout, id, &path, candidate).is_err());
                assert_eq!(Removal::pending_id(&user)?, Some(id));
                Ok(())
            };
            reject(&outside)?;
            reject(&layout.bin_dir().join(pair.facade_name()))?;
            fs::remove_file(&alias)?;
            fs::copy(&main, &alias)?;
            reject(&alias)?;
            fs::remove_file(&alias)?;
            crate::platform::shared_assets::link_directory(&layout.upgrade_dir(), &alias)?;
            reject(&alias)?;
            fs::remove_dir(&alias)?;
            fs::hard_link(&main, &alias)?;
            fs::remove_file(outside)?;
            fs::remove_dir(outside_dir)?;
        }
        cancel_preparation(layout, id, &path, entry)?;
        assert_eq!(Removal::pending_id(&user)?, None);
        assert!(!path.try_exists()? && !helper.try_exists()?);
        assert_eq!(layout.verify_install()?, record);
        assert_eq!(task::inspect(exec)?, before);
    }
    uninstall(layout, exec)
}

#[cfg(windows)]
pub(in crate::upgrade) fn interrupted_uninstall(layout: &Layout, exec: &dyn Exec) -> Result<()> {
    use crate::upgrade::supervisor::{self, task, task::fixtures::Scheduler};

    fs::create_dir_all(layout.supervisor_dir())?;
    fs::write(supervisor::lock_path(layout), b"")?;
    uninstall_with(layout, exec, |id, path| {
        let user = crate::config::paths::home_dir().unwrap();
        let user_path = user.join("test-user-path.json");
        let marker = layout.upgrade_dir().join("aliases-path.json");
        let record = layout.verify_install()?;
        let blocked = |scheduler: &Scheduler, reason: &str, confirmed: bool| -> Result<()> {
            let aliases = || (fs::read(&user_path).ok(), fs::read(&marker).ok());
            let before = aliases();
            let tasks = task::inspect(scheduler)?;
            let actions = scheduler.actions.borrow().clone();
            let error = resume_worker(id, path.into(), true, |p, r, removal| {
                execute_with(p, r, removal, scheduler)
            })
            .unwrap_err();
            assert!(format!("{error:#}").contains(reason), "{error:#}");
            assert_eq!(layout.verify_install()?, record);
            assert_eq!(aliases(), before);
            assert_eq!(task::inspect(scheduler)?, tasks);
            assert_eq!(*scheduler.actions.borrow(), actions);
            let receipt: Receipt = serde_json::from_slice(&fs::read(path)?)?;
            assert_eq!(receipt.status, "failed");
            assert!(receipt.completed.is_empty());
            let failure = receipt.failure.as_ref().unwrap();
            assert_eq!(failure["code"], "serviceStopFailed");
            assert_eq!(failure["blocking"], true);
            let detail = failure["detail"].as_str().unwrap();
            assert!(detail.contains(reason));
            assert_eq!(detail.contains("will not stop services again"), confirmed);
            assert_eq!(
                detail.contains(&format!("uninstall --resume {id}")),
                confirmed
            );
            assert_eq!(receipt.retry[3], id.to_string());
            for item in receipt.bin_programs.unwrap() {
                validate_target(&item)?;
            }
            Ok(())
        };

        // An absent registration says nothing about a surviving supervisor.
        let empty = Scheduler::default();
        let lock = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(supervisor::lock_path(layout))?;
        fs2::FileExt::try_lock_exclusive(&lock)?;
        blocked(&empty, "supervisor still running", false)?;
        drop(lock);
        let status = supervisor::status_path(layout);
        let mut child = supervisor::Status {
            schema: supervisor::STATUS_SCHEMA.into(),
            pid: std::process::id(),
            version: "fixture".into(),
            started_at: String::new(),
            heartbeat_at: String::new(),
            desired: supervisor::Desired::Exit,
            ack_seq: 0,
            bus: supervisor::ChildStatus {
                pid: Some(std::process::id()),
                ..Default::default()
            },
            management: Default::default(),
        };
        fs::write(&status, serde_json::to_vec(&child)?)?;
        blocked(&empty, "unconfirmed supervisor child", false)?;
        fs::remove_file(&status)?;

        // Stop through the fixture once. Model both durable checkpoints and
        // a new disabled registration encountered on a later worker launch.
        let replacement = Scheduler::default();
        task::install(layout, &service_names(&record)?.task_name, true, &replacement)?;
        for aliases_done in [false, true] {
            let error = resume_worker(id, path.into(), true, |_, receipt, removal| {
                if !aliases_done {
                    assert!(!removal.confirmed("services"));
                    removal.mark("services", false)?;
                    stop_services(layout, &record, &receipt.home, exec)?;
                    removal.mark("services", true)?;
                } else {
                    assert!(removal.confirmed("services"));
                    removal.mark("aliases", false)?;
                    remove_aliases(layout, &user, receipt)?;
                    removal.mark("aliases", true)?;
                    receipt.services_done = true;
                }
                anyhow::bail!("fixture interrupted")
            })
            .unwrap_err();
            assert_eq!(error.to_string(), "fixture interrupted");
            blocked(&replacement, "supervisor still registered", true)?;
        }
        // A damaged child record must block even after both checkpoints.
        fs::write(&status, b"{")?;
        blocked(&empty, "invalid supervisor file", true)?;

        // Model a PID reused by this test process. The old record must
        // predate this process, including its publication on disk.
        let created = crate::platform::process::process_started_at(std::process::id())?;
        let earlier = |seconds| created - chrono::Duration::seconds(seconds);
        child.pid = if std::process::id() == 1 { 2 } else { 1 };
        child.started_at = earlier(10).to_rfc3339();
        child.bus.state = "running".into();
        child.bus.started_at = Some(earlier(9).to_rfc3339());
        child.heartbeat_at = earlier(8).to_rfc3339();
        let publish = |record: &supervisor::Status| -> Result<()> {
            fs::write(&status, serde_json::to_vec(record)?)?;
            fs::File::options()
                .write(true)
                .open(&status)?
                .set_modified(earlier(7).into())?;
            Ok(())
        };
        // Neither a current record nor evidence for the same original
        // process can be overridden by an unrelated image path.
        fs::write(&status, serde_json::to_vec(&child)?)?;
        blocked(&empty, "unconfirmed supervisor child", true)?;
        for start in [created.to_rfc3339(), "invalid".into()] {
            child.bus.process_started_at = Some(start);
            publish(&child)?;
            blocked(&empty, "unconfirmed supervisor child", true)?;
        }
        child.bus.process_started_at = None;
        publish(&child)?;
        task::require_children_stopped(layout)?;
        blocked(&replacement, "supervisor still registered", true)?;
        // The original scheduler is empty. The same worker must succeed
        // with the reused PID still alive and the stale status still present.
        Ok(())
    })
}

fn uninstall_with(
    layout: &Layout,
    exec: &dyn Exec,
    before_worker: impl FnOnce(Uuid, &Path) -> Result<()>,
) -> Result<()> {
    let plan = make_plan_with(layout, exec)?;
    assert_eq!(plan.record.active_release, "0.3.2");
    assert!(plan.data.is_none(), "retain the compatibility-linked data");
    assert!(!plan.view["issues"]
        .as_array()
        .unwrap()
        .iter()
        .any(|issue| issue["blocking"] == true));
    assert_eq!(
        plan.view["services"].as_array().unwrap().len(),
        if cfg!(windows) { 1 } else { 2 }
    );
    assert!(!plan.aliases.is_empty());
    #[cfg(windows)]
    assert_eq!(plan.bin_programs.len(), 3);

    // A deleted compatibility entry must not turn a new-root uninstall into
    // a data deletion. Preview stays read-only. The locked start repairs it.
    let old = crate::config::paths::home_dir().unwrap().join(".cutex");
    assert!(is_link(&fs::symlink_metadata(&old)?));
    #[cfg(unix)]
    fs::remove_file(&old)?;
    #[cfg(windows)]
    fs::remove_dir(&old)?;
    let plan = make_plan_with(layout, exec)?;
    assert!(fs::symlink_metadata(&old).is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound));
    assert!(plan.data.is_none());
    assert!(!blocking_issues(plan.view["issues"].as_array().unwrap(), true).is_empty());

    let id = Uuid::new_v4();
    let path = receipt_location(id)?;
    let dir = path.parent().unwrap();
    let receipt = scheduled_receipt(plan, false, id, &dir.join(CUTEX_EXE), None);
    validate_scope(&receipt)?;
    Removal::start(
        layout,
        &receipt.home,
        &receipt.record,
        &id.to_string(),
        &seal(&receipt)?,
        false,
    )?
    .prepare(|| {
        fs::create_dir_all(dir)?;
        save(&path, &receipt)
    })?;
    assert!(crate::config::identity::same_root(&old, &receipt.home)?);
    before_worker(id, &path)?;
    resume_worker(id, path.clone(), true, |p, r, removal| {
        execute_with(p, r, removal, exec)
    })?;
    let bytes = fs::read(&path)?;
    let receipt: Receipt = serde_json::from_slice(&bytes)?;
    let wire: Value = serde_json::from_slice(&bytes)?;
    assert_eq!(wire["retainedData"], retained_data(&receipt.home));
    assert_eq!(receipt.status, "completed");
    assert!(receipt.data_root.is_none());
    resume_worker(id, path, true, |_, _, _| anyhow::bail!("repeated cleanup"))?;
    assert!(receipt.services_done);
    assert_eq!(receipt.completed.len(), receipt.cleanup.len());
    assert!(!layout.install_record_path().try_exists()?);
    assert!(!layout.release_dir("0.3.2").try_exists()?);
    for entry in receipt.aliases.iter().flatten() {
        assert!(fs::symlink_metadata(entry).is_err_and(|e| e.kind() == io::ErrorKind::NotFound));
    }
    Ok(())
}

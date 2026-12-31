//! Explicit, offline repair of a default slot. Recognize an already moved
//! approved directory, but never move data, choose between roots or adopt an install.
use super::super::{
    layout::{self, checked_directory},
    service::{Exec, RealExec},
    service_identity,
};
use super::*;
use crate::config::identity::{self as roots, Intent, Request};
use std::fs;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RepairPlan {
    home: Root,
    data: Root,
    instance_id: String,
    previous: Option<Root>,
    #[cfg(target_os = "linux")]
    previous_installation: Option<Root>,
    generation: u64,
    installation: Option<Root>,
    installation_digest: Option<String>,
    approve_legacy_link: bool,
    revoke_legacy_link: bool,
    create_legacy_link: bool,
    rebind: bool,
    pub confirmation: String,
}

fn present(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e.into()),
    }
}

// Neither a stale data registration nor a user-selected data path grants
// authority over an installation. Inspect services but never change them.
fn installation(
    req: &Request,
    index: &Index,
    data: &Root,
    exec: &dyn Exec,
) -> Result<(Option<Root>, Option<String>)> {
    let binding = index.default_binding.as_ref();
    let registered = binding.and_then(|b| b.install.as_ref());
    let base = layout::candidate_base(req, registered)?;
    ensure!(
        !roots::overlaps(&base, &data.path),
        "installation and data directories overlap"
    );
    let layout = Layout::at(&base);
    if !checked_directory(&base)? {
        ensure!(registered.is_none(), "registered installation unavailable");
        service_identity::verify_absent(&layout, exec)?;
        return Ok((None, None));
    }
    let actual = Root::open(&base)?;
    ensure!(
        actual.id != data.id
            && !actual.path.starts_with(&data.path)
            && !data.path.starts_with(&actual.path),
        "installation and data directories overlap"
    );
    let record = layout.verify_install()?;
    let id = claims::install_id(record.extra.get("installId"))?;
    if let Some(binding) = binding {
        ensure!(
            binding.origin == Origin::Public
                && registered == Some(&actual)
                && binding.install_id == id,
            "registered installation changed"
        );
    } else {
        // A legacy 0.2.x installation may have no registration. This repair
        // may attest its data link but may not recreate a lost install ID.
        ensure!(id.is_none(), "installation registration missing");
    }
    super::super::stage::require_public_upgrade(&layout)?;
    // A preview must not take even a shared operation lock. Apply acquires
    // the exclusive lock and repeats this inspection before making changes.
    ensure!(
        !claims::read_state(&layout)?.is_some_and(|r| {
            r.blocks_upgrade() || r.extra.contains_key("pendingOnlineRestoration")
        }),
        "installation busy or recovery required"
    );
    let group = service_identity::verify(&layout, exec)?;
    ensure!(!group.running(), "stop the managed services before repair");
    service_identity::recheck(&group, exec)?;
    Ok((Some(actual), Some(digest(serde_json::to_vec(&record)?))))
}

fn inspect(req: &Request, path: &Path, id: &str, exec: &dyn Exec) -> Result<RepairPlan> {
    ensure!(
        req.intent == Intent::Inspect
            && req.explicit_home.is_none()
            && req.home.iter().flatten().all(|v| v.is_empty())
            && req.base.iter().flatten().all(|v| v.is_empty())
            && req.explicit_base.is_none(),
        "clear instance and installation selectors before default repair"
    );
    let user = &req.user_home;
    let recorded = store::recorded(user)?;
    let index = recorded.clone().projected()?;
    ensure!(
        index.pending.is_none() && !claims::previous_uninstall(user)?,
        "finish the pending operation before repair"
    );
    let (data, external) = roots::repair_candidate(user, path, id)?;
    ensure!(
        !present(&data.path.join(".cutex-bootstrap-failed"))?,
        "incomplete installation"
    );
    let bound = index.default_binding.as_ref();
    // The journal requires any binding to agree with the approved link.
    // Only this explicit approval permits a path change. A copied marker
    // cannot authorize a replacement, even under the original mount name.
    if let Some((old, old_id)) = &index.legacy_data_link {
        ensure!(
            old_id == id && old.same_object(&data),
            "repair requires the approved directory identity and instance ID"
        );
    }
    if let Some(b) = bound {
        #[cfg(target_os = "linux")]
        ensure!(
            b.data.same_object(&data),
            "cannot verify the original directory incarnation and volume; restore the original mount. A copied marker or a changed device without prior evidence cannot authorize repair"
        );
        ensure!(
            b.origin != Origin::PrivateKit
                && b.instance_id == id
                && (b.data.path == data.path || index.legacy_data_link.is_some()),
            "repair requires the original default location and instance ID"
        );
    }
    let home = Root::open(user)?;
    let (installation, installation_digest) = installation(req, &index, &data, exec)?;
    let mut plan = RepairPlan {
        create_legacy_link: data.path == home.path.join(roots::DATA_NAME)
            && !present(&user.join(roots::LEGACY_DATA_NAME))?,
        approve_legacy_link: external
            && recorded
                .legacy_data_link
                .as_ref()
                .is_none_or(|(old, _)| *old != data),
        revoke_legacy_link: !external && index.legacy_data_link.is_some(),
        rebind: recorded
            .default_binding
            .as_ref()
            .is_some_and(|b| b.data != data || b.install != installation),
        previous: recorded
            .default_binding
            .as_ref()
            .map(|b| b.data.clone())
            .or_else(|| recorded.legacy_data_link.as_ref().map(|p| p.0.clone())),
        #[cfg(target_os = "linux")]
        previous_installation: recorded.default_binding.and_then(|b| b.install),
        instance_id: id.to_owned(),
        home,
        data,
        generation: index.generation,
        installation,
        installation_digest,
        confirmation: String::new(),
    };
    plan.confirmation = digest(serde_json::to_vec(&plan)?);
    Ok(plan)
}

// Apply only. Serialize with Management even if neither runtime nor its lock
// existed at preview. Never recreate a missing data root or follow a redirect.
fn daemon_guard(data: &Root) -> Result<fs::File> {
    ensure!(Root::open(&data.path)? == *data, "repair target changed");
    let runtime = data.path.join("runtime");
    if !checked_directory(&runtime)? {
        store::directory(&runtime, true)?;
    }
    ensure!(checked_directory(&runtime)?, "missing management runtime");
    let path = runtime.join("management-daemon.lock");
    let file = store::open(&path, true)?.context("missing daemon lock")?;
    fs2::FileExt::try_lock_exclusive(&file).context("management daemon is still active")?;
    verify_daemon_guard(data, &file)?;
    Ok(file)
}

fn verify_daemon_guard(data: &Root, held: &fs::File) -> Result<()> {
    let runtime = data.path.join("runtime");
    ensure!(
        Root::open(&data.path)? == *data && checked_directory(&runtime)?,
        "management runtime changed"
    );
    let current =
        store::open(&runtime.join("management-daemon.lock"), false)?.context("lost daemon lock")?;
    ensure!(
        store::file_id(held)? == store::file_id(&current)?,
        "daemon lock changed"
    );
    Ok(())
}

fn repair_with(
    req: &Request,
    path: &Path,
    id: &str,
    apply: Option<&str>,
    exec: &dyn Exec,
) -> Result<RepairPlan> {
    let plan = inspect(req, path, id, exec)?;
    let Some(expected) = apply else {
        return Ok(plan);
    };
    ensure!(
        plan.confirmation == expected,
        "repair preview changed; review a new preview"
    );
    let change_index = plan.approve_legacy_link || plan.revoke_legacy_link || plan.rebind;
    if !change_index && !plan.create_legacy_link {
        return Ok(plan);
    }
    let mut guard =
        store::Guard::acquire(&req.user_home)?.context("another operation is active")?;
    let already_approved = guard.index.legacy_data_link.is_some();
    ensure!(
        inspect(req, path, id, exec)? == plan,
        "repair target changed"
    );
    let lock = if let Some(root) = &plan.installation {
        let layout = Layout::at(&root.path);
        let lock = OperationLock::try_acquire(&layout)?.context("installation busy")?;
        Some((lock, layout))
    } else {
        None
    };
    let daemon = daemon_guard(&plan.data)?;
    ensure!(
        inspect(req, path, id, exec)? == plan,
        "repair target changed"
    );
    let verify_locks = || -> Result<()> {
        if let Some((lock, layout)) = &lock {
            lock.verify(layout)?;
        }
        verify_daemon_guard(&plan.data, &daemon)
    };
    verify_locks()?;
    guard.verify()?;
    if plan.create_legacy_link {
        compat::map_legacy(&req.user_home, &plan.data, id)?;
    }
    // Re-open both slots after a compatibility link was created, including
    // inside the journal's final pre-rename check. The old link approval can
    // still be stale at this point, so use the physical candidate directly.
    let verify_target = || -> Result<()> {
        verify_locks()?;
        let (candidate, external) = roots::repair_candidate(&req.user_home, path, id)?;
        let approved = plan.approve_legacy_link || (!plan.revoke_legacy_link && already_approved);
        ensure!(
            Root::open(&req.user_home)? == plan.home
                && candidate == plan.data
                && external == approved,
            "repair target changed"
        );
        if let Some(root) = &plan.installation {
            let layout = Layout::at(&root.path);
            ensure!(
                checked_directory(&root.path)?
                    && Root::open(&root.path)? == *root
                    && Some(digest(serde_json::to_vec(&layout.verify_install()?)?))
                        == plan.installation_digest,
                "installation changed during repair"
            );
        }
        compat::require_mapped(&req.user_home, &candidate, id)
    };
    if change_index {
        guard.update_checked(
            |index| {
                if plan.approve_legacy_link {
                    index.legacy_data_link = Some((plan.data.clone(), id.to_owned()));
                } else if plan.revoke_legacy_link {
                    index.legacy_data_link = None;
                }
                if plan.rebind {
                    let b = index
                        .default_binding
                        .as_mut()
                        .context("binding disappeared")?;
                    b.data = plan.data.clone();
                    b.install = plan.installation.clone();
                    check_binding(b)?;
                }
                Ok(())
            },
            &verify_target,
        )?;
    }
    verify_target()?;
    guard.verify()?;
    ensure!(
        Root::open(&roots::default_data_root(&req.user_home)?)? == plan.data
            && read_instance_id(path)?.as_deref() == Some(id),
        "repair readback failed"
    );
    Ok(plan)
}

/// Preview first. Supplying the preview digest confirms the exact targets
/// and asserts all unmanaged writers have been stopped.
pub fn repair_default(path: &Path, id: &str, apply: Option<&str>) -> Result<RepairPlan> {
    let req = Request::current(Intent::Inspect)?;
    ensure!(
        !daemon::isolated(&req.user_home)?,
        "private test homes cannot inspect host services"
    );
    repair_with(&req, path, id, apply, &RealExec)
}

/// Reuse the offline repair gate, with the exact original path and instance
/// from the registration. No path selection or adoption by instance ID.
#[cfg(target_os = "linux")]
pub fn repair_device(apply: Option<&str>) -> Result<RepairPlan> {
    let req = Request::current(Intent::Inspect)?;
    ensure!(
        !daemon::isolated(&req.user_home)?,
        "private test homes cannot inspect host services"
    );
    device_with(&req, apply, &RealExec)
}

#[cfg(target_os = "linux")]
fn device_with(req: &Request, apply: Option<&str>, exec: &dyn Exec) -> Result<RepairPlan> {
    let index = store::read(&req.user_home)?;
    ensure!(
        index.pending.is_none(),
        "resume the original operation before device repair"
    );
    if let Some(install) = index
        .default_binding
        .as_ref()
        .and_then(|b| b.install.as_ref())
    {
        ensure!(
            install.linux_proof.is_some(),
            "installation has no verified device-independent evidence; restore the original volume and device before enrollment"
        );
    }
    let (root, id) = index
        .default_binding
        .map(|b| (b.data, b.instance_id))
        .or(index.legacy_data_link)
        .context("no registered default root to refresh")?;
    ensure!(
        root.linux_proof.is_some(),
        "data root has no verified device-independent evidence; restore the original volume and device before enrollment"
    );
    repair_with(req, &root.path, &id, apply, exec)
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use std::os::unix::fs::{symlink, PermissionsExt};

    mod device;

    struct Vacant;
    impl Exec for Vacant {
        fn run(&self, program: &str, args: &[String]) -> Result<String> {
            ensure!(
                program == "systemctl"
                    && args
                        .iter()
                        .any(|a| a == "list-unit-files" || a == "list-units"),
                "unexpected service mutation"
            );
            Ok(String::new())
        }
    }

    const ID: &str = "ci-original-123";
    struct Fixture(Request);
    impl Fixture {
        fn new() -> Result<Self> {
            let path = std::env::temp_dir().join(format!("repair-{}", uuid::Uuid::new_v4()));
            fs::create_dir(&path)?;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o700))?;
            Ok(Self(Request {
                user_home: fs::canonicalize(path)?,
                intent: Intent::Inspect,
                home: [None, None],
                base: [None, None],
                explicit_home: None,
                explicit_base: None,
                expected_instance: None,
                run_id: None,
            }))
        }
        fn data(&self, name: &str) -> Result<Root> {
            let path = self.0.user_home.join(name);
            fs::create_dir(&path)?;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o700))?;
            fs::write(path.join("instance-id"), ID)?;
            fs::write(path.join("config.json"), "{}")?;
            Root::open(&path)
        }
        fn inspect(&self, data: &Root, apply: Option<&str>) -> Result<RepairPlan> {
            repair_with(&self.0, &data.path, ID, apply, &Vacant)
        }
    }
    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0.user_home);
        }
    }

    fn approve(f: &Fixture) -> Result<Root> {
        let data = f.data("volume")?;
        symlink(&data.path, f.0.user_home.join(roots::LEGACY_DATA_NAME))?;
        let plan = f.inspect(&data, None)?;
        f.inspect(&data, Some(&plan.confirmation))?;
        Ok(data)
    }

    #[test]
    fn approved_directory_moves_with_its_binding_then_returns_to_the_new_default() -> Result<()> {
        let f = Fixture::new()?;
        let home = &f.0.user_home;
        let legacy = home.join(roots::LEGACY_DATA_NAME);
        let original = approve(&f)?;
        let mut guard = store::Guard::acquire(home)?.unwrap();
        guard.update(|index| {
            index.default_binding = Some(Binding {
                scope: Scope::Default,
                data: original.clone(),
                instance_id: ID.into(),
                origin: Origin::Unmanaged,
                install: None,
                install_id: None,
            });
            Ok(())
        })?;
        drop(guard);
        fs::remove_file(&legacy)?;
        fs::rename(&original.path, home.join("remounted"))?;
        let moved = Root::open(&home.join("remounted"))?;
        symlink(&moved.path, &legacy)?;
        assert!(roots::default_data_root(home).is_err());
        let before = store::read(home)?;
        let plan = f.inspect(&moved, None)?;
        assert_eq!(plan.previous, Some(original));
        assert!(plan.rebind && plan.approve_legacy_link && !plan.revoke_legacy_link);
        assert_eq!(store::read(home)?, before);
        let busy = store::Guard::acquire(home)?.unwrap();
        assert!(f.inspect(&moved, Some(&plan.confirmation)).is_err());
        drop(busy);
        f.inspect(&moved, Some(&plan.confirmation))?;
        let after = store::read(home)?;
        assert_eq!(after.generation, before.generation + 1);
        assert_eq!(after.legacy_data_link, Some((moved.clone(), ID.into())));
        assert_eq!(after.default_binding.as_ref().unwrap().data, moved);
        assert_eq!(roots::default_data_root(home)?, moved.path);

        fs::remove_file(&legacy)?;
        fs::rename(&moved.path, home.join(roots::DATA_NAME))?;
        let local = Root::open(&home.join(roots::DATA_NAME))?;
        let revoke = f.inspect(&local, None)?;
        assert!(revoke.rebind && revoke.revoke_legacy_link && revoke.create_legacy_link);
        assert!(!revoke.approve_legacy_link && !legacy.exists());
        assert!(f.inspect(&local, Some(&plan.confirmation)).is_err());
        assert_eq!(store::read(home)?, after);
        f.inspect(&local, Some(&revoke.confirmation))?;
        let index = store::read(home)?;
        assert_eq!(index.generation, after.generation + 1);
        assert!(index.legacy_data_link.is_none());
        assert_eq!(index.default_binding.unwrap().data, local);
        assert_eq!(Root::open(&legacy)?, local);
        assert_eq!(roots::default_data_root(home)?, local.path);
        assert!(f.inspect(&local, Some(&revoke.confirmation)).is_err());
        Ok(())
    }

    #[test]
    fn revocation_requires_the_original_directory_and_marker_in_a_default_slot() -> Result<()> {
        let f = Fixture::new()?;
        let home = &f.0.user_home;
        let legacy = home.join(roots::LEGACY_DATA_NAME);
        let original = approve(&f)?;
        let before = store::read(home)?;
        fs::remove_file(&legacy)?;
        assert!(f.inspect(&original, None).is_err());
        let copy = f.data(roots::LEGACY_DATA_NAME)?;
        assert!(f.inspect(&copy, None).is_err());
        fs::rename(&copy.path, home.join("copy"))?;
        fs::rename(&original.path, &legacy)?;
        let local = Root::open(&legacy)?;
        let plan = f.inspect(&local, None)?;
        assert!(plan.revoke_legacy_link && !plan.rebind && !plan.create_legacy_link);
        fs::write(legacy.join("instance-id"), "ci-another-123")?;
        assert!(f.inspect(&local, Some(&plan.confirmation)).is_err());
        assert!(repair_with(&f.0, &legacy, "ci-another-123", None, &Vacant).is_err());
        assert_eq!(store::read(home)?, before);
        fs::write(legacy.join("instance-id"), ID)?;
        f.inspect(&local, Some(&plan.confirmation))?;
        let index = store::read(home)?;
        assert!(index.legacy_data_link.is_none() && index.default_binding.is_none());
        assert_eq!(roots::default_data_root(home)?, legacy);
        assert_eq!(fs::read_to_string(home.join("copy/instance-id"))?, ID);
        Ok(())
    }

    #[test]
    fn approved_link_rejects_replacement_at_the_same_path_and_stale_retarget() -> Result<()> {
        let f = Fixture::new()?;
        let home = &f.0.user_home;
        let legacy = home.join(roots::LEGACY_DATA_NAME);
        let original = approve(&f)?;
        let before = store::read(home)?;
        fs::rename(&original.path, home.join("moved"))?;
        let copy = f.data("volume")?;
        assert!(f.inspect(&copy, None).is_err());
        let moved = Root::open(&home.join("moved"))?;
        fs::remove_file(&legacy)?;
        symlink(&moved.path, &legacy)?;
        let plan = f.inspect(&moved, None)?;
        assert!(plan.approve_legacy_link && !plan.rebind);
        fs::remove_file(&legacy)?;
        symlink(&copy.path, &legacy)?;
        assert!(f.inspect(&moved, Some(&plan.confirmation)).is_err());
        assert_eq!(store::read(home)?, before);
        assert_eq!(Root::open(&legacy)?, copy);
        assert!(roots::default_data_root(home).is_err());
        Ok(())
    }

    #[test]
    fn retarget_during_locked_service_check_cannot_publish_approval() -> Result<()> {
        // Switch the link after discovery, when the last service check runs
        // under the daemon lock. No timers or real service manager are involved.
        struct Retarget {
            lock: PathBuf,
            legacy: PathBuf,
            other: Root,
        }
        impl Exec for Retarget {
            fn run(&self, program: &str, args: &[String]) -> Result<String> {
                let reply = Vacant.run(program, args)?;
                if let Some(file) = store::open(&self.lock, false)? {
                    let err = fs2::FileExt::try_lock_shared(&file).unwrap_err();
                    assert!(crate::platform::file_lock::lock_contended(&err));
                    if Root::open(&self.legacy)? != self.other {
                        fs::remove_file(&self.legacy)?;
                        symlink(&self.other.path, &self.legacy)?;
                    }
                }
                Ok(reply)
            }
        }

        let f = Fixture::new()?;
        let home = &f.0.user_home;
        let data = f.data("volume")?;
        let race = Retarget {
            lock: data.path.join("runtime/management-daemon.lock"),
            legacy: home.join(roots::LEGACY_DATA_NAME),
            other: f.data("copy")?,
        };
        symlink(&data.path, &race.legacy)?;
        let plan = f.inspect(&data, None)?;
        assert!(repair_with(&f.0, &data.path, ID, Some(&plan.confirmation), &race).is_err());
        assert_eq!(Root::open(&race.legacy)?, race.other);
        assert_eq!(store::read(home)?, Index::empty());
        Ok(())
    }

    #[test]
    fn apply_excludes_daemon_even_when_no_lock_existed_at_preview() -> Result<()> {
        let f = Fixture::new()?;
        let data = f.data(roots::DATA_NAME)?;
        let plan = f.inspect(&data, None)?;
        let runtime = data.path.join("runtime");
        let path = runtime.join("management-daemon.lock");
        assert!(!runtime.exists());
        let held = daemon_guard(&data)?;
        let contender = crate::platform::file_lock::open_private(&path, true)?;
        let err = fs2::FileExt::try_lock_exclusive(&contender).unwrap_err();
        assert!(crate::platform::file_lock::lock_contended(&err));
        assert!(f.inspect(&data, Some(&plan.confirmation)).is_err());
        assert!(!f.0.user_home.join(roots::LEGACY_DATA_NAME).exists());
        fs::rename(&path, runtime.join("old.lock"))?;
        drop(crate::platform::file_lock::open_private(&path, true)?);
        assert!(verify_daemon_guard(&data, &held).is_err());
        drop(held);
        f.inspect(&data, Some(&plan.confirmation))?;
        assert!(roots::mapped_default(&f.0.user_home, &data)?);
        Ok(())
    }

    #[test]
    fn installation_lock_is_required_only_for_confirmed_repair() -> Result<()> {
        let f = Fixture::new()?;
        let home = &f.0.user_home;
        let (_, layout) = test_install(home, "0.2.9")?;
        let data = home.join(roots::DATA_NAME);
        fs::rename(home.join(roots::LEGACY_DATA_NAME), &data)?;
        for dir in [
            data.clone(),
            layout.base.clone(),
            layout.releases_dir(),
            layout.release_dir("0.2.9"),
            home.join("units"),
        ] {
            fs::set_permissions(dir, fs::Permissions::from_mode(0o700))?;
        }
        for entry in fs::read_dir(home.join("units"))? {
            fs::set_permissions(entry?.path(), fs::Permissions::from_mode(0o600))?;
        }
        fs::set_permissions(
            layout.install_record_path(),
            fs::Permissions::from_mode(0o600),
        )?;
        let held = OperationLock::try_acquire(&layout)?.unwrap();
        let repair = |apply| repair_with(&f.0, &data, "ci-journal-test", apply, &Vacant);
        let plan = repair(None)?;
        assert!(plan.create_legacy_link && plan.installation.is_some());
        assert!(repair(Some(&plan.confirmation)).is_err());
        assert!(!data.join("runtime").exists());
        assert!(!home.join(roots::LEGACY_DATA_NAME).exists());
        drop(held);
        repair(Some(&plan.confirmation))?;
        assert!(roots::mapped_default(home, &Root::open(&data)?)?);
        Ok(())
    }

    #[test]
    fn external_link_requires_confirmation_and_never_authorizes_installation() -> Result<()> {
        let f = Fixture::new()?;
        let home = &f.0.user_home;
        let data = f.data("volume")?;
        let old = home.join(roots::LEGACY_DATA_NAME);
        assert!(f.inspect(&data, None).is_err());
        symlink(&data.path, &old)?;
        assert!(roots::default_data_root(home).is_err());
        let plan = f.inspect(&data, None)?;
        assert!(plan.approve_legacy_link && !plan.rebind);
        assert!(f.inspect(&data, Some("other")).is_err());
        assert!(!roots::registry_root(home).exists());
        f.inspect(&data, Some(&plan.confirmation))?;
        assert_eq!(roots::default_data_root(home)?, data.path);
        assert!(store::read(home)?.default_binding.is_none());
        let mut install = f.0.clone();
        install.intent = Intent::Install;
        assert_eq!(
            plan_with(&install, &Vacant)?,
            roots::Decision::Blocked(Block::Unmanaged)
        );
        let other = f.data("other")?;
        fs::remove_file(&old)?;
        symlink(&other.path, &old)?;
        assert!(roots::default_data_root(home).is_err());
        assert!(f.inspect(&other, None).is_err());
        fs::remove_file(&old)?;
        assert!(roots::default_data_root(home).is_err());
        assert!(!home.join(roots::DATA_NAME).exists());
        Ok(())
    }

    #[test]
    fn restored_directory_requires_the_original_identity_and_current_preview() -> Result<()> {
        let f = Fixture::new()?;
        let home = &f.0.user_home;
        let old = f.data(roots::LEGACY_DATA_NAME)?;
        let mut guard = store::Guard::acquire(home)?.unwrap();
        guard.update(|index| {
            index.default_binding = Some(Binding {
                scope: Scope::Default,
                data: old.clone(),
                instance_id: ID.into(),
                origin: Origin::Unmanaged,
                install: None,
                install_id: None,
            });
            Ok(())
        })?;
        drop(guard);
        fs::rename(&old.path, home.join("saved"))?;
        let restored = f.data(roots::LEGACY_DATA_NAME)?;
        assert_ne!(old.id, restored.id);
        assert!(roots::default_data_root(home).is_err());
        assert!(f.inspect(&restored, None).is_err());
        assert!(device_with(&f.0, None, &Vacant).is_err());
        assert_eq!(store::read(home)?.generation, 1);
        fs::rename(&restored.path, home.join("copy"))?;
        fs::rename(home.join("saved"), &old.path)?;
        let plan = f.inspect(&old, None)?;
        fs::write(old.path.join("instance-id"), "ci-another-123")?;
        assert!(f.inspect(&old, Some(&plan.confirmation)).is_err());
        assert!(repair_with(&f.0, &old.path, "ci-another-123", None, &Vacant).is_err());
        fs::write(old.path.join("instance-id"), ID)?;
        let mut guard = store::Guard::acquire(home)?.unwrap();
        guard.update(|_| Ok(()))?;
        drop(guard);
        assert!(f.inspect(&old, Some(&plan.confirmation)).is_err());
        let fresh = f.inspect(&old, None)?;
        f.inspect(&old, Some(&fresh.confirmation))?;
        assert_eq!(store::read(home)?.default_binding.unwrap().data, old);
        assert_eq!(fs::read_to_string(home.join("copy/instance-id"))?, ID);
        Ok(())
    }

    #[test]
    fn registered_conflict_preserves_online_reads_but_blocks_new_writers() -> Result<()> {
        let f = Fixture::new()?;
        let home = &f.0.user_home;
        let data = f.data(roots::DATA_NAME)?;
        let mut guard = store::Guard::acquire(home)?.unwrap();
        guard.update(|index| {
            index.default_binding = Some(Binding {
                scope: Scope::Default,
                data: data.clone(),
                instance_id: ID.into(),
                origin: Origin::Unmanaged,
                install: None,
                install_id: None,
            });
            Ok(())
        })?;
        drop(guard);
        let old = f.data(roots::LEGACY_DATA_NAME)?;
        assert_eq!(roots::default_data_root(home)?, data.path);
        let mut req = f.0.clone();
        req.intent = Intent::Use;
        assert!(ensure_daemon_identity_with(&req, &Vacant).is_err());
        req.intent = Intent::Install;
        assert_eq!(
            plan_with(&req, &Vacant)?,
            roots::Decision::Blocked(Block::Conflict)
        );
        assert!(f.inspect(&data, None).is_err());
        assert!(f.inspect(&old, None).is_err());
        assert_eq!(store::read(home)?.generation, 1);
        Ok(())
    }

    #[test]
    fn legacy_link_never_selects_an_independent_or_publicly_accessible_target() -> Result<()> {
        let f = Fixture::new()?;
        let data = f.data("outside")?;
        symlink(&data.path, f.0.user_home.join(roots::LEGACY_DATA_NAME))?;
        fs::set_permissions(&data.path, fs::Permissions::from_mode(0o755))?;
        assert!(f.inspect(&data, None).is_err());
        fs::set_permissions(&data.path, fs::Permissions::from_mode(0o700))?;
        fs::write(
            data.path.join("config.json"),
            br#"{"instance":{"name":"own","isolated":true}}"#,
        )?;
        assert!(f.inspect(&data, None).is_err());
        assert!(!roots::registry_root(&f.0.user_home).exists());
        Ok(())
    }

    #[test]
    fn a_late_or_foreign_legacy_entry_is_never_overwritten() -> Result<()> {
        let f = Fixture::new()?;
        let data = f.data(roots::DATA_NAME)?;
        let home = &f.0.user_home;
        let plan = f.inspect(&data, None)?;
        assert!(plan.create_legacy_link);
        let old = f.data(roots::LEGACY_DATA_NAME)?;
        assert!(f.inspect(&data, Some(&plan.confirmation)).is_err());
        assert!(compat::map_legacy(home, &data, ID).is_err());
        assert_eq!(Root::open(&old.path)?, old);
        assert!(!roots::registry_root(home).exists());
        Ok(())
    }

    #[test]
    fn preview_is_read_only_and_confirmation_creates_only_a_compatibility_link() -> Result<()> {
        let f = Fixture::new()?;
        let data = f.data(roots::DATA_NAME)?;
        let home = &f.0.user_home;
        let old = home.join(roots::LEGACY_DATA_NAME);
        let plan = f.inspect(&data, None)?;
        assert!(!old.exists() && !roots::registry_root(home).exists());
        f.inspect(&data, Some(&plan.confirmation))?;
        assert!(old.is_symlink());
        assert_eq!(Root::open(&old)?, data);
        assert!(!f.inspect(&data, None)?.create_legacy_link);
        assert!(store::read(home)?.default_binding.is_none());
        Ok(())
    }
}

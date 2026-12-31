use super::*;
use roots::with_device;

fn register(f: &Fixture, data: Root, installation: Option<Root>, id: &str) -> Result<()> {
    let mut guard = store::Guard::acquire(&f.0.user_home)?.unwrap();
    guard.update(|index| {
        index.default_binding = Some(Binding {
            scope: Scope::Default,
            data,
            instance_id: id.into(),
            origin: if installation.is_some() {
                Origin::Public
            } else {
                Origin::Unmanaged
            },
            install: installation,
            install_id: None,
        });
        Ok(())
    })
}

#[test]
fn device_drift_starts_and_repairs_data_and_install_under_both_locks() -> Result<()> {
    let f = Fixture::new()?;
    let home = &f.0.user_home;
    let (_, layout) = test_install(home, "0.2.9")?;
    let data = home.join(roots::LEGACY_DATA_NAME);
    for dir in [
        &data,
        &layout.base,
        &layout.releases_dir(),
        &layout.release_dir("0.2.9"),
        &home.join("units"),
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
    with_device(0, || {
        register(
            &f,
            Root::open(&data)?,
            Some(Root::open(&layout.base)?),
            "ci-journal-test",
        )
    })?;
    let before = store::recorded(home)?;
    with_device(5, || -> Result<()> {
        let mut req = f.0.clone();
        req.intent = Intent::Use;
        ensure_daemon_identity_with(&req, &Vacant)?;
        assert_eq!(roots::default_data_root(home)?, data);
        assert_eq!(
            roots::projection(home)?.0,
            store::read(home)?.default_binding
        );
        let plan = device_with(&f.0, None, &Vacant)?;
        assert!(plan.rebind);
        assert_ne!(plan.previous.as_ref(), Some(&plan.data));
        assert_ne!(plan.previous_installation, plan.installation);
        assert_eq!(store::recorded(home)?, before);
        let apply = || device_with(&f.0, Some(&plan.confirmation), &Vacant);
        let busy = OperationLock::try_acquire(&layout)?.unwrap();
        assert!(apply().is_err());
        drop(busy);
        let daemon = daemon_guard(&plan.data)?;
        assert!(apply().is_err());
        drop(daemon);
        assert!(with_device(7, apply).is_err());
        assert_eq!(store::recorded(home)?, before);
        apply()?;
        let after = store::recorded(home)?;
        assert_eq!(after.generation, before.generation + 1);
        let b = after.default_binding.unwrap();
        assert_eq!(b.data, Root::open(&data)?);
        assert_eq!(b.install, Some(Root::open(&layout.base)?));
        assert!(!device_with(&f.0, None, &Vacant)?.rebind);
        assert!(apply().is_err());
        Ok(())
    })
}

#[test]
fn approved_external_device_drift_preserves_approval_and_refuses_copies() -> Result<()> {
    let f = Fixture::new()?;
    let home = &f.0.user_home;
    with_device(0, || register(&f, approve(&f)?, None, ID))?;
    with_device(8, || -> Result<()> {
        let data = home.join("volume");
        assert_eq!(roots::default_data_root(home)?, data);
        let plan = device_with(&f.0, None, &Vacant)?;
        assert!(plan.approve_legacy_link && plan.rebind);
        let apply = || device_with(&f.0, Some(&plan.confirmation), &Vacant);
        let other = f.data(roots::DATA_NAME)?;
        assert!(apply().is_err());
        fs::rename(other.path, home.join("copy"))?;
        apply()?;
        let after = store::recorded(home)?;
        assert_eq!(
            after.legacy_data_link,
            Some((Root::open(&data)?, ID.into()))
        );
        fs::rename(&data, home.join("original"))?;
        f.data("volume")?;
        assert!(roots::default_data_root(home).is_err());
        assert!(device_with(&f.0, None, &Vacant).is_err());
        assert_eq!(store::recorded(home)?, after);
        Ok(())
    })
}

#[test]
fn legacy_device_requires_exact_id_before_enrollment_and_proof_cannot_downgrade() -> Result<()> {
    let f = Fixture::new()?;
    let home = &f.0.user_home;
    with_device(0, || -> Result<()> {
        let mut old = f.data(roots::LEGACY_DATA_NAME)?;
        old.linux_proof = None;
        register(&f, old.clone(), None, ID)?;
        let before = store::recorded(home)?;
        with_device(1, || {
            assert!(roots::default_data_root(home).is_err());
            assert!(device_with(&f.0, None, &Vacant).is_err());
        });
        assert_eq!(store::recorded(home)?, before);
        assert_eq!(roots::default_data_root(home)?, old.path);
        let plan = device_with(&f.0, None, &Vacant)?;
        assert!(plan.rebind);
        device_with(&f.0, Some(&plan.confirmation), &Vacant)?;
        assert!(store::recorded(home)?
            .default_binding
            .unwrap()
            .data
            .linux_proof
            .is_some());
        assert!(with_device(2, || roots::default_data_root(home)).is_ok());
        old.linux_proof = Some("other volume or inode generation".into());
        register(&f, old, None, ID)?;
        for dev in [0, 3] {
            with_device(dev, || {
                assert!(roots::default_data_root(home).is_err());
                assert!(device_with(&f.0, None, &Vacant).is_err());
            });
        }
        Ok(())
    })
}

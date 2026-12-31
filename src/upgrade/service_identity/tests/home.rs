//! Service HOME is part of a complete unit, including during legacy handoff.
use super::*;
use crate::config::identity::{self as roots, Decision};
use crate::upgrade::{
    identity::{self, Claim, Evidence, Step},
    manifest::{MigrationClass, Mode},
    state::{self, PackageRun, Phase, Run, RunKind},
    swap,
};

// Only called in a one-test subprocess with its own marked OS home.
fn selectors(new: Option<&Path>, old: Option<&Path>) {
    for (key, value) in [("TETHYS_UNE_HOME", new), ("CUTEX_HOME", old)] {
        match value {
            Some(path) => std::env::set_var(key, path),
            None => std::env::remove_var(key),
        }
    }
}

#[test]
fn legacy_default_takeover_with_explicit_home() -> Result<()> {
    if crate::test_support::test_runs_in_private_home(
        "upgrade::service_identity::tests::home::legacy_default_takeover_with_explicit_home",
    ) {
        return Ok(());
    }
    let user = crate::config::paths::home_dir().unwrap();
    let data = user.join(".cutex");
    // 0.2.11-r362 (adb960770), with its original installation and service names.
    let old = "r362";
    let bridge = "0.3.0";
    let (mut req, layout) = identity::test_install(&user, old)?;
    let original = roots::Root::open(&data)?;
    let names = ServiceNames::default();
    let dir = user.join("units");
    let exec = FakeExec::default();
    let mut record = layout.read_install()?;
    record.extra.insert("busUnit".into(), names.bus_unit.clone().into());
    record.extra.insert("managementUnit".into(), names.management_unit.clone().into());
    layout.write_install(&record)?;
    for name in units(&names) {
        let path = dir.join(name);
        // Pre-bridge bootstrap wrote only the CUTEX keys, with empty CUTEX_HOME.
        let text = legacy_template(&fs::read_to_string(&path)?, false);
        assert!(text.contains("Environment=CUTEX_HOME=\n") && !text.contains("TETHYS_UNE_"));
        fs::write(path, text)?;
    }
    assert!(matches!(identity::plan_with(&req, &exec)?, Decision::Existing(_)));
    selectors(None, Some(&data));
    // Inject only the two selector inputs. Request::current deliberately
    // forbids product selectors together with a test-private HOME marker.
    req.home = crate::config::env::pair_os("CUTEX_HOME");
    assert!(matches!(identity::plan_with(&req, &exec)?, Decision::Existing(_)));

    let mut run = Run::new(RunKind::Apply, old, bridge, Mode::Full,
        MigrationClass::RollbackSafe, 600, PackageRun::None);
    state::record_run(&layout, &run)?;
    let Claim::Execute(mut lease) = identity::claim_runner_for(&req, &layout, &run, &exec)? else {
        panic!("expected the old queued run to retain the original installation");
    };
    assert_eq!(lease.instance_id(), "ci-journal-test");
    assert_eq!(lease.run_id(), run.run_id);
    let target = layout.release_dir(bridge);
    fs::create_dir(&target)?;
    for name in ProgramPair::for_release(bridge)?.names() {
        fs::copy(layout.release_dir(old).join(name), target.join(name))?;
    }
    lease.before(Step::Switch, &Evidence::new("release", "switch", old))?;
    assert_eq!(swap::activate(&layout, bridge)?, old);
    assert_eq!(layout.active_release()?, bridge);
    let proof = Evidence::new("release", "switch", bridge);
    lease.after(Step::Switch, &proof)?;
    let selected = prepare_start(&layout, &exec)?;
    assert_eq!(selected.names(), &names);
    recheck(&selected, &exec)?;
    lease.commit(&proof)?;
    run.enter(Phase::Committed, None);
    state::record_run(&layout, &run)?;
    lease.finish()?;
    drop(lease);
    selectors(Some(&data), None);
    req.home = crate::config::env::pair_os("CUTEX_HOME");
    let Decision::Existing(binding) = identity::plan_with(&req, &exec)? else {
        panic!("the bridge must retain the same installation");
    };
    assert_eq!(binding.data, original);
    assert_eq!(binding.instance_id, "ci-journal-test");
    assert_eq!(binding.install, Some(roots::Root::open(&layout.base)?));
    assert_eq!(fs::read_dir(&dir)?.count(), 2);
    for name in units(&names) {
        let text = fs::read_to_string(dir.join(name))?;
        for key in ["CUTEX_HOME", "TETHYS_UNE_HOME"] {
            assert!(text.contains(&format!("Environment={key}=\n")));
        }
    }
    assert!(exec.calls.lock().unwrap().is_empty());
    Ok(())
}

#[test]
fn default_home_templates_and_repair_remain_exact() -> Result<()> {
    if crate::test_support::test_runs_in_private_home(
        "upgrade::service_identity::tests::home::default_home_templates_and_repair_remain_exact",
    ) {
        return Ok(());
    }
    let user = crate::config::paths::home_dir().unwrap();
    let data = user.join(".cutex");
    let alias = user.join(".tethys-une");
    let other = user.join("other");
    fs::create_dir(&data)?;
    fs::create_dir(&other)?;
    std::os::unix::fs::symlink(&data, &alias)?;
    let mut f = Fixture::new(ServiceNames::default());
    f.options.cutex_home = None;
    f.install();
    let layout = f.layout();
    let empty = Path::new("");
    selectors(None, Some(&data));
    check_loaded_launch_home(empty);
    selectors(None, None);
    check_loaded_launch_home(&data);
    for written in [Some(empty), None, Some(data.as_path()), Some(alias.as_path())] {
        for (index, name) in units(&f.options.names).into_iter().enumerate() {
            let text = expected(&layout, &f.options.names, written, index == 0, false);
            fs::write(f.dir().join(name), legacy_template(&text, false))?;
        }
        for (new, old) in [
            (None, None),
            (None, Some(data.as_path())),
            (Some(data.as_path()), None),
            (Some(empty), Some(other.as_path())),
            (Some(alias.as_path()), Some(data.as_path())),
        ] {
            selectors(new, old);
            verify(&layout, &f.exec)?;
            service::install(&f.options, &f.exec)?;
            assert_eq!(f.options.unit_home().unwrap(), empty);
            assert_eq!(fs::read_dir(f.dir())?.count(), 2);
        }
    }
    selectors(None, None);
    let bus = f.dir().join(&f.options.names.bus_unit);
    let original = fs::read_to_string(&bus)?;
    for edited in [
        original.replace(" agent serve", " management serve"),
        original.replace(alias.to_str().unwrap(), other.to_str().unwrap()),
        format!("{original}Environment=CUTEX_HOME=\n"),
    ] {
        fs::write(&bus, edited)?;
        assert!(verify(&layout, &f.exec).is_err());
        assert!(service::install(&f.options, &f.exec).is_err());
    }
    fs::write(&bus, original)?;
    selectors(Some(&alias), Some(&other));
    assert!(verify(&layout, &f.exec).is_err());
    assert!(service::install(&f.options, &f.exec).is_err());
    selectors(None, None);
    fs::remove_file(&alias)?;
    fs::create_dir(&alias)?;
    fs::write(alias.join("state"), "separate")?;
    fs::write(data.join("state"), "original")?;
    assert!(verify(&layout, &f.exec).is_err());
    assert!(service::install(&f.options, &f.exec).is_err());
    assert!(f.exec.calls.lock().unwrap().is_empty());
    Ok(())
}

#[test]
fn independent_and_invalid_homes_never_fall_back_to_default() -> Result<()> {
    if crate::test_support::test_runs_in_private_home(
        "upgrade::service_identity::tests::home::independent_and_invalid_homes_never_fall_back_to_default",
    ) {
        return Ok(());
    }
    let user = crate::config::paths::home_dir().unwrap();
    let independent = user.join(".tethys-une");
    let custom = user.join("custom");
    fs::create_dir(&independent)?;
    fs::create_dir(&custom)?;
    let config = independent.join("config.json");
    fs::write(&config, br#"{"instance":{"name":"separate","isolated":true}}"#)?;
    for path in [&independent, &custom] {
        selectors(Some(path), None);
        let mut f = Fixture::new(ServiceNames::default());
        f.options.cutex_home = None;
        f.install();
        assert_eq!(f.options.unit_home().unwrap(), *path);
        verify(&f.layout(), &f.exec)?;
        selectors(None, None);
        assert!(verify(&f.layout(), &f.exec).is_err());
        assert!(service::install(&f.options, &f.exec).is_err());
        assert!(f.exec.calls.lock().unwrap().is_empty());
    }
    fs::write(config, "{")?;
    let broken = user.join("broken");
    std::os::unix::fs::symlink("absent", &broken)?;
    for path in [&independent, &broken, &user.join("bad/../.cutex")] {
        selectors(None, Some(path));
        let mut f = Fixture::new(ServiceNames::default());
        f.options.cutex_home = None;
        assert!(service::install(&f.options, &f.exec).is_err());
        assert!(!f.dir().exists() && !f.options.base.exists());
        assert!(f.exec.calls.lock().unwrap().is_empty());
    }
    Ok(())
}

// Only the exact known default slots may be rebound.
#[test]
fn rv_r3_02_only_exact_default_slots_are_rebound() -> Result<()> {
    if crate::test_support::test_runs_in_private_home(
        "upgrade::service_identity::tests::home::rv_r3_02_only_exact_default_slots_are_rebound",
    ) {
        return Ok(());
    }
    let user = crate::config::paths::home_dir().unwrap();
    let data = user.join(".cutex");
    fs::create_dir(&data)?;
    let link = user.join("link");
    std::os::unix::fs::symlink(&data, &link)?;
    let mut f = Fixture::new(ServiceNames::default());
    f.options.cutex_home = None;
    f.install();
    let layout = f.layout();
    let names = f.options.names.clone();
    selectors(None, None);
    let write = |bus: &Path, management: &Path| -> Result<()> {
        for (index, name) in units(&names).into_iter().enumerate() {
            let home = if index == 0 { bus } else { management };
            let text = expected(&layout, &names, Some(home), index == 0, false);
            fs::write(f.dir().join(name), legacy_template(&text, false))?;
        }
        Ok(())
    };
    // Control: the exact absolute legacy default slot is accepted.
    write(&data, &data)?;
    verify(&layout, &f.exec)?;
    // Other spellings or links naming the same directory are not known slots.
    let slash = PathBuf::from(format!("{}/", data.display()));
    for other in [
        slash,
        user.join("./.cutex"),
        user.join(".CUTEX"),
        link.clone(),
        user.join(".cutex/."),
    ] {
        write(&other, &other)?;
        assert!(verify(&layout, &f.exec).is_err(), "{}", other.display());
        assert!(
            service::install(&f.options, &f.exec).is_err(),
            "{}",
            other.display()
        );
    }
    // Both units must name the same home.
    write(&data, Path::new(""))?;
    assert!(verify(&layout, &f.exec).is_err());
    write(Path::new(""), &data)?;
    assert!(verify(&layout, &f.exec).is_err());
    // The default slot marked as an independent instance is never adopted.
    write(&data, &data)?;
    verify(&layout, &f.exec)?;
    fs::write(
        data.join("config.json"),
        br#"{"instance":{"name":"separate","isolated":true}}"#,
    )?;
    assert!(verify(&layout, &f.exec).is_err());
    assert!(service::install(&f.options, &f.exec).is_err());
    assert!(f.exec.calls.lock().unwrap().is_empty());
    Ok(())
}

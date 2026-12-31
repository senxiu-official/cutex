use super::*;
use crate::{
    config::identity::{self, Intent, Request},
    upgrade::aliases,
};
use std::cell::RefCell;

fn request(root: &Path) -> Request {
    Request {
        user_home: root.to_owned(),
        intent: Intent::Install,
        home: [None, None],
        base: [None, None],
        explicit_home: None,
        explicit_base: None,
        expected_instance: None,
        run_id: None,
    }
}

struct Services<'a> {
    root: &'a Path,
    refuse: bool,
    calls: RefCell<Vec<String>>,
    #[cfg(windows)]
    tasks: crate::upgrade::supervisor::task::fixtures::Scheduler,
}

impl<'a> Services<'a> {
    fn new(root: &'a Path, refuse: bool) -> Self {
        Self {
            root,
            refuse,
            calls: Default::default(),
            #[cfg(windows)]
            tasks: Default::default(),
        }
    }
}

impl Exec for Services<'_> {
    fn run(&self, program: &str, args: &[String]) -> Result<String> {
        self.calls
            .borrow_mut()
            .push(format!("{program} {}", args.join(" ")));
        #[cfg(windows)]
        if program.ends_with("powershell.exe") {
            self.tasks.fail_start.set(self.refuse);
            return self.tasks.run(program, args);
        }
        ensure!(
            program == "systemctl",
            "unexpected service command {program}"
        );
        if args.get(1).is_some_and(|a| a == "enable") {
            let data = self.root.join(identity::DATA_NAME);
            assert_seeded(&data);
            assert!(identity::read_instance_id(&data)?.is_some());
            ensure!(!self.refuse, "test service rejected the start");
        }
        Ok(String::new())
    }
}

fn dispatch(
    t: &Target<'_>,
    request: &Request,
    services: &Services<'_>,
    ready: &Ready<'_>,
) -> Result<()> {
    dispatch_with_space(t, request, services, ready, &stage::space::require_space)
}

fn dispatch_with_space(
    t: &Target<'_>,
    request: &Request,
    services: &Services<'_>,
    ready: &Ready<'_>,
    require_space: capacity::Require<'_>,
) -> Result<()> {
    let units = request.user_home.join("units");
    aliases::with_test_home(&request.user_home, || {
        operation::Installer {
            request,
            exec: services,
            ready,
            require_space,
            units: cfg!(target_os = "linux").then_some(units.as_path()),
        }
        .dispatch(t)
    })
}

fn snapshot(t: &Target<'_>) -> crate::upgrade::runner::Snapshot {
    crate::upgrade::runner::Snapshot {
        release: Some(t.release.into()),
        commit: Some(t.commit.into()),
        ..Default::default()
    }
}

#[test]
fn fresh_claim_seeds_before_start_and_same_version_repairs_only_links() {
    fixture(|t, root, _, _| {
        let req = request(root);
        let data = root.join(identity::DATA_NAME);
        let services = Services::new(root, false);
        let probe = |layout: &Layout| {
            assert!(layout.base.ends_with("tethys-une-core"));
            assert_seeded(&data);
            Ok(snapshot(t))
        };
        let ready = Ready {
            wait: Duration::ZERO,
            probe: &probe,
        };
        dispatch(t, &req, &services, &ready).unwrap();
        let before = fs::read(data.join(CONFIG_FILE)).unwrap();
        let (registration, unfinished) = identity::projection(root).unwrap();
        assert!(unfinished.is_none());
        let binding = registration.unwrap();
        let layout = Layout::at(&binding.install.as_ref().unwrap().path);
        assert_eq!(
            binding.instance_id,
            identity::read_instance_id(&data).unwrap().unwrap()
        );
        assert_eq!(
            layout.read_install().unwrap().extra["installId"].as_str(),
            binding.install_id.as_deref()
        );
        assert!(binding.install_id.is_some());
        let old = root.join(identity::LEGACY_DATA_NAME);
        assert!(identity::same_root(&old, &data).unwrap());
        assert_eq!(
            identity::read_instance_id(&old).unwrap().as_ref(),
            Some(&binding.instance_id)
        );
        #[cfg(target_os = "linux")]
        {
            for unit in [service::NEW_BUS_UNIT, service::NEW_MANAGEMENT_UNIT] {
                let text = fs::read_to_string(root.join("units").join(unit)).unwrap();
                assert!(
                    text.lines()
                        .any(|l| l == "Environment=CUTEX_HOME="
                            || l == "Environment=TETHYS_UNE_HOME="),
                    "{text}"
                );
            }
            let link = root.join(".local/bin/tethys-une-core");
            assert!(link.is_symlink());
            fs::remove_file(link).unwrap();
        }
        services.calls.borrow_mut().clear();
        dispatch(t, &req, &services, &ready).unwrap();
        aliases::with_test_home(root, || aliases::verify(&layout)).unwrap();
        assert_eq!(before, fs::read(data.join(CONFIG_FILE)).unwrap());
        assert_eq!(identity::projection(root).unwrap().0.unwrap(), binding);
        assert!(!services
            .calls
            .borrow()
            .iter()
            .any(|c| c.contains("enable --now")));
    })
}

#[cfg(any(windows, target_os = "linux"))]
#[test]
fn signed_bootstrap_installs_and_repairs_only_the_selected_release_pair() {
    for release in ["0.3.0", "0.3.1", "0.3.2", "0.4.0"] {
        fixture_for(release, |t, root, _, m| {
            let req = request(root);
            let services = Services::new(root, false);
            let ready = Ready {
                wait: Duration::ZERO,
                probe: &|_| Ok(snapshot(t)),
            };
            dispatch(t, &req, &services, &ready).unwrap();
            let binding = identity::projection(root).unwrap().0.unwrap();
            let layout = Layout::at(&binding.install.as_ref().unwrap().path);
            let pair = m.cutex_program_pair().unwrap();
            let dir = layout.release_dir(release);
            pair.verify(&dir).unwrap();
            assert_eq!(
                integrity::verify_executable_path(&layout, t.keys, release).unwrap(),
                dir.join(pair.main_name())
            );
            let record = integrity::read(&layout, release).unwrap();
            if !matches!(release, "0.3.0" | "0.3.1") {
                assert_eq!(record.source, integrity::SOURCE_STAGE);
                assert_eq!(
                    record.artifact_sha256.as_deref(),
                    Some(m.cutex_artifact().unwrap().sha256.as_str())
                );
                assert!(integrity::verify_executable(&layout, &[], release).is_err());
            } else {
                assert_eq!(record.source, integrity::SOURCE_SERVICE_INSTALL);
            }
            #[cfg(target_os = "linux")]
            for unit in [service::NEW_BUS_UNIT, service::NEW_MANAGEMENT_UNIT] {
                let text = fs::read_to_string(root.join("units").join(unit)).unwrap();
                assert!(
                    text.contains(&format!("/current/{}", pair.main_name())),
                    "{text}"
                );
            }
            #[cfg(windows)]
            assert!(same_file::is_same_file(
                layout.bin_dir().join(pair.main_name()),
                layout.bin_dir().join(crate::upgrade::layout::CUTEX_EXE)
            )
            .unwrap());
            // Simulate an interrupted publication: the signed installation and
            // alias receipt survive, but the short command itself is gone.
            #[cfg(windows)]
            let short = layout.bin_dir().join("tethys1.exe");
            #[cfg(target_os = "linux")]
            let short = root.join(".local/bin/tethys1");
            let config = root.join(identity::DATA_NAME).join(CONFIG_FILE);
            let before = fs::read(&config).unwrap();
            let installed = layout.read_install().unwrap();
            fs::remove_file(&short).unwrap();
            #[cfg(windows)]
            let actions = services.tasks.actions.borrow().clone();
            services.calls.borrow_mut().clear();
            dispatch(t, &req, &services, &ready).unwrap();
            #[cfg(target_os = "linux")]
            let main = dir.join(pair.main_name());
            #[cfg(windows)]
            let main = layout.bin_dir().join(pair.main_name());
            assert!(same_file::is_same_file(&short, main).unwrap());
            aliases::with_test_home(root, || assert!(aliases::short_installed(&layout).unwrap()));
            assert_eq!(fs::read(config).unwrap(), before);
            assert_eq!(layout.read_install().unwrap(), installed);
            #[cfg(windows)]
            assert_eq!(*services.tasks.actions.borrow(), actions);
            #[cfg(target_os = "linux")]
            assert!(services.calls.borrow().is_empty());
            assert_eq!(identity::projection(root).unwrap().0.unwrap(), binding);
            t.verify_target(&layout).unwrap();
            aliases::with_test_home(root, || aliases::verify(&layout)).unwrap();
        });
    }
}

#[cfg(any(windows, target_os = "linux"))]
#[test]
fn signed_bootstrap_0_3_2_uninstall_removes_one_backend_and_retains_data() {
    with_retained_uninstall(|_, req, _services, retained| {
        assert!(retained.install.is_none() && retained.install_id.is_none());
        assert_eq!(
            identity::Root::open(&req.user_home.join(identity::LEGACY_DATA_NAME)).unwrap(),
            retained.data
        );
        #[cfg(windows)]
        assert_eq!(_services.tasks.actions.borrow().last().unwrap(), "delete");
        #[cfg(target_os = "linux")]
        for unit in [service::NEW_BUS_UNIT, service::NEW_MANAGEMENT_UNIT] {
            assert!(!req.user_home.join("units").join(unit).try_exists().unwrap());
        }
    });
}

#[cfg(any(windows, target_os = "linux"))]
fn private_process() -> bool {
    // private_home changes process-wide paths. Keep unrelated tests from
    // observing the temporary installation or recreating its directories.
    const CHILD: &str = "CUTEX_RETAINED_UNINSTALL_TEST_CHILD";
    let thread = std::thread::current();
    let test = thread.name().expect("named libtest worker");
    if std::env::var_os(CHILD).is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", test])
            .env(CHILD, test)
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "{test}\n{stdout}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        return false;
    }
    assert_eq!(std::env::var(CHILD).as_deref(), Ok(test));
    true
}

#[cfg(target_os = "linux")]
#[test]
fn r3_online_signed_in_place_upgrade_follows_the_quiesced_runner() {
    use crate::upgrade::uninstall::renamed_tests;

    if !private_process() {
        return;
    }
    // The predecessor's product version is 0.2.11-r362. Its release label
    // is r362. Exercise the public path with signed synthetic artifacts;
    // a private-kit inventory must instead be refused (see online.rs).
    fixture_for("r362", |old, root, key, _| {
        let _lock = crate::config::paths::test_home_env_lock();
        let _home = renamed_tests::private_home(root);
        let req = request(root);
        let services = Services::new(root, false);
        let ready = Ready {
            wait: Duration::ZERO,
            probe: &|_| Ok(snapshot(old)),
        };
        dispatch(old, &req, &services, &ready).unwrap();
        let binding = identity::projection(root).unwrap().0.unwrap();
        let layout = Layout::at(&binding.install.as_ref().unwrap().path);
        let names = ServiceNames::for_layout(&layout).unwrap();
        let data = binding.data.path.join("owner-state");
        fs::write(&data, b"preserved").unwrap();
        let next = publish(root, key, "0.3.1", 43, None, |_| {}).manifest;
        let target = Target {
            release: &next.cutex.release,
            commit: &next.cutex.commit,
            ..*old
        };
        Settings {
            source: Some(target.source.display()),
            ..Settings::default()
        }
        .save(&layout)
        .unwrap();
        target.prepare(&layout, &LocalRuntimes::default()).unwrap();
        assert_eq!(layout.active_release().unwrap(), old.release);
        aliases::with_test_home(root, || {
            control::bootstrap_online_test(req, &services, &layout, target.keys, target.release, |run, tick| {
                assert_eq!(run.from_release, old.release);
                follow_with(&layout, run, target.keys, tick)
            })
        })
        .unwrap();
        target.verify_target(&layout).unwrap();
        assert_eq!(layout.verify_install().unwrap().active_release, target.release);
        assert_eq!(layout.read_install().unwrap().previous_release.as_deref(), Some(old.release));
        assert_eq!(ServiceNames::for_layout(&layout).unwrap(), names);
        assert_eq!(fs::read(data).unwrap(), b"preserved");
        assert_eq!(identity::projection(root).unwrap(), (Some(binding), None));
        assert!(pending(&layout, target.release).unwrap().is_none());
    });
}

#[cfg(any(windows, target_os = "linux"))]
fn with_retained_uninstall(
    then: impl FnOnce(&Target<'_>, &Request, &Services<'_>, &identity::Binding),
) {
    with_retained_uninstall_using(crate::upgrade::uninstall::renamed_tests::uninstall, then);
}

#[cfg(windows)]
#[test]
fn windows_cancel_uninstall_preparation_accepts_only_the_managed_compatibility_command() {
    with_retained_uninstall_using(
        crate::upgrade::uninstall::renamed_tests::cancel_interrupted_preparation,
        |_, _, services, _| assert_eq!(services.tasks.actions.borrow().last().unwrap(), "delete"),
    );
}

#[cfg(windows)]
#[test]
fn windows_uninstall_rechecks_shutdown_before_resuming_cleanup() {
    with_retained_uninstall_using(
        crate::upgrade::uninstall::renamed_tests::interrupted_uninstall,
        |_, _, services, _| assert_eq!(services.tasks.actions.borrow().last().unwrap(), "delete"),
    );
}

#[cfg(any(windows, target_os = "linux"))]
fn with_retained_uninstall_using(
    worker: impl FnOnce(&Layout, &dyn Exec) -> Result<()>,
    then: impl FnOnce(&Target<'_>, &Request, &Services<'_>, &identity::Binding),
) {
    use crate::upgrade::uninstall::renamed_tests;

    if !private_process() {
        return;
    }
    fixture_for("0.3.2", |t, root, _, _| {
        // The Windows fixture already holds this lock while isolating AppData.
        #[cfg(not(windows))]
        let _lock = crate::config::paths::test_home_env_lock();
        let _home = renamed_tests::private_home(root);
        let req = request(root);
        let services = Services::new(root, false);
        let ready = Ready {
            wait: Duration::ZERO,
            probe: &|_| Ok(snapshot(t)),
        };
        dispatch(t, &req, &services, &ready).unwrap();
        let binding = identity::projection(root).unwrap().0.unwrap();
        let layout = Layout::at(&binding.install.as_ref().unwrap().path);
        t.verify_target(&layout).unwrap();
        let config = root.join(identity::DATA_NAME).join(CONFIG_FILE);
        let before = fs::read(&config).unwrap();
        #[cfg(windows)]
        services.tasks.exit();
        aliases::with_test_home(root, || {
            worker(&layout, &services).unwrap();
        });
        let (retained, pending) = identity::projection(root).unwrap();
        let retained = retained.unwrap();
        assert!(pending.is_none());
        assert_eq!(retained.instance_id, binding.instance_id);
        assert_eq!(retained.data, binding.data);
        assert_eq!(fs::read(config).unwrap(), before);
        then(t, &req, &services, &retained);
    });
}

#[cfg(any(windows, target_os = "linux"))]
#[test]
fn signed_bootstrap_reinstalls_after_retained_uninstall_manual_deletion_and_forget_missing() {
    use crate::upgrade::identity::forget_with;

    with_retained_uninstall(|t, req, services, retained| {
        let root = &req.user_home;
        let ready = Ready {
            wait: Duration::ZERO,
            probe: &|_| Ok(snapshot(t)),
        };
        let mut offline = req.clone();
        offline.intent = Intent::Inspect;
        let path = root.join(identity::DATA_NAME);
        let alias = root.join(identity::LEGACY_DATA_NAME);
        let forget = |apply: Option<&str>| forget_with(&offline, &path, apply, services);
        assert!(forget(None).is_err());
        assert_eq!(identity::Root::open(&path).unwrap(), retained.data);
        fs::remove_dir_all(&path).unwrap();
        assert!(dispatch(t, req, services, &ready).is_err());
        let preview = forget(None).unwrap();
        assert!(forget(Some("wrong digest")).is_err());
        assert_eq!(
            identity::projection(root).unwrap().0.as_ref(),
            Some(retained)
        );
        assert!(fs::symlink_metadata(&alias).is_ok());
        forget(Some(&preview.confirmation)).unwrap();
        assert_eq!(identity::projection(root).unwrap(), (None, None));
        for entry in [&alias, &path] {
            assert!(fs::symlink_metadata(entry)
                .is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound));
        }
        dispatch(t, req, services, &ready).unwrap();
        let fresh = identity::projection(root).unwrap().0.unwrap();
        assert_ne!(fresh.instance_id, retained.instance_id);
        assert_eq!(identity::Root::open(&alias).unwrap(), fresh.data);
        t.verify_target(&Layout::at(&fresh.install.unwrap().path))
            .unwrap();
        assert!(forget(Some(&preview.confirmation)).is_err());
    });
}

#[test]
fn a_release_label_alone_cannot_authorize_a_renamed_service_install() {
    fixture_for("0.3.2", |t, root, _, _| {
        let layout = Layout::at(root.join("apps"));
        let services = Services::new(root, false);
        t.with_payload(&layout, None, |opts, _| {
            let error = service::install(opts, &services).unwrap_err();
            assert!(error.to_string().contains("verified bootstrap archive"));
            assert!(!layout.base.exists());
            assert!(services.calls.borrow().is_empty());
            Ok(())
        })
        .unwrap();
    });
}

#[cfg(windows)]
fn stage_windows_target(
    layout: &Layout,
    root: &Path,
    key: &TestKey,
    next: &str,
) -> ReleaseManifest {
    // The signed fixture contains shell scripts. Materialize the staged
    // pair without running them, then exercise the Windows runner steps.
    let manifest = publish(root, key, next, 43, None, |_| {}).manifest;
    let artifact = manifest.cutex_artifact().unwrap();
    let source = root.join(manifest.tag());
    let dir = layout.release_dir(next);
    archive::unpack_tar_gz_file(&source.join(&artifact.name), &dir).unwrap();
    for file in [MANIFEST_FILE, "manifest.json.minisig"] {
        fs::copy(source.join(file), dir.join(file)).unwrap();
    }
    integrity::record(
        layout,
        next,
        integrity::SOURCE_STAGE,
        integrity::file_hashes(layout, next).unwrap(),
        Some(&fs::read(dir.join(MANIFEST_FILE)).unwrap()),
        Some(&artifact.sha256),
    )
    .unwrap();
    manifest
}

#[cfg(windows)]
#[test]
fn windows_manual_resume_after_swap_intent_checks_the_renamed_main_slot() {
    use crate::upgrade::{control::windows_recovery, supervisor::task};
    use windows_recovery::Interrupt;
    for point in [
        Interrupt::BeforeCopy,
        Interrupt::MainCopied,
        Interrupt::OldCommand,
        Interrupt::MissingCommand,
        Interrupt::ForeignCommand,
    ] {
        fixture_for("0.3.1", |t, root, key, _| {
            let mut req = request(root);
            let services = Services::new(root, false);
            let ready = Ready {
                wait: Duration::ZERO,
                probe: &|_| Ok(snapshot(t)),
            };
            dispatch(t, &req, &services, &ready).unwrap();
            let binding = identity::projection(root).unwrap().0.unwrap();
            let layout = Layout::at(&binding.install.as_ref().unwrap().path);
            let name = ServiceNames::for_layout(&layout).unwrap().task_name;
            let initial = task::verify(&layout, &name, &services).unwrap();
            let next = "0.3.2";
            let manifest = stage_windows_target(&layout, root, key, next);
            let target = Target {
                release: next,
                commit: &manifest.cutex.commit,
                ..*t
            };
            target.verify_target(&layout).unwrap();
            req.intent = Intent::Upgrade;
            services.tasks.exit_on_disable.set(true);
            aliases::with_test_home(root, || {
                windows_recovery::interrupt(
                    &req,
                    &layout,
                    &binding.data.path,
                    &services,
                    t.keys,
                    point,
                )
            })
            .unwrap();
            if !matches!(point, Interrupt::BeforeCopy | Interrupt::MainCopied) {
                assert!(task::verify(&layout, &name, &services).is_err());
                let tasks = task::inspect(&services).unwrap();
                assert_eq!(tasks.len(), 1);
                assert_eq!(tasks[0].name, initial.name);
                assert!(!tasks[0].enabled && !tasks[0].running);
                assert_eq!(
                    *services.tasks.actions.borrow(),
                    ["create", "enable", "run", "disable"]
                );
                return;
            }
            let observed = task::verify(&layout, &name, &services).unwrap();
            if point == Interrupt::MainCopied {
                assert!(!observed.enabled && !observed.running);
                assert_eq!(
                    *services.tasks.actions.borrow(),
                    ["create", "enable", "run", "disable"]
                );
            } else {
                assert_eq!(observed, initial);
                assert_eq!(
                    *services.tasks.actions.borrow(),
                    ["create", "enable", "run", "disable", "enable", "run"]
                );
                assert_eq!(identity::projection(root).unwrap(), (Some(binding), None));
            }
        });
    }
}

#[cfg(windows)]
#[test]
fn windows_fresh_repair_and_upgrade_keep_one_registration_and_path() {
    use crate::upgrade::{identity as journal, service_identity, supervisor::task, swap};

    fixture(|t, root, key, _| {
        let req = request(root);
        let services = Services::new(root, false);
        let ready = Ready {
            wait: Duration::ZERO,
            probe: &|_| Ok(snapshot(t)),
        };
        dispatch(t, &req, &services, &ready).unwrap();
        let binding = identity::projection(root).unwrap().0.unwrap();
        let layout = Layout::at(&binding.install.as_ref().unwrap().path);
        let name = ServiceNames::for_layout(&layout).unwrap().task_name;
        let initial = task::verify(&layout, &name, &services).unwrap();
        assert_ne!(initial.base, layout.base);
        assert!(identity::same_root(&initial.base, &layout.base).unwrap());
        let path = root.join("test-user-path.json");
        let before = fs::read(&path).unwrap();

        dispatch(t, &req, &services, &ready).unwrap();
        assert_eq!(
            *services.tasks.actions.borrow(),
            ["create", "enable", "run"]
        );
        assert_eq!(fs::read(&path).unwrap(), before);

        let next = "0.3.2";
        let manifest = stage_windows_target(&layout, root, key, next);
        let target = Target {
            release: next,
            commit: &manifest.cutex.commit,
            ..*t
        };
        target.verify_target(&layout).unwrap();
        let mut run = Run::new(
            state::RunKind::Apply,
            t.release,
            next,
            Mode::Full,
            MigrationClass::ReloadSafe,
            60,
            PackageRun::None,
        );
        run.requested_by = Some("bootstrap".into());
        let mut upgrade = req.clone();
        upgrade.intent = Intent::Upgrade;
        let journal::Claim::Execute(mut lease) =
            journal::reserve_runner_for(&upgrade, &layout, &run, &services).unwrap()
        else {
            panic!("the verified installation must accept a new upgrade");
        };
        services.tasks.exit_on_disable.set(true);
        aliases::with_test_home(root, || {
            aliases::snapshot_for_runner(&layout, &run.run_id).unwrap();
            run.enter(Phase::Stopping, None);
            state::record_run(&layout, &run).unwrap();
            task::stop_for_upgrade(&layout, &name, &services, Duration::ZERO).unwrap();
            service_identity::verify_stopped(&layout, &services).unwrap();
            run.enter(Phase::Swapping, None);
            state::record_run(&layout, &run).unwrap();
            assert_eq!(swap::activate(&layout, next).unwrap(), t.release);
            aliases::apply(&layout, &run.run_id).unwrap();
            aliases::verify(&layout).unwrap();
            run.enter(Phase::Starting, None);
            state::record_run(&layout, &run).unwrap();
            assert!(task::start_for_upgrade(&layout, &name, &services).unwrap());
        });
        assert_eq!(layout.verify_install().unwrap().active_release, next);
        assert_eq!(task::verify(&layout, &name, &services).unwrap(), initial);
        assert_eq!(
            *services.tasks.actions.borrow(),
            ["create", "enable", "run", "disable", "enable", "run"]
        );
        assert_eq!(fs::read(path).unwrap(), before);
        let verified = journal::Evidence::new("installation", "verified", target.commit);
        lease.commit(&verified).unwrap();
        run.enter(Phase::Committed, None);
        state::record_run(&layout, &run).unwrap();
        lease.finish().unwrap();
        drop(lease);
        assert_eq!(identity::projection(root).unwrap(), (Some(binding), None));
    });
}

#[test]
fn new_install_never_adopts_manual_data_or_independent_instance() {
    fixture(|t, root, _, _| {
        let mut req = request(root);
        let services = Services::new(root, false);
        let ready = Ready {
            wait: Duration::ZERO,
            probe: &|_| panic!("must not launch"),
        };
        req.home[1] = Some(root.join("private").into_os_string());
        assert!(dispatch(t, &req, &services, &ready).is_err());
        assert!(!root.join("private").exists());
        req.home[1] = None;
        let legacy = root.join(identity::LEGACY_DATA_NAME);
        fs::create_dir(&legacy).unwrap();
        fs::write(legacy.join("state"), b"existing").unwrap();
        assert!(dispatch(t, &req, &services, &ready).is_err());
        assert_eq!(fs::read(legacy.join("state")).unwrap(), b"existing");
        assert!(!root.join(identity::DATA_NAME).exists());
        assert!(!identity::registry_root(root).exists());
    })
}

#[cfg(target_os = "linux")]
#[test]
fn foreign_unit_is_never_replaced() {
    fixture(|t, root, _, _| {
        let req = request(root);
        let services = Services::new(root, false);
        let ready = Ready {
            wait: Duration::ZERO,
            probe: &|_| panic!("must not launch"),
        };
        fs::create_dir(root.join("units")).unwrap();
        let unit = root.join("units").join(service::BUS_UNIT);
        fs::write(&unit, b"foreign").unwrap();
        assert!(dispatch(t, &req, &services, &ready).is_err());
        assert_eq!(fs::read(unit).unwrap(), b"foreign");
        assert!(!root.join(identity::DATA_NAME).exists());
        assert!(!root.join(".local/share/tethys-une-core").exists());
    })
}

#[test]
fn failed_launch_retains_evidence_and_does_not_repeat() {
    for scenario in ["timeout", "refused", "wrote", "wrong-release"] {
        fixture(|t, root, _, _| {
            let req = request(root);
            let data = root.join(identity::DATA_NAME);
            let services = Services::new(root, scenario == "refused");
            let probe = |_: &Layout| {
                #[cfg(windows)]
                services.tasks.exit();
                if scenario == "wrote" {
                    let mut map = config_map(&data);
                    map.insert("instance_id".into(), "written-by-service".into());
                    fs::write(data.join(CONFIG_FILE), serde_json::to_vec(&map)?)?;
                }
                if scenario == "wrong-release" {
                    return Ok(Default::default());
                }
                bail!("connection refused")
            };
            let ready = Ready {
                wait: Duration::ZERO,
                probe: &probe,
            };
            let error = dispatch(t, &req, &services, &ready).unwrap_err();
            let text = format!("{error:#}");
            assert!(
                text.contains("现场保留在原址") && !text.contains("cutex-agent-"),
                "{text}"
            );
            let instance = identity::read_instance_id(&data).unwrap().unwrap();
            let (binding, pending) = identity::projection(root).unwrap();
            assert!(binding.is_none() && pending.is_some());
            assert!(!root.join(".local/bin/tethys-une-core").exists());
            #[cfg(target_os = "linux")]
            assert!(fs::read_dir(root.join("units")).unwrap().next().is_none());
            assert!(dispatch(t, &req, &services, &ready).is_err());
            assert_eq!(
                identity::read_instance_id(&data).unwrap().unwrap(),
                instance
            );
            if scenario == "wrote" {
                let left = config_map(&data);
                assert_eq!(
                    left.get("instance_id").and_then(|v| v.as_str()),
                    Some("written-by-service")
                );
                assert!(
                    !left.contains_key("management_api_token")
                        && !left.contains_key("agent_bus_token")
                );
            } else {
                assert!(!data.join(CONFIG_FILE).exists())
            }
        })
    }
}

#[test]
fn interrupted_registration_resumes_original_id_only() {
    check_interrupted_registration("r241");
}

#[cfg(any(windows, target_os = "linux"))]
#[test]
fn interrupted_registration_resumes_signed_0_3_2_payload() {
    check_interrupted_registration("0.3.2");
}

fn check_interrupted_registration(release: &str) {
    use crate::upgrade::identity::{claim_with, Claim, Evidence, Step};
    fixture_for(release, |t, root, _, _| {
        let mut req = request(root);
        let services = Services::new(root, false);
        let run = identity::RunRef {
            from_release: String::new(),
            to_release: t.release.into(),
            origin: identity::Origin::Public,
            binding: None,
            run_id: "upg-000000000001".into(),
        };
        let Claim::Execute(mut lease) = claim_with(&req, &run, &services).unwrap() else {
            panic!("did not reserve install")
        };
        let expected = lease.instance_id().to_owned();
        lease
            .before(Step::Stage, &Evidence::new("launcher", "commit", t.commit))
            .unwrap();
        drop(lease);
        let ready = Ready {
            wait: Duration::ZERO,
            probe: &|_| Ok(snapshot(t)),
        };
        let wrong = Target {
            release: "r242",
            ..*t
        };
        let error = dispatch(&wrong, &req, &services, &ready).unwrap_err();
        assert!(error.to_string().contains(&run.run_id), "{error:#}");
        assert!(!root.join(identity::DATA_NAME).exists());
        req.run_id = Some(run.run_id.clone());
        dispatch(t, &req, &services, &ready).unwrap();
        let (current, pending) = identity::projection(root).unwrap();
        assert!(pending.is_none());
        let binding = current.unwrap();
        assert_eq!(binding.instance_id, expected);
        let layout = Layout::at(&binding.install.unwrap().path);
        t.verify_target(&layout).unwrap();
        assert_eq!(layout.verify_install().unwrap().active_release, release);
    });
}

#[cfg(target_os = "linux")]
#[test]
fn bootstrap_must_fetch_the_signed_manifest_even_after_a_check() {
    fixture(|t, root, _, m| {
        let layout = installed_layout("r240", 41);
        let local = LocalRuntimes::default();
        Settings {
            source: Some(t.source.display()),
            ..Settings::default()
        }
        .save(&layout)
        .unwrap();
        stage::check(&layout, t.source, t.keys, "release", &local)
            .unwrap()
            .unwrap();
        fs::remove_file(root.join(m.tag()).join(MANIFEST_FILE)).unwrap();
        assert!(t.prepare(&layout, &local).is_err());
        assert_eq!(layout.active_release().unwrap(), "r240");
        assert!(!layout.release_dir(t.release).exists());
        fs::remove_dir_all(layout.base).unwrap();
    });
}

#[cfg(target_os = "linux")]
#[test]
fn unavailable_destination_and_late_space_loss_prevent_activation() {
    for (suffix, nth, code) in [
        ("releases/r241", 1, "disk_space_unverified"),
        ("units", 1, "disk_space_insufficient"),
        (identity::DATA_NAME, 2, "disk_space_unverified"),
        (".local/bin", 2, "disk_space_insufficient"),
    ] {
        fixture(|t, root, _, _| {
            let req = request(root);
            let services = Services::new(root, false);
            let ready = Ready {
                wait: Duration::ZERO,
                probe: &|_| panic!("must not start"),
            };
            let probes = RefCell::new(Vec::new());
            let check = |path: &Path, need: u64| {
                assert!(path.starts_with(root), "non-isolated destination");
                let mut paths = probes.borrow_mut();
                paths.push((path.to_owned(), need));
                if path.ends_with(suffix)
                    && paths.iter().filter(|(p, _)| p.ends_with(suffix)).count() == nth
                {
                    return Err(stage::upgrade_error(409, code, "synthetic volume failure"));
                }
                Ok(need)
            };
            let error = dispatch_with_space(t, &req, &services, &ready, &check).unwrap_err();
            assert_eq!(
                error
                    .downcast_ref::<stage::UpgradeError>()
                    .unwrap_or_else(|| panic!("{error:#}"))
                    .code,
                code
            );
            assert!(!services
                .calls
                .borrow()
                .iter()
                .any(|cmd| cmd.contains("enable --now")));
            let probes = probes.borrow();
            let first = probes
                .iter()
                .find(|(p, _)| p.ends_with("releases/r241"))
                .unwrap();
            assert!(first.1 > stage::space::staging_budget(&[]).unwrap());
            if nth == 2 {
                assert!(probes
                    .iter()
                    .any(|(p, _)| p == &identity::registry_root(root)));
                assert!(!root.join(".local/bin/tethys-une-core").exists());
                assert!(fs::read_dir(root.join("units")).unwrap().next().is_none());
            } else {
                assert!(!root.join(identity::DATA_NAME).exists());
            }
        });
    }
}

#[cfg(windows)]
#[test]
fn fresh_install_rejects_private_runtime_host_in_fixture_app_data() {
    fixture(|t, root, _, _| {
        let local = root.join("AppData").join("Local");
        let roaming = root.join("AppData").join("Roaming");
        assert_eq!(std::env::var_os("LOCALAPPDATA").unwrap(), local.as_os_str());
        assert_eq!(std::env::var_os("APPDATA").unwrap(), roaming.as_os_str());
        assert!(std::env::var_os("RUNTIME_HOST_STATE_DIR").is_none());

        let host = local.join("runtime-host");
        fs::create_dir(&host).unwrap();
        let endpoint = host.join("endpoint.json");
        fs::write(&endpoint, b"{}").unwrap();
        let services = Services::new(root, false);
        let ready = Ready {
            wait: Duration::ZERO,
            probe: &|_| panic!("must not launch"),
        };
        let error = dispatch(t, &request(root), &services, &ready).unwrap_err();
        let text = format!("{error:#}");
        assert!(
            text.contains("private runtime-host already installed"),
            "{text}"
        );
        assert!(services.tasks.actions.borrow().is_empty());
        assert_eq!(fs::read(endpoint).unwrap(), b"{}");
    })
}

#[cfg(windows)]
#[test]
fn windows_default_install_repairs_the_same_signed_task_below_a_profile_junction() {
    fixture_for("0.3.1", |t, root, _, _| {
        let profile = root.join("profile");
        let moved = root.join("moved profile");
        fs::create_dir(&moved).unwrap();
        crate::platform::shared_assets::link_directory(&moved, &profile).unwrap();
        let app_data = isolate_app_data(&profile);
        let req = request(&profile);
        let services = Services::new(&profile, false);
        let ready = Ready {
            wait: Duration::ZERO,
            probe: &|_| Ok(snapshot(t)),
        };
        dispatch(t, &req, &services, &ready).unwrap();
        let expected = identity::Root::open(&moved.join("AppData/Local/tethys-une-core")).unwrap();
        let binding = identity::projection(&profile).unwrap().0.unwrap();
        assert_eq!(binding.install.as_ref(), Some(&expected));
        let layout = Layout::at(&expected.path);
        let name = ServiceNames::for_layout(&layout).unwrap().task_name;
        let task = crate::upgrade::supervisor::task::verify(&layout, &name, &services).unwrap();
        assert!(crate::upgrade::layout::checked_directory(&task.base).unwrap());
        assert!(identity::same_root(&task.base, &expected.path).unwrap());

        dispatch(t, &req, &services, &ready).unwrap();
        assert_eq!(identity::projection(&profile).unwrap().0, Some(binding));
        assert_eq!(
            *services.tasks.actions.borrow(),
            ["create", "enable", "run"]
        );
        drop(app_data);
        fs::remove_dir(&profile).unwrap();
    });
}

use super::*;
use serde_json::json;
use std::collections::BTreeMap;
use std::time::{Duration, SystemTime};

struct Home(PathBuf);

impl Home {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("roots-中文 Ω-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&path).unwrap();
        Self(fs::canonicalize(path).unwrap())
    }
    fn request(&self, intent: Intent) -> Request {
        Request {
            user_home: self.0.clone(),
            intent,
            home: [None, None],
            base: [None, None],
            explicit_home: None,
            explicit_base: None,
            expected_instance: None,
            run_id: None,
        }
    }
    fn data(&self, name: &str) -> Root {
        self.data_with_id(name, "ci-first-example")
    }
    fn data_with_id(&self, name: &str, id: &str) -> Root {
        let dir = self.0.join(name);
        fs::create_dir(&dir).unwrap();
        let root = Root::open(&dir).unwrap();
        publish_instance_id(&root, id).unwrap();
        root
    }
    fn binding(&self, name: &str) -> Binding {
        Binding {
            scope: Scope::Default,
            data: self.data(name),
            instance_id: "ci-first-example".into(),
            install: None,
            install_id: None,
            origin: Origin::Unmanaged,
        }
    }
    fn index(&self, contents: serde_json::Value) {
        let dir = registry_root(&self.0);
        for p in [self.0.join(REGISTRY_NAME), dir.clone()] {
            if !p.exists() {
                fs::create_dir(&p).unwrap();
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    fs::set_permissions(&p, fs::Permissions::from_mode(0o700)).unwrap();
                }
                #[cfg(windows)]
                crate::platform::private_fs::secure_directory(&p).unwrap();
            }
        }
        crate::config::atomic::write_private_pretty_json_atomic(
            &dir.join("identity.json"),
            &contents,
            "fixture",
        )
        .unwrap();
    }
}
impl Drop for Home {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn discovering_fresh_install_is_read_only_and_requires_service_evidence() {
    let home = Home::new();
    let req = home.request(Intent::Install);
    let mut facts = probe(&req).unwrap();
    assert_eq!(resolve(&req, &facts), Decision::Blocked(Block::Unavailable));
    facts.services_checked = true;
    let Decision::Fresh(plan) = resolve(&req, &facts) else {
        panic!()
    };
    assert_eq!(plan.data, home.0.join(DATA_NAME));
    assert_eq!(plan.parent, Root::open(&home.0).unwrap());
    assert_eq!(default_data_root(&home.0).unwrap(), plan.data);
    assert_eq!(fs::read_dir(&home.0).unwrap().count(), 0);
}

#[test]
fn sole_root_and_empty_sibling_keep_existing_identity() {
    for (name, other) in [(LEGACY_DATA_NAME, DATA_NAME), (DATA_NAME, LEGACY_DATA_NAME)] {
        let home = Home::new();
        let old = home.binding(name);
        let req = home.request(Intent::Use);
        assert_eq!(
            resolve(&req, &probe(&req).unwrap()),
            Decision::Existing(old.clone())
        );
        assert_eq!(default_data_root(&home.0).unwrap(), old.data.path);
        fs::create_dir(home.0.join(other)).unwrap();
        assert_eq!(
            resolve(&req, &probe(&req).unwrap()),
            Decision::Existing(old.clone())
        );
        assert_eq!(default_data_root(&home.0).unwrap(), old.data.path);
        assert!(!registry_root(&home.0).exists());
    }
}

// A read-only decision must preserve both roots and every sibling, including
// the absence of locks or a registry. Reads themselves may change atime.
#[derive(Debug, PartialEq, Eq)]
struct Entry {
    identity: same_file::Handle,
    modified: SystemTime,
    permissions: fs::Permissions,
    contents: Option<Vec<u8>>,
}

fn tree(home: &Home) -> BTreeMap<PathBuf, Entry> {
    let mut snapshot = BTreeMap::new();
    let mut pending = vec![home.0.clone()];
    while let Some(path) = pending.pop() {
        let meta = fs::symlink_metadata(&path).unwrap();
        assert!(!linked(&meta));
        let contents = if meta.is_dir() {
            pending.extend(fs::read_dir(&path).unwrap().map(|e| e.unwrap().path()));
            None
        } else {
            assert!(meta.is_file());
            // Windows denies reads through another handle while the mandatory
            // byte-range lock is held. Still compare its file ID and metadata.
            if cfg!(windows) && path == registry_root(&home.0).join("identity.lock") {
                assert_eq!(meta.len(), 0);
                None
            } else {
                Some(fs::read(&path).unwrap())
            }
        };
        let entry = Entry {
            identity: same_file::Handle::from_path(&path).unwrap(),
            modified: meta.modified().unwrap(),
            permissions: meta.permissions(),
            contents,
        };
        snapshot.insert(path, entry);
    }
    snapshot
}

fn stamp_dir(dir: &Path, seconds: u64) {
    let mut opts = fs::OpenOptions::new();
    opts.read(true);
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::{
            FILE_FLAG_BACKUP_SEMANTICS, FILE_WRITE_ATTRIBUTES,
        };
        opts.access_mode(FILE_WRITE_ATTRIBUTES)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS);
    }
    opts.open(dir)
        .unwrap()
        .set_modified(SystemTime::UNIX_EPOCH + Duration::from_secs(seconds))
        .unwrap();
}

#[test]
fn distinct_ids_block_default_mutations_regardless_of_timestamps_or_file_count() {
    for legacy_newer in [false, true] {
        let home = Home::new();
        let old = home.data(LEGACY_DATA_NAME);
        let new = home.data_with_id(DATA_NAME, "ci-second-example");
        let (newer, fuller) = if legacy_newer {
            (&old.path, &new.path)
        } else {
            (&new.path, &old.path)
        };
        fs::create_dir(fuller.join("nested")).unwrap();
        fs::write(fuller.join("nested/keep"), b"old messages").unwrap();
        fs::write(fuller.join("queue"), b"pending input").unwrap();
        stamp_dir(fuller, 1_600_000_000);
        stamp_dir(newer, 1_700_000_000);
        assert!(
            fs::metadata(newer).unwrap().modified().unwrap()
                > fs::metadata(fuller).unwrap().modified().unwrap()
        );
        assert!(fs::read_dir(newer).unwrap().count() < fs::read_dir(fuller).unwrap().count());
        let before = tree(&home);
        assert!(default_data_root(&home.0).is_err());
        for intent in [
            Intent::Install,
            Intent::Upgrade,
            Intent::Recover,
            Intent::Uninstall,
        ] {
            let mut req = home.request(intent);
            for selectors in [
                [None, None],
                [
                    Some(new.path.clone().into_os_string()),
                    Some(old.path.clone().into_os_string()),
                ],
            ] {
                req.home = selectors;
                assert_eq!(
                    resolve(&req, &probe(&req).unwrap()),
                    Decision::Blocked(Block::Conflict)
                );
                assert_eq!(tree(&home), before);
            }
        }
        for root in [&old, &new] {
            assert!(ensure_instance_id(&home.0, &root.path).is_err());
            assert_eq!(tree(&home), before);
        }
    }
}

#[test]
fn explicit_third_instance_remains_independent_during_a_default_conflict() {
    let home = Home::new();
    let legacy = home.binding(LEGACY_DATA_NAME);
    let current = home.data_with_id(DATA_NAME, "ci-second-example");
    let third = home.data_with_id("独立 3", "ci-third-example");
    fs::write(
        third.path.join("config.json"),
        br#"{"instance":{"name":"third","isolated":true}}"#,
    )
    .unwrap();
    for registered in [false, true] {
        if registered {
            home.index(json!({"schemaVersion":1,"generation":3,"defaultBinding":legacy}));
        }
        let before = tree(&home);
        let mut req = home.request(Intent::Upgrade);
        assert_eq!(
            resolve(&req, &probe(&req).unwrap()),
            Decision::Blocked(Block::Conflict)
        );
        if registered {
            assert_eq!(default_data_root(&home.0).unwrap(), legacy.data.path);
        } else {
            assert!(default_data_root(&home.0).is_err());
        }
        assert_eq!(tree(&home), before);

        req.explicit_home = Some(third.path.clone());
        req.home = [
            Some(current.path.clone().into_os_string()),
            Some(legacy.data.path.clone().into_os_string()),
        ];
        req.expected_instance = Some("ci-third-example".into());
        for intent in [Intent::Use, Intent::Inspect] {
            req.intent = intent;
            assert_eq!(
                resolve(&req, &probe(&req).unwrap()),
                Decision::Existing(Binding {
                    scope: Scope::Independent(third.path.clone()),
                    data: third.clone(),
                    instance_id: "ci-third-example".into(),
                    install: None,
                    install_id: None,
                    origin: Origin::Unmanaged,
                })
            );
            assert_eq!(tree(&home), before);
        }
        assert_eq!(
            ensure_instance_id(&home.0, &third.path).unwrap(),
            "ci-third-example"
        );
        assert_eq!(tree(&home), before);
    }
}

#[test]
fn forked_copies_even_with_equal_ids_block_mutation_and_keep_registered_reader() {
    let home = Home::new();
    let binding = home.binding(LEGACY_DATA_NAME);
    let other = home.data(DATA_NAME);
    assert!(!same_root(&binding.data.path, &other.path).unwrap());
    assert!(default_data_root(&home.0).is_err());
    home.index(json!({"schemaVersion":1,"generation":3,"defaultBinding":binding}));
    let before = tree(&home);
    assert_eq!(default_data_root(&home.0).unwrap(), binding.data.path);
    let req = home.request(Intent::Upgrade);
    assert_eq!(
        resolve(&req, &probe(&req).unwrap()),
        Decision::Blocked(Block::Conflict)
    );
    assert_eq!(tree(&home), before);
}

#[test]
fn registered_identity_cannot_be_replaced_at_same_path_or_recreated_after_loss() {
    let home = Home::new();
    let binding = home.binding(LEGACY_DATA_NAME);
    home.index(json!({"schemaVersion":1,"generation":1,"defaultBinding":binding}));
    fs::rename(&binding.data.path, home.0.join("offline")).unwrap();
    let req = home.request(Intent::Install);
    for replaced in [false, true] {
        if replaced {
            home.data(LEGACY_DATA_NAME);
        }
        assert!(default_data_root(&home.0).is_err());
        assert_eq!(
            resolve(&req, &probe(&req).unwrap()),
            Decision::Blocked(Block::Unavailable)
        );
        assert!(!home.0.join(DATA_NAME).exists());
    }
}

#[test]
fn malformed_or_unsupported_registry_is_not_a_fresh_install() {
    let home = Home::new();
    let req = home.request(Intent::Install);
    for body in [
        json!({}),
        json!({"schemaVersion":42,"generation":0}),
        json!({"schemaVersion":1,"generation":0,"pending":{}}),
    ] {
        home.index(body);
        assert!(probe(&req).is_err());
        assert!(default_data_root(&home.0).is_err());
    }
    assert!(!home.0.join(DATA_NAME).exists());
}

#[test]
fn unresolved_legacy_and_empty_roots_need_repair() {
    for name in [".codez-cli", ".codex-codez", LEGACY_DATA_NAME, DATA_NAME] {
        let home = Home::new();
        fs::create_dir(home.0.join(name)).unwrap();
        let req = home.request(Intent::Install);
        let mut facts = probe(&req).unwrap();
        facts.services_checked = true;
        assert_eq!(resolve(&req, &facts), Decision::Blocked(Block::NeedsOwner));
        assert_eq!(fs::read_dir(&home.0).unwrap().count(), 1);
    }
}

#[test]
fn pending_uses_original_run_only_with_matching_identity() {
    let home = Home::new();
    let binding = home.binding(LEGACY_DATA_NAME);
    let run = RunRef {
        run_id: "upg-123".into(),
        from_release: "0.2.0".into(),
        to_release: "0.3.0".into(),
        origin: Origin::Public,
        binding: Some(binding.clone()),
    };
    home.index(
        json!({"schemaVersion":1,"generation":5,"defaultBinding":binding,"pending":{"run":run}}),
    );
    let mut req = home.request(Intent::Recover);
    let mut facts = probe(&req).unwrap();
    assert_eq!(resolve(&req, &facts), Decision::Follow(run.clone()));
    facts.resume = true;
    assert_eq!(resolve(&req, &facts), Decision::Resume(run));
    req.run_id = Some("upg-foreign".into());
    assert_eq!(resolve(&req, &facts), Decision::Blocked(Block::InProgress));
    req.run_id = None;
    req.expected_instance = Some("wrong-id".into());
    assert_eq!(resolve(&req, &facts), Decision::Blocked(Block::Conflict));
}

#[test]
fn dual_environment_preserves_empty_selectors_and_explicit_independent_scope() {
    let home = Home::new();
    let old = home.data("私有 1");
    let new = home.data("私有 2");
    let mut req = home.request(Intent::Use);
    req.home = [None, Some(old.path.clone().into_os_string())];
    assert_eq!(
        probe(&req).unwrap().scope,
        Scope::Independent(old.path.clone())
    );
    req.home[0] = Some(OsString::new());
    req.base = [
        Some(OsString::new()),
        Some(home.0.join("base").into_os_string()),
    ];
    assert_eq!(req.install_base(), None);
    assert_eq!(probe(&req).unwrap().scope, Scope::Default);
    req.home[0] = Some(new.path.clone().into_os_string());
    assert_eq!(probe(&req).unwrap().scope, Scope::Independent(new.path));
    req.intent = Intent::Upgrade;
    assert_eq!(
        resolve(&req, &probe(&req).unwrap()),
        Decision::Blocked(Block::Conflict)
    );
    req.home[0] = Some("relative".into());
    assert!(probe(&req).is_err());
    req.explicit_home = Some(old.path.clone());
    req.intent = Intent::Use;
    assert_eq!(probe(&req).unwrap().scope, Scope::Independent(old.path));
}

#[test]
fn independent_init_never_claims_default_or_shared_roots() {
    let home = Home::new();
    let mut req = home.request(Intent::InitIndependent);
    for name in [DATA_NAME, LEGACY_DATA_NAME] {
        req.explicit_home = Some(home.0.join(name));
        assert_eq!(
            resolve(&req, &probe(&req).unwrap()),
            Decision::Blocked(Block::WrongScope)
        );
    }
    req.explicit_home = Some(home.0.join(REGISTRY_NAME).join("user"));
    assert!(probe(&req).is_err());
    req.explicit_home = Some(home.0.join("space dir").join("independent"));
    assert!(matches!(
        resolve(&req, &probe(&req).unwrap()),
        Decision::Fresh(_)
    ));
    assert_eq!(fs::read_dir(&home.0).unwrap().count(), 0);
}

#[test]
fn install_root_must_not_overlap_data_or_registry() {
    let home = Home::new();
    let mut req = home.request(Intent::Install);
    for name in [DATA_NAME, REGISTRY_NAME] {
        req.explicit_base = Some(home.0.join(name).join("program"));
        assert_eq!(
            resolve(&req, &probe(&req).unwrap()),
            Decision::Blocked(Block::Conflict)
        );
    }
    req.explicit_base = Some("relative".into());
    assert!(probe(&req).is_err());
}

#[cfg(unix)]
#[test]
fn direct_sibling_alias_deduplicates_but_foreign_links_and_cycles_fail_closed() {
    use std::os::unix::fs::symlink;
    let home = Home::new();
    let new = home.data(DATA_NAME);
    let old = home.0.join(LEGACY_DATA_NAME);
    symlink(DATA_NAME, &old).unwrap();
    assert!(same_root(&old, &new.path).unwrap());
    assert_eq!(default_data_root(&home.0).unwrap(), new.path);
    fs::remove_file(&old).unwrap();
    for target in ["external", "missing", LEGACY_DATA_NAME] {
        if target == "external" {
            home.data(target);
        }
        symlink(target, &old).unwrap();
        assert!(default_data_root(&home.0).is_err());
        assert!(probe(&home.request(Intent::Install)).is_err());
        fs::remove_file(&old).unwrap();
    }
}

#[cfg(unix)]
#[test]
fn linked_marker_and_non_private_registry_are_not_trusted() {
    use std::os::unix::fs::{symlink, PermissionsExt};
    let home = Home::new();
    let data = home.data(DATA_NAME);
    let marker = data.path.join("instance-id");
    let moved = home.0.join("not-a-marker");
    fs::rename(&marker, &moved).unwrap();
    symlink(&moved, &marker).unwrap();
    assert!(read_instance_id(&data.path).is_err());
    assert!(publish_instance_id(&data, "ci-reserved").is_err());
    home.index(json!({"schemaVersion":1,"generation":0}));
    fs::set_permissions(registry_root(&home.0), fs::Permissions::from_mode(0o755)).unwrap();
    assert!(projection(&home.0).is_err());
}

#[test]
#[cfg(target_os = "linux")]
fn device_drift_recovers_first_use_reservation_without_allocating_another_id() -> Result<()> {
    let home = Home::new();
    home.index(json!({"schemaVersion":1,"generation":1}));
    let data = home.0.join(LEGACY_DATA_NAME);
    fs::create_dir(&data)?;
    let root = with_device(0, || Root::open(&data))?;
    let FileId::Unix { dev, ino } = root.id else {
        unreachable!()
    };
    let intent = registry_root(&home.0).join(format!("first-{dev:x}-{ino:x}.json"));
    crate::config::atomic::write_private_pretty_json_atomic(
        &intent,
        &json!({"data":root, "id":"ci-first-recover"}),
        "first-use fixture",
    )?;
    let id = with_device(9, || ensure_instance_id(&home.0, &data))?;
    assert_eq!(id, "ci-first-recover");
    assert_eq!(read_instance_id(&data)?, Some(id));
    assert!(!intent.exists());
    Ok(())
}

#[test]
fn only_valid_reserved_identity_may_be_published_and_replayed() {
    let home = Home::new();
    let root = home.data(DATA_NAME);
    for bad in ["ci-tmp-placeholder", "ci-foreign", "invalid id"] {
        assert!(publish_instance_id(&root, bad).is_err())
    }
    publish_instance_id(&root, "ci-first-example").unwrap();
    assert_eq!(
        read_instance_id(&root.path).unwrap().as_deref(),
        Some("ci-first-example")
    );
    fs::rename(&root.path, home.0.join("saved")).unwrap();
    fs::create_dir(&root.path).unwrap();
    assert!(publish_instance_id(&root, "ci-first-example").is_err());
}

fn hold_identity_lock(home: &Home) -> fs::File {
    let path = registry_root(&home.0).join("identity.lock");
    let lock = crate::platform::file_lock::open_private(&path, true).unwrap();
    fs2::FileExt::try_lock_exclusive(&lock).unwrap();
    lock
}

#[test]
fn journal_first_use_reuses_the_outer_lock_and_leaves_data_unmanaged() {
    let home = Home::new();
    let data = home.0.join(DATA_NAME);
    assert!(ensure_default_under_lock(&home.0, &data).is_err());
    assert_eq!(fs::read_dir(&home.0).unwrap().count(), 0);
    home.index(json!({"schemaVersion":1,"generation":1}));
    assert!(ensure_default_under_lock(&home.0, &data).is_err());
    let _guard = hold_identity_lock(&home);
    let before = tree(&home);
    assert!(ensure_default_under_lock(&home.0, &home.0.join("other")).is_err());
    assert_eq!(tree(&home), before);
    let id = ensure_default_under_lock(&home.0, &data).unwrap();
    assert_eq!(read_instance_id(&data).unwrap(), Some(id.clone()));
    assert_eq!(projection(&home.0).unwrap(), (None, None));
    let after = tree(&home);
    // A replay enters ordinary existing-instance discovery. It may reuse
    // the ID, but must never treat the occupied slot as a new install.
    assert!(ensure_default_under_lock(&home.0, &data).is_err());
    assert_eq!(ensure_instance_id(&home.0, &data).unwrap(), id);
    assert_eq!(tree(&home), after);
}

#[test]
fn journal_first_use_rechecks_the_default_path_binding_and_pending_operation() {
    let home = Home::new();
    let planned = home.0.join(DATA_NAME);
    home.index(json!({"schemaVersion":1,"generation":1}));
    let _guard = hold_identity_lock(&home);
    let binding = home.binding(LEGACY_DATA_NAME);
    let before = tree(&home);
    assert!(ensure_default_under_lock(&home.0, &planned).is_err());
    assert_eq!(tree(&home), before);
    // The snapshot holds same_file handles, including identity.json. Release
    // them before replacing the fixture on Windows, but retain the lease.
    drop(before);

    let run = RunRef {
        run_id: "upg-reserved".into(),
        from_release: "0.2.0".into(),
        to_release: "0.3.0".into(),
        origin: Origin::Public,
        binding: Some(binding.clone()),
    };
    for index in [
        json!({"schemaVersion":1,"generation":2,"pending":{"run":run}}),
        json!({"schemaVersion":1,"generation":3,"defaultBinding":binding}),
    ] {
        home.index(index);
        let before = tree(&home);
        assert!(ensure_default_under_lock(&home.0, &binding.data.path).is_err());
        assert_eq!(tree(&home), before);
    }
}

#[test]
fn concurrent_first_use_produces_exactly_one_persistent_identity() {
    let home = Home::new();
    let data = home.0.join(DATA_NAME);
    let values = std::thread::scope(|scope| {
        let threads: Vec<_> = (0..6)
            .map(|_| scope.spawn(|| ensure_instance_id(&home.0, &data).unwrap()))
            .collect();
        threads
            .into_iter()
            .map(|t| t.join().unwrap())
            .collect::<Vec<_>>()
    });
    assert!(values.iter().all(|id| id == &values[0]));
    assert_eq!(read_instance_id(&data).unwrap().as_ref(), Some(&values[0]));
    assert_eq!(fs::read_dir(&data).unwrap().count(), 1);
    assert!(!home.0.join(LEGACY_DATA_NAME).exists());
}

#[test]
fn independent_instance_at_the_new_default_name_requires_explicit_selection() {
    let home = Home::new();
    let data = home.data(DATA_NAME);
    fs::write(
        data.path.join("config.json"),
        br#"{"instance":{"name":"isolated","isolated":true}}"#,
    )
    .unwrap();
    let mut req = home.request(Intent::Install);
    assert_eq!(
        resolve(&req, &probe(&req).unwrap()),
        Decision::Blocked(Block::WrongScope)
    );
    req.intent = Intent::Use;
    req.explicit_home = Some(data.path.clone());
    assert_eq!(probe(&req).unwrap().scope, Scope::Independent(data.path));
}

#[test]
fn first_use_rechecks_the_selected_directory_before_creation() {
    let home = Home::new();
    let stale = default_data_root(&home.0).unwrap();
    home.data(LEGACY_DATA_NAME);
    assert!(ensure_instance_id(&home.0, &stale).is_err());
    assert!(!stale.exists());
    assert!(!registry_root(&home.0).exists());
}

#[test]
fn explicit_independent_init_assigns_a_stable_marker_without_touching_defaults() {
    let home = Home::new();
    let data = home.0.join("apart");
    fs::create_dir(&data).unwrap();
    let id = ensure_instance_id(&home.0, &data).unwrap();
    assert_eq!(id, ensure_instance_id(&home.0, &data).unwrap());
    assert!(!home.0.join(LEGACY_DATA_NAME).exists());
    assert!(!home.0.join(DATA_NAME).exists());
}

#[test]
fn pending_fresh_without_a_verified_binding_cannot_redirect_default_reads() {
    let home = Home::new();
    let run = RunRef {
        run_id: "upg-fresh".into(),
        from_release: "".into(),
        to_release: "0.3.0".into(),
        origin: Origin::Public,
        binding: None,
    };
    home.index(json!({"schemaVersion":1,"generation":1,"pending":{"run":run}}));
    assert!(default_data_root(&home.0).is_err());
    fs::create_dir(home.0.join(DATA_NAME)).unwrap();
    assert!(default_data_root(&home.0).is_err());
    assert_eq!(
        resolve(
            &home.request(Intent::Install),
            &probe(&home.request(Intent::Install)).unwrap()
        ),
        Decision::Follow(run)
    );
}

#[test]
fn pending_install_id_does_not_redirect_old_service_and_new_service_needs_verified_id() {
    let home = Home::new();
    let current = home.binding(LEGACY_DATA_NAME);
    let mut next = current.clone();
    next.install_id = Some("reserved-install".into());
    let mut op = RunRef {
        run_id: "upg-a".into(),
        from_release: "old".into(),
        to_release: "new".into(),
        origin: Origin::Public,
        binding: Some(next),
    };
    home.index(json!({"schemaVersion":1,"generation":1,"pending":{"run":op}}));
    assert_eq!(default_data_root(&home.0).unwrap(), current.data.path);
    op.binding.as_mut().unwrap().instance_id = "ci-mismatch".into();
    home.index(json!({"schemaVersion":1,"generation":2,"pending":{"run":op}}));
    assert!(default_data_root(&home.0).is_err());
    home.index(
        json!({"schemaVersion":1,"generation":3,"defaultBinding":current,"pending":{"run":op}}),
    );
    assert_eq!(default_data_root(&home.0).unwrap(), current.data.path);
    let req = home.request(Intent::Upgrade);
    assert_eq!(
        resolve(&req, &probe(&req).unwrap()),
        Decision::Blocked(Block::Conflict)
    );
}

#[test]
fn private_test_guard_covers_both_roots_and_external_registry() {
    let profile = crate::config::paths::real_user_home().unwrap();
    for name in [DATA_NAME, LEGACY_DATA_NAME, REGISTRY_NAME] {
        assert!(crate::config::paths::ensure_not_real_state(&profile.join(name)).is_err());
        assert!(
            crate::config::paths::ensure_not_real_state(&profile.join(name).join("child")).is_err()
        );
    }
}

#[cfg(unix)]
#[test]
fn registry_links_and_linked_install_bases_are_not_followed() {
    use std::os::unix::fs::symlink;
    let home = Home::new();
    let outside = Home::new();
    let mut req = home.request(Intent::Install);
    symlink(&outside.0, home.0.join(REGISTRY_NAME)).unwrap();
    assert!(probe(&req).is_err());
    fs::remove_file(home.0.join(REGISTRY_NAME)).unwrap();
    let alias = home.0.join("program");
    symlink(&outside.0, &alias).unwrap();
    req.explicit_base = Some(alias);
    assert!(probe(&req).is_err());
    assert_eq!(fs::read_dir(&outside.0).unwrap().count(), 0);
}

#[test]
fn repair_rejects_alias_and_reports_the_physical_data_directory() -> Result<()> {
    let user = Home::new();
    let data = user.data(DATA_NAME);
    let legacy = user.0.join(LEGACY_DATA_NAME);
    crate::platform::shared_assets::link_directory(&data.path, &legacy)?;
    let err = repair_candidate(&user.0, &legacy, "ci-first-example").unwrap_err();
    let expected = crate::config::instance::strip_verbatim(data.path);
    assert!(err
        .to_string()
        .contains(&format!("--data-dir: {}", expected.display())));
    assert!(!registry_root(&user.0).exists());
    Ok(())
}

#[cfg(windows)]
#[test]
fn external_legacy_junction_requires_a_verified_target_and_fails_after_retarget() -> Result<()> {
    use crate::config::paths::windows::external_directory;
    use crate::platform::shared_assets::link_directory;

    let user = Home::new();
    let volume = Home::new();
    let legacy = user.0.join(LEGACY_DATA_NAME);
    let expected = volume.data("original");
    crate::platform::private_fs::secure_directory(&expected.path)?;
    fs::write(expected.path.join("config.json"), b"{}")?;
    let input = external_directory(expected.path.clone())?;
    link_directory(&expected.path, &legacy)?;
    assert!(default_data_root(&user.0).is_err());
    assert_eq!(
        repair_candidate(&user.0, &input, "ci-first-example")?,
        (expected.clone(), true)
    );
    user.index(json!({
        "schemaVersion":1, "generation":1,
        "legacyDataLink":[expected, "ci-first-example"]
    }));
    assert_eq!(external_directory(default_data_root(&user.0)?)?, input);
    assert_eq!(ensure_instance_id(&user.0, &input)?, "ci-first-example");
    assert_eq!(
        read_instance_id(&input)?.as_deref(),
        Some("ci-first-example")
    );
    fs::remove_dir(&legacy)?;
    let other = volume.data("other");
    link_directory(&other.path, &legacy)?;
    assert!(default_data_root(&user.0).is_err());
    assert!(!user.0.join(DATA_NAME).exists());
    assert_eq!(Root::open(&input)?, expected);
    Ok(())
}

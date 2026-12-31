use super::super::{with_integration_lock, INTEGRATION_DEDUPE_LOCK};
use super::*;
use crate::management::v2::repository::EventRepository;

fn drafts(root: &Path) -> usize {
    fs::read_dir(root)
        .unwrap()
        .flatten()
        .filter(|e| {
            let name = e.file_name();
            let name = name.to_string_lossy();
            name.starts_with(".integration-init-") && !name.ends_with("-journal")
        })
        .count()
}

#[test]
fn stale_import_and_replaced_draft_do_not_publish() {
    let root = tests::root("stale-draft");
    let legacy = root.join(LEGACY);
    fs::write(&legacy, br#"{"committed":["old"]}"#).unwrap();
    let first = prepare(&root);
    assert_eq!(drafts(&root), 1);
    fs::write(&legacy, br#"{"committed":["new-identity"]}"#).unwrap();
    assert!(Ledger::open_prepared(&root, &first).is_err());
    drop(first);
    assert!(!root.join(DATABASE).exists());
    assert_eq!(drafts(&root), 0);

    let next = prepare(&root);
    let path = next.as_ref().unwrap().draft.as_ref().unwrap().path.clone();
    fs::remove_file(&path).unwrap();
    drop(create_private(&path).unwrap());
    assert!(Ledger::open_prepared(&root, &next).is_err());
    drop(next);
    assert!(path.exists());
    assert!(!root.join(DATABASE).exists());
    let db = Ledger::open(&root).unwrap();
    assert_eq!(db.identity("old").unwrap(), None);
    assert_eq!(
        db.identity("new-identity").unwrap(),
        Some(Identity::Committed)
    );
    drop(db);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn interrupted_publication_preserves_v1_and_recovers_seal() {
    let root = tests::root("staged-crash");
    let legacy = root.join(LEGACY);
    let v1 = br#"{"pending":["recover"]}"#;
    fs::write(&legacy, v1).unwrap();
    let draft = prepare(&root).unwrap().draft.unwrap();
    // Simulate process exit after the complete DB was installed but before
    // writing the marker. No raw descriptor touches an active SQLite inode.
    fs::rename(&draft.path, root.join(DATABASE)).unwrap();
    drop(draft);
    assert_eq!(fs::read(&legacy).unwrap(), v1);
    let db = Ledger::open(&root).unwrap();
    assert_eq!(db.identity("recover").unwrap(), Some(Identity::Pending));
    assert_eq!(fs::read(&legacy).unwrap(), MARKER);
    drop(db);
    fs::remove_file(root.join(DATABASE)).unwrap();
    assert!(Ledger::open(&root).is_err());
    assert!(!root.join(DATABASE).exists());
    assert_eq!(drafts(&root), 0);
    fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[test]
fn links_and_non_private_databases_are_refused() {
    use std::os::unix::fs::{symlink, PermissionsExt};
    let root = tests::root("private-first-open");
    let path = root.join(DATABASE);
    let other = root.join("other");
    drop(create_private(&other).unwrap());
    symlink(&other, &path).unwrap();
    assert!(Ledger::open(&root).is_err());
    fs::remove_file(&path).unwrap();
    fs::hard_link(&other, &path).unwrap();
    assert!(Ledger::open(&root).is_err());
    assert_eq!(fs::metadata(&other).unwrap().len(), 0);
    fs::remove_file(&path).unwrap();
    drop(Ledger::open(&root).unwrap());
    assert_eq!(
        fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
    assert!(Ledger::open(&root).is_err());
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn concurrent_first_open_keeps_both_writers_and_legacy() {
    const CHILD: &str = "CUTEX_TEST_DEDUPE_BOOTSTRAP_CHILD";
    if let Some(dir) = crate::config::env::var_os(CHILD) {
        let root = std::path::PathBuf::from(dir);
        assert!(root.starts_with(std::env::temp_dir()));
        let repo =
            EventRepository::open(&root, crate::platform::host::current_host_name()).unwrap();
        let key = crate::config::env::var("CUTEX_TEST_DEDUPE_KEY").unwrap();
        with_integration_lock(&repo, |db| {
            assert_eq!(db.identity("seed")?, Some(Identity::Committed));
            db.commit(&key)
        })
        .unwrap();
        return;
    }
    use std::time::Instant;
    let root = tests::root("multi-first-open");
    fs::write(root.join(LEGACY), br#"{"committed":["seed"]}"#).unwrap();
    let gate = create_private(&root.join(INTEGRATION_DEDUPE_LOCK)).unwrap();
    fs2::FileExt::lock_exclusive(&gate).unwrap();
    let children = ["a", "b"].map(|key| {
        std::process::Command::new(std::env::current_exe().unwrap())
            .arg("::concurrent_first_open_keeps_both_writers_and_legacy")
            .env_remove(crate::config::env::current_name(CHILD).as_ref())
            .env(CHILD, &root)
            .env_remove("TETHYS_UNE_TEST_DEDUPE_KEY")
            .env("CUTEX_TEST_DEDUPE_KEY", key)
            .spawn()
            .unwrap()
    });
    let until = Instant::now() + Duration::from_secs(15);
    while drafts(&root) < 2 && Instant::now() < until {
        std::thread::sleep(Duration::from_millis(10));
    }
    let observed = drafts(&root);
    let unpublished = !root.join(DATABASE).exists();
    drop(gate);
    for mut child in children {
        assert!(child.wait().unwrap().success());
    }
    assert_eq!(observed, 2);
    assert!(unpublished);
    assert_eq!(drafts(&root), 0);
    let db = Ledger::open(&root).unwrap();
    for key in ["a", "b", "seed"] {
        assert_eq!(db.identity(key).unwrap(), Some(Identity::Committed));
    }
    drop(db);
    fs::remove_dir_all(root).unwrap();
}

fn replace_with_copy(path: &Path, original: &Path) {
    fs::rename(path, original).unwrap();
    fs::copy(original, path).unwrap();
    #[cfg(windows)]
    {
        use std::os::windows::fs::{FileTimesExt, OpenOptionsExt};
        use windows_sys::Win32::Storage::FileSystem::FILE_WRITE_ATTRIBUTES;
        // Make the old metadata-only check pass deterministically. The
        // original still exists and the copy must have a different file ID.
        let meta = original.metadata().unwrap();
        let times = fs::FileTimes::new()
            .set_created(meta.created().unwrap())
            .set_modified(meta.modified().unwrap());
        fs::OpenOptions::new()
            .access_mode(FILE_WRITE_ATTRIBUTES)
            .open(path)
            .unwrap()
            .set_times(times)
            .unwrap();
        let before = inspect(original, false).unwrap().unwrap();
        let after = inspect(path, false).unwrap().unwrap();
        assert_eq!(before.stamp, after.stamp);
        assert_ne!(before.id.native, after.id.native);
    }
}

#[test]
fn replaced_existing_authority_is_rejected() {
    let root = tests::root("existing-swap");
    let path = root.join(DATABASE);
    drop(Ledger::open(&root).unwrap());
    let seen = prepare(&root);
    assert!(seen.as_ref().unwrap().existing.is_some());
    replace_with_copy(&path, &root.join("first"));
    let error = Ledger::open_prepared(&root, &seen).err().unwrap();
    assert!(error.to_string().contains("integration database replaced"));
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn existing_authority_accepts_in_place_commits() {
    let root = tests::root("existing-commit");
    let db = Ledger::open(&root).unwrap();
    let seen = prepare(&root);
    assert!(seen.as_ref().unwrap().existing.is_some());
    db.commit("written-after-prepare").unwrap();
    drop(db);
    let db = Ledger::open_prepared(&root, &seen).unwrap();
    assert_eq!(
        db.identity("written-after-prepare").unwrap(),
        Some(Identity::Committed)
    );
    drop(db);
    fs::remove_dir_all(root).unwrap();
}

#[cfg(windows)]
#[test]
fn copied_draft_and_legacy_source_are_not_published_or_unlinked() {
    for replace_draft in [true, false] {
        let root = tests::root("duplicate-stamp");
        let legacy = root.join(LEGACY);
        fs::write(&legacy, br#"{"committed":["original"]}"#).unwrap();
        let seen = prepare(&root);
        let draft = &seen.as_ref().unwrap().draft.as_ref().unwrap().path;
        let path = if replace_draft { draft } else { &legacy }.to_path_buf();
        let original = root.join("preserved");
        replace_with_copy(&path, &original);
        assert!(Ledger::open_prepared(&root, &seen).is_err());
        drop(seen);
        assert!(!root.join(DATABASE).exists());
        assert_eq!(fs::read(&original).unwrap(), fs::read(path).unwrap());
        fs::remove_dir_all(root).unwrap();
    }
}

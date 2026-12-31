use super::*;

fn fixture(ids: &[&str]) -> PathBuf {
    let root = temp_root("import");
    fs::create_dir_all(&root).unwrap();
    write_legacy(&root, ids);
    root
}

fn write_legacy(root: &Path, ids: &[&str]) {
    let now = Utc::now().to_rfc3339();
    let mut entries = serde_json::Map::new();
    for id in ids {
        entries.insert(
            id.to_string(),
            json!({
                "cutexSessionId": "session-1", "requestId": id,
                "bodySha256": canonical_request_sha256(&json!({"requestId":id})).unwrap(),
                "processInstanceId":"legacy", "createdAt":now, "updatedAt":now,
                "state":"completed", "response":{"status":200,"reason":"OK","body":{"id":id}}
            }),
        );
    }
    fs::write(
        root.join(LEGACY_JSON_FILE),
        json!({"entries":entries}).to_string(),
    )
    .unwrap();
}

fn open(root: &Path) -> RequestIdempotencyRepository {
    RequestIdempotencyRepository::open(root, "new".into()).unwrap()
}

#[test]
fn preparation_allows_a_peer_writer_and_does_not_overwrite_a_live_claim() {
    let root = fixture(&["live", "other"]);
    let path = root.join(IDEMPOTENCY_DB_FILE);
    LEGACY_PREPARED.set(Some(Box::new(move || {
        let peer = Connection::open(path).unwrap();
        peer.busy_timeout(Duration::ZERO).unwrap();
        peer.execute_batch("BEGIN IMMEDIATE").unwrap();
        peer.execute(
            "INSERT INTO requests(cutex_session_id,request_id,body_sha256,state,process_instance_id,created_at,updated_at)
             VALUES('session-1','live','native','forwarded','peer',?1,?1)",
            [now_ms()],
        ).unwrap();
        peer.execute_batch("COMMIT").unwrap();
    })));
    let repo = open(&root);
    assert_eq!(
        rows(&repo),
        [row("live", STATE_FORWARDED), row("other", STATE_COMPLETED)]
    );
    assert_eq!(begin(&repo, "live"), BeginRequest::Conflict);
    drop(repo);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn concurrent_importers_publish_once_and_reject_a_stale_generation() {
    let root = fixture(&["once"]);
    // Both openers have parsed before either tries to become the writer.
    let db = open_connection(&root.join(IDEMPOTENCY_DB_FILE)).unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        for _ in 0..2 {
            let tx = tx.clone();
            let root = &root;
            scope.spawn(move || {
                LEGACY_PREPARED.set(Some(Box::new(move || {
                    let (go, wait) = std::sync::mpsc::channel();
                    tx.send(go).unwrap();
                    wait.recv_timeout(Duration::from_secs(30)).unwrap();
                })));
                assert_eq!(open(root).record_count(), 1);
            });
        }
        drop(tx);
        let first = rx.recv_timeout(Duration::from_secs(30)).unwrap();
        let second = rx.recv_timeout(Duration::from_secs(30)).unwrap();
        first.send(()).unwrap();
        second.send(()).unwrap();
    });
    assert_eq!(legacy_head(&db).unwrap().0, 1);
    assert_eq!(
        fs::read_dir(&root)
            .unwrap()
            .flatten()
            .filter(|e| e.path().extension().is_some_and(|x| x == "bak"))
            .count(),
        1
    );
    db.execute("DELETE FROM requests", []).unwrap();
    let bytes = fs::read(root.join(format!("{LEGACY_JSON_FILE}.bak"))).unwrap();
    let prepared = prepare_legacy(&bytes, &RetentionPolicy::default(), now_ms()).unwrap();
    let mut peer = open_connection(&root.join(IDEMPOTENCY_DB_FILE)).unwrap();
    assert!(matches!(
        commit_legacy(&mut peer, 0, "stale", &prepared).unwrap(),
        LegacyAttempt::Stale
    ));
    assert_eq!(open(&root).record_count(), 0);
    drop((db, peer));
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn replacing_the_source_before_or_after_commit_never_archives_the_wrong_file() {
    let root = fixture(&["old"]);
    let before = root.clone();
    LEGACY_PREPARED.set(Some(Box::new(move || {
        fs::rename(before.join(LEGACY_JSON_FILE), before.join("old")).unwrap();
        write_legacy(&before, &["two"]);
    })));
    let after = root.clone();
    LEGACY_COMMITTED.set(Some(Box::new(move || {
        fs::rename(after.join(LEGACY_JSON_FILE), after.join("two")).unwrap();
        write_legacy(&after, &["new"]);
    })));
    let repo = open(&root);
    assert_eq!(
        rows(&repo),
        [row("new", STATE_COMPLETED), row("two", STATE_COMPLETED)]
    );
    assert_eq!(repo.with_connection(|db| legacy_head(db)).unwrap().0, 2);
    let archived = fs::read_to_string(root.join(format!("{LEGACY_JSON_FILE}.bak"))).unwrap();
    assert!(archived.contains("\"new\""));
    drop(repo);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn damaged_json_is_preserved_without_clobbering_the_old_backup() {
    let root = fixture(&["ignored"]);
    let backup = root.join(format!("{LEGACY_JSON_FILE}.bak"));
    fs::write(&backup, b"older").unwrap();
    fs::write(root.join(LEGACY_JSON_FILE), b"{broken").unwrap();
    assert_eq!(open(&root).record_count(), 0);
    assert_eq!(fs::read(&backup).unwrap(), b"older");
    assert!(!root.join(LEGACY_JSON_FILE).exists());
    let archived = fs::read_dir(&root)
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .find(|p| p != &backup && p.extension().is_some_and(|x| x == "bak"))
        .unwrap();
    assert_eq!(fs::read(archived).unwrap(), b"{broken");
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn sql_abort_keeps_the_original_and_rolls_back_the_receipt_and_all_rows() {
    let root = fixture(&["a", "z"]);
    let db = open_connection(&root.join(IDEMPOTENCY_DB_FILE)).unwrap();
    db.execute_batch(
        "CREATE TRIGGER stop_legacy BEFORE INSERT ON requests WHEN NEW.request_id='z'
                      BEGIN SELECT RAISE(ABORT,'migration interrupted'); END;",
    )
    .unwrap();
    assert!(RequestIdempotencyRepository::open(&root, "new".into()).is_err());
    assert!(root.join(LEGACY_JSON_FILE).exists());
    assert_eq!(legacy_head(&db).unwrap(), (0, None));
    assert_eq!(
        db.query_row("SELECT COUNT(*) FROM requests", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        0
    );
    db.execute_batch("DROP TRIGGER stop_legacy").unwrap();
    drop(db);
    assert_eq!(open(&root).record_count(), 2);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn crash_between_commit_and_backup_does_not_resurrect_a_released_row() {
    const CHILD: &str = "CUTEX_TEST_LEGACY_IMPORT_CRASH";
    if let Some(root) = crate::config::env::var_os(CHILD) {
        LEGACY_COMMITTED.set(Some(Box::new(|| std::process::exit(76))));
        let _ = open(Path::new(&root));
        panic!("missing commit");
    }
    let root = fixture(&["done", "release"]);
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "management::v2::request_idempotency::tests::legacy::crash_between_commit_and_backup_does_not_resurrect_a_released_row"])
        .env_remove(crate::config::env::current_name(CHILD).as_ref())
        .env(CHILD, &root).status().unwrap();
    assert_eq!(status.code(), Some(76));
    assert!(root.join(LEGACY_JSON_FILE).exists());
    // A reader using only the predecessor schema can still find and release rows.
    let db = Connection::open(root.join(IDEMPOTENCY_DB_FILE)).unwrap();
    assert_eq!(
        db.execute("DELETE FROM requests WHERE request_id='release'", [])
            .unwrap(),
        1
    );
    let receipt = legacy_head(&db).unwrap();
    let repo = open(&root);
    assert_eq!(legacy_head(&db).unwrap(), receipt);
    assert_eq!(rows(&repo), [row("done", STATE_COMPLETED)]);
    assert!(matches!(begin(&repo, "done"), BeginRequest::Completed(r) if r.body["id"] == "done"));
    assert!(root.join(format!("{LEGACY_JSON_FILE}.bak")).exists());
    drop((repo, db));
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn backup_retry_survives_busy_without_admitting_a_stale_plan() {
    let root = fixture(&["old"]);
    // Publish one complete replacement. A missing source is a valid no-import
    // case, and a truncated file exercises damaged JSON recovery instead.
    let staged = root.join("staged");
    fs::create_dir(&staged).unwrap();
    write_legacy(&staged, &["new"]);
    let path = root.clone();
    let (tx, rx) = std::sync::mpsc::channel();
    let (reloaded, wait_for_reload) = std::sync::mpsc::channel();
    LEGACY_PREPARED.set(Some(Box::new(move || {
        let db = Connection::open(path.join(IDEMPOTENCY_DB_FILE)).unwrap();
        db.execute_batch("BEGIN IMMEDIATE").unwrap();
        // Keep the writer until the importer has discarded the old plan.
        LEGACY_PREPARED.set(Some(Box::new(move || reloaded.send(()).unwrap())));
        tx.send(db).unwrap();
    })));
    std::thread::scope(|scope| {
        let path = root.clone();
        scope.spawn(move || {
            let peer = rx.recv_timeout(Duration::from_secs(30)).unwrap();
            std::thread::sleep(Duration::from_millis(50));
            crate::config::atomic::replace_file_atomic(
                &staged.join(LEGACY_JSON_FILE),
                &path.join(LEGACY_JSON_FILE),
            ).unwrap();
            wait_for_reload.recv_timeout(BUSY_TIMEOUT).expect("reload the replaced source while busy");
            peer.execute_batch("ROLLBACK").unwrap();
        });
        let repo = open(&root);
        assert_eq!(rows(&repo), [row("new", STATE_COMPLETED)]);
        let timeout = repo
            .with_connection(|db| {
                Ok(db.pragma_query_value(None, "busy_timeout", |r| r.get::<_, i64>(0))?)
            })
            .unwrap();
        assert_eq!(timeout, BUSY_TIMEOUT.as_millis() as i64);
    });
    fs::remove_dir_all(root).unwrap();
}

use super::*;
use crate::session::model::{CutexSessionRecord, CutexSessionStore};
use crate::session::store::{
    prepare_session_pass, save_cutex_session_store_to_path, session_database_path,
};
use std::sync::Arc;

#[test]
fn snapshots_time_commit_and_early_rollback_without_reserving_the_writer() {
    const CHILD: &str = "CUTEX_TEST_DEFERRED_SNAPSHOT_CHILD";
    if crate::config::env::var_os(CHILD).is_none() {
        let root = std::env::temp_dir().join(format!("snapshot-trace-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&root).unwrap();
        std::fs::File::create_new(root.join(crate::config::paths::PRIVATE_HOME_MARKER)).unwrap();
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "management::v2::hot_store::tests::deferred::snapshots_time_commit_and_early_rollback_without_reserving_the_writer"])
            .env_remove(crate::config::env::current_name(CHILD).as_ref())
            .env(CHILD, "1")
            .env("HOME", &root)
            .env_remove("TETHYS_UNE_TEST_PRIVATE_HOME").env("CUTEX_TEST_PRIVATE_HOME", &root)
            .env_remove("TETHYS_UNE_TEST_LOCK_TRACE_DIR").env("CUTEX_TEST_LOCK_TRACE_DIR", &root)
            .env_remove("TETHYS_UNE_TEST_LOCK_TRACE_PID").env_remove("CUTEX_TEST_LOCK_TRACE_PID")
            .spawn().unwrap();
        let path = root.join(format!("{}.jsonl", child.id()));
        assert!(child.wait().unwrap().success());
        let trace = std::fs::read_to_string(path).unwrap();
        std::fs::remove_dir_all(root).unwrap();
        print!("{trace}");
        let events: Vec<serde_json::Value> = trace
            .lines()
            .map(|s| serde_json::from_str(s).unwrap())
            .collect();
        for (lock, file) in [
            ("hot_store_deferred", "hot_store.rs"),
            ("session_pass_deferred", "sqlite.rs"),
        ] {
            let rows: Vec<_> = events.iter().filter(|r| r["lock"] == lock).collect();
            assert_eq!(rows.len(), 4, "{lock}");
            for row in rows {
                assert_eq!(row["mode"], "transaction");
                assert!(row["file"].as_str().unwrap().ends_with(file));
                assert!(row["holdNs"].is_u64() && row["waitNs"].is_u64());
            }
        }
        let end = events.last().unwrap();
        assert_eq!(end["acquired"], end["released"]);
        assert_eq!(end["dropped"], 0);
        return;
    }

    let root = PathBuf::from(crate::config::env::var_os("CUTEX_TEST_LOCK_TRACE_DIR").unwrap());
    let path = root.join("sessions.json");
    let id = "cutex.test";
    let mut sessions = CutexSessionStore::default();
    sessions.sessions.insert(
        id.into(),
        CutexSessionRecord::new(
            id.into(),
            Some("native".into()),
            "host".into(),
            "/work".into(),
            None,
        )
        .unwrap(),
    );
    save_cutex_session_store_to_path(&path, &sessions).unwrap();
    let read = prepare_session_pass(&path).unwrap();
    let session_writer = Connection::open(session_database_path(&path)).unwrap();
    session_writer.busy_timeout(Duration::ZERO).unwrap();

    let hot = root.join(DATABASE_FILE);
    commit(
        &hot,
        "fixture",
        0,
        vec![RowChange::Put {
            collection: "test".into(),
            key: "id".into(),
            value: b"1".to_vec(),
        }],
    )
    .unwrap();
    let writer = connection(&hot).unwrap();
    writer.busy_timeout(Duration::ZERO).unwrap();
    let mut reader = read_connection(&hot).unwrap();
    let mut empty = Connection::open_in_memory().unwrap();
    crate::platform::lock_accounting::runtime::start().unwrap();

    // A failed BEGIN is not a hold. Missing schema and unverified state roll back.
    empty.execute_batch("BEGIN").unwrap();
    assert!(optional_snapshot_on::<()>(&mut empty, "fixture", |_, _| unreachable!()).is_err());
    empty.execute_batch("ROLLBACK").unwrap();
    assert!(
        optional_snapshot_on::<()>(&mut empty, "fixture", |_, _| unreachable!())
            .unwrap()
            .is_none()
    );
    assert!(empty.is_autocommit());
    let seen = optional_snapshot_on(&mut reader, "fixture", |db, generation| {
        writer.execute(
            "UPDATE hot_store_meta SET generation=2 WHERE store='fixture'",
            [],
        )?;
        Ok((generation, meta(db, "fixture")?))
    })
    .unwrap();
    assert_eq!(seen, Some((Some(1), Some((1, true)))));
    assert!(optional_snapshot_on::<()>(&mut reader, "fixture", |_, g| {
        assert_eq!(g, Some(2));
        anyhow::bail!("callback failed")
    })
    .is_err());
    assert!(reader.is_autocommit());
    writer
        .execute(
            "UPDATE hot_store_meta SET verified=0 WHERE store='fixture'",
            [],
        )
        .unwrap();
    assert!(
        optional_snapshot_on::<()>(&mut reader, "fixture", |_, _| unreachable!())
            .unwrap()
            .is_none()
    );
    assert!(reader.is_autocommit());

    // Committed row and missing row, then early returns for cache hit and drift.
    session_writer.execute_batch("BEGIN IMMEDIATE").unwrap();
    let first = read(id).unwrap().unwrap();
    assert!(read("absent").unwrap().is_none());
    assert!(Arc::ptr_eq(&first, &read(id).unwrap().unwrap()));
    session_writer
        .execute_batch("UPDATE meta SET value=value+1 WHERE key='store_revision'; COMMIT")
        .unwrap();
    assert!(read(id).unwrap().is_none());

    let pid = std::process::id();
    std::fs::File::create_new(root.join(format!("stop-{pid}"))).unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    loop {
        let trace = std::fs::read_to_string(root.join(format!("{pid}.jsonl"))).unwrap();
        if trace.ends_with('\n') && trace.contains(r#""event":"end""#) {
            break;
        }
        assert!(std::time::Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(5));
    }
}

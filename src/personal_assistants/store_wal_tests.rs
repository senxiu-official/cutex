use super::*;
use crate::test_support::test_runs_in_private_home;
use std::sync::atomic::{AtomicUsize, Ordering};

pub(super) static INSTALLS: AtomicUsize = AtomicUsize::new(0);

#[test]
fn zero_wait_admission_survives_connection_churn() {
    if test_runs_in_private_home(
        "personal_assistants::store::wal_tests::zero_wait_admission_survives_connection_churn",
    ) {
        return;
    }
    let daemon = Store::keep_daemon_wal_open();
    assert!(!Store::present().unwrap());
    let store = Store::open_default().unwrap();
    let wal = store.root.join(format!("{DB}-wal"));
    assert!(wal.exists(), "first use must retain the WAL");

    // Rendezvous between batches to keep short-lived writers and the real
    // no-wait scheduler/start fence overlapping even on slow filesystems.
    let (start, batches) = std::sync::mpsc::sync_channel::<i32>(0);
    let writer = std::thread::spawn(move || {
        for batch in batches {
            for i in 0..20 {
                let mut conn = Store::open_default().unwrap().connection().unwrap();
                let tx = conn
                    .transaction_with_behavior(TransactionBehavior::Immediate)
                    .unwrap();
                tx.execute(
                    "INSERT OR REPLACE INTO pa_owner_settings(singleton,body) VALUES(1,?1)",
                    [(batch * 20 + i).to_string()],
                )
                .unwrap();
                tx.commit().unwrap();
            }
        }
    });
    let mut errors = Vec::new();
    for batch in 0..10 {
        start.send(batch).unwrap();
        for _ in 0..100 {
            match crate::personal_assistants::lifecycle::holds_session("cutex.unbound") {
                Ok(false) => {}
                Ok(true) => panic!("unbound session held"),
                Err(error) => errors.push(format!("{error:#}")),
            }
        }
    }
    drop(start);
    writer.join().unwrap();
    assert!(
        errors.is_empty(),
        "{} of 1000 failed: {:?}",
        errors.len(),
        errors.first()
    );
    assert_eq!(INSTALLS.load(Ordering::Relaxed), 1);
    let conn = store.connection().unwrap();
    let busy: i64 = conn
        .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| r.get(0))
        .unwrap();
    assert_eq!(busy, 0, "the keeper must not pin a snapshot");
    drop(conn);
    assert!(wal.exists());
    drop(daemon);
    assert!(!wal.exists(), "shutdown must close the last connection");

    let restarted = Store::keep_daemon_wal_open();
    assert!(
        wal.exists(),
        "warm an existing database before the first reader"
    );
    assert_eq!(INSTALLS.load(Ordering::Relaxed), 1);
    drop(restarted);
    assert!(!wal.exists());
}

#[test]
fn schema_is_shared_only_after_success_and_for_the_same_database() {
    if test_runs_in_private_home(
        "personal_assistants::store::wal_tests::schema_is_shared_only_after_success_and_for_the_same_database",
    ) {
        return;
    }
    let openers: Vec<_> = (0..8)
        .map(|_| std::thread::spawn(Store::open_default))
        .collect();
    for opener in openers {
        opener.join().unwrap().unwrap();
    }
    assert_eq!(INSTALLS.load(Ordering::Relaxed), 1);
    let store = Store::open_default().unwrap();
    store
        .connection()
        .unwrap()
        .pragma_update(None, "user_version", 5)
        .unwrap();
    assert!(Store::open_default().is_err());
    store
        .connection()
        .unwrap()
        .pragma_update(None, "user_version", 4)
        .unwrap();
    Store::open_default().unwrap();
    assert_eq!(INSTALLS.load(Ordering::Relaxed), 3);

    let path = store.root.join(DB);
    std::fs::rename(&path, store.root.join("previous.sqlite3")).unwrap();
    let fresh = Store::open_default().unwrap();
    assert!(fresh
        .connection()
        .unwrap()
        .table_exists(None, "pa_assistants")
        .unwrap());
    assert_eq!(INSTALLS.load(Ordering::Relaxed), 4);
}

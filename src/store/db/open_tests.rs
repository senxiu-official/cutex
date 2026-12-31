use super::*;
use crate::management::v2::hot_store::{self, bus_changes, RowChange};
use crate::store::domain::MEMBER_REQUESTS;
use std::sync::mpsc::{channel, Receiver, Sender};
use std::thread;

// Only the selected cold opener changes its SQLite busy callback. A signal
// means SQLite has actually tried to write store_instance and found it busy.
struct Gate {
    busy: Sender<()>,
    retry: Receiver<bool>,
}

thread_local! {
    static GATE: std::cell::RefCell<Option<Gate>> = const { std::cell::RefCell::new(None) };
}

pub(super) fn watch_instance_insert(db: &mut Connection) -> rusqlite::Result<bool> {
    let controlled = GATE.with(|gate| gate.borrow().is_some());
    if controlled {
        db.busy_handler(Some(|_| {
            GATE.with(|gate| {
                let Some(gate) = gate.borrow_mut().take() else { return false };
                gate.busy.send(()).is_ok()
                    && gate.retry.recv_timeout(Duration::from_secs(15)).unwrap_or(false)
            })
        }))?;
    }
    Ok(controlled)
}

fn blocked_open(path: &Path) -> (Sender<bool>, thread::JoinHandle<anyhow::Result<Arc<StoreDb>>>) {
    let (busy, started) = channel();
    let (resume, retry) = channel();
    let path = path.to_owned();
    let opener = thread::spawn(move || {
        GATE.with(|slot| *slot.borrow_mut() = Some(Gate { busy, retry }));
        StoreDb::open_at(&MEMBER_REQUESTS, &path)
    });
    started.recv_timeout(Duration::from_secs(10)).expect("instance insert did not encounter BUSY");
    (resume, opener)
}

fn bus_version(version: u8) -> Vec<RowChange> {
    vec![RowChange::Put {
        collection: "state".into(),
        key: "version".into(),
        value: serde_json::to_vec(&version).unwrap(),
    }]
}

#[test]
fn blocked_cold_open_does_not_stall_other_stores_or_bus_commit() -> anyhow::Result<()> {
    let root = std::env::temp_dir().join(format!("store-independent-{}", uuid::Uuid::new_v4()));
    let path = root.join("requests.sqlite3");
    drop(StoreDb::open_at(&MEMBER_REQUESTS, &path)?);
    let bus = root.join(hot_store::DATABASE_FILE);
    let live = bus_changes::open(&bus)?;
    assert_eq!(hot_store::commit(&bus, "agent_bus", 0, bus_version(2))?, 1);

    let mut peer = Connection::open(&path)?;
    let reservation = peer.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let (resume, opener) = blocked_open(&path);
    let (done, events) = channel();
    let mut completed = Vec::new();
    thread::scope(|scope| {
        scope.spawn(|| {
            let warm = bus_changes::open(&bus).unwrap();
            assert!(Arc::ptr_eq(&live, &warm));
            done.send("warm").unwrap();
        });
        scope.spawn(|| {
            let generation = bus_changes::commit(&bus, "agent_bus", 1, bus_version(3)).unwrap();
            assert_eq!(generation, 2);
            done.send("commit").unwrap();
        });
        scope.spawn(|| {
            let _db = StoreDb::open_at(&tests::TEST_DOMAIN, &root.join("other.sqlite3")).unwrap();
            done.send("cold").unwrap();
        });
        for _ in 0..3 {
            let Ok(event) = events.recv_timeout(Duration::from_secs(3)) else { break };
            completed.push(event);
        }
        // Always release SQLite and join the workers before reporting a failure.
        reservation.rollback().unwrap();
        resume.send(true).unwrap();
    });
    let opened = opener.join().unwrap()?;
    assert_eq!(hot_store::generation(&bus, "agent_bus")?, Some(2));
    drop((opened, live, peer));
    std::fs::remove_dir_all(root)?;
    completed.sort_unstable();
    assert_eq!(completed, ["cold", "commit", "warm"], "completed before releasing database A");
    Ok(())
}

#[test]
fn same_path_shares_one_writer_checks_domain_and_releases_weak_slot() -> anyhow::Result<()> {
    let root = std::env::temp_dir().join(format!("store-shared-{}", uuid::Uuid::new_v4()));
    let path = root.join("requests.sqlite3");
    let barrier = std::sync::Barrier::new(8);
    let handles = thread::scope(|scope| {
        let workers: Vec<_> = (0..8).map(|_| scope.spawn(|| {
            barrier.wait();
            StoreDb::open_at(&MEMBER_REQUESTS, &path).unwrap()
        })).collect();
        workers.into_iter().map(|worker| worker.join().unwrap()).collect::<Vec<_>>()
    });
    let db = &handles[0];
    assert!(handles.iter().all(|other| Arc::ptr_eq(db, other)));
    let mismatch = StoreDb::open_at(&tests::TEST_DOMAIN, &path).err().expect("domain mismatch");
    assert!(mismatch.to_string().contains("already open as domain member-requests"));
    assert!(Arc::ptr_eq(db, &StoreDb::open_at(&MEMBER_REQUESTS, &path)?));
    let instance = db.instance_id().to_owned();
    let weak_db = Arc::downgrade(db);
    let weak_slot = Arc::downgrade(&db._slot);
    drop(handles);
    assert!(weak_db.upgrade().is_none());
    assert!(weak_slot.upgrade().is_none());

    let reopened = StoreDb::open_at(&MEMBER_REQUESTS, &path)?;
    assert_eq!(reopened.instance_id(), instance);
    drop(reopened);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn failed_cold_open_wakes_same_path_waiter_without_publishing_a_writer() -> anyhow::Result<()> {
    let root = std::env::temp_dir().join(format!("store-retry-{}", uuid::Uuid::new_v4()));
    let path = root.join("requests.sqlite3");
    let instance = StoreDb::open_at(&MEMBER_REQUESTS, &path)?.instance_id().to_owned();
    let mut peer = Connection::open(&path)?;
    let reservation = peer.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let (resume, opener) = blocked_open(&path);
    let slot = open_slot(&path);
    assert!(matches!(slot.try_lock(), Err(std::sync::TryLockError::WouldBlock)));
    let other = path.clone();
    let waiter = thread::spawn(move || StoreDb::open_at(&MEMBER_REQUESTS, &other));

    // One reference here, one on the busy opener, and one on the waiter.
    // Observe the waiter on the same slot before forcing the first failure.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while Arc::strong_count(&slot) < 3 {
        assert!(std::time::Instant::now() < deadline, "waiter did not join the path slot");
        thread::yield_now();
    }
    reservation.rollback()?;
    resume.send(false).unwrap();
    let error = opener.join().unwrap().err().expect("forced BUSY must fail the opener");
    assert_eq!(error.downcast_ref::<rusqlite::Error>().and_then(|e| e.sqlite_error_code()),
        Some(rusqlite::ErrorCode::DatabaseBusy));
    let reopened = waiter.join().unwrap()?;
    assert!(Arc::ptr_eq(&slot, &reopened._slot));
    assert_eq!(reopened.instance_id(), instance);
    assert!(Arc::ptr_eq(&reopened, &StoreDb::open_at(&MEMBER_REQUESTS, &path)?));
    reopened.write(|_| Ok(()))?;
    drop((reopened, slot, peer));
    std::fs::remove_dir_all(root)?;
    Ok(())
}

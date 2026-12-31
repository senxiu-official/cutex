//! Isolated regression/benchmark fixtures; never use a live store.
use super::*;
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

struct LeaseWriter {
    db: rusqlite::Connection,
    baseline: std::cell::OnceCell<AskState>,
}

thread_local! {
    static LEASE_WRITER: std::cell::RefCell<Option<std::rc::Rc<LeaseWriter>>> = const { std::cell::RefCell::new(None) };
    static BEFORE_REFRESH: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
    static BEFORE_RETRY: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
    static BEFORE_LOCK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
    static AFTER_FILE_TURN: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
    static BEFORE_CONTROL_FALLBACK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
}

// A second connection can take the management WAL after the initial
// probe and the final eligibility check, before owner synchronization.
pub(super) fn before_lease_sync(before: &AskState, draft: &AskState) {
    if before.leases == draft.leases && before.next_step_leases == draft.next_step_leases {
        return;
    }
    if let Some(writer) = LEASE_WRITER.with(|slot| slot.take()) {
        assert!(admission_metrics::under_authority());
        // Rendering registers its artifact in a separate commit. Compare
        // against the exact state from which this reservation was drafted.
        assert!(!before.artifacts.is_empty());
        writer.baseline.set(before.clone()).unwrap();
        writer.db.execute_batch("BEGIN IMMEDIATE").unwrap();
    }
}

impl AskStore {
    pub(in crate::asks) fn with_late_lease_writer<T>(
        &self, owner: bool, run: impl FnOnce() -> anyhow::Result<T>,
    ) -> T {
        let owner_db = rusqlite::Connection::open(self.queue_root.join("owner-input.sqlite3")).unwrap();
        let revision = || owner_db.query_row(
            "SELECT coalesce(sum(revision),0) FROM owner_sessions", [], |row| row.get::<_, i64>(0),
        ).unwrap();
        let prior = revision();
        let path = if owner { self.queue_root.join("owner-input.sqlite3") } else { self.database_path() };
        let db = rusqlite::Connection::open(path).unwrap();
        db.busy_timeout(Duration::ZERO).unwrap();
        let writer = std::rc::Rc::new(LeaseWriter { db, baseline: Default::default() });
        assert!(LEASE_WRITER.with(|slot| slot.replace(Some(writer.clone()))).is_none());
        let result = run();
        assert!(LEASE_WRITER.with(|slot| slot.take()).is_none(), "lease draft not reached");
        assert!(!writer.db.is_autocommit());
        assert!(result.is_ok(), "late lease writer must defer before owner sync: {:?}", result.as_ref().err());
        assert_control_fence_released();
        fs2::FileExt::try_lock_shared(&self.lock_file().unwrap()).unwrap();
        assert_eq!(revision(), prior, "discarded reservation advanced owner order");
        writer.db.execute_batch("ROLLBACK").unwrap();
        self.clear_test_snapshot();
        let current = self.shared().unwrap();
        let baseline = writer.baseline.get().unwrap();
        assert_eq!(current.revision, baseline.revision, "discarded draft advanced AskStore");
        assert!(persisted_state_equal(baseline, &current).unwrap(), "discarded draft changed persisted state");
        result.unwrap()
    }
}

pub(super) fn before_writer_lock() {
    let action = BEFORE_LOCK.with(|hook| hook.borrow_mut().take());
    if let Some(action) = action { action(); }
}

pub(super) fn on_writer_lock(action: impl FnOnce() + 'static) {
    BEFORE_LOCK.with(|slot| assert!(slot.replace(Some(Box::new(action))).is_none()));
}

pub(super) fn before_writer_retry() {
    let action = BEFORE_RETRY.with(|hook| hook.borrow_mut().take());
    if let Some(action) = action { action(); }
}

pub(super) fn after_control_file_turn() {
    let action = AFTER_FILE_TURN.with(|slot| slot.take());
    if let Some(action) = action { action(); }
}

// Called by the bounded control path after preparation and before its
// retained writer acquisition. The preceding attempt has released its locks.
#[allow(dead_code)] // The counterexamples also compile on the pre-fix base.
pub(super) fn before_control_fallback() {
    let action = BEFORE_CONTROL_FALLBACK.with(|hook| hook.borrow_mut().take());
    if let Some(action) = action {
        action();
    }
}

#[test]
fn bus_writer_does_not_pin_ask_lock_or_run_a_deferred_callback() {
    use std::sync::mpsc;
    let (store, dir) = tests::temp_store("ordinary-busy");
    store.with_state(|s| s.next_seq = 9).unwrap();
    let mut db = rusqlite::Connection::open(store.database_path()).unwrap();
    let busy = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate).unwrap();
    assert_eq!(store.try_with_state(|_| -> () { panic!("try ran while SQLite was busy") }).unwrap(), None::<()>);
    let (ready, waiting) = mpsc::channel();
    let (go, resume) = mpsc::channel();
    let writer = store.clone();
    let worker = std::thread::spawn(move || {
        BEFORE_RETRY.with(|hook| *hook.borrow_mut() = Some(Box::new(move || {
            ready.send(()).unwrap();
            resume.recv_timeout(Duration::from_secs(10)).unwrap();
        })));
        writer.with_state(|s| {
            assert_eq!(s.next_seq, 10, "must revalidate the pre-lock snapshot");
            // The callback itself cannot run inside a hot-store write
            // transaction. Other domains share the same WAL.
            let mut other = rusqlite::Connection::open(writer.database_path()).unwrap();
            other.busy_timeout(Duration::ZERO).unwrap();
            other.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate).unwrap().rollback().unwrap();
            s.next_seq += 1;
        }).unwrap();
    });
    waiting.recv_timeout(Duration::from_secs(10)).unwrap();
    fs2::FileExt::try_lock_exclusive(&store.lock_file().unwrap()).unwrap();
    assert_eq!(store.shared().unwrap().next_seq, 9);
    busy.rollback().unwrap();
    drop(db);
    store.with_state(|s| s.next_seq = 10).unwrap();
    go.send(()).unwrap();
    worker.join().unwrap();
    assert_eq!(store.shared().unwrap().next_seq, 11);
    std::fs::remove_dir_all(dir).unwrap();
}

// Put a Bus writer in the gap between ordinary writer preparation and
// acquisition. Only release the Bus writer after verifying a third party
// can acquire the AskStore lock during the SQLite retry.
fn with_busy_bus(store: &AskStore, backlog: Duration, run: impl FnOnce()) {
    observe_busy_bus(store, backlog, false, run);
}

fn observe_busy_bus(store: &AskStore, backlog: Duration, assert_authority: bool, run: impl FnOnce()) {
    use std::sync::mpsc;
    let (start, launch) = mpsc::channel();
    let (ready, acquired) = mpsc::channel();
    let (retry, waiting) = mpsc::channel();
    let peer = store.clone();
    let worker = std::thread::spawn(move || {
        let mut db = rusqlite::Connection::open(peer.database_path()).unwrap();
        launch.recv_timeout(Duration::from_secs(10)).unwrap();
        let file = peer.lock_file().unwrap();
        fs2::FileExt::lock_exclusive(&file).unwrap();
        ready.send(()).unwrap();
        if !backlog.is_zero() { std::thread::sleep(backlog); }
        let busy = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate).unwrap();
        drop(file);
        waiting.recv_timeout(Duration::from_secs(3)).unwrap();
        fs2::FileExt::try_lock_exclusive(&peer.lock_file().unwrap()).unwrap();
        if assert_authority { assert_control_fence_released(); }
        std::thread::sleep(Duration::from_millis(150));
        busy.rollback().unwrap();
    });
    BEFORE_LOCK.with(|hook| *hook.borrow_mut() = Some(Box::new(move || {
        start.send(()).unwrap();
        acquired.recv_timeout(Duration::from_secs(3)).unwrap();
    })));
    BEFORE_RETRY.with(|hook| *hook.borrow_mut() = Some(Box::new(move || retry.send(()).unwrap())));
    run();
    worker.join().unwrap();
}

#[test]
fn blocking_owner_operations_retry_short_bus_contention_under_authority() {
    use crate::asks::{lineage, pause_admission, project_control as control};
    use crate::asks::routing_policy::{integration, RoutingActor, RoutingContext};
    let _home = crate::profiles::lifecycle::tests::TestHome::new();
    let (store, dir) = tests::temp_store("owner-busy");
    let now = Utc::now();
    let id = store.with_state(|s| s.create_ask(tests::new_ask("busy-stop", "work"), now).unwrap().0.ask_id).unwrap();
    let mut pauses = 0;
    let mut checks = 0;
    let _authority = admission_metrics::authority_scope();
    integration::with_authority(|roster| {
        with_busy_bus(&store, Duration::ZERO, || {
            store.with_state(|state| {
                pauses += 1;
                let context = RoutingContext {
                    project_id: "alpha".into(), authority_epoch: 0, current_director: None,
                    actor: RoutingActor::Owner, operator_may_route: false,
                };
                control::pause(state, &context, &control::PauseRequest {
                    action_id: "owner-busy-pause".into(), expected_epoch: 0, mode: control::Mode::AfterTurn,
                    scope: control::Scope::All, note: None,
                }, &control::Membership {
                    revision: 1, members: [tests::TARGET.into()].into(), excluded: Default::default(),
                }, &integration::local_host_id(), now)
            }).unwrap().unwrap();
        });
        with_busy_bus(&store, Duration::ZERO, || {
            pause_admission::with_state_in(&store, roster, |_, _| checks += 1).unwrap();
        });
        Ok(())
    }).unwrap();
    assert_eq!((pauses, checks), (1, 1));
    with_busy_bus(&store, Duration::ZERO, || {
        lineage::stop(&store, None, &id, lineage::Cascade::None, false, "owner-busy-stop", None, now).unwrap();
    });
    assert!(store.shared().unwrap().asks[&id].execution.is_terminal());
    std::fs::remove_dir_all(dir).unwrap();
}

impl AskStore {
    pub(crate) fn change_during_control_wait(&self, change: impl FnOnce() + 'static) {
        let peer = self.clone();
        BEFORE_LOCK.with(|slot| slot.replace(Some(Box::new(move || {
            let bus = rusqlite::Connection::open(peer.database_path()).unwrap();
            bus.execute_batch("BEGIN IMMEDIATE").unwrap();
            BEFORE_RETRY.with(|slot| slot.replace(Some(Box::new(move || {
                assert_control_fence_released();
                fs2::FileExt::try_lock_exclusive(&peer.lock_file().unwrap()).unwrap();
                bus.execute_batch("ROLLBACK").unwrap();
                change();
            }))));
        }))));
    }
}

fn assert_control_fence_released() {
    use crate::agent_management::AgentManagementStore;
    assert!(!admission_metrics::under_authority());
    assert!(!crate::platform::lock_accounting::thread_holds_file_lock());
    let roster = AgentManagementStore::open_default().unwrap();
    assert!(roster.try_lock_delivery_mutations().unwrap().is_some());
}

#[test]
fn control_stop_releases_authority_for_file_bus_and_owner_and_rechecks_revision() {
    use crate::asks::lineage::{self, Cascade};
    let _home = crate::profiles::lifecycle::tests::TestHome::new();
    let (store, dir) = tests::temp_store("control-waits");
    let now = Utc::now();
    let ask = store.with_state(|s| s.create_ask(tests::new_ask("start", "work"), now).unwrap().0).unwrap();
    store.configure_archive_cutoff(now - chrono::Duration::days(1), true).unwrap();
    let queue = store.queue_repository().unwrap();
    let id = &ask.ask_id;
    let stop = |rev| lineage::stop(&store, None, id, Cascade::None, false, "stop", rev, now);

    for stage in ["file", "bus", "owner"] {
        let peer = store.clone();
        let key = id.clone();
        let rev = store.shared().unwrap().asks[id].revision;
        BEFORE_LOCK.with(|slot| slot.replace(Some(Box::new(move || {
            let file = peer.lock_file().unwrap();
            let bus = rusqlite::Connection::open(peer.database_path()).unwrap();
            let owner = rusqlite::Connection::open(peer.queue_root.join("owner-input.sqlite3")).unwrap();
            match stage {
                "file" => fs2::FileExt::lock_exclusive(&file).unwrap(),
                "bus" => bus.execute_batch("BEGIN IMMEDIATE").unwrap(),
                "owner" => owner.execute_batch("BEGIN IMMEDIATE").unwrap(),
                _ => unreachable!(),
            };
            BEFORE_RETRY.with(|slot| slot.replace(Some(Box::new(move || {
                assert_control_fence_released();
                if stage != "file" {
                    fs2::FileExt::try_lock_exclusive(&peer.lock_file().unwrap()).unwrap();
                }
                if stage == "owner" {
                    bus.busy_timeout(Duration::ZERO).unwrap();
                    bus.execute_batch("BEGIN IMMEDIATE; ROLLBACK").unwrap();
                }
                drop((file, bus, owner));
                let s = peer.shared().unwrap();
                assert!(s.asks[&key].is_open());
                assert!(!s.actions.contains_key("owner\u{1f}stop"));
                peer.with_state(|s| s.asks.get_mut(&key).unwrap().revision += 1).unwrap();
            }))));
        }))));
        assert_eq!(stop(Some(rev)).unwrap_err().code, "revision_conflict", "{stage}");
        assert!(store.shared().unwrap().asks[id].is_open());
        assert!(!store.shared().unwrap().actions.contains_key("owner\u{1f}stop"));
    }
    let mut committed = None;
    observe_busy_bus(&store, Duration::ZERO, true, || committed = Some(stop(None).unwrap()));
    let result = committed.unwrap();
    assert_eq!(result, stop(None).unwrap());
    assert!(!store.shared().unwrap().asks[id].is_open());
    assert_eq!(store.shared().unwrap().actions.values().filter(|record| record.tool == "delegation-control:delegation.stop").count(), 1);
    drop(queue);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn control_draft_pins_hot_writer_without_requiring_an_unrelated_owner_write() {
    let _home = crate::profiles::lifecycle::tests::TestHome::new();
    let (store, dir) = tests::temp_store("control-late");
    store.with_state(|s| s.next_seq = 5).unwrap();
    // A sequence-only Ask edit need not create the owner queue. Initialize
    // the unrelated writer explicitly before taking its independent lock.
    drop(store.queue_repository().unwrap());
    let owner = rusqlite::Connection::open(store.queue_root.join("owner-input.sqlite3")).unwrap();
    owner.execute_batch("BEGIN IMMEDIATE").unwrap();
    let bus = rusqlite::Connection::open(store.database_path()).unwrap();
    bus.busy_timeout(Duration::ZERO).unwrap();
    let plans = std::cell::Cell::new(0);
    store.with_control_authority(&[], |_, writer| writer.plan(|s| {
        plans.set(plans.get() + 1);
        assert_eq!(bus.execute_batch("BEGIN IMMEDIATE").unwrap_err().sqlite_error_code(),
            Some(rusqlite::ErrorCode::DatabaseBusy));
        s.next_seq += 1;
        Ok(json!({}))
    })).unwrap();
    assert_eq!(plans.get(), 1);
    bus.execute_batch("BEGIN IMMEDIATE; ROLLBACK").unwrap();
    assert_eq!(store.shared().unwrap().next_seq, 6);
    drop((owner, bus));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn control_owner_commit_followed_by_hot_failure_never_replans_or_publishes() {
    use crate::asks::lineage::{self, Cascade};
    let _home = crate::profiles::lifecycle::tests::TestHome::new();
    let (store, dir) = tests::temp_store("control-abort");
    let now = Utc::now();
    let id = store.with_state(|s| s.create_ask(tests::new_ask("start", "work"), now).unwrap().0.ask_id).unwrap();
    let db = rusqlite::Connection::open(store.database_path()).unwrap();
    db.execute_batch("CREATE TRIGGER refuse_control BEFORE UPDATE ON hot_store_rows
        WHEN NEW.store='asks' AND NEW.collection='asks'
        BEGIN SELECT RAISE(ABORT, 'refuse hot commit'); END").unwrap();
    let owner = rusqlite::Connection::open(store.queue_root.join("owner-input.sqlite3")).unwrap();
    let revision = || owner.query_row("SELECT revision FROM owner_sessions WHERE session=?1", [tests::TARGET],
        |row| row.get::<_, i64>(0)).unwrap();
    let before = revision();
    BEFORE_RETRY.with(|slot| slot.replace(Some(Box::new(|| panic!("row errors cannot be retried")))));
    let error = lineage::stop(&store, None, &id, Cascade::None, false, "stop", None, now).unwrap_err();
    assert!(BEFORE_RETRY.with(|slot| slot.take()).is_some());
    assert_eq!(error.code, "persistence_unavailable");
    assert!(error.detail.contains("refuse hot commit"), "{}", error.detail);
    assert!(revision() > before, "preserve the owner-first commit order");
    for _ in 0..2 {
        let state = store.shared().unwrap();
        assert!(state.asks[&id].is_open());
        assert!(!state.actions.contains_key("owner\u{1f}stop"));
        store.clear_test_snapshot();
    }
    drop((db, owner));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn control_rebases_small_changes_and_bounds_unverifiable_replacements() {
    let _home = crate::profiles::lifecycle::tests::TestHome::new();
    let (store, dir) = tests::temp_store("control-rebase");
    use crate::management::v2::{admission, hot_store::{self, RowChange}};
    let mut new = tests::new_ask("external", "work");
    let target = format!("cutex.{}", uuid::Uuid::new_v4().simple());
    new.target_cutex_session_id = target.clone();
    let mut ask = store.with_state(|s| {
        let ask = s.create_ask(new, Utc::now()).unwrap().0;
        s.next_seq = 5;
        ask
    }).unwrap();
    admission::take_change(&target);
    let peer = store.clone();
    BEFORE_LOCK.with(|slot| slot.replace(Some(Box::new(move || {
        ask.revision += 1;
        hot_store::commit(&peer.database_path(), "asks", peer.store_generation().unwrap().unwrap(), vec![
            RowChange::Put {collection: "state".into(), key: "next_seq".into(), value: b"6".to_vec()},
            RowChange::Put {collection: "asks".into(), key: ask.ask_id.clone(), value: serde_json::to_vec(&ask).unwrap()},
        ]).unwrap();
    }))));
    BEFORE_RETRY.with(|slot| slot.replace(Some(Box::new(|| panic!("small delta should rebase")))));
    store.with_control_authority(&[], |_, writer| writer.plan_checked(|s| {
        assert_eq!(s.next_seq, 6);
        Ok(s.next_seq)
    }, |s, seq| {
        assert_eq!(s.next_seq, seq);
        s.next_seq += 1;
        Ok(json!({}))
    })).unwrap();
    assert!(BEFORE_RETRY.with(|slot| slot.take()).is_some());
    assert_eq!(store.shared().unwrap().next_seq, 7);
    assert!(admission::take_change(&target), "external change must wake admission");

    fn change_epoch(store: AskStore, left: usize) {
        if left == 0 { return; }
        BEFORE_LOCK.with(|slot| slot.replace(Some(Box::new(move || {
            rusqlite::Connection::open(store.database_path()).unwrap()
                .execute("UPDATE ask_store_change_epoch SET token=randomblob(16)", []).unwrap();
            change_epoch(store, left - 1);
        }))));
    }
    change_epoch(store.clone(), 4);
    store.with_control_authority(&[], |_, writer| writer.plan(|state| {
        assert_eq!(state.next_seq, 7);
        state.next_seq += 1;
        Ok(json!({}))
    })).unwrap();
    assert_eq!(store.shared().unwrap().next_seq, 8);
    std::fs::remove_dir_all(dir).unwrap();
}

// The process has one parsed AskStore cache slot. A different fixture
// replacing it can both change the observed generation and trigger a full
// refresh (and thus a wake for an already committed ask). Run each such
// assertion with its own cache, retaining all concurrent readers and writers.
fn run_in_private_cache_process() -> bool {
    const CHILD: &str = "CUTEX_TEST_ASK_CACHE_CHILD";
    let name = std::thread::current().name().unwrap().to_owned();
    if crate::config::env::var(CHILD).as_deref() == Ok(name.as_str()) { return false; }
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .env_remove(crate::config::env::current_name(CHILD).as_ref())
        .env(CHILD, &name)
        .args(["--exact", &name])
        .output().unwrap();
    assert!(output.status.success() && String::from_utf8_lossy(&output.stdout).contains("1 passed"), "{output:?}");
    true
}

#[test]
fn control_drops_mixed_plan_before_waiting_on_local_writer() {
    if run_in_private_cache_process() { return; }
    use crate::management::v2::admission;
    let _home = crate::profiles::lifecycle::tests::TestHome::new();
    let (store, dir) = tests::temp_store("control-local");
    let now = Utc::now();
    let mut metadata = tests::new_ask("metadata", "work");
    let target = format!("cutex.{}", uuid::Uuid::new_v4().simple());
    metadata.target_cutex_session_id = target.clone();
    let id = store.with_state(|s| s.create_ask(metadata, now).unwrap().0.ask_id).unwrap();
    admission::take_change(&target);
    let db = crate::store::StoreDb::open_at(&crate::store::domain::OWNER_INPUT,
        &store.queue_root.join("owner-input.sqlite3")).unwrap();
    let (ready, held) = std::sync::mpsc::channel();
    let (release, waiting) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(move || db.write(|_| {
        ready.send(()).unwrap();
        waiting.recv_timeout(Duration::from_secs(10)).unwrap();
        Ok(())
    }).unwrap());
    held.recv_timeout(Duration::from_secs(10)).unwrap();
    let check = target.clone();
    let peer = store.clone();
    BEFORE_RETRY.with(|slot| slot.replace(Some(Box::new(move || {
        assert_control_fence_released();
        fs2::FileExt::try_lock_exclusive(&peer.lock_file().unwrap()).unwrap();
        assert!(!admission::take_change(&check), "discarded draft sent a wake");
        release.send(()).unwrap();
        crate::agent_management::pending_forget::mark("cutex.moved").unwrap();
    }))));
    let result = store.with_control_authority(&[], |_, writer| writer.plan(|s| {
        s.asks.get_mut(&id).unwrap().revision += 1;
        s.create_ask(tests::new_ask("numbered", "more"), now)?;
        Ok(json!({"deleted":crate::agent_management::pending_forget::contains("cutex.moved")}))
    })).unwrap();
    worker.join().unwrap();
    assert_eq!(result["deleted"], true);
    assert!(admission::take_change(&target));
    assert_eq!(store.shared().unwrap().asks.len(), 2);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn file_queue_time_does_not_spend_sqlite_busy_budget() {
    let (store, dir) = tests::temp_store("file-then-bus");
    store.with_state(|s| s.next_seq = 5).unwrap();
    let mut calls = 0;
    with_busy_bus(&store, Duration::from_millis(5100), || {
        store.with_state(|s| { calls += 1; s.next_seq += 1; }).unwrap();
    });
    assert_eq!((calls, store.shared().unwrap().next_seq), (1, 6));
    std::fs::remove_dir_all(dir).unwrap();
}

const STOP_FAIRNESS_ACTION: &str = "stop-under-contention";
const OPTIMISTIC_CONFLICT_LIMIT: usize = 4;

type ReleaseBlocker = Box<dyn FnOnce()>;

#[derive(Clone, Copy, Debug)]
enum ControlBlocker {
    AskReader,
    LocalWriter,
}

impl ControlBlocker {
    fn hold(self, store: &AskStore) -> ReleaseBlocker {
        match self {
            Self::AskReader => {
                let file = store.lock_file().unwrap();
                fs2::FileExt::try_lock_shared(&file).unwrap();
                Box::new(move || drop(file))
            }
            Self::LocalWriter => {
                let db = crate::store::StoreDb::open_at(
                    &crate::store::domain::OWNER_INPUT,
                    &store.queue_root.join("owner-input.sqlite3"),
                )
                .unwrap();
                let (ready, acquired) = std::sync::mpsc::sync_channel(0);
                let (release, finished) = std::sync::mpsc::channel();
                let worker = std::thread::spawn(move || {
                    db.write(|_| {
                        ready.send(()).unwrap();
                        match finished.recv_timeout(Duration::from_secs(10)) {
                            Ok(()) | Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => Ok(()),
                            Err(error) => Err(error.into()),
                        }
                    })
                    .unwrap();
                });
                acquired.recv_timeout(Duration::from_secs(10)).unwrap();
                Box::new(move || {
                    release.send(()).unwrap();
                    worker.join().unwrap();
                })
            }
        }
    }
}

// A contender wins every time the stop relinquishes its place and prepares
// again. Each retry releases the contender before the blocking probe so the
// fixture itself cannot stall the pre-fix writer. A fifth optimistic retry
// fails the test instead of relying on the runner's wall-clock timeout.
fn arm_control_barger(store: AskStore, blocker: ControlBlocker, conflicts: usize) {
    use std::{cell::RefCell, rc::Rc};

    BEFORE_LOCK.with(|slot| {
        slot.replace(Some(Box::new(move || {
            assert_control_fence_released();
            let release = Rc::new(RefCell::new(Some(blocker.hold(&store))));
            let fallback_release = Rc::clone(&release);
            BEFORE_CONTROL_FALLBACK.with(|slot| {
                slot.replace(Some(Box::new(move || {
                    assert_control_fence_released();
                    BEFORE_RETRY.with(|slot| {
                        slot.take();
                    });
                    fallback_release.borrow_mut().take().unwrap()();
                    // The ordinary writer calls this hook under authority.
                    // Keep it armed in case the fallback delegates to it.
                    BEFORE_LOCK.with(|slot| {
                        slot.replace(Some(Box::new(assert_control_fence_released)));
                    });
                })));
            });
            BEFORE_RETRY.with(|slot| {
                slot.replace(Some(Box::new(move || {
                    assert_control_fence_released();
                    if matches!(blocker, ControlBlocker::LocalWriter) {
                        fs2::FileExt::try_lock_exclusive(&store.lock_file().unwrap()).unwrap();
                    }
                    release.borrow_mut().take().unwrap()();
                    BEFORE_CONTROL_FALLBACK.with(|slot| {
                        slot.take();
                    });
                    assert!(
                        conflicts < OPTIMISTIC_CONFLICT_LIMIT,
                        "{blocker:?} stole a fifth optimistic attempt"
                    );
                    arm_control_barger(store, blocker, conflicts + 1);
                })));
            });
        })));
    });
}

fn assert_stop_committed_once(
    store: &AskStore,
    id: &str,
    now: chrono::DateTime<Utc>,
    expected_revision: Option<u64>,
) {
    use crate::asks::lineage::{self, Cascade};

    let stop = || {
        lineage::stop(
            store,
            None,
            id,
            Cascade::None,
            false,
            STOP_FAIRNESS_ACTION,
            expected_revision,
            now,
        )
    };
    let first = stop().expect("contended stop must complete");
    BEFORE_LOCK.with(|slot| {
        slot.take();
    });
    assert!(BEFORE_RETRY.with(|slot| slot.take()).is_none());
    assert!(BEFORE_CONTROL_FALLBACK.with(|slot| slot.take()).is_none());

    store.clear_test_snapshot();
    let committed = store.shared().unwrap();
    assert!(committed.asks[id].execution.is_terminal());
    let receipt = crate::asks::operations::lookup(&committed, "owner", STOP_FAIRNESS_ACTION);
    assert_eq!(receipt["result"], first);
    assert_eq!(
        committed
            .lineage
            .stop_fences
            .values()
            .filter(|fence| fence.action_id == STOP_FAIRNESS_ACTION)
            .count(),
        1
    );
    assert_eq!(stop().unwrap(), first);
    store.clear_test_snapshot();
    assert_eq!(store.shared().unwrap().revision, committed.revision);
}

fn assert_stop_survives_bargers(blocker: ControlBlocker) {
    let home = crate::profiles::lifecycle::tests::TestHome::new();
    let store = AskStore::at(home.root().join("fairness-asks"));
    let now = Utc::now();
    let id = store
        .with_state(|state| state.create_ask(tests::new_ask("start", "work"), now).unwrap().0.ask_id)
        .unwrap();
    arm_control_barger(store.clone(), blocker, 0);
    assert_stop_committed_once(&store, &id, now, None);
}

#[test]
fn control_stop_survives_repeated_shared_ask_lock_barging() {
    assert_stop_survives_bargers(ControlBlocker::AskReader);
}

#[test]
fn control_stop_survives_repeated_local_writer_barging() {
    assert_stop_survives_bargers(ControlBlocker::LocalWriter);
}

fn arm_mixed_contention(store: AskStore, remaining: usize) {
    BEFORE_LOCK.with(|slot| slot.replace(Some(Box::new(move || {
        assert_control_fence_released();
        assert!(remaining > 0, "mixed contention must not reset retries");
        // First open the owner repository, then alternate conflicts.
        // Once promoted, take the resource opposite our retained turn.
        let blocker = if remaining % 2 == 0 {
            ControlBlocker::LocalWriter
        } else {
            ControlBlocker::AskReader
        };
        let release = blocker.hold(&store);
        BEFORE_RETRY.with(|slot| slot.replace(Some(Box::new(move || {
            assert_control_fence_released();
            release();
            fs2::FileExt::try_lock_exclusive(&store.lock_file().unwrap()).unwrap();
            arm_mixed_contention(store, remaining - 1);
        }))));
    }))));
}

#[test]
fn durable_owner_stop_requeues_after_eight_conflicts_and_commits_once() {
    use crate::management::v2::delegations::control_queue;
    // Recovery opens the default store on a background control worker.
    if crate::test_support::test_runs_in_private_home(
        "asks::store::reader_safety_tests::durable_owner_stop_requeues_after_eight_conflicts_and_commits_once",
    ) {
        return;
    }
    let store = AskStore::open_default().unwrap();
    let now = Utc::now();
    let id = store.with_state(|state| state.create_ask(tests::new_ask("start", "work"), now).unwrap().0.ask_id).unwrap();
    let before = store.shared().unwrap();
    let db = rusqlite::Connection::open(store.queue_root.join("owner-input.sqlite3")).unwrap();
    let revision = || db.query_row("SELECT revision FROM owner_sessions WHERE session=?1",
        [tests::TARGET], |row| row.get::<_, i64>(0)).unwrap();
    let owner_revision = revision();
    arm_mixed_contention(store.clone(), 8);
    let path = format!("/v2/delegations/{id}/stop");
    let request = serde_json::json!({"actionId":STOP_FAIRNESS_ACTION,"cascade":"none"});
    let rejected = control_queue::tests::dispatch_once(&path,request).unwrap_err();
    assert_eq!(rejected.code, "control_retry");
    assert!(BEFORE_LOCK.with(|slot| slot.take()).is_some());
    assert_eq!(revision(), owner_revision);
    store.clear_test_snapshot();
    let unchanged = store.shared().unwrap();
    assert_eq!(unchanged.revision, before.revision);
    assert!(unchanged.asks[&id].is_open());
    assert_eq!(unchanged.actions.len(), before.actions.len());
    control_queue::recover().unwrap();
    control_queue::tests::wait_idle();
    store.clear_test_snapshot();
    assert!(store.shared().unwrap().asks[&id].execution.is_terminal());
    let final_revision = revision();
    assert_stop_committed_once(&store, &id, now, None);
    assert_eq!(revision(), final_revision);
}

#[test]
fn control_mixed_contention_exhausts_one_limit_before_either_commit() {
    use crate::asks::lineage::{self, Cascade};
    let home = crate::profiles::lifecycle::tests::TestHome::new();
    let store = AskStore::at(home.root().join("mixed-contention"));
    let now = Utc::now();
    let id = store.with_state(|state| state.create_ask(tests::new_ask("start", "work"), now).unwrap().0.ask_id).unwrap();
    let before = store.shared().unwrap();
    let db = rusqlite::Connection::open(store.queue_root.join("owner-input.sqlite3")).unwrap();
    let revision = || db.query_row("SELECT revision FROM owner_sessions WHERE session=?1",
        [tests::TARGET], |row| row.get::<_, i64>(0)).unwrap();
    let owner_revision = revision();
    arm_mixed_contention(store.clone(), 8);
    let err = lineage::stop(&store, None, &id, Cascade::None, false, STOP_FAIRNESS_ACTION, None, now).unwrap_err();
    assert_eq!(err.code, crate::asks::pause_admission::ADMISSION_BUSY_CODE);
    assert_eq!(err.extra["retryable"], true);
    assert!(BEFORE_LOCK.with(|slot| slot.take()).is_some());
    assert_eq!(revision(), owner_revision);
    store.clear_test_snapshot();
    let unchanged = store.shared().unwrap();
    assert_eq!(unchanged.revision, before.revision);
    assert!(unchanged.asks[&id].is_open());
    assert_eq!(unchanged.actions.len(), before.actions.len());
    assert_stop_committed_once(&store, &id, now, None);
}

fn arm_epoch_change(store: AskStore, token: u8) {
    BEFORE_LOCK.with(|slot| {
        slot.replace(Some(Box::new(move || {
            assert_control_fence_released();
            let db = rusqlite::Connection::open(store.database_path()).unwrap();
            let changed = db
                .execute(
                    "UPDATE ask_store_change_epoch SET token=?1",
                    [vec![token; 16]],
                )
                .unwrap();
            assert_eq!(changed, 1);
            if usize::from(token) < OPTIMISTIC_CONFLICT_LIMIT {
                arm_epoch_change(store, token + 1);
            }
        })));
    });
}
fn assert_control_requeues_after_authority_collision(needs_ask: bool) {
    use crate::agent_management::AgentManagementStore;
    use std::sync::mpsc;
    let home = crate::profiles::lifecycle::tests::TestHome::new();
    let store = AskStore::at(home.root().join("requeue-asks"));
    let now = Utc::now();
    let id = store.with_state(|s| s.create_ask(tests::new_ask("start", "work"), now).unwrap().0.ask_id).unwrap();
    let peer = store.clone();
    arm_epoch_change(store.clone(), 1);
    let (start, acquired) = mpsc::channel();
    let (ready, collision) = mpsc::channel();
    let worker = std::thread::spawn(move || {
        let roster = AgentManagementStore::open_default().unwrap();
        acquired.recv_timeout(Duration::from_secs(10)).unwrap();
        let _authority = roster.try_lock_delivery_mutations().unwrap().expect("preparation released authority");
        let file = peer.lock_file().unwrap();
        // Observe both locks at once. Fail instead of hanging the runner
        // if the control path ever blocks in reverse lock order.
        assert!(fs2::FileExt::try_lock_exclusive(&file).is_err());
        ready.send(()).unwrap();
        if needs_ask {
            let end = Instant::now() + Duration::from_secs(3);
            while fs2::FileExt::try_lock_exclusive(&file).is_err() {
                assert!(Instant::now() < end, "authority holder could not take Ask");
                std::thread::sleep(Duration::from_millis(1));
            }
        } else {
            std::thread::sleep(Duration::from_millis(200));
        }
    });
    let retried = std::rc::Rc::new(std::cell::Cell::new(false));
    let mark = retried.clone();
    AFTER_FILE_TURN.with(|slot| slot.replace(Some(Box::new(move || {
        start.send(()).unwrap();
        collision.recv_timeout(Duration::from_secs(3)).unwrap();
        BEFORE_RETRY.with(|hook| hook.replace(Some(Box::new(move || {
            assert!(!crate::platform::lock_accounting::thread_holds_file_lock());
            assert!(!admission_metrics::under_authority());
            mark.set(true);
        }))));
    }))));
    assert_stop_committed_once(&store, &id, now, None);
    worker.join().unwrap();
    assert!(retried.get(), "retained turn must be returned to the outer loop");
}

#[test]
fn control_stop_waits_out_authority_after_returning_file_turn() {
    assert_control_requeues_after_authority_collision(false);
}

#[test]
fn control_stop_allows_authority_holder_to_take_ask() {
    assert_control_requeues_after_authority_collision(true);
}

#[test]
fn control_stop_rechecks_director_after_queueing_for_file() {
    use crate::agent_management::{AgentManagementStore, ProjectId, ProjectAuthority};
    use crate::role_revision::{CutexSessionId, Rfc3339};
    use crate::asks::lineage::{self, Cascade};
    let (store, dir) = tests::temp_store("rotate-asks");
    let _instance = tests::private_authority(&dir);
    let now = Utc::now();
    let ask = store.with_state(|s| s.create_ask(tests::new_ask("start", "work"), now).unwrap().0).unwrap();
    let rotate = |session: &str, epoch| {
        let roster = AgentManagementStore::open_default().unwrap();
        let _authority = roster.try_lock_delivery_mutations().unwrap().unwrap();
        roster.with_state(true, |mut state| {
            let project_id = ProjectId::new("alpha").unwrap();
            state.projects.insert(project_id.clone(), ProjectAuthority {
                project_id, authorized_director_session: CutexSessionId::new(session).unwrap(),
                authority_epoch: epoch, updated_at: Rfc3339::new("2026-11-05T00:00:00Z").unwrap(),
            });
            Ok((state, (), true))
        }).unwrap();
    };
    rotate(tests::REQUESTER, 1);
    crate::director_address::Store::open_default().unwrap().stamp_at(&ask, tests::REQUESTER, "alpha", 1).unwrap();
    let revision = store.shared().unwrap().revision;
    arm_epoch_change(store.clone(), 1);
    BEFORE_CONTROL_FALLBACK.with(|slot| slot.replace(Some(Box::new(move || {
        assert_control_fence_released();
        rotate(tests::TARGET, 2);
    }))));
    let err = lineage::stop(&store, Some(tests::REQUESTER), &ask.ask_id, Cascade::None, false,
        STOP_FAIRNESS_ACTION, None, now).unwrap_err();
    assert_eq!(err.code, "handover_pending_review");
    assert_control_fence_released();
    fs2::FileExt::try_lock_exclusive(&store.lock_file().unwrap()).unwrap();
    store.clear_test_snapshot();
    let current = store.shared().unwrap();
    assert!(current.asks[&ask.ask_id].is_open());
    assert_eq!(current.revision, revision);
    assert_eq!(crate::asks::operations::lookup(&current, tests::REQUESTER, STOP_FAIRNESS_ACTION)["status"], "notFound");
    drop(current);
    AgentManagementStore::open_default().unwrap().close_test_reader();
    drop(store);
    drop(_instance);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn control_stop_reloads_current_ask_after_four_epoch_conflicts() {
    let home = crate::profiles::lifecycle::tests::TestHome::new();
    let store = AskStore::at(home.root().join("fairness-asks"));
    let now = Utc::now();
    let ask = store
        .with_state(|state| state.create_ask(tests::new_ask("start", "work"), now).unwrap().0)
        .unwrap();
    arm_epoch_change(store.clone(), 1);
    let peer = store.clone();
    let id = ask.ask_id.clone();
    let expected_revision = ask.revision + 1;
    BEFORE_CONTROL_FALLBACK.with(|slot| {
        slot.replace(Some(Box::new(move || {
            assert_control_fence_released();
            peer.with_state(|state| {
                state.asks.get_mut(&id).unwrap().revision = expected_revision;
            })
            .unwrap();
            BEFORE_LOCK.with(|slot| {
                slot.replace(Some(Box::new(assert_control_fence_released)));
            });
        })));
    });
    assert_stop_committed_once(&store, &ask.ask_id, now, Some(expected_revision));
}

#[test]
fn late_bus_writer_waits_only_at_begin_and_never_replays_the_callback() {
    use std::sync::mpsc;
    let (store, dir) = tests::temp_store("late-busy");
    store.with_state(|s| s.next_seq = 5).unwrap();
    let late = || crate::management::v2::control_timing::snapshot()
        ["admission"]["phases"]["AskWriteLateBusy"]["started"].as_u64().unwrap();
    let baseline = late();
    let (ready, entered) = mpsc::channel();
    let (go, resume) = mpsc::channel();
    let writer = store.clone();
    let worker = std::thread::spawn(move || {
        writer.try_with_state(|s| {
            ready.send(()).unwrap();
            resume.recv_timeout(Duration::from_secs(10)).unwrap();
            s.next_seq += 1;
            s.next_seq
        }).unwrap()
    });
    entered.recv_timeout(Duration::from_secs(10)).unwrap();
    let mut db = rusqlite::Connection::open(store.database_path()).unwrap();
    db.busy_timeout(Duration::ZERO).unwrap();
    let busy = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate).unwrap();
    go.send(()).unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    while late() == baseline && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    let retained = fs2::FileExt::try_lock_exclusive(&store.lock_file().unwrap()).is_err();
    busy.rollback().unwrap();
    drop(db);
    assert_eq!(worker.join().unwrap(), Some(6));
    assert!(late() > baseline && retained);
    assert!(entered.try_recv().is_err());
    assert_eq!(store.shared().unwrap().next_seq, 6);
    std::fs::remove_dir_all(dir).unwrap();
}

pub(super) fn before_lookup_refresh() {
    let action = BEFORE_REFRESH.with(|hook| hook.borrow_mut().take());
    if let Some(action) = action { action(); }
}

#[test]
fn waiting_readers_coalesce_without_mixing_archive_versions() {
    // Isolate the process-wide decoded cache and counters from parallel tests.
    let result = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "--ignored", "--test-threads=1", "asks::store::reader_safety_tests::waiting_readers_child"])
        .output().unwrap();
    assert!(result.status.success() && String::from_utf8_lossy(&result.stdout).contains("1 passed"), "{result:?}");
}

#[test]
#[ignore = "child of waiting_readers_coalesce_without_mixing_archive_versions"]
fn waiting_readers_child() {
    use crate::management::v2::{control_timing, hot_store as hot};
    use crate::asks::model::{CloseOutcome, ExecutionState};
    use std::sync::mpsc;
    let (store, dir) = tests::temp_store("queued-reader");
    let database = store.database_path();
    store.with_state(|s| s.next_seq = 10).unwrap();
    store.clear_test_snapshot();
    let counts = || control_timing::snapshot()["admission"]["reasons"].clone();
    let before = counts();
    let mut readers = Vec::new();
    for value in 11..=13 {
        let generation = store.store_generation().unwrap().unwrap();
        hot::commit(&database, "asks", generation, vec![hot::RowChange::Put {
            collection: "state".into(), key: "next_seq".into(), value: serde_json::to_vec(&value).unwrap(),
        }]).unwrap();
        let (pinned, ready) = mpsc::channel();
        let (release, resume) = mpsc::channel();
        let reader = store.clone();
        let worker = std::thread::spawn(move || {
            BEFORE_REFRESH.with(|hook| *hook.borrow_mut() = Some(Box::new(move || {
                pinned.send(()).unwrap();
                resume.recv_timeout(Duration::from_secs(10)).unwrap();
            })));
            reader.shared().unwrap()
        });
        ready.recv_timeout(Duration::from_secs(10)).unwrap();
        readers.push((release, worker));
    }
    // Publish 12 first. The reader pinned at 11 may reuse it, and the one
    // pinned at 13 can now apply a delta instead of decoding a second full set.
    readers.swap(0, 1);
    let states: Vec<_> = readers.into_iter().map(|(release, worker)| {
        release.send(()).unwrap();
        worker.join().unwrap()
    }).collect();
    assert_eq!(states[0].next_seq, 12);
    assert!(Arc::ptr_eq(&states[0], &states[1]));
    assert_eq!(states[2].next_seq, 13);
    assert!(Arc::ptr_eq(&states[2], &store.shared().unwrap()));
    let after = counts();
    for key in ["CacheFull", "CacheDelta"] {
        assert_eq!(after[key].as_u64().unwrap() - before[key].as_u64().unwrap(), 1, "{key}");
    }
    std::fs::remove_dir_all(dir).unwrap();

    let (store, dir) = tests::temp_store("queued-archive");
    let now = Utc::now();
    let at = now - chrono::Duration::days(5);
    let id = store.with_state(|s| {
        let id = s.create_ask(tests::new_ask("archiving", "fixture"), at).unwrap().0.ask_id;
        let ask = s.asks.get_mut(&id).unwrap();
        ask.execution = ExecutionState::Cancelled;
        ask.closed = Some(CloseOutcome::Abandoned);
        ask.closed_at = Some(crate::asks::now_rfc3339(at));
        s.notices.clear();
        id
    }).unwrap();
    store.clear_test_snapshot();
    let writer = store.clone();
    BEFORE_REFRESH.with(|hook| *hook.borrow_mut() = Some(Box::new(move || {
        fs2::FileExt::try_lock_exclusive(&writer.lock_file().unwrap()).unwrap();
        let cutoff = now - chrono::Duration::days(2);
        assert_eq!(writer.archive_before(Some(cutoff), now).unwrap().asks, 1);
        // Another reader publishes the post-move hot version during the wait.
        assert!(writer.shared().unwrap().asks.is_empty());
    })));
    let pinned = store.lookup_snapshot(&[&id]).unwrap();
    BEFORE_REFRESH.with(|hook| assert!(hook.borrow().is_none()));
    assert_eq!(pinned.asks[&id].ask_id, id);
    assert!(store.shared().unwrap().asks.is_empty());
    assert_eq!(store.lookup_snapshot(&[&id]).unwrap().asks[&id].ask_id, id);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn immutable_reads_release_before_materialization_and_keep_their_pinned_version() {
    use crate::management::v2::hot_store as hot;
    for owned in [false, true] {
        for cold in [false, true] {
            let (mut store, dir) = tests::temp_store("immutable-snapshot");
            store.cache_generation = true;
            store.with_state(|s| s.next_seq = 40).unwrap();
            let database = store.database_path();
            let generation = store.store_generation().unwrap().unwrap();
            // Simulate another process. The warm case needs a delta and the
            // cold case needs a full load at the very same WAL position.
            hot::commit(&database, "asks", generation, vec![hot::RowChange::Put {
                collection: "state".into(), key: "next_seq".into(), value: b"41".to_vec(),
            }]).unwrap();
            if cold {
                store.clear_test_snapshot();
            }
            let writer = store.clone();
            hot::READ_SNAPSHOT_TEST_HOOK.with(|hook| {
                *hook.borrow_mut() = Some(Box::new(move || {
                    // A reader holding the writer's refresh mutex would otherwise
                    // deadlock in try_with_state's pre-lock warmup on regression.
                    fs2::FileExt::try_lock_exclusive(&writer.lock_file().unwrap()).unwrap();
                    assert_eq!(writer.try_with_state(|s| {
                        assert_eq!(s.next_seq, 41);
                        s.next_seq = 42;
                    }).unwrap(), Some(()), "writer blocked before the first row read");
                }));
            });
            let old = if owned { store.snapshot().unwrap().next_seq } else { store.shared().unwrap().next_seq };
            hot::READ_SNAPSHOT_TEST_HOOK.with(|hook| assert!(hook.borrow().is_none()));
            assert_eq!(old, 41);
            assert_eq!(store.shared().unwrap().next_seq, 42);
            hot::clear_cached_generation();
            std::fs::remove_dir_all(dir).unwrap();
        }
    }
}

#[test]
#[ignore = "isolated process required: checks the process-wide cache across epoch changes"]
fn immutable_reader_cannot_republish_an_earlier_epoch() {
    use crate::management::v2::hot_store as hot;
    for hook in [&BEFORE_REFRESH, &hot::READ_SNAPSHOT_TEST_HOOK] {
        let (mut store, dir) = tests::temp_store("immutable-epoch");
        store.cache_generation = true;
        store.with_state(|s| s.next_seq = 11).unwrap();
        let database = store.database_path();
        let rotate = move || {
            rusqlite::Connection::open(&database).unwrap()
                .execute("UPDATE ask_store_change_epoch SET token=randomblob(16)", []).unwrap();
        };
        // Same generation and sequence. A different epoch alone invalidates the cache.
        rotate();
        let writer = store.clone();
        hook.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move || {
                fs2::FileExt::try_lock_exclusive(&writer.lock_file().unwrap()).unwrap();
                rotate();
                assert_eq!(writer.try_with_state(|s| s.next_seq = 12).unwrap(), Some(()));
            }));
        });
        assert_eq!(store.shared().unwrap().next_seq, 11);
        hook.with(|hook| assert!(hook.borrow().is_none()));
        let (state, cursor) = AskStore::hot_cache_entry(&store.database_path()).unwrap();
        assert_eq!(state.next_seq, 12);
        assert_eq!(cursor, hot::ask_changes::current(&store.database_path()).unwrap());
        hot::clear_cached_generation();
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn ask_probes_and_writer_do_not_wait_for_the_bus_connection() {
    use crate::management::v2::hot_store as hot;
    let (mut store, dir) = tests::temp_store("immutable-bus");
    store.cache_generation = true;
    store.with_state(|s| s.next_seq = 7).unwrap();
    let (done, result) = std::sync::mpsc::channel();
    // Release the cached connection even on regression, before joining.
    let observed = std::thread::scope(|scope| {
        hot::cached_snapshot(&store.database_path(), "asks", |_, _| {
            scope.spawn(|| {
                assert_eq!(store.shared().unwrap().next_seq, 7);
                assert_eq!(store.inspect(|s| s.next_seq).unwrap(), 7);
                assert_eq!(store.try_has_session_lease(tests::TARGET).unwrap(), Some(false));
                store.clear_test_snapshot();
                assert_eq!(store.try_has_session_lease(tests::TARGET).unwrap(), Some(false));
                assert_eq!(store.try_with_state(|s| s.next_seq += 1).unwrap(), Some(()));
                done.send(store.inspect(|s| s.next_seq).unwrap()).unwrap();
            });
            Ok(result.recv_timeout(Duration::from_secs(5)))
        }).unwrap().unwrap()
    });
    assert_eq!(observed.unwrap(), 8);
    hot::clear_cached_generation();
    std::fs::remove_dir_all(dir).unwrap();
}

/// Performance guard independent of machine speed. A real writer must be
/// admitted before the first row read, not merely before the caller returns.
#[test]
fn lookup_guard_releases_before_hot_decode_and_keeps_the_pinned_view() {
    use crate::management::v2::hot_store::READ_SNAPSHOT_TEST_HOOK;
    for timed in [false, true] {
        for ids in [&[][..], &["ask-aabbcc"][..]] {
            let (store, dir) = tests::temp_store("lookup-hot-fence");
            store.with_state(|s| s.next_seq = 41).unwrap();
            store.clear_test_snapshot();
            let writer = store.clone();
            READ_SNAPSHOT_TEST_HOOK.with(|hook| {
                *hook.borrow_mut() = Some(Box::new(move || {
                    assert_eq!(
                        writer.try_with_state(|s| s.next_seq = 42).unwrap(),
                        Some(()),
                        "lookup still held the shared file lock during hot materialization"
                    );
                }));
            });
            let old = if timed {
                store.lookup_snapshot_with_timeout(ids, Duration::ZERO).unwrap().unwrap()
            } else {
                store.lookup_snapshot(ids).unwrap()
            };
            READ_SNAPSHOT_TEST_HOOK.with(|hook| assert!(hook.borrow().is_none()));
            assert_eq!(old.next_seq, 41);
            assert_eq!(store.shared().unwrap().next_seq, 42);
            std::fs::remove_dir_all(dir).unwrap();
        }
    }
}

#[test]
#[ignore = "child process invoked by reader_writer_process_probe"]
fn reader_writer_process_child() {
    let Some(dir) = std::env::var_os("ASK_READER_PROBE_DIR") else { panic!("private parent required") };
    let dir = PathBuf::from(dir);
    assert!(dir.join("private-reader-probe").is_file());
    let store = AskStore::at(&dir);
    std::fs::write(dir.join("writer-ready"), b"ready").unwrap();
    while !dir.join("start").exists() { std::thread::sleep(Duration::from_millis(2)); }
    let mut samples = Vec::new();
    for _ in 0..12 {
        let t = Instant::now();
        store.with_state(|s| s.next_seq += 1).unwrap();
        samples.push(t.elapsed().as_secs_f64()*1000.);
        std::thread::sleep(Duration::from_millis(20));
    }
    std::fs::write(dir.join("writer.json"), serde_json::to_vec(&samples).unwrap()).unwrap();
}

#[test]
#[ignore = "48 readers and a real separate writer process; run exact and alone"]
fn reader_writer_process_probe() {
    let (mut store, dir) = tests::temp_store("reader-safe-probe");
    store.cache_generation = true;
    store.with_state(|s| {
        let (mut ask, _) = s.create_ask(tests::new_ask("seed", "fixture"), Utc::now()).unwrap();
        s.asks.clear();
        ask.body = tests::body(&"x".repeat(32*1024));
        for n in 0..256 { ask.ask_id = format!("probe-{n}"); s.asks.insert(ask.ask_id.clone(), ask.clone().into()); }
    }).unwrap();
    std::fs::write(dir.join("private-reader-probe"), b"owned synthetic test").unwrap();
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "asks::store::reader_safety_tests::reader_writer_process_child", "--ignored", "--nocapture"])
        .env("ASK_READER_PROBE_DIR", &dir).spawn().unwrap();
    let deadline = Instant::now()+Duration::from_secs(20);
    while !dir.join("writer-ready").exists() {
        assert!(Instant::now()<deadline && child.try_wait().unwrap().is_none());
        std::thread::sleep(Duration::from_millis(5));
    }
    let barrier = Arc::new(Barrier::new(49));
    let wall = Instant::now();
    let reads = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..48).map(|_| {
            let barrier = barrier.clone(); let store = &store;
            scope.spawn(move || {
                barrier.wait(); let end = Instant::now()+Duration::from_secs(5); let mut n=0;
                while Instant::now()<end {
                    assert_eq!(store.project_snapshot(|s| s.asks.len()).unwrap(),256);
                    n+=1; std::thread::sleep(Duration::from_millis(2));
                }
                n
            })
        }).collect();
        barrier.wait(); std::fs::write(dir.join("start"),b"go").unwrap();
        handles.into_iter().map(|h| h.join().unwrap()).sum::<u64>()
    });
    assert!(child.wait().unwrap().success());
    let mut samples: Vec<f64> = serde_json::from_slice(&std::fs::read(dir.join("writer.json")).unwrap()).unwrap();
    samples.sort_by(f64::total_cmp);
    println!("READER_WRITER_PROBE {}", json!({"readers":48,"readerSeconds":5,"writerProcess":true,"writes":samples.len(),"reads":reads,"p50Ms":samples[samples.len()/2],"p95Ms":samples[(samples.len()*95/100).min(samples.len()-1)],"maxMs":samples.last(),"wallSeconds":wall.elapsed().as_secs_f64(),"fixture":dir}));
    crate::management::v2::hot_store::clear_cached_generation();
}

#[test]
fn locked_callback_excludes_writer_until_derived_sync_finishes() {
    let (store, _) = tests::temp_store("locked-callback");
    store.with_state(|s| { s.create_ask(tests::new_ask("first", "first"), Utc::now()).unwrap(); }).unwrap();
    let (captured_tx, captured_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let (writer_tx, writer_rx) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        let store = &store;
        let reader = scope.spawn(move || store.inspect(|old| {
            captured_tx.send(()).unwrap();
            release_rx.recv_timeout(Duration::from_secs(10)).unwrap();
            // Exercise a durable owner projection using the captured AskState.
            store.queue_repository().unwrap().sync_asks(&AskState::default(), old).unwrap();
        }).unwrap());
        captured_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        let writer = scope.spawn(|| store.with_state(|s| {
            writer_tx.send(()).unwrap();
            s.create_ask(tests::new_ask("second", "second"), Utc::now()).unwrap().0.ask_id
        }).unwrap());
        let competing = store.lock_file().unwrap();
        let callback_holds_lock = fs2::FileExt::try_lock_exclusive(&competing).is_err();
        drop(competing);
        let entered_early = writer_rx.recv_timeout(Duration::from_millis(150)).is_ok();
        release_tx.send(()).unwrap(); reader.join().unwrap();
        let id = writer.join().unwrap();
        assert!(callback_holds_lock, "inspect must retain its OS lock through derived writes");
        assert!(!entered_early, "writer entered while stale derived-write callback held ask lock");
        let (_, _, _, admission) = store.queue_repository().unwrap().list_admission(tests::TARGET).unwrap();
        assert!(admission.items.iter().any(|item| item.id == id));
    });
}

#[test]
fn locked_list_waits_for_owner_sync_then_sql_commit() {
    let (store, _) = tests::temp_store("sync-before-commit");
    store.with_state(|s| s.next_seq = 1).unwrap();
    let lock = store.lock_file().unwrap();
    lock.lock_exclusive().unwrap();
    let (before, generation) = store.read_state_shared().unwrap();
    let mut after = (*before).clone();
    let ask = after.create_ask(tests::new_ask("between", "between"), Utc::now()).unwrap().0;
    store.queue_repository().unwrap().sync_asks(&before, &after).unwrap();
    // Owner JSON already represents the new ask; SQLite still represents G.
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let (result_tx, result_rx) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        let store = &store;
        let reader = scope.spawn(move || {
            started_tx.send(()).unwrap();
            result_tx.send(store.queue_repository().unwrap().list_admission(tests::TARGET)).unwrap();
        });
        started_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        let early = result_rx.recv_timeout(Duration::from_millis(150)).ok();
        after.revision += 1;
        crate::management::v2::hot_store::commit(&store.database_path(), "asks", generation, ask_state_changes(&before, &after).unwrap()).unwrap();
        drop(lock);
        reader.join().unwrap();
        assert!(early.is_none(), "old asks read overwrote owner state before SQL publication");
        let (_, _, _, admission) = result_rx.recv_timeout(Duration::from_secs(10)).unwrap().unwrap();
        assert!(admission.items.iter().any(|item| item.id == ask.ask_id));
    });
}

#[test]
fn pure_callback_does_not_block_writer_or_regress_cached_generation() {
    if run_in_private_cache_process() { return; }
    let (store, _) = tests::temp_store("pure-progress");
    store.with_state(|s| s.next_seq = 1).unwrap();
    let (captured_tx, captured_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        let store = &store;
        let reader = scope.spawn(move || store.project_snapshot(|old| {
            captured_tx.send(()).unwrap();
            release_rx.recv_timeout(Duration::from_secs(10)).unwrap();
            old.next_seq
        }).unwrap());
        captured_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        store.with_state(|s| s.next_seq = 2).unwrap();
        let generation = store.store_generation().unwrap().unwrap();
        release_tx.send(()).unwrap();
        assert_eq!(reader.join().unwrap(), 1, "old immutable snapshot stays coherent");
        assert_eq!(store.project_snapshot(|s| s.next_seq).unwrap(), 2);
        let cache = ASK_STATE_CACHE.lock().unwrap();
        let (path, cached_generation, state, _) = cache.as_ref().unwrap();
        assert_eq!(path, &store.database_path());
        assert_eq!(*cached_generation, generation);
        assert_eq!(state.next_seq, 2);
    });
}

#[test]
fn sqlite_generation_and_rows_share_snapshot_across_external_commit() {
    use crate::management::v2::hot_store as hot;
    let (store, _) = tests::temp_store("coherent-sql");
    store.with_state(|s| s.next_seq = 41).unwrap();
    let generation = store.store_generation().unwrap().unwrap();
    let database = store.database_path();
    let external = database.clone();
    hot::READ_SNAPSHOT_TEST_HOOK.with(|hook| *hook.borrow_mut() = Some(Box::new(move || {
        // A second SQLite connection commits between metadata and row SELECTs.
        hot::commit(&external, "asks", generation, vec![hot::RowChange::Put {
            collection: "state".into(), key: "next_seq".into(), value: serde_json::to_vec(&42u64).unwrap(),
        }]).unwrap();
    })));
    let loaded = hot::load_or_migrate(&database, "asks", &store.state_path(), |_| unreachable!(), |_| Ok(())).unwrap();
    assert_eq!(loaded.generation, generation);
    assert_eq!(ask_state_from_rows(&loaded.rows).unwrap().next_seq, 41);
    let loaded = hot::load_or_migrate(&database, "asks", &store.state_path(), |_| unreachable!(), |_| Ok(())).unwrap();
    assert_eq!(loaded.generation, generation + 1);
    assert_eq!(ask_state_from_rows(&loaded.rows).unwrap().next_seq, 42);
}

#[test]
fn pure_projection_keeps_absent_store_absent() {
    let (store, dir) = tests::temp_store("pure-absent");
    assert_eq!(store.project_snapshot(|s| s.asks.len()).unwrap(), 0);
    assert!(!dir.exists());
}

#[test]
#[ignore = "isolated process: deliberately invalidates process-wide parsed cache"]
fn older_decode_cannot_replace_newer_published_generation() {
    use crate::management::v2::hot_store as hot;
    let (store, _) = tests::temp_store("late-cache-publication");
    store.with_state(|s| s.next_seq = 70).unwrap();
    let (before, generation) = store.read_state_shared().unwrap();
    let mut newer = (*before).clone(); newer.next_seq = 71;
    let database = store.database_path();
    let external = database.clone();
    *ASK_STATE_CACHE.lock().unwrap() = None;
    hot::READ_SNAPSHOT_TEST_HOOK.with(|hook| *hook.borrow_mut() = Some(Box::new(move || {
        let next = hot::commit(&external, "asks", generation, vec![hot::RowChange::Put {
            collection: "state".into(), key: "next_seq".into(), value: serde_json::to_vec(&71u64).unwrap(),
        }]).unwrap();
        // Force the same newer committed publication a local writer installs,
        // while the reader still owns its earlier SQLite read transaction.
        *ASK_STATE_CACHE.lock().unwrap() = Some((external, next, Arc::new(newer), None));
    })));
    assert_eq!(store.project_snapshot(|s| s.next_seq).unwrap(), 70);
    {
        let cache = ASK_STATE_CACHE.lock().unwrap();
        let (path, current, state, _) = cache.as_ref().unwrap();
        assert_eq!(path, &database);
        assert_eq!(*current, generation+1);
        assert_eq!(state.next_seq, 71);
    }
    assert_eq!(store.project_snapshot(|s| s.next_seq).unwrap(), 71);
    store.with_state(|s| s.next_seq += 1).unwrap();
    assert_eq!(store.project_snapshot(|s| s.next_seq).unwrap(), 72);
}

#[test]
fn control_transaction_timing_includes_draft_and_early_rollback() {
    let _home = crate::profiles::lifecycle::tests::TestHome::new();
    let (store, dir) = tests::temp_store("control-transaction-timing");
    store.with_state(|s| s.next_seq = 17).unwrap();
    let observer = rusqlite::Connection::open(store.database_path()).unwrap();
    observer.busy_timeout(Duration::ZERO).unwrap();
    let phases = || crate::management::v2::control_timing::snapshot()["admission"]["phases"].clone();
    let completed = || phases()["AskControlTransaction"]["count"].as_u64().unwrap_or(0);
    let check = || {
        assert_eq!(observer.execute_batch("BEGIN IMMEDIATE").unwrap_err().sqlite_error_code(),
            Some(rusqlite::ErrorCode::DatabaseBusy));
        for name in ["AskWriteTransaction", "AskControlTransaction"] {
            assert!(phases()[name]["inFlight"].as_u64().unwrap_or(0) > 0, "unmeasured {name}");
        }
    };
    let before = completed();
    let failed = store.with_control_authority(&[], |_, writer| writer.plan_checked(
        |_| -> Result<(), AskError> {
            check();
            Err(AskError::new("rejected_before_edit", "test rollback"))
        },
        |_, ()| panic!("failed precondition must skip mutation"),
    )).unwrap_err();
    assert_eq!(failed.code, "rejected_before_edit");
    observer.execute_batch("BEGIN IMMEDIATE; ROLLBACK").unwrap();
    assert!(completed() > before);
    let before = completed();
    store.with_control_authority(&[], |_, writer| writer.plan(|s| {
        check();
        s.next_seq += 1;
        Ok(json!({}))
    })).unwrap();
    observer.execute_batch("BEGIN IMMEDIATE; ROLLBACK").unwrap();
    assert!(completed() > before);
    assert_eq!(store.shared().unwrap().next_seq, 18);
    drop(observer);
    std::fs::remove_dir_all(dir).unwrap();
}

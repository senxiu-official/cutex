use super::*;
use crate::asks::scheduler::{
    tests::{finish_turn, world, FakeRuntime, FakeWorld},
    tick, AskRuntime,
};
use crate::asks::store::{
    tests::{new_ask, TARGET},
    AskStore,
};
use crate::management::v2::admission;
use crate::test_support::test_runs_in_private_home;
use chrono::Utc;

// A real scheduler and isolated SQLite store, including the process-global
// change queue. All active turns use the fake runtime.
fn store() -> AskStore {
    AskStore::at(
        crate::config::paths::runtime_dir()
            .unwrap()
            .join("busy-queue-test"),
    )
}

#[test]
fn pass_revalidates_each_session_read_and_falls_back_on_change() {
    if test_runs_in_private_home(
        "asks::scheduler::busy_queue::tests::pass_revalidates_each_session_read_and_falls_back_on_change",
    ) {
        return;
    }
    use crate::session::model::CutexSessionStore;
    use crate::session::store::{load_cutex_session_store_shared, save_cutex_session_store};
    let mut state = CutexSessionStore::default();
    let mut row = CutexSessionRecord::new(
        TARGET.into(),
        Some("thread".into()),
        "mock".into(),
        "/tmp".into(),
        None,
    )
    .unwrap();
    row.runtime_generation = 4;
    state.sessions.insert(TARGET.into(), row);
    save_cutex_session_store(&state).unwrap();
    let pass = Pass::default();
    let first = pass.row(TARGET).unwrap();
    assert!(Arc::ptr_eq(&first, &pass.row(TARGET).unwrap()));
    let held = load_cutex_session_store_shared().unwrap();
    let mut next = (*held).clone();
    next.sessions.get_mut(TARGET).unwrap().runtime_generation = 5;
    save_cutex_session_store(&next).unwrap();
    assert!(
        pass.row(TARGET).is_none(),
        "old revision must never prove a live turn"
    );
    assert_eq!(Pass::default().row(TARGET).unwrap().runtime_generation, 5);
    let busy = Sessions {
        read: Box::new(|_| anyhow::bail!("probe busy")),
    };
    assert!(busy.row(TARGET).is_none());
}

fn parked() -> (FakeWorld, FakeRuntime, AskStore, String) {
    let (world, _) = world("busy-queue");
    let store = store();
    let now = Utc::now();
    let runtime = FakeRuntime::idle(&[TARGET]);
    let (first, second) = store
        .with_state(|state| {
            let first = state
                .create_ask(new_ask("one", "first"), now)
                .unwrap()
                .0
                .ask_id;
            let second = state
                .create_ask(new_ask("two", "second"), now)
                .unwrap()
                .0
                .ask_id;
            (first, second)
        })
        .unwrap();
    assert_eq!(
        tick(&world, &runtime, &store, now).unwrap().admitted,
        [first]
    );
    // One pass to update the numbered position, one to establish the wait.
    for _ in 0..2 {
        tick(&world, &runtime, &store, now).unwrap();
    }
    for _ in 0..3 {
        let pass = tick(&world, &runtime, &store, now).unwrap();
        assert_eq!(pass.queue_projections, 0);
        assert_eq!(pass.waits[TARGET], "targetBusy");
        assert_eq!(pass.targets_scanned, 1);
    }
    assert_eq!(runtime.submitted.borrow().len(), 1);
    (world, runtime, store, second)
}

#[test]
fn events_coalesce_and_turn_end_dispatches_once() {
    if test_runs_in_private_home(
        "asks::scheduler::busy_queue::tests::events_coalesce_and_turn_end_dispatches_once",
    ) {
        return;
    }
    let (world, runtime, store, next) = parked();
    let pass = || tick(&world, &runtime, &store, Utc::now()).unwrap();
    admission::changed("unrelated");
    assert_eq!(pass().queue_projections, 0);
    for _ in 0..50 {
        admission::changed(TARGET);
    }
    assert!(admission::take_change(TARGET));
    assert_eq!(pass().queue_projections, 1);
    assert_eq!(pass().queue_projections, 0);
    // A signal racing a projection cannot be lost to a late confirmation.
    invalidate(TARGET);
    let snapshot = store.shared().unwrap();
    let status = runtime.target_status(TARGET);
    let Check::Project(Some(ticket)) = observe(
        TARGET,
        std::slice::from_ref(&next),
        &snapshot,
        &snapshot,
        &status,
        || {
            store
                .queue_repository()
                .unwrap()
                .scheduler_queue_head()
                .ok()
        },
    ) else {
        panic!("expected a new watch")
    };
    std::thread::spawn(|| admission::changed(TARGET))
        .join()
        .unwrap();
    assert!(admission::take_changes().iter().any(|s| s == TARGET));
    ticket.confirm(TARGET);
    assert_eq!(pass().queue_projections, 1);
    assert_eq!(pass().queue_projections, 0);
    finish_turn(&runtime, &store, TARGET);
    assert_eq!(pass().admitted, [next]);
    assert!(pass().admitted.is_empty());
    assert_eq!(runtime.submitted.borrow().len(), 2);
}

#[test]
fn lost_connection_reconnects_without_a_queue_event() {
    if test_runs_in_private_home(
        "asks::scheduler::busy_queue::tests::lost_connection_reconnects_without_a_queue_event",
    ) {
        return;
    }
    let (world, runtime, store, next) = parked();
    let pass = || tick(&world, &runtime, &store, Utc::now()).unwrap();
    runtime.set(TARGET, |status| {
        status.online = false;
        status.reconnectable = true;
    });
    assert_eq!(pass().queue_projections, 1);
    assert_eq!(*runtime.reconnects.borrow(), [TARGET]);
    assert!(runtime.wakes.borrow().is_empty());
    runtime.set(TARGET, |status| {
        status.online = true;
        status.reconnectable = false;
    });
    assert_eq!(pass().queue_projections, 1);
    assert_eq!(runtime.submitted.borrow().len(), 1);
    finish_turn(&runtime, &store, TARGET);
    assert_eq!(pass().admitted, [next]);
    assert_eq!(runtime.submitted.borrow().len(), 2);
}

#[test]
fn expiry_and_new_fail_if_busy_request_do_not_wait_for_turn_end() {
    if test_runs_in_private_home("asks::scheduler::busy_queue::tests::expiry_and_new_fail_if_busy_request_do_not_wait_for_turn_end") { return; }
    let (world, runtime, store, _) = parked();
    let pass = || tick(&world, &runtime, &store, Utc::now()).unwrap();
    WATCHES.with_borrow_mut(|watches| {
        watches.get_mut(TARGET).unwrap().started = Instant::now() - RECHECK;
    });
    assert_eq!(pass().queue_projections, 1);
    assert_eq!(pass().queue_projections, 0);
    let mut urgent = new_ask("urgent", "do not queue");
    urgent.options.if_busy = IfBusy::Fail;
    let id = store
        .with_state(|state| state.create_ask(urgent, Utc::now()).unwrap().0.ask_id)
        .unwrap();
    assert_eq!(pass().queue_projections, 1);
    assert_eq!(
        store.shared().unwrap().asks[&id].execution,
        ExecutionState::Failed
    );
    assert_eq!(runtime.submitted.borrow().len(), 1);
}

#[test]
fn peer_owner_queue_commit_invalidates_without_local_notification() {
    const NAME: &str = "asks::scheduler::busy_queue::tests::peer_owner_queue_commit_invalidates_without_local_notification";
    if test_runs_in_private_home(NAME) {
        return;
    }
    const WRITER: &str = "CUTEX_TEST_BUSY_QUEUE_WRITER";
    if crate::config::env::var_os(WRITER).is_some() {
        let queue = store().queue_repository().unwrap();
        let input =
            crate::management::v2::user_input::parse_user_input_submit_params(&serde_json::json!({
                "clientUserMessageId":"owner-peer","origin":{"kind":"other","clientId":"test"},
                "strategy":"queue","input":[{"type":"text","text":"queued by peer"}]
            }))
            .unwrap();
        queue.enqueue(TARGET, "thread", "request", &input).unwrap();
        return;
    }
    let (world, runtime, store, _) = parked();
    admission::take_change(TARGET);
    let snapshot = store.shared().unwrap();
    let result = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", NAME, "--test-threads=1"])
        .env_remove(crate::config::env::current_name(WRITER).as_ref())
        .env(WRITER, "1")
        .status()
        .unwrap();
    assert!(result.success());
    assert!(!admission::take_change(TARGET));
    assert!(Arc::ptr_eq(&snapshot, &store.shared().unwrap()));
    assert_eq!(
        store
            .queue_repository()
            .unwrap()
            .list(TARGET)
            .unwrap()
            .1
            .len(),
        1
    );
    let pass = tick(&world, &runtime, &store, Utc::now()).unwrap();
    assert_eq!(pass.queue_projections, 1);
    assert_eq!(runtime.submitted.borrow().len(), 1);
}

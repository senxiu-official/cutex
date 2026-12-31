use super::*;
use crate::agent_management::AgentManagementStore;
use crate::asks::{
    agent_pause,
    pause_admission::{self, Admission, Gate},
    store::tests::{private_authority, temp_store},
};
use chrono::Utc;
use std::sync::mpsc;
use std::time::Duration;

const SESSION: &str = "cutex.probe";

#[test]
fn first_pause_never_queues_for_refresh_inside_the_writer() {
    let (store, dir) = temp_store("first-pause");
    let _instance = private_authority(&dir);
    let (tx, rx) = mpsc::channel();
    REFRESH_HOOK.with(|slot| slot.replace(Some(Box::new(move || {
        tx.send(crate::platform::lock_accounting::thread_holds_file_lock()).unwrap();
    }))));
    let result = agent_pause::pause_intent(&store, SESSION, "owner", None, Utc::now(), Some("first")).unwrap();
    REFRESH_HOOK.with(|slot| slot.take());
    assert_ne!(rx.try_recv().ok(), Some(true), "cold refresh ran inside asks_write");
    assert!(!dir.join("owner-input").exists(), "a pause has no numbered queue to synchronize");
    assert_eq!(result["agentPause"]["pauseId"], "first");
    assert!(PauseReader::open(&store.database_path()).unwrap().has_store().unwrap());
    store.clear_test_snapshot();
    let state = store.shared().unwrap();
    assert_eq!(state.revision, 1);
    assert_eq!(state.presence[SESSION].agent_pause.as_ref().unwrap().pause_id.as_deref(), Some("first"));
    assert_eq!(state.notices.iter().filter(|n| n.method == agent_pause::CHANGED_EVENT).count(), 1);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn first_pause_preserves_the_winning_initializer_and_its_gate() {
    let (store, dir) = temp_store("first-pause-race");
    let _instance = private_authority(&dir);
    let other = store.clone();
    let now = Utc::now();
    super::super::reader_safety_tests::on_writer_lock(move || {
        let reader = PauseReader::open(&other.database_path()).unwrap();
        assert!(reader.confirmed_absent().unwrap(), "preparation must publish no Ask rows");
        drop(reader);
        other.with_state(|s| {
            s.presence.entry(SESSION.into()).or_default().busy = true;
            agent_pause::pause_with_id(s, SESSION, "owner", None, now, Some("winner"));
        }).unwrap();
        other.clear_test_snapshot();
        REFRESH_HOOK.with(|slot| slot.replace(Some(Box::new(|| {
            assert!(!crate::platform::lock_accounting::thread_holds_file_lock(), "winner reload must precede reacquisition");
        }))));
    });
    let result = agent_pause::pause_intent(&store, SESSION, "owner", None, now, None).unwrap();
    REFRESH_HOOK.with(|slot| slot.take());
    assert_eq!(result["changed"], false);
    assert_eq!(result["agentPause"]["pauseId"], "winner");
    store.clear_test_snapshot();
    let state = store.shared().unwrap();
    assert_eq!(state.revision, 1);
    assert_eq!(state.notices.len(), 1);
    assert!(state.presence[SESSION].busy);
    assert!(agent_pause::is_paused(&state, SESSION));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn concurrent_first_pauses_publish_only_one_gate() {
    let (store, dir) = temp_store("first-pause-concurrent");
    let _instance = private_authority(&dir);
    let barrier = std::sync::Barrier::new(4);
    let replies = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..4).map(|_| scope.spawn(|| {
            let _instance = private_authority(&dir);
            barrier.wait();
            agent_pause::pause_intent(&store, SESSION, "owner", None, Utc::now(), None).unwrap()
        })).collect();
        workers.into_iter().map(|worker| worker.join().unwrap()).collect::<Vec<_>>()
    });
    assert_eq!(replies.iter().filter(|reply| reply["changed"] == true).count(), 1);
    assert!(replies.iter().all(|reply| reply["agentPause"]["pauseId"] == replies[0]["agentPause"]["pauseId"]));
    store.clear_test_snapshot();
    let state = store.shared().unwrap();
    assert_eq!(state.revision, 1);
    assert_eq!(state.notices.len(), 1);
    assert!(agent_pause::is_paused(&state, SESSION));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn first_pause_refuses_orphaned_rows_without_installing_a_new_authority() {
    use crate::management::v2::hot_store;
    let (store, dir) = temp_store("first-pause-orphan");
    hot_store::prepare(&store.database_path()).unwrap();
    let db = rusqlite::Connection::open(store.database_path()).unwrap();
    db.execute_batch("PRAGMA foreign_keys=OFF;
        INSERT INTO hot_store_rows VALUES ('asks','state','revision',X'39');").unwrap();
    drop(db);
    assert!(store.with_state(|_| panic!("a partial store must not be mutated")).is_err());
    assert!(!hot_store::has_store(&store.database_path(), "asks").unwrap());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn direct_pause_is_a_veto_even_when_authority_and_ask_writer_are_busy() {
    let (store, dir) = temp_store("pause-veto");
    let _instance = private_authority(&dir);
    store
        .with_state(|s| {
            agent_pause::pause(s, SESSION, "owner", None, Utc::now());
        })
        .unwrap();
    let roster = AgentManagementStore::open_default().unwrap();
    let fence = roster.lock_mutations().unwrap();
    let writer = diagnostics::LockGuard::acquire(
        store.lock_file().unwrap(),
        diagnostics::Operation::Write,
        diagnostics::Mode::Exclusive,
    )
    .unwrap();
    assert_eq!(
        pause_admission::gate(&store, SESSION).unwrap(),
        Gate::Paused
    );
    assert_eq!(
        pause_admission::gate(&store, "other").unwrap(),
        Gate::Deferred
    );
    assert_eq!(
        pause_admission::try_reserve_steer(&store, SESSION, || panic!("must not send")).unwrap(),
        Admission::Ready(None::<()>)
    );
    drop(writer);
    store
        .with_state(|s| {
            agent_pause::resume(s, SESSION);
        })
        .unwrap();
    assert_eq!(
        pause_admission::gate(&store, SESSION).unwrap(),
        Gate::Deferred
    );
    drop(fence);
    assert_eq!(pause_admission::gate(&store, SESSION).unwrap(), Gate::Open);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn pause_committed_after_preparation_blocks_the_only_reservation() {
    let (store, dir) = temp_store("committed-after-probe");
    let _instance = private_authority(&dir);
    store.with_state(|s| s.next_seq = 2).unwrap();
    let Prepared::Probe(mut probe) = store.prepare_pause(SESSION, true).unwrap() else {
        panic!("probe")
    };
    AskStore::at(&dir)
        .with_state(|s| {
            agent_pause::pause(s, SESSION, "owner", None, Utc::now());
        })
        .unwrap();
    let roster = AgentManagementStore::open_default().unwrap();
    let fence = roster.lock_mutations().unwrap();
    assert!(matches!(
        probe
            .finish(SESSION, true, || panic!("used preflight"))
            .unwrap(),
        Outcome::Paused
    ));
    drop(fence);
    drop(probe);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn new_next_step_lease_requires_the_general_writer() {
    use crate::asks::model::{AdmissionLease, LeaseHolder};
    use crate::management::v2::hot_store::{commit_asks, RowChange};
    let (store, dir) = temp_store("probe-lease");
    let _instance = private_authority(&dir);
    store.with_state(|s| s.next_seq = 9).unwrap();
    let Prepared::Probe(mut probe) = store.prepare_pause(SESSION, true).unwrap() else {
        panic!("probe")
    };
    // Simulate a different store writer publishing an orphaned event lease.
    let lease = AdmissionLease {
        cutex_session_id: SESSION.into(),
        holder: LeaseHolder::Event {
            event_id: "gone".into(),
        },
        native_message_id: "test".into(),
        runtime_generation: 1,
        turn_id: None,
        since: Utc::now().to_rfc3339(),
    };
    commit_asks(
        &store.database_path(),
        store.store_generation().unwrap().unwrap(),
        vec![RowChange::Put {
            collection: "next_step_leases".into(),
            key: SESSION.into(),
            value: serde_json::to_vec(&lease).unwrap(),
        }],
    )
    .unwrap();
    let fence = AgentManagementStore::open_default()
        .unwrap()
        .lock_mutations()
        .unwrap();
    assert!(matches!(
        probe
            .finish(SESSION, true, || panic!("skipped lease cleanup"))
            .unwrap(),
        Outcome::Full
    ));
    drop(fence);
    drop(probe);
    let mut calls = 0;
    assert_eq!(
        pause_admission::try_reserve_steer(&store, SESSION, || {
            calls += 1;
            42
        })
        .unwrap(),
        Admission::Ready(Some(42))
    );
    assert_eq!(calls, 1);
    assert!(store
        .inspect(|s| !s.next_step_leases.contains_key(SESSION))
        .unwrap());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn steer_keeps_both_guards_through_identity_reservation_without_copying() {
    let (store, dir) = temp_store("steer-reader");
    let _instance = private_authority(&dir);
    store.with_state(|s| s.next_seq = 2).unwrap();
    let roster = AgentManagementStore::open_default().unwrap();
    let before = super::super::whole_state_copies_on_this_thread();
    let outer = diagnostics::LockGuard::try_acquire(
        store.lock_file().unwrap(),
        diagnostics::Operation::Inspect,
        diagnostics::Mode::Shared,
    )
    .unwrap()
    .unwrap();
    let reserved = pause_admission::try_reserve_steer(&store, SESSION, || {
        assert!(roster.try_lock_delivery_mutations().unwrap().is_none());
        assert!(crate::management::v2::control_timing::admission::under_authority());
        19
    })
    .unwrap();
    assert_eq!(reserved, Admission::Ready(Some(19)));
    drop(outer);
    assert_eq!(super::super::whole_state_copies_on_this_thread(), before);
    let result = pause_admission::try_reserve_steer(&store, SESSION, || {
        assert!(diagnostics::LockGuard::try_acquire_exclusive(
            store.lock_file().unwrap(),
            diagnostics::Operation::Write,
        )
        .unwrap()
        .is_none());
    })
    .unwrap();
    assert_eq!(result, Admission::Ready(Some(())));
    assert!(roster.try_lock_delivery_mutations().unwrap().is_some());
    assert!(store.try_with_state(|_| ()).unwrap().is_some());
    std::fs::remove_dir_all(dir).unwrap();
}

// Isolate both global cache slots from other lib tests. A timing-only
// assertion can miss the cold refresh path if the worker has not yet run.
#[test]
fn admission_refresh_cannot_transfer_wait_from_ordinary_steer() {
    const CHILD: &str = "CUTEX_TEST_STEER_REFRESH_CHILD";
    if crate::config::env::var_os(CHILD).is_none() {
        let name = std::thread::current().name().unwrap().to_owned();
        let result = std::process::Command::new(std::env::current_exe().unwrap())
            .env_remove(crate::config::env::current_name(CHILD).as_ref())
            .env(CHILD, "1")
            .args(["--exact", &name, "--test-threads=1", "--nocapture"])
            .output()
            .unwrap();
        let evidence = String::from_utf8_lossy(&result.stderr);
        assert!(
            result.status.success() && evidence.contains("hot=8 cold=8"),
            "{evidence}"
        );
        eprintln!("{evidence}");
        return;
    }
    let (store, dir) = temp_store("steer-refresh");
    let _instance = private_authority(&dir);
    let roster = AgentManagementStore::open_default().unwrap();
    store.with_state(|s| s.next_seq = 47).unwrap();
    enum Event {
        Waiting,
        Finished,
    }
    for cold in [false, true] {
        for _ in 0..8 {
            if cold {
                store.clear_test_snapshot();
            }
            let refresh = super::super::ASK_STATE_REFRESH.lock().unwrap();
            let (tx, rx) = mpsc::channel();
            let other = AskStore::at(&dir);
            let selection = crate::config::instance::selected().unwrap();
            let worker = std::thread::spawn(move || {
                let _instance = crate::config::instance::scoped_test_selection(selection);
                let signal = tx.clone();
                REFRESH_HOOK.with(|slot| {
                    slot.replace(Some(Box::new(move || {
                        signal.send(Event::Waiting).unwrap();
                    })))
                });
                assert_eq!(pause_admission::gate(&other, SESSION).unwrap(), Gate::Open);
                let result = pause_admission::try_reserve_steer(&other, SESSION, || 47).unwrap();
                assert_eq!(result, Admission::Ready(Some(47)));
                tx.send(Event::Finished).unwrap();
            });
            let first = rx.recv_timeout(Duration::from_secs(5));
            let free = roster.try_lock_delivery_mutations().unwrap().is_some();
            drop(refresh);
            worker.join().unwrap();
            assert!(matches!(first, Ok(Event::Finished)) && free);
        }
    }
    eprintln!("admission refresh: hot=8 cold=8 independent authority available");
    std::fs::remove_dir_all(dir).unwrap();
}

fn project_row(id: &str, pause: Option<&str>) -> crate::asks::project_control::RunControl {
    serde_json::from_value(serde_json::json!({
        "projectId": id, "epoch": 2, "pauseId": pause, "mode": "afterTurn",
        "scope": "members", "membershipRevision": 1, "excludedSessionIds": [],
        "members": [SESSION]
    })).unwrap()
}

#[test]
fn owner_gate_rechecks_project_bytes_and_presence_without_trusting_revision() {
    let (store, dir) = temp_store("gate-committed-projects");
    let _instance = private_authority(&dir);
    store.with_state(|s| {
        s.project_control.projects.insert("p".into(), project_row("p", Some("first")));
        s.project_control.projects.insert("old".into(), project_row("old", None));
    }).unwrap();
    let read = || store.owner_pause_rows(SESSION, false).unwrap().unwrap();
    assert_eq!(read().project_control.projects["p"].pause_id.as_deref(), Some("first"));
    assert_eq!(read().project_control.projects.len(), 1);
    assert_eq!(store.inspect_owner_controls(SESSION, None, |s| s.project_control.projects.len()).unwrap(), 2);
    assert_eq!(store.owner_pause_rows(SESSION, true).unwrap().unwrap().project_control.projects.len(), 2);

    // Independent WAL writer. Neither a generation nor a revision comparison
    // alone can detect these changes. Uncommitted bytes must never be used.
    let writer = rusqlite::Connection::open(store.database_path()).unwrap();
    let write = |bytes: &[u8]| {
        assert_eq!(writer.execute(
            "UPDATE hot_store_rows SET value_json=? WHERE store='asks' AND collection='state' AND row_key='project_control'",
            [bytes],
        ).unwrap(), 1);
    };
    writer.execute_batch("BEGIN IMMEDIATE").unwrap();
    write(br#"{"projects":{}}"#);
    assert!(agent_pause::is_paused(&read(), SESSION));
    writer.execute_batch("COMMIT").unwrap();
    assert!(!agent_pause::is_paused(&read(), SESSION));
    let again = serde_json::json!({"projects":{"p":project_row("p", Some("second"))}});
    write(&serde_json::to_vec(&again).unwrap());
    assert_eq!(read().project_control.projects["p"].pause_id.as_deref(), Some("second"));
    write(br#"{"projects":{"p":{}}}"#);
    assert!(store.owner_pause_rows(SESSION, false).is_err());
    writer.execute("DELETE FROM hot_store_rows WHERE store='asks' AND collection='state' AND row_key='project_control'", []).unwrap();
    assert!(!agent_pause::is_paused(&read(), SESSION));
    let mut state = super::super::AskState::default();
    agent_pause::pause(&mut state, SESSION, "owner", None, Utc::now());
    let row = serde_json::to_vec(&state.presence[SESSION]).unwrap();
    writer.execute("INSERT INTO hot_store_rows VALUES ('asks','presence',?1,?2)", rusqlite::params![SESSION, row]).unwrap();
    assert!(agent_pause::is_paused(&read(), SESSION));
    drop(writer);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
#[ignore = "manual comparison with the r355 owner gate on a large Ask store"]
fn owner_gate_scale() {
    use crate::asks::model::{CloseOutcome, ExecutionState};
    use crate::management::v2::hot_store::Rows;
    let (store, dir) = temp_store("gate-scale");
    let _instance = private_authority(&dir);
    store.with_state(|s| {
        let (mut ask, _) = s.create_ask(super::super::tests::new_ask("seed", &"x".repeat(1024)), Utc::now()).unwrap();
        ask.closed = Some(CloseOutcome::Stopped);
        ask.execution = ExecutionState::Cancelled;
        for i in 0..4096 {
            ask.ask_id = format!("delegation-{i:032x}");
            s.asks.insert(ask.ask_id.clone(), ask.clone().into());
            agent_pause::pause(s, &format!("cutex.other-{i}"), "owner", None, Utc::now());
        }
        s.project_control.projects.insert("live".into(), project_row("live", Some("first")));
    }).unwrap();
    for projects in [0, 1024] {
        if projects > 0 {
            store.with_state(|s| {
                for i in 0..projects {
                    let key = format!("history-{i}");
                    s.project_control.projects.insert(key.clone(), project_row(&key, None));
                }
            }).unwrap();
        }
        let mut samples = [Vec::new(), Vec::new()];
        for i in 0..101 {
            for index in [i % 2, 1 - i % 2] {
                let start = std::time::Instant::now();
                let state = if index == 0 {
                    store.owner_snapshot(|db| {
                        let mut rows = Rows::new();
                        for kind in ["presence", "leases", "pauses"] {
                            super::super::read_ask_row(db, &mut rows, kind, SESSION)?;
                        }
                        for key in ["project_control", "revision"] {
                            super::super::read_ask_row(db, &mut rows, "state", key)?;
                        }
                        super::super::ask_state_from_owned_rows(rows).map(Arc::new)
                    }).unwrap().unwrap()
                } else {
                    store.owner_pause_rows(SESSION, false).unwrap().unwrap()
                };
                assert!(agent_pause::is_paused(&state, SESSION));
                assert!(state.asks.is_empty() && state.presence.is_empty());
                drop(state);
                if i > 0 { samples[index].push(start.elapsed().as_micros()); }
            }
        }
        for (label, values) in ["baseline", "candidate"].into_iter().zip(&mut samples) {
            values.sort_unstable();
            eprintln!("owner gate {label} projects={projects} p50/p95/max us {}/{}/{}", values[49], values[94], values[99]);
        }
    }
    std::fs::remove_dir_all(dir).unwrap();
}

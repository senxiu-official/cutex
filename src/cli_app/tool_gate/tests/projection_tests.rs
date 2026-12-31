use super::*;
use cutex::asks::{
    agent_pause, pause_admission,
    store::{diagnostics, ActionRecord},
};

fn reasons() -> Value {
    cutex::management::v2::control_timing::snapshot()["admission"]["reasons"].clone()
}

fn miss(store: &AskStore, pass: Pass) -> Option<DeferredProjection> {
    reconcile_pass(
        store,
        &mut |_, _, _, _, _, _| panic!("busy projection dispatched"),
        Instant::now,
        pass,
    )
    .unwrap()
}

#[test]
fn recover_one_fresh_projection_before_the_next_drive() {
    if crate::cli_app::test_home::runs_in_private_process(
        "cli_app::tool_gate::tests::projection_tests::recover_one_fresh_projection_before_the_next_drive",
    ) { return; }
    let _serial = serial();
    for reason in ["GateAskLockBusy", "AuthorityBusy"] {
        reset();
        let store = store("recover-projection");
        online(&store, 7, false);
        store
            .with_state(|state| {
                for i in 0..80 {
                    let p = state.presence.entry(format!("cutex.other{i}")).or_default();
                    p.online = true;
                    p.runtime_generation = Some(7);
                }
                for i in 0..2048 {
                    state.actions.insert(
                        format!("history-{i}"),
                        ActionRecord {
                            tool: "fixture".into(),
                            request_sha256: "fixture".into(),
                            result: Some(json!({"index": i})),
                            at: "fixture".into(),
                        },
                    );
                }
            })
            .unwrap();
        let mut opened = 0;
        for _ in 0..12 {
            reconcile_with(
                &store,
                &mut |_, held| {
                    assert!(!held);
                    opened += 1;
                    Ok(Push::Set)
                },
                Instant::now(),
            )
            .unwrap();
        }
        assert_eq!(opened, 81);

        let (entered, ready) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel();
        let other = store.clone();
        let writer = std::thread::spawn(move || {
            let block = || {
                entered.send(()).unwrap();
                released.recv_timeout(Duration::from_secs(10)).unwrap();
            };
            if reason == "GateAskLockBusy" {
                other
                    .with_state(|state| {
                        block();
                        agent_pause::pause(state, S, "owner", None, Utc::now());
                    })
                    .unwrap();
            } else {
                pause_admission::acquire_worker_fence().unwrap();
                block();
                assert!(pause_admission::release_worker_fence());
                pause(&other);
            }
        });
        ready.recv_timeout(Duration::from_secs(10)).unwrap();
        let before = reasons();
        let start = Instant::now();
        let deferred = miss(&store, Pass::Regular);
        assert!(deferred.is_some());
        let elapsed = start.elapsed();
        let active = diagnostics::snapshot()["active"].clone();
        let after = reasons();
        release.send(()).unwrap();
        writer.join().unwrap();
        let collisions = after[reason].as_u64().unwrap() - before[reason].as_u64().unwrap();
        assert!((1..=5).contains(&collisions));
        if reason == "GateAskLockBusy" {
            assert!(active
                .as_array()
                .unwrap()
                .iter()
                .any(|row| row["operation"] == "write"
                    && row["phase"] == "held"
                    && row["mode"] == "exclusive"));
        }
        let mut calls = 0;
        finish_tick(
            crate::cli_app::asks_runtime::TEST_SCHEDULER_TICK,
            deferred,
            |store| {
                let outcome = reconcile_pass(store, &mut |id, held, automatic, generation, _, _| {
                assert_eq!((id, held, automatic, generation), (S, true, true, Some(7)));
                calls += 1;
                eprintln!("{reason} collisions={collisions} first_miss={elapsed:?} first_push={:?} holder={active}", start.elapsed());
                Ok(Push::Set)
            }, Instant::now, Pass::Recovery).unwrap();
                assert!(outcome.is_none());
            },
        );
        assert_eq!(calls, 1);
        assert!(
            miss(&store, Pass::Regular).is_none(),
            "no repeat after success"
        );
        assert_eq!(
            agent_pause(&store).unwrap().automatic_turn_gate,
            Some(Status::Confirmed)
        );
    }
    reset();
}

#[test]
fn recovery_never_chains_or_retries_an_unknown_runtime() {
    if crate::cli_app::test_home::runs_in_private_process(
        "cli_app::tool_gate::tests::projection_tests::recovery_never_chains_or_retries_an_unknown_runtime",
    ) { return; }
    let _serial = serial();
    reset();
    let store = store("recovery-limit");
    online(&store, 7, false);
    let writer = || {
        let file = std::fs::File::open(store.dir().join("asks-v1.lock")).unwrap();
        fs2::FileExt::lock_exclusive(&file).unwrap();
        file
    };
    let lock = writer();
    assert!(miss(&store, Pass::Regular).is_none());
    drop(lock);
    reconcile_with(&store, &mut |_, _| Ok(Push::Set), Instant::now()).unwrap();
    let _lock = writer();
    let deferred = miss(&store, Pass::Regular);
    assert!(deferred.is_some());
    let before = reasons();
    finish_tick(Duration::ZERO, deferred, |store| {
        assert!(miss(store, Pass::Recovery).is_none())
    });
    let after = reasons();
    assert_eq!(
        after["GateAskLockBusy"].as_u64(),
        before["GateAskLockBusy"].as_u64().map(|n| n + 1)
    );
    reset();
}

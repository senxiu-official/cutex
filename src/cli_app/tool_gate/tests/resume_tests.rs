use super::*;
use cutex::asks::{
    project_control as control,
    routing_policy::{RoutingActor, RoutingContext},
};
use cutex::session::model::CutexSessionRuntimeBackend;

#[test]
fn project_resume_to_authorized_open_after_short_writer_collisions() {
    if crate::cli_app::test_home::runs_in_private_process(
        "cli_app::tool_gate::tests::resume_tests::project_resume_to_authorized_open_after_short_writer_collisions",
    ) {
        return;
    }
    let _serial = serial();
    reset();
    let home =
        crate::cli_app::test_home::IsolatedTestHome::new_private("project-resume-open").unwrap();
    home.register_active_session(S, CutexSessionRuntimeBackend::Host, 7);
    let store = AskStore::open_default().unwrap();
    online(&store, 7, false);
    let ctx = RoutingContext {
        project_id: "control".into(),
        authority_epoch: 0,
        current_director: None,
        actor: RoutingActor::Owner,
        operator_may_route: false,
    };
    let pause_id = store
        .with_state(|s| {
            control::pause(
                s,
                &ctx,
                &control::PauseRequest {
                    action_id: "pause".into(),
                    expected_epoch: 0,
                    mode: control::Mode::AfterTurn,
                    scope: control::Scope::All,
                    note: None,
                },
                &control::Membership {
                    revision: 1,
                    members: [S.to_owned()].into(),
                    excluded: Default::default(),
                },
                "private",
                Utc::now(),
            )
            .unwrap();
            s.project_control.projects["control"]
                .pause_id
                .clone()
                .unwrap()
        })
        .unwrap();
    reconcile_bound(
        &store,
        &mut |id, held, automatic, generation, _| {
            assert_eq!((id, held, automatic, generation), (S, true, true, Some(7)));
            Ok(Push::Set)
        },
        Instant::now,
    )
    .unwrap();
    let stamp = store
        .inspect(|s| automatic_gate::stamp(&s.presence[S]))
        .unwrap()
        .unwrap();
    let response = store
        .with_state(|s| {
            control::resume(
                s,
                &ctx,
                &control::ResumeRequest {
                    action_id: "resume".into(),
                    pause_id,
                    expected_epoch: 1,
                },
                "private",
                Utc::now(),
            )
            .unwrap()
        })
        .unwrap();
    let start = Instant::now();
    assert_eq!(response["runControl"]["epoch"], 2);
    let mut inspected = 0;
    let mut opened = None;
    // Only model the scheduler's one-second sleep. No delegation workload,
    // presence refresh or RPC delay is needed to expose lost opportunities.
    for pass in 0..4 {
        // Hold a real writer across entry on the first two ticks. Release
        // independently, so a retry can progress during the same tick.
        let writer = (pass < 2).then(|| {
            let file = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(store.dir().join("asks-v1.lock"))
                .unwrap();
            fs2::FileExt::lock_exclusive(&file).unwrap();
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(40));
                drop(file);
            })
        });
        eprintln!(
            "resume pass={pass} writer={} at={:?}",
            writer.is_some(),
            start.elapsed()
        );
        reconcile_bound(
            &store,
            &mut |id, held, automatic, generation, workflow| {
                assert_eq!(
                    (id, held, automatic, generation, workflow),
                    (S, false, false, Some(7), None)
                );
                inspected += 1;
                eprintln!("inspect={inspected} at={:?}", start.elapsed());
                let _permit = cutex::maintenance::reserve_recipient_dispatch(id)?;
                // The first inspect succeeds, but a reader prevents removal of
                // the old receipt. Never count that as a successful open set.
                let reader = (inspected == 1).then(|| {
                    let file = std::fs::File::open(store.dir().join("asks-v1.lock")).unwrap();
                    fs2::FileExt::lock_shared(&file).unwrap();
                    file
                });
                let result = automatic_gate::validate_update(&store, id, 7, held, automatic);
                if reader.is_some() {
                    assert!(result
                        .as_ref()
                        .is_err_and(cutex::asks::pause_admission::is_deferred));
                }
                result?;
                assert!(opened.replace(start.elapsed()).is_none());
                eprintln!("effective open set at={:?}", opened.unwrap());
                Ok(Push::Set)
            },
            Instant::now,
        )
        .unwrap();
        if let Some(writer) = writer {
            writer.join().unwrap();
        }
        if opened.is_some() {
            break;
        }
        assert_eq!(
            store
                .inspect(|s| automatic_gate::stamp(&s.presence[S]))
                .unwrap(),
            Some(stamp)
        );
        std::thread::sleep(crate::cli_app::asks_runtime::TEST_SCHEDULER_TICK);
    }
    let elapsed = opened.expect("no authorized open set");
    assert_eq!(inspected, 2);
    assert!(store
        .inspect(|s| s.presence[S].automatic_gate.is_none())
        .unwrap());
    reset();
    assert!(
        elapsed <= Duration::from_micros(1_825_690),
        "resume to authorized open took {elapsed:?}"
    );
}

#[test]
fn deferred_open_retry_never_follows_a_changed_intent_or_runtime() {
    if crate::cli_app::test_home::runs_in_private_process(
        "cli_app::tool_gate::tests::resume_tests::deferred_open_retry_never_follows_a_changed_intent_or_runtime",
    ) {
        return;
    }
    use cutex::session::store::{cutex_sessions_path, with_locked_session_rows};
    let _serial = serial();
    for change in [
        "pause",
        "generation",
        "migration",
        "receipt",
        "connection",
        "transport",
    ] {
        reset();
        let home =
            crate::cli_app::test_home::IsolatedTestHome::new_private("open-changed").unwrap();
        home.register_active_session(S, CutexSessionRuntimeBackend::Host, 7);
        let store = AskStore::open_default().unwrap();
        online(&store, 7, false);
        pause(&store);
        reconcile_with(
            &store,
            &mut |_, held| {
                assert!(held);
                Ok(Push::Set)
            },
            Instant::now(),
        )
        .unwrap();
        store
            .with_state(|s| cutex::asks::agent_pause::resume(s, S))
            .unwrap();
        let mut calls = 0;
        reconcile_bound(
            &store,
            &mut |id, held, automatic, generation, _| {
                calls += 1;
                assert_eq!(
                    (id, held, automatic, generation),
                    (S, false, false, Some(7))
                );
                match change {
                    "pause" => {
                        pause(&store);
                    }
                    "generation" => online(&store, 8, false),
                    "migration" => with_locked_session_rows(&cutex_sessions_path()?, |rows| {
                        rows.session_mut(S).unwrap().workspace_migration_id =
                            Some(uuid::Uuid::new_v4());
                        rows.commit().map(|_| ())
                    })?,
                    "receipt" => store
                        .with_state(|s| s.presence.get_mut(S).unwrap().automatic_gate = None)?,
                    "connection" => prepare_before_publish_with(S, true, || Ok(()))?,
                    "transport" => anyhow::bail!("ambiguous transport"),
                    _ => unreachable!(),
                }
                Err(cutex::asks::pause_admission::Deferred.into())
            },
            Instant::now,
        )
        .unwrap();
        assert_eq!(calls, 1, "stale open retry after {change}");
        assert!(!pushed().lock().unwrap().confirmed.contains_key(S));
    }
    reset();
}

#[test]
fn deferred_open_uses_one_extra_slot_and_preserves_ordinary_progress() {
    if crate::cli_app::test_home::runs_in_private_process(
        "cli_app::tool_gate::tests::resume_tests::deferred_open_uses_one_extra_slot_and_preserves_ordinary_progress",
    ) {
        return;
    }
    let _serial = serial();
    reset();
    let home = crate::cli_app::test_home::IsolatedTestHome::new_private("open-fair").unwrap();
    home.register_active_session(S, CutexSessionRuntimeBackend::Host, 7);
    let store = AskStore::open_default().unwrap();
    online(&store, 7, false);
    pause(&store);
    reconcile_with(&store, &mut |_, _| Ok(Push::Set), Instant::now()).unwrap();
    store
        .with_state(|s| {
            cutex::asks::agent_pause::resume(s, S);
            for i in 0..16 {
                let p = s.presence.entry(format!("cutex.a{i:02}")).or_default();
                p.runtime_generation = Some(7);
                p.online = true;
            }
        })
        .unwrap();
    let now = Instant::now();
    let mut attempts = Vec::new();
    for _ in 0..3 {
        let start = attempts.len();
        reconcile_with(
            &store,
            &mut |id, held| {
                assert!(!held);
                attempts.push(id.to_string());
                if id == S {
                    return Err(cutex::asks::pause_admission::Deferred.into());
                }
                Ok(Push::Set)
            },
            now,
        )
        .unwrap();
        assert!(attempts.len() - start <= 8);
    }
    assert_eq!(attempts[..2], [S, S]);
    assert_eq!(
        attempts
            .iter()
            .filter(|id| id.as_str() != S)
            .cloned()
            .collect::<Vec<_>>(),
        (0..16)
            .map(|i| format!("cutex.a{i:02}"))
            .collect::<Vec<_>>()
    );
    reset();
}

fn resumed_native() -> (crate::cli_app::test_home::IsolatedTestHome, AskStore) {
    reset();
    let home = crate::cli_app::test_home::IsolatedTestHome::new_private("deferred-native").unwrap();
    home.register_active_session(S, CutexSessionRuntimeBackend::Host, 7);
    let store = AskStore::open_default().unwrap();
    online(&store, 7, false);
    pause(&store);
    reconcile_with(
        &store,
        &mut |_, held| {
            assert!(held);
            Ok(Push::Set)
        },
        Instant::now(),
    )
    .unwrap();
    store
        .with_state(|s| cutex::asks::agent_pause::resume(s, S))
        .unwrap();
    assert!(store
        .inspect(|s| automatic_gate::stamp(&s.presence[S]).is_some())
        .unwrap());
    (home, store)
}

fn pause_project(store: &AskStore, members: &[String]) -> (RoutingContext, String) {
    let ctx = RoutingContext {
        project_id: "project".into(),
        authority_epoch: 0,
        current_director: None,
        actor: RoutingActor::Owner,
        operator_may_route: false,
    };
    let id = store
        .with_state(|s| {
            control::pause(
                s,
                &ctx,
                &control::PauseRequest {
                    action_id: "pause".into(),
                    expected_epoch: 0,
                    mode: control::Mode::AfterTurn,
                    scope: control::Scope::All,
                    note: None,
                },
                &control::Membership {
                    revision: 1,
                    members: members.iter().cloned().collect(),
                    excluded: Default::default(),
                },
                "private",
                Utc::now(),
            )
            .unwrap();
            s.project_control.projects["project"]
                .pause_id
                .clone()
                .unwrap()
        })
        .unwrap();
    (ctx, id)
}

#[test]
fn project_pause_after_deferred_open_blocks_the_retry() {
    if crate::cli_app::test_home::runs_in_private_process(
        "cli_app::tool_gate::tests::resume_tests::project_pause_after_deferred_open_blocks_the_retry",
    ) {
        return;
    }
    let _serial = serial();
    let (_home, store) = resumed_native();
    let deferred = std::cell::Cell::new(false);
    let mut attempts = 0;
    let now = Instant::now();
    reconcile_bound(
        &store,
        &mut |id, held, automatic, _, _| {
            assert_eq!((id, held, automatic), (S, false, false));
            attempts += 1;
            deferred.set(true);
            Err(cutex::asks::pause_admission::Deferred.into())
        },
        || {
            // The first clock read after Deferred occurs before the retry probe.
            if deferred.replace(false) {
                pause_project(&store, &[S.into()]);
            }
            now
        },
    )
    .unwrap();
    assert_eq!(attempts, 1);
    assert!(!pushed().lock().unwrap().confirmed.contains_key(S));
    let mut closed = false;
    reconcile_bound(
        &store,
        &mut |id, held, automatic, _, _| {
            assert_eq!((id, held, automatic), (S, true, true));
            closed = true;
            Ok(Push::Set)
        },
        || now,
    )
    .unwrap();
    assert!(closed);
    reset();
}

#[test]
fn maintenance_after_deferred_open_denies_the_fresh_recipient_permit() {
    if crate::cli_app::test_home::runs_in_private_process(
        "cli_app::tool_gate::tests::resume_tests::maintenance_after_deferred_open_denies_the_fresh_recipient_permit",
    ) {
        return;
    }
    let _serial = serial();
    let (home, store) = resumed_native();
    assert!(cutex::config::env::var_os("CUTEX_MAINTENANCE_ROOT").is_none());
    let data = cutex::config::paths::config_dir().unwrap();
    assert_eq!(data, home.root().join(".tethys-une"));
    let root = data.with_extension("maintenance-v1");
    let operation = uuid::Uuid::new_v4();
    let host = cutex::platform::host::current_host_name();
    let now = Utc::now();
    let active = json!({
        "hostId":host, "revision":1, "grants":{}, "requests":[],
        "operation":{
            "operationId":operation,"hostId":host,"revision":1,"phase":"draining",
            "planId":"test","fromVersion":"a","toVersion":"b","fromBackend":"a","toBackend":"b","mode":"backendOnly",
            "actor":{"kind":"owner","id":"owner","displayName":"Owner"},
            "startedAt":now,"deadline":now+chrono::TimeDelta::minutes(5),
            "rollbackState":"none","sessions":[],"blockers":[]
        }
    });
    let deferred = std::cell::Cell::new(false);
    let t = Instant::now();
    let mut attempts = 0;
    let mut held_by = None;
    reconcile_bound(
        &store,
        &mut |id, held, automatic, _, _| {
            assert_eq!((id, held, automatic), (S, false, false));
            attempts += 1;
            match cutex::maintenance::reserve_recipient_dispatch(id) {
                Ok(_permit) => {
                    assert_eq!(attempts, 1, "opened through maintenance");
                    deferred.set(true);
                    Err(cutex::asks::pause_admission::Deferred.into())
                }
                Err(error) => {
                    held_by = error
                        .downcast_ref::<cutex::maintenance::Hold>()
                        .unwrap()
                        .operation_id;
                    Err(error)
                }
            }
        },
        || {
            if deferred.replace(false) {
                let mut builder = std::fs::DirBuilder::new();
                #[cfg(unix)]
                {
                    use std::os::unix::fs::DirBuilderExt;
                    builder.mode(0o700);
                }
                builder.create(&root).unwrap();
                #[cfg(windows)]
                cutex::platform::private_fs::secure_directory(&root).unwrap();
                std::fs::write(root.join("state.json"), active.to_string()).unwrap();
            }
            t
        },
    )
    .unwrap();
    assert_eq!((attempts, held_by), (2, Some(operation)));
    assert!(!pushed().lock().unwrap().confirmed.contains_key(S));
    assert!(store
        .inspect(|s| s.presence[S].automatic_gate.is_some())
        .unwrap());
    reset();
}

#[test]
fn open_retry_respects_the_exact_250ms_boundary() {
    if crate::cli_app::test_home::runs_in_private_process(
        "cli_app::tool_gate::tests::resume_tests::open_retry_respects_the_exact_250ms_boundary",
    ) {
        return;
    }
    let _serial = serial();
    for (elapsed, expected) in [(249, 2), (250, 1), (251, 1)] {
        let (_home, store) = resumed_native();
        let start = Instant::now();
        let time = std::cell::Cell::new(start);
        let mut attempts = 0;
        reconcile_bound(
            &store,
            &mut |id, held, automatic, _, _| {
                assert_eq!((id, held, automatic), (S, false, false));
                attempts += 1;
                time.set(start + Duration::from_millis(elapsed));
                Err(cutex::asks::pause_admission::Deferred.into())
            },
            || time.get(),
        )
        .unwrap();
        assert_eq!(attempts, expected, "first attempt finished at {elapsed}ms");
    }
    reset();
}

#[test]
fn slow_projection_keeps_eight_push_slots_for_a_22_member_project_resume() {
    let _serial = serial();
    reset();
    let store = store("slow-projection");
    let ids: Vec<_> = (0..22).map(|n| format!("cutex.project{n:02}")).collect();
    store
        .with_state(|s| {
            for id in &ids {
                let p = s.presence.entry(id.clone()).or_default();
                p.online = true;
                p.runtime_generation = Some(7);
            }
        })
        .unwrap();
    let (ctx, pause_id) = pause_project(&store, &ids);
    let now = Instant::now();
    for _ in 0..3 {
        reconcile_with(
            &store,
            &mut |_, held| {
                assert!(held);
                Ok(Push::Set)
            },
            now,
        )
        .unwrap();
    }
    assert!(store
        .inspect(|s| ids
            .iter()
            .all(|id| automatic_gate::stamp(&s.presence[id]).is_some()))
        .unwrap());
    store
        .with_state(|s| {
            control::resume(
                s,
                &ctx,
                &control::ResumeRequest {
                    action_id: "resume".into(),
                    pause_id,
                    expected_epoch: 1,
                },
                "private",
                Utc::now(),
            )
            .unwrap()
        })
        .unwrap();
    let mut opened = std::collections::BTreeSet::new();
    let mut counts = Vec::new();
    for round in 0..3 {
        let start = now + Duration::from_secs(round);
        let first_clock = std::cell::Cell::new(true);
        let before = opened.len();
        reconcile_bound(
            &store,
            &mut |id, held, automatic, generation, _| {
                assert_eq!((held, automatic, generation), (false, false, Some(7)));
                assert!(opened.insert(id.to_owned()), "duplicate open for {id}");
                Ok(Push::Set)
            },
            || {
                // First clock read starts the projection, all subsequent reads
                // see 300 ms spent before the first push, then negligible RPC time.
                if first_clock.replace(false) {
                    start
                } else {
                    start + Duration::from_millis(300)
                }
            },
        )
        .unwrap();
        counts.push(opened.len() - before);
    }
    eprintln!("300ms projection, 22 resumed members: {counts:?}");
    assert_eq!(counts, [8, 8, 6]);
    assert_eq!(opened.into_iter().collect::<Vec<_>>(), ids);
    reset();
}

#[test]
fn projection_deferral_stops_at_the_probe_limit_or_deadline() {
    if crate::cli_app::test_home::runs_in_private_process(
        "cli_app::tool_gate::tests::resume_tests::projection_deferral_stops_at_the_probe_limit_or_deadline",
    ) {
        return;
    }
    let _serial = serial();
    let (_home, _store) = resumed_native();
    for (duration, expected) in [(0, 5), (125, 1)] {
        let now = Instant::now();
        let time = std::cell::Cell::new(now);
        let mut probes = 0;
        let rows = project_with_retry::<()>(
            || {
                probes += 1;
                time.set(now + Duration::from_millis(duration));
                Ok(None)
            },
            || time.get(),
        )
        .unwrap();
        assert_eq!(rows, None);
        assert_eq!(probes, expected);
    }
    reset();
}

#[test]
fn deferred_project_close_finishes_before_the_next_drive_without_taking_a_push_slot() {
    if crate::cli_app::test_home::runs_in_private_process(
        "cli_app::tool_gate::tests::resume_tests::deferred_project_close_finishes_before_the_next_drive_without_taking_a_push_slot",
    ) {
        return;
    }
    let _serial = serial();
    reset();
    let store = store("gate-local-reply");
    online(&store, 7, false);
    let others: Vec<_> = (0..9).map(|i| format!("cutex.next{i}")).collect();
    store
        .with_state(|s| {
            for id in &others {
                let p = s.presence.entry(id.clone()).or_default();
                p.online = true;
                p.runtime_generation = Some(7);
            }
        })
        .unwrap();
    let (ctx, _) = pause_project(&store, &[S.to_owned()]);
    let phase = || {
        store
            .inspect(|s| control::view(s, &ctx)["phase"].clone())
            .unwrap()
    };
    let start = Instant::now();
    let mut blocker = None;
    let mut pushed_ids = Vec::new();
    let mut released = None;
    reconcile_with(
        &store,
        &mut |id, held| {
            pushed_ids.push(id.to_owned());
            if id == S {
                assert!(held);
                let f = std::fs::File::open(store.dir().join("asks-v1.lock"))?;
                fs2::FileExt::lock_shared(&f)?;
                blocker = Some(f);
            } else if let Some(f) = blocker.take() {
                assert_eq!(pushed().lock().unwrap().schedule.reply(S), Some(Push::Set));
                drop(f);
                assert_eq!(phase(), "pausing");
                released = Some(Instant::now());
            }
            Ok(Push::Set)
        },
        start,
    )
    .unwrap();
    let elapsed = released.unwrap().elapsed();
    let first = phase();
    eprintln!(
        "local acknowledgement after writer release {elapsed:?}, phase {first}, RPCs {}",
        pushed_ids.len()
    );
    assert_eq!(pushed_ids.len(), 8);
    assert_eq!(pushed_ids[0], S);
    assert_eq!(pushed_ids[1..], others[..7]);
    // Reconcile the remaining two ordinary sessions. Never resend the Set.
    reconcile_with(
        &store,
        &mut |id, _| {
            pushed_ids.push(id.to_owned());
            Ok(Push::Set)
        },
        start + Duration::from_secs(6),
    )
    .unwrap();
    assert_eq!(pushed_ids[1..], others);
    assert_eq!(phase(), "paused");
    assert_eq!(
        first, "paused",
        "local contention cost a full scheduler pass"
    );
    reset();
}

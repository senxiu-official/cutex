use super::*;
use cutex::asks::{
    project_control as control,
    routing_policy::{RoutingActor, RoutingContext},
};
use cutex::session::model::CutexSessionRuntimeBackend;
use std::io::Read;
use std::sync::{mpsc, Arc};

fn post_resume(pause_id: &str) -> Value {
    use cutex::management::v2::delegations;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let mut client = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (mut server, _) = listener.accept().unwrap();
    let request = cutex::http::server::SimpleHttpRequest {
        method: "POST".into(),
        path: "/v2/projects/control/resume".into(),
        headers: Default::default(),
        body: serde_json::to_vec(
            &json!({"actionId":"resume-control","pauseId":pause_id,"expectedEpoch":1}),
        )
        .unwrap(),
    };
    delegations::handle(
        &mut server,
        &request,
        delegations::parse_path(&request.path).unwrap(),
    )
    .unwrap();
    drop(server);
    let mut response = String::new();
    client.read_to_string(&mut response).unwrap();
    let (head, body) = response.split_once("\r\n\r\n").unwrap();
    assert!(head.starts_with("HTTP/1.1 200"), "{response}");
    serde_json::from_str(body).unwrap()
}

fn project_fixture() -> (
    crate::cli_app::test_home::IsolatedTestHome,
    AskStore,
    String,
) {
    reset();
    let home = crate::cli_app::test_home::IsolatedTestHome::new_private("resume-signal").unwrap();
    home.register_active_session(S, CutexSessionRuntimeBackend::Host, 7);
    // Keep project authority in the same instance as the registered session.
    let root = cutex::config::paths::runtime_dir().unwrap().join("agent-management/v1");
    assert_eq!(root, home.root().join(".tethys-une/runtime/agent-management/v1"));
    std::fs::create_dir_all(&root).unwrap();
    std::fs::write(root.join("agent-management-v1.json"),json!({
        "schema":"cutex/agent-management-store/v1","store_revision":1,
        "projects":{"control":{"project_id":"control","authorized_director_session":"cutex.director",
            "authority_epoch":1,"updated_at":"2026-11-05T00:00:00Z"}},
        "agents":{},"actions":{},"authority_receipts":{},"failure_events":{},"current_project_memberships":{}
    }).to_string()).unwrap();
    cutex::agent_management::AgentManagementStore::open_default()
        .unwrap()
        .import_now()
        .unwrap();
    let store = AskStore::open_default().unwrap();
    online(&store, 7, false);
    let ctx = RoutingContext {
        project_id: "control".into(),
        authority_epoch: 1,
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
                    action_id: "pause-control".into(),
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
    assert!(store
        .inspect(|s| automatic_gate::stamp(&s.presence[S]).is_some())
        .unwrap());
    (home, store, pause_id)
}

use cutex::asks::automatic_gate::resume::Reopen;

type Adapter = Arc<
    dyn Fn(&str, bool, bool, Option<u64>, Option<u64>, Option<&Reopen>) -> anyhow::Result<Push>
        + Send
        + Sync,
>;

fn scheduler_load(
    store: AskStore,
    adapter: Adapter,
    busy: mpsc::Receiver<()>,
) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        // The scheduler is busy in unrelated work until the test releases it.
        busy.recv_timeout(Duration::from_secs(8)).unwrap();
        reconcile_bound(
            &store,
            &mut |id, held, automatic, generation, workflow| {
                adapter(id, held, automatic, generation, workflow, None)
            },
            Instant::now,
        )
        .unwrap();
    })
}

#[test]
fn committed_project_resume_opens_before_a_busy_scheduler_can_inspect() {
    if crate::cli_app::test_home::runs_in_private_process(
        "cli_app::tool_gate::tests::resume_signal_tests::committed_project_resume_opens_before_a_busy_scheduler_can_inspect",
    ) {
        return;
    }
    let _serial = serial();
    let (_home, store, pause_id) = project_fixture();
    let (tx, rx) = mpsc::channel();
    let (locked, lock_ready) = mpsc::channel();
    let first_inspection = Mutex::new(Some(lock_ready));
    let db = store.clone();
    let adapter: Adapter = Arc::new(move |id, held, automatic, generation, workflow, hint| {
        assert_eq!(
            (id, held, automatic, generation, workflow),
            (S, false, false, Some(7), None)
        );
        tx.send(("inspect", Instant::now())).unwrap();
        // Contend before authorization. Acquiring the fixture lock between
        // the native open and hint.finish instead simulates a lost receipt,
        // whose recovery is exercised by the busy-cleanup test below.
        if hint.is_some() {
            if let Some(ready) = first_inspection.lock().unwrap().take() {
                ready.recv_timeout(Duration::from_secs(3)).unwrap();
            }
        }
        let _permit = cutex::maintenance::reserve_recipient_dispatch(id)?;
        if let Some(hint) = hint {
            automatic_gate::validate_stamped_open(&db, id, 7, hint.stamp(), Some(hint))?;
        } else {
            automatic_gate::validate_update(&db, id, 7, held, automatic)?;
        }
        tx.send(("open", Instant::now())).unwrap();
        Ok(Push::Set)
    });
    let fast = adapter.clone();
    let (subscription, threads) = resume::launch(
        store.clone(),
        Arc::new(move |hint| {
            fast(
                hint.session(),
                false,
                false,
                Some(hint.generation()),
                None,
                Some(hint),
            )
        }),
    )
    .unwrap();
    let (release, busy) = mpsc::channel();
    let task = scheduler_load(store.clone(), adapter, busy);
    let response = post_resume(&pause_id);
    let start = Instant::now();
    assert_eq!(response["runControl"]["epoch"], 2);
    let lock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(store.dir().join("asks-v1.lock"))
        .unwrap();
    fs2::FileExt::lock_exclusive(&lock).unwrap();
    locked.send(()).unwrap();
    std::thread::sleep(Duration::from_millis(100));
    drop(lock);
    let replay = post_resume(&pause_id);
    assert_eq!(replay["receipt"], response["receipt"]);
    std::thread::sleep(Duration::from_millis(2200).saturating_sub(start.elapsed()));
    eprintln!("scheduler released at {:?}", start.elapsed());
    release.send(()).unwrap();
    task.join().unwrap();
    drop(subscription);
    for thread in threads {
        thread.join().unwrap();
    }
    let events: Vec<_> = rx
        .try_iter()
        .map(|(kind, at)| (kind, at.saturating_duration_since(start)))
        .collect();
    eprintln!("resume_to_gate={events:?}");
    let first = events.iter().find(|e| e.0 == "inspect").unwrap().1;
    let opens: Vec<_> = events.iter().filter(|e| e.0 == "open").collect();
    assert_eq!(
        opens.len(),
        1,
        "one native set despite replay and normal scheduler"
    );
    assert!(store
        .inspect(|s| s.presence[S].automatic_gate.is_none())
        .unwrap());
    reset();
    let target = Duration::from_micros(1_825_690);
    assert!(
        first <= target,
        "already over budget before first inspect: {first:?}"
    );
    assert!(opens[0].1 <= target, "authorized open over budget");
}

#[test]
fn replay_does_not_enqueue_and_only_one_authorized_writer_can_consume_the_stamp() {
    if crate::cli_app::test_home::runs_in_private_process(
        "cli_app::tool_gate::tests::resume_signal_tests::replay_does_not_enqueue_and_only_one_authorized_writer_can_consume_the_stamp",
    ) {
        return;
    }
    let _serial = serial();
    let (_home, store, pause_id) = project_fixture();
    let (_listener, rx) = automatic_gate::resume::subscribe(&store).unwrap();
    let response = post_resume(&pause_id);
    let hint = rx.try_recv().unwrap();
    assert_eq!(hint.session(), S);
    assert!(hint.current(&store).unwrap());
    assert_eq!(response["receipt"], post_resume(&pause_id)["receipt"]);
    assert!(rx.try_recv().is_err());
    automatic_gate::validate_stamped_open(&store, S, 7, hint.stamp(), None).unwrap();
    assert!(!hint.current(&store).unwrap());
    assert!(
        automatic_gate::validate_stamped_open(&store, S, 7, hint.stamp(), Some(&hint)).is_err()
    );
    reset();
}

#[test]
fn resume_hint_cannot_follow_repause_or_replacement() {
    if crate::cli_app::test_home::runs_in_private_process(
        "cli_app::tool_gate::tests::resume_signal_tests::resume_hint_cannot_follow_repause_or_replacement",
    ) {
        return;
    }
    let _serial = serial();
    for replace in [false, true] {
        let (_home, store, pause_id) = project_fixture();
        let (_listener, rx) = automatic_gate::resume::subscribe(&store).unwrap();
        post_resume(&pause_id);
        let hint = rx.try_recv().unwrap();
        assert!(hint.current(&store).unwrap());
        if replace {
            online(&store, 8, false);
        } else {
            pause(&store);
        }
        assert!(!hint.current(&store).unwrap());
        assert!(
            automatic_gate::validate_stamped_open(&store, S, 7, hint.stamp(), Some(&hint)).is_err()
        );
        assert!(store
            .inspect(|s| s.presence[S].automatic_gate.is_some())
            .unwrap());
    }
    reset();
}

#[test]
fn inflight_resume_excludes_regular_reconciliation_and_fresh_writes_are_checked_again() {
    if crate::cli_app::test_home::runs_in_private_process(
        "cli_app::tool_gate::tests::resume_signal_tests::inflight_resume_excludes_regular_reconciliation_and_fresh_writes_are_checked_again",
    ) {
        return;
    }
    let _serial = serial();
    let (_home, store, pause_id) = project_fixture();
    let db = store.clone();
    let (entered, ready) = mpsc::channel();
    let (go, waiting) = mpsc::channel();
    let waiting = Mutex::new(waiting);
    let (subscription, threads) = resume::launch(
        store.clone(),
        Arc::new(move |hint| {
            entered.send(()).unwrap();
            waiting
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(3))
                .unwrap();
            let _permit = cutex::maintenance::reserve_recipient_dispatch(S)?;
            assert!(
                automatic_gate::validate_stamped_open(&db, S, 7, hint.stamp(), Some(hint)).is_err()
            );
            anyhow::bail!("superseded")
        }),
    )
    .unwrap();
    post_resume(&pause_id);
    ready.recv_timeout(Duration::from_secs(3)).unwrap();
    reconcile_with(&store, &mut |_, _| panic!("double push"), Instant::now()).unwrap();
    // The RPC callback owns neither the store nor the scheduler mutex.
    pause(&store);
    go.send(()).unwrap();
    drop(subscription);
    for t in threads {
        t.join().unwrap();
    }
    assert!(!pushed().lock().unwrap().confirmed.contains_key(S));
    assert!(store
        .inspect(|s| s.presence[S].agent_pause.is_some())
        .unwrap());
    reset();
}

#[test]
fn repeated_local_contention_is_bounded_and_never_consumes_the_receipt() {
    if crate::cli_app::test_home::runs_in_private_process(
        "cli_app::tool_gate::tests::resume_signal_tests::repeated_local_contention_is_bounded_and_never_consumes_the_receipt",
    ) {
        return;
    }
    let _serial = serial();
    let (_home, store, pause_id) = project_fixture();
    let (tx, rx) = mpsc::channel();
    let (subscription, threads) = resume::launch(
        store.clone(),
        Arc::new(move |_| {
            tx.send(()).unwrap();
            Err(cutex::asks::pause_admission::Deferred.into())
        }),
    )
    .unwrap();
    let result = post_resume(&pause_id);
    assert_eq!(result["runControl"]["epoch"], 2);
    drop(subscription);
    for t in threads {
        t.join().unwrap();
    }
    let attempts = rx.try_iter().count();
    assert!((2..=24).contains(&attempts), "bounded attempts: {attempts}");
    assert!(store
        .inspect(|s| s.presence[S].automatic_gate.is_some())
        .unwrap());
    reset();
}

#[test]
fn lost_signal_reply_or_busy_cleanup_invalidates_a_remote_open_cache_without_resetting_backoff() {
    if crate::cli_app::test_home::runs_in_private_process(
        "cli_app::tool_gate::tests::resume_signal_tests::lost_signal_reply_or_busy_cleanup_invalidates_a_remote_open_cache_without_resetting_backoff",
    ) {
        return;
    }
    let _serial = serial();
    for busy_cleanup in [false, true] {
        let (_home, store, pause_id) = project_fixture();
        let (_listener, rx) = automatic_gate::resume::subscribe(&store).unwrap();
        post_resume(&pause_id);
        let hint = rx.try_recv().unwrap();
        automatic_gate::validate_stamped_open(&store, S, 7, hint.stamp(), Some(&hint)).unwrap();
        let marker = hint.claimed().unwrap();
        assert_ne!(marker, hint.stamp());
        // A concurrent process can see either old or new stamp. Neither
        // selection may issue a second set during the original set.
        assert!(automatic_gate::validate_stamped_open(&store, S, 7, hint.stamp(), None).is_err());
        let busy = automatic_gate::validate_stamped_open(&store, S, 7, marker, None).unwrap_err();
        assert!(cutex::asks::pause_admission::is_deferred(&busy));
        if busy_cleanup {
            let lock = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(store.dir().join("asks-v1.lock"))
                .unwrap();
            fs2::FileExt::lock_exclusive(&lock).unwrap();
            hint.finish(&store).unwrap();
            drop(lock);
        }
        // Age only the in-flight timestamp. The original worker either
        // never got a reply, or got a reply but could not retire its claim.
        store
            .with_state(|s| {
                let p = s.presence.get_mut(S).unwrap();
                assert_eq!(automatic_gate::stamp(p), Some(marker));
                let mut value = serde_json::to_value(&p.automatic_gate).unwrap();
                assert!(value["reopening_at_ms"].is_number());
                value["reopening_at_ms"] = json!(0);
                p.automatic_gate = serde_json::from_value(value).unwrap();
            })
            .unwrap();
        reset();
        pushed()
            .lock()
            .unwrap()
            .confirmed
            .insert(S.into(), (Some(7), false, false));
        let start = Instant::now();
        let mut attempts = 0;
        for elapsed in [0, 1, 2, 3] {
            reconcile_stamped(
                &store,
                &mut |id, held, automatic, generation, _, stamp| {
                    assert_eq!(
                        (id, held, automatic, generation, stamp),
                        (S, false, false, Some(7), Some(marker))
                    );
                    attempts += 1;
                    anyhow::bail!("transport down")
                },
                || start + Duration::from_secs(elapsed),
            )
            .unwrap();
        }
        assert_eq!(attempts, 2, "one retry then the same demand must cool down");
        reconcile_stamped(
            &store,
            &mut |id, _, _, _, _, stamp| {
                automatic_gate::validate_stamped_open(&store, id, 7, stamp.unwrap(), None)?;
                Ok(Push::Set)
            },
            || start + RETRY + Duration::from_secs(2),
        )
        .unwrap();
        assert!(store
            .inspect(|s| s.presence[S].automatic_gate.is_none())
            .unwrap());
        reconcile_with(
            &store,
            &mut |_, _| panic!("already opened"),
            start + RETRY + Duration::from_secs(3),
        )
        .unwrap();
        reset();
    }
}

#[test]
fn another_project_stays_paused_and_rejoining_during_open_needs_a_fresh_close() {
    if crate::cli_app::test_home::runs_in_private_process(
        "cli_app::tool_gate::tests::resume_signal_tests::another_project_stays_paused_and_rejoining_during_open_needs_a_fresh_close",
    ) {
        return;
    }
    let _serial = serial();
    let (_home, store, pause_id) = project_fixture();
    let second = RoutingContext {
        project_id: "secondary".into(),
        authority_epoch: 1,
        current_director: None,
        actor: RoutingActor::Owner,
        operator_may_route: false,
    };
    let members = control::Membership {
        revision: 3,
        members: [S.to_owned()].into(),
        excluded: Default::default(),
    };
    store
        .with_state(|s| {
            control::pause(
                s,
                &second,
                &control::PauseRequest {
                    action_id: "pause-other".into(),
                    expected_epoch: 0,
                    mode: control::Mode::AfterTurn,
                    scope: control::Scope::Members,
                    note: None,
                },
                &members,
                "private",
                Utc::now(),
            )
            .unwrap();
        })
        .unwrap();
    reconcile_with(
        &store,
        &mut |_, held| {
            assert!(held);
            Ok(Push::Set)
        },
        Instant::now(),
    )
    .unwrap();
    let (_listener, rx) = automatic_gate::resume::subscribe(&store).unwrap();
    post_resume(&pause_id);
    let hint = rx.try_recv().unwrap();
    assert!(
        !hint.current(&store).unwrap(),
        "the second pause still applies"
    );
    assert!(
        automatic_gate::validate_stamped_open(&store, S, 7, hint.stamp(), Some(&hint)).is_err()
    );
    // Supply the effective membership snapshots directly. The second pause
    // and its ID persist throughout the temporary role exclusion.
    store
        .with_state(|s| {
            let other = s.project_control.projects.get_mut("secondary").unwrap();
            other.excluded_session_ids.insert(S.into());
            other.members.remove(S);
        })
        .unwrap();
    automatic_gate::validate_stamped_open(&store, S, 7, hint.stamp(), Some(&hint)).unwrap();
    store
        .with_state(|s| {
            control::reconcile(s, "secondary", &members);
            assert_eq!(control::view(s, &second)["phase"], "pausing");
        })
        .unwrap();
    let mut closes = 0;
    reconcile_bound(
        &store,
        &mut |id, held, automatic, _, _| {
            assert_eq!((id, held, automatic), (S, true, true));
            closes += 1;
            Ok(Push::Set)
        },
        Instant::now,
    )
    .unwrap();
    assert_eq!(closes, 1);
    hint.finish(&store).unwrap();
    store
        .inspect(|s| {
            assert_eq!(control::view(s, &second)["phase"], "paused");
            assert_eq!(automatic_gate::stamp(&s.presence[S]), hint.claimed());
        })
        .unwrap();
    reset();
}

#[test]
fn delayed_open_cleanup_cannot_retire_the_same_stamp_and_intent_after_close_ack() {
    if crate::cli_app::test_home::runs_in_private_process(
        "cli_app::tool_gate::tests::resume_signal_tests::delayed_open_cleanup_cannot_retire_the_same_stamp_and_intent_after_close_ack",
    ) {
        return;
    }
    let _serial = serial();
    let (_home, store, pause_id) = project_fixture();
    let (_listener, rx) = automatic_gate::resume::subscribe(&store).unwrap();
    post_resume(&pause_id);
    let hint = rx.try_recv().unwrap();
    automatic_gate::validate_stamped_open(&store, S, 7, hint.stamp(), Some(&hint)).unwrap();
    let mut active = store
        .inspect(|s| serde_json::to_value(&s.presence[S].automatic_gate).unwrap())
        .unwrap();
    assert!(active["reopening_at_ms"].is_number());
    active["reopening_at_ms"] = json!(0);
    store
        .with_state(|s| {
            s.presence.get_mut(S).unwrap().automatic_gate =
                serde_json::from_value(active.clone()).unwrap();
        })
        .unwrap();
    hint.finish(&store).unwrap();
    assert_eq!(
        store
            .inspect(|s| automatic_gate::stamp(&s.presence[S]))
            .unwrap(),
        hint.claimed()
    );
    // Force exactly the same intent, even though new pause requests
    // normally have fresh IDs. acknowledge_reply deliberately reuses stamp.
    let intent: automatic_gate::Intent = serde_json::from_value(active).unwrap();
    store
        .with_state(|s| {
            let control = s.project_control.projects.get_mut("control").unwrap();
            control.pause_id = Some(pause_id.clone());
            control.members.insert(S.into());
            assert!(automatic_gate::acknowledge(
                s,
                S,
                &intent,
                Status::Confirmed
            ));
        })
        .unwrap();
    hint.finish(&store).unwrap();
    store
        .inspect(|s| {
            assert_eq!(automatic_gate::stamp(&s.presence[S]), hint.claimed());
            let value = serde_json::to_value(&s.presence[S].automatic_gate).unwrap();
            assert_eq!(value["status"], "confirmed");
            assert!(value.get("reopening_at_ms").is_none());
        })
        .unwrap();
    reset();
}

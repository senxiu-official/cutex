//! Two private directions use the real peer token gate, AskStore, event
//! projection and worker. Neither the installation nor a real peer is used.
use super::*;
use crate::asks::{
    continuation::{self as c, stall::current, STALL_WAKES},
    model::{AskRecord, ExecutionState, Notify, Requester},
    store::{AskState, AskStore},
};
use crate::peers::{
    self, model::Inbound, stall as transport, store::Peer, wire::WireEventV1, worker,
};
use chrono::Utc;

struct Identity(Option<String>);
impl Identity {
    fn set(id: &str) -> Self {
        Self(crate::management::instance::PEER_FIXTURE_ID.with(|v| v.replace(Some(id.into()))))
    }
}
impl Drop for Identity {
    fn drop(&mut self) {
        crate::management::instance::PEER_FIXTURE_ID.with(|v| v.replace(self.0.take()));
    }
}
fn host() -> Peer {
    let mut p = peer();
    p.features.push(transport::FEATURE.into());
    p.negotiated_features.push(transport::FEATURE.into());
    p.last_seen_at = Some(Utc::now().to_rfc3339());
    p
}

fn fixture(requester: &Peer, handler: &Peer) -> (AskRecord, AskRecord) {
    let (_, mut mirror, _) = peers::tests::remote_record();
    let owner = mirror.requester_session().unwrap().to_owned();
    mirror.options.notify = Notify::Passive;
    mirror.execution = ExecutionState::Running;
    mirror.hold = None;
    let remote = mirror.remote.as_mut().unwrap();
    remote.peer_id = handler.peer_id.clone();
    remote.request.requester.cutex_session_id = owner.clone();
    remote.request.options = mirror.options.clone();
    remote.request.request_sha256 = remote.request.digest();
    remote.sync.accepted = true;
    let mut task = mirror.clone();
    task.requester = Requester::Peer {
        peer_id: requester.peer_id.clone(),
        cutex_session_id: owner,
        name: None,
        label: requester.label.clone(),
    };
    task.peer_inbound = Some(Inbound {
        hourly_exempt: false,
        dead_letters: vec![],
        queued_at: None,
        result_undeliverable: false,
        delivery_stopped: false,
        last_error: None,
        request: task.remote.take().unwrap().request,
        peer_deliveries: vec![],
        received_ops: vec![],
        next_attempt_at: None,
        failures: 0,
    });
    (mirror, task)
}

fn pause(store: &AskStore, mut task: AskRecord) {
    let now = Utc::now();
    let id = task.ask_id.clone();
    let who = task.target_cutex_session_id.clone();
    let attempt = c::AttemptIdentity {
        delegation_id: id.clone(),
        attempt_id: format!("{id}#1"),
        owner_session_id: who.clone(),
        runtime_generation: 1,
        parent_turn_id: "turn".into(),
    };
    let guards = c::Guards {
        online: true,
        permission_valid: true,
        occurrence_valid: true,
        ..Default::default()
    };
    let request = c::DeclareRequest {
        action_id: "timer-after".into(),
        expected_attempt_id: attempt.attempt_id.clone(),
        expected_revision: None,
        note: "SECRET-NEVER-FORWARD".into(),
        wake: None,
    };
    let data = &mut task.bounded_continuation;
    data.declare(
        &c::Actor::Agent { session_id: who },
        &attempt,
        &request,
        false,
        c::Guards {
            running_turn: true,
            ..guards
        },
        c::ConditionSupport::default(),
        now,
    )
    .unwrap();
    data.end_turn(&attempt, c::EndKind::Normal, None, guards, now, None);
    let record = data.current.as_mut().unwrap();
    record.empty_wakes = STALL_WAKES - 1;
    record.last_progress_at = Some(now - chrono::Duration::minutes(60));
    assert_eq!(record.state, c::Phase::Waiting);
    // A persisted productive turn followed by empty wakes. Only the bounded
    // observation may leave this store, never the declaration text.
    let mut saved = json!(&*data);
    saved["lastProgress"] = json!({"kind":"steps","done":4,"total":9});
    *data = serde_json::from_value(saved).unwrap();
    store
        .with_state(|state| {
            state.asks.insert(id.clone(), task.into());
            state.update_ask(&id, now, |a| {
                a.bounded_continuation.record_wake_progress(false, false, None)
            });
            c::runtime::changed_and_notice(state, &id, None, now);
            assert_eq!(current(&state.asks[&id]).unwrap().empty_wakes, 8);
        })
        .unwrap();
}

fn frame(store: &AskStore, peer: &Peer, id: &str) -> Vec<WireEventV1> {
    let s = store.snapshot().unwrap();
    let a = &s.asks[id];
    let mut items: Vec<_> = a
        .peer_inbound
        .as_ref()
        .unwrap()
        .peer_deliveries
        .iter()
        .map(WireEventV1::from)
        .collect();
    assert_eq!(items.len(), 1);
    assert!(transport::attach(store, peer, a, &mut items, chrono::Duration::hours(24)).unwrap());
    items
}
fn seed(mirror: AskRecord) -> AskStore {
    let s = AskStore::open_default().unwrap();
    s.with_state(|state| {
        state.asks.insert(mirror.ask_id.clone(), mirror.into());
    })
    .unwrap();
    s
}

fn exchange_event(key: &str, handler: &Peer, payload: &Value) -> (u16, Value) {
    exchange(
        true,
        "POST",
        "/peer/v1/events",
        Some(key),
        Some(&handler.peer_id),
        payload,
    )
}

#[test]
fn stall_rejects_wrong_credential_peer_rebinding_expiry_and_stale_resurrection() {
    let _home_lock = crate::config::paths::test_home_env_lock();
    let private = PrivateInstance::new();
    let (requester, mut handler) = (host(), host());
    let key = token::generate();
    handler.inbound_token_sha256 = token::hash(&key);
    let peers = Store::open().unwrap();
    peers.insert(handler.clone(), &token::generate()).unwrap();
    let (mirror, task) = fixture(&requester, &handler);
    let id = mirror.ask_id.clone();
    let source = AskStore::at(private.root.join("isolated-source"));
    pause(&source, task);
    let store = seed(mirror);
    let sent = frame(&source, &requester, &id);
    let mut body = json!({"fromInstanceId":handler.peer_id,"events":sent});
    assert!(!body.to_string().contains("SECRET-NEVER-FORWARD"));
    let stamp = body["events"][0]["snapshot"]["stall"].clone();
    assert_eq!(stamp["emptyWakes"], 8);
    assert_eq!(
        stamp["progress"],
        json!({"kind":"steps","done":4,"total":9})
    );
    assert!(stamp["pausedAt"].is_string() && stamp["lastProgressAt"].is_string());
    assert_eq!(exchange_event(&token::generate(), &handler, &body).0, 401);
    let mut bad = body.clone();
    bad["fromInstanceId"] = json!(requester.peer_id);
    assert_eq!(exchange_event(&key, &handler, &bad).0, 401);
    let mut impostor = host();
    impostor.label = "wrong-peer".into();
    let fake = token::generate();
    impostor.inbound_token_sha256 = token::hash(&fake);
    peers.insert(impostor.clone(), &token::generate()).unwrap();
    bad["fromInstanceId"] = json!(impostor.peer_id);
    assert_eq!(exchange_event(&fake, &impostor, &bad).0, 404);
    bad = body.clone();
    bad["events"][0]["revision"] = json!(100);
    assert_eq!(exchange_event(&key, &handler, &bad).0, 400);
    for (field, value) in [
        ("requestSha256", json!("0".repeat(64))),
        (
            "expiresAt",
            json!(Utc::now() - chrono::Duration::seconds(1)),
        ),
        ("pausedAt", json!(Utc::now() - chrono::Duration::days(3))),
        ("pausedAt", json!(Utc::now() + chrono::Duration::days(1))),
        (
            "lastProgressAt",
            json!(Utc::now() + chrono::Duration::minutes(1)),
        ),
        ("emptyWakes", json!(7)),
        ("budgetEpoch", json!(0)),
        ("revision", json!(0)),
    ] {
        bump(&mut body);
        bad = body.clone();
        bad["events"][0]["snapshot"]["stall"][field] = value;
        if field == "pausedAt" {
            bad["events"][0]["snapshot"]["stall"]["lastProgressAt"] = Value::Null;
        }
        let (status, ack) = exchange_event(&key, &handler, &bad);
        assert_eq!(status, 200, "{ack}");
        assert!(ack["stallAccepted"].is_null());
        assert!(current(&store.snapshot().unwrap().asks[&id]).is_none());
    }
    bump(&mut body);
    let (status, receipt) = exchange_event(&key, &handler, &body);
    assert_eq!(status, 200, "{receipt}");
    assert_eq!(receipt["stallAccepted"].as_array().unwrap().len(), 1);
    let accepted = store.snapshot().unwrap();
    assert_one_active(&accepted, &id);
    assert_eq!(
        current(&accepted.asks[&id]),
        current(&source.snapshot().unwrap().asks[&id])
    );
    assert_eq!(exchange_event(&key, &handler, &body).1, receipt);
    let mut conflicting = body.clone();
    conflicting["events"][0]["snapshot"]["stall"]["progress"] = json!({"kind":"jobFinished"});
    assert!(exchange_event(&key, &handler, &conflicting).1["stallAccepted"].is_null());
    assert_eq!(
        c::stall::progress(&store.snapshot().unwrap().asks[&id]),
        Some(c::stall::ProgressEvidence::Steps { done: 4, total: 9 })
    );
    assert_eq!(
        store.snapshot().unwrap().deliveries.len(),
        accepted.deliveries.len()
    );
    let mut resumed = body.clone();
    bump(&mut resumed);
    resumed["events"][0]["snapshot"]
        .as_object_mut()
        .unwrap()
        .remove("stall");
    assert_eq!(exchange_event(&key, &handler, &resumed).0, 200);
    assert!(exchange_event(&key, &handler, &body).1["stallAccepted"].is_null());
    assert!(current(&store.snapshot().unwrap().asks[&id]).is_none());
    bump(&mut body);
    bump(&mut body);
    assert!(exchange_event(&key, &handler, &body).1["stallAccepted"].is_null());
    assert!(current(&store.snapshot().unwrap().asks[&id]).is_none());
    assert!(
        peers::asks::queue_op(&mut store.snapshot().unwrap(), &id, "resume", Utc::now()).is_err()
    );
}

fn bump(body: &mut Value) {
    let event = &mut body["events"][0];
    let revision = event["revision"].as_u64().unwrap() + 1;
    event["eventId"] = json!(format!("pev-{revision}"));
    event["revision"] = json!(revision);
    event["snapshot"]["revision"] = json!(revision);
}

fn assert_one_active(state: &AskState, id: &str) {
    let a = &state.asks[id];
    let deliveries: Vec<_> = state
        .deliveries
        .values()
        .filter(|d| d.ask_id == id && d.ref_id.starts_with("continuationPaused@stall:"))
        .collect();
    assert_eq!(deliveries.len(), 1);
    let d = deliveries[0];
    assert!(!d.passive);
    assert_eq!(
        a.requester_session(),
        Some(d.requester_cutex_session_id.as_str())
    );
    assert_eq!(a.options.notify, Notify::Passive);
    assert_eq!(
        a.bounded_continuation.stall_delivery_id.as_deref(),
        Some(d.delivery_id.as_str())
    );
}

fn accept_before(listener: &TcpListener) -> TcpStream {
    let until = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        match listener.accept() {
            Ok((s, _)) => {
                s.set_nonblocking(false).unwrap();
                s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
                return s;
            }
            Err(e)
                if e.kind() == std::io::ErrorKind::WouldBlock
                    && std::time::Instant::now() < until =>
            {
                std::thread::sleep(Duration::from_millis(5))
            }
            Err(e) => panic!("private peer accept: {e}"),
        }
    }
}

fn round_trip(mut requester: Peer, mut handler: Peer) {
    let _private = PrivateInstance::new();
    let _identity = Identity::set(&handler.peer_id);
    let key = token::generate();
    let reverse = token::generate();
    handler.inbound_token_sha256 = token::hash(&key);
    requester.inbound_token_sha256 = token::hash(&reverse);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    requester.urls = vec![format!("http://{}", listener.local_addr().unwrap())];
    let peers = Store::open().unwrap();
    peers.insert(requester.clone(), &key).unwrap();
    let (mirror, task) = fixture(&requester, &handler);
    let id = task.ask_id.clone();
    let source = AskStore::open_default().unwrap();
    pause(&source, task);
    let events = frame(&source, &requester, &id);
    let body = json!({"fromInstanceId":handler.peer_id,"events":events});
    let peer_id = requester.peer_id.clone();
    let receive_id = peer_id.clone();
    let server = std::thread::spawn(move || {
        let _instance = PrivateInstance::new();
        let _identity = Identity::set(&receive_id);
        Store::open()
            .unwrap()
            .insert(handler.clone(), &reverse)
            .unwrap();
        let id = mirror.ask_id.clone();
        let sink = seed(mirror);
        // First transport attempt disconnects before the receiver can reply.
        drop(accept_before(&listener));
        // Deliver the same persisted frame but withhold its first receipt.
        let (status, receipt) = exchange_event(&key, &handler, &body);
        assert_eq!(status, 200, "{receipt}");
        assert!(receipt["stallAccepted"].is_array());
        let first = sink.snapshot().unwrap();
        assert_one_active(&first, &id);
        let mut stream = accept_before(&listener);
        listeners::set_current_connection(Some(ConnectionInfo {
            remote: false,
            peer: "127.0.0.1:43210".parse().unwrap(),
        }));
        listeners::set_current_client_token(None);
        crate::http::server::set_keep_alive(crate::http::server::KeepAlive::Off);
        crate::http::server::set_extra_response_headers(String::new());
        crate::http::server::set_accept_gzip(false);
        handle_management_request(&mut stream, None, Some(ROOT), context()).unwrap();
        drop(stream);
        let second = AskStore::open_default().unwrap().snapshot().unwrap();
        assert_one_active(&second, &id);
        assert_eq!(first.deliveries, second.deliveries);
        // Admit through the normal return path on the receiving host. A
        // transport receipt is independent of this local turn receipt.
        use crate::asks::{
            returns,
            scheduler::tests::{world, FakeRuntime},
        };
        let owner = second.asks[&id].requester_session().unwrap();
        let runtime = FakeRuntime::idle(&[owner]);
        let (world, dir) = world("peer-stall");
        let tick = || {
            returns::admit_events(&world, &runtime, &sink, &mut Default::default(), Utc::now())
                .unwrap();
        };
        // The authority fence is nonblocking. A deferred tick must leave
        // the same item pending until the scheduler can reserve a turn.
        for _ in 0..8 {
            tick();
            if !runtime.submitted.borrow().is_empty() {
                break;
            }
            let pending = sink.snapshot().unwrap();
            // Deferring admission can refresh updated_at without changing delivery.
            let mut deliveries = pending.deliveries;
            for (key, row) in deliveries.iter_mut() {
                row.updated_at.clone_from(&second.deliveries[key].updated_at);
            }
            assert_eq!(deliveries, second.deliveries);
            std::thread::yield_now();
        }
        assert_eq!(runtime.submitted.borrow().len(), 1);
        tick();
        let turns = runtime.submitted.borrow();
        assert_eq!(turns.len(), 1);
        assert_eq!(turns[0].0, owner);
        let text = &turns[0].1.text;
        assert!(text.contains("8 consecutive wakes without progress"));
        assert!(text.contains("Last verified progress") && text.contains("Paused at"));
        assert!(text.contains("advanced to 4 of 9"));
        assert!(text.contains("handler host") && text.contains("This host cannot authorize"));
        assert!(text.contains("delegation_routing(operation=\"read\""));
        assert!(
            text.contains("resume_continuation")
                && text.contains("expected_epoch=card.authorityEpoch")
        );
        assert!(!text.contains("SECRET-NEVER-FORWARD"));
        let admitted = sink.snapshot().unwrap();
        assert_eq!(
            c::stall::notification(&admitted, &admitted.asks[&id]).unwrap()["state"],
            "delivered"
        );
        let _ = std::fs::remove_dir_all(dir);
        current(&second.asks[&id]).unwrap()
    });
    worker::send_peer(&peers, &source, &peer_id).unwrap();
    let pending = AskStore::open_default().unwrap().snapshot().unwrap();
    let ask = &pending.asks[&id];
    let inbound = ask.peer_inbound.as_ref().unwrap();
    assert_eq!(inbound.peer_deliveries[0].event_id, events[0].event_id);
    assert!(inbound.failures > 0 && inbound.next_attempt_at.is_some());
    assert_eq!(
        c::stall::notification(&pending, ask).unwrap()["state"],
        "pending"
    );
    // Model the successful online probe and make the existing retry due.
    peers
        .with(|s| {
            s.peers.insert(peer_id.clone(), requester.clone());
            Ok(())
        })
        .unwrap();
    source
        .with_state(|s| {
            s.asks
                .get_mut(&id)
                .unwrap()
                .peer_inbound
                .as_mut()
                .unwrap()
                .next_attempt_at = None
        })
        .unwrap();
    worker::send_peer(&peers, &source, &peer_id).unwrap();
    let received = server.join().unwrap();
    let sent = source.snapshot().unwrap();
    let a = &sent.asks[&id];
    assert_eq!(current(a).unwrap(), received);
    assert_eq!(
        c::stall::notification(&sent, a).unwrap()["state"],
        "peerAccepted"
    );
    assert!(!a
        .peer_inbound
        .as_ref()
        .unwrap()
        .peer_deliveries
        .iter()
        .any(|e| e.event_id == events[0].event_id));
}

#[test]
fn stalled_passive_peer_wakes_original_requester_once_in_both_directions_after_disconnect() {
    let _home_lock = crate::config::paths::test_home_env_lock();
    let (mut left, mut right) = (host(), host());
    left.label = "alpha".into();
    right.label = "beta".into();
    let (lhs, rhs) = (left.clone(), right.clone());
    std::thread::scope(|threads| {
        threads.spawn(move || round_trip(lhs, rhs));
        threads.spawn(move || round_trip(right, left));
    });
}

#[test]
fn legacy_or_unrelated_ack_never_proves_a_stall_was_accepted() {
    let _home_lock = crate::config::paths::test_home_env_lock();
    let private = PrivateInstance::new();
    let (requester, handler) = (host(), host());
    let (_, task) = fixture(&requester, &handler);
    let source = AskStore::at(private.root.join("legacy"));
    let id = task.ask_id.clone();
    pause(&source, task);
    let mut legacy = requester.clone();
    legacy
        .negotiated_features
        .retain(|f| f != transport::FEATURE);
    let v1 = frame(&source, &legacy, &id);
    assert!(json!(v1)[0]["snapshot"].get("stall").is_none());
    let frames = frame(&source, &requester, &id);
    let e = &frames[0];
    let ttl = chrono::Duration::hours(24);
    let mut reply = json!({"acked":[e.event_id]});
    let mut state = source.snapshot().unwrap();
    transport::confirm(&mut state, &requester, &id, &frames, &reply, ttl);
    assert_eq!(
        c::stall::notification(&state, &state.asks[&id]).unwrap()["state"],
        "pending"
    );
    reply["stallAccepted"] = json!([{"eventId":e.event_id,"askId":id,"revision":e.revision,
        "budgetEpoch":1,"pauseRevision":1000000}]);
    transport::confirm(&mut state, &requester, &id, &frames, &reply, ttl);
    assert_eq!(
        c::stall::notification(&state, &state.asks[&id]).unwrap()["state"],
        "pending"
    );
    let outbox = state
        .asks
        .get_mut(&id)
        .unwrap()
        .peer_inbound
        .as_mut()
        .unwrap();
    outbox.peer_deliveries.clear();
    assert_eq!(
        c::stall::notification(&state, &state.asks[&id]).unwrap()["state"],
        "blocked"
    );
    let stale = source.snapshot().unwrap().asks[&id].clone();
    source
        .with_state(|s| {
            s.update_ask(&id, Utc::now(), |a| {
                a.bounded_continuation.current.as_mut().unwrap().state = c::Phase::Waiting;
            })
        })
        .unwrap();
    worker::dead_letter(
        &Store::open().unwrap(),
        &source,
        &requester,
        &id,
        "ask_not_found",
        &stale.peer_inbound.as_ref().unwrap().peer_deliveries,
    )
    .unwrap();
    let mut pending = frames.clone();
    assert!(!transport::attach(&source, &requester, &stale, &mut pending, ttl).unwrap());
    assert!(frame(&source, &requester, &id)[0].snapshot.stall.is_none());
}

#[test]
fn handover_or_local_stop_blocks_wake_and_remote_resume_is_unsupported() {
    let _home_lock = crate::config::paths::test_home_env_lock();
    use crate::asks::model::route;
    let private = PrivateInstance::new();
    let (requester, handler) = (host(), host());
    let (mirror, task) = fixture(&requester, &handler);
    let id = mirror.ask_id.clone();
    let caller = mirror.requester_session().unwrap().to_owned();
    let source = AskStore::at(private.root.join("source"));
    pause(&source, task);
    let events = frame(&source, &requester, &id);
    let mut body = json!({"fromInstanceId":handler.peer_id,"events":events});
    let store = seed(mirror);
    let receive = |body: &Value| {
        transport::receive_events(&store, &handler, body, chrono::Duration::hours(24)).unwrap()
    };

    route::pin(
        &id,
        route::Pin {
            controller: Ok(Some("replacement".into())),
            history: vec![caller.clone()],
            questions: None,
        },
    );
    assert!(receive(&body)["stallAccepted"].is_null());
    let state = store.snapshot().unwrap();
    assert!(current(&state.asks[&id]).is_none());
    assert!(state
        .deliveries
        .values()
        .all(|d| !d.ref_id.starts_with("continuationPaused@stall:")));
    route::pin(
        &id,
        route::Pin {
            controller: Ok(None),
            history: vec![],
            questions: None,
        },
    );
    assert!(receive(&body)["stallAccepted"].is_null());
    bump(&mut body);
    body["events"][0]["snapshot"]["stall"]["budgetEpoch"] = json!(2);
    assert!(receive(&body)["stallAccepted"].is_array());
    let mut persisted = store.snapshot().unwrap();
    assert_one_active(&persisted, &id);
    assert_eq!(
        crate::asks::awaits::resume_now(&mut persisted, &id, Some(&caller), None, Utc::now())
            .unwrap_err()
            .code,
        "remote_unsupported"
    );
    store
        .with_records(&[&id], |state| {
            peers::asks::queue_op(state, &id, "stop", Utc::now())
        })
        .unwrap()
        .unwrap();
    assert!(current(&store.snapshot().unwrap().asks[&id]).is_none());
    bump(&mut body);
    body["events"][0]["snapshot"]["stall"]["budgetEpoch"] = json!(3);
    assert!(receive(&body)["stallAccepted"].is_null());
    assert!(current(&store.snapshot().unwrap().asks[&id]).is_none());
}

#[test]
fn legacy_or_unrecognized_progress_never_suppresses_a_valid_stall() {
    let _home_lock = crate::config::paths::test_home_env_lock();
    let private = PrivateInstance::new();
    let (requester, handler) = (host(), host());
    let (mirror, task) = fixture(&requester, &handler);
    let id = task.ask_id.clone();
    let source = AskStore::at(private.root.join("source"));
    pause(&source, task);
    let mut body = json!({"fromInstanceId":handler.peer_id,"events":frame(&source,&requester,&id)});
    let store = seed(mirror);
    for (index, progress) in [
        None,
        Some(json!({"kind":"unknown","note":"private"})),
        Some(json!({"kind":"steps","done":7,"total":1})),
        Some(json!({"kind":"toolEffect","note":"private"})),
        Some(json!({"kind":"steps","done":1,"total":5,"text":"private"})),
    ]
    .into_iter()
    .enumerate()
    {
        bump(&mut body);
        let stamp = &mut body["events"][0]["snapshot"]["stall"];
        stamp["budgetEpoch"] = json!(index + 1);
        if let Some(fact) = progress {
            stamp["progress"] = fact;
        } else {
            stamp.as_object_mut().unwrap().remove("progress");
        }
        let ack = transport::receive_events(&store, &handler, &body, chrono::Duration::hours(24))
            .unwrap();
        assert!(ack["stallAccepted"].is_array());
        let snapshot = store.snapshot().unwrap();
        let ask = &snapshot.asks[&id];
        assert!(current(ask).is_some());
        assert!(c::stall::progress(ask).is_none());
        assert!(!json!(&ask.bounded_continuation)
            .to_string()
            .contains("private"));
    }
}

use super::*;
use std::io::Read;
use std::net::TcpListener;

#[test]
fn owner_dispose_http_ignores_busy_operation_lane_and_runtime_progress() {
    if crate::test_support::test_runs_in_private_home(
        "management::v2::server::input_disposal_http_tests::owner_dispose_http_ignores_busy_operation_lane_and_runtime_progress",
    ) {
        return;
    }
    let id = format!("cutex.disposal-http-{}", uuid::Uuid::new_v4());
    let home = crate::config::env::var("CUTEX_TEST_PRIVATE_HOME").unwrap();
    let mut record = crate::session::model::CutexSessionRecord::new(
        id.clone(),
        Some("disposal-thread".into()),
        crate::platform::host::current_host_name(),
        home,
        None,
    )
    .unwrap();
    record.registration_class = crate::agent_bus::model::AgentRegistrationClass::Persistent;
    record.workspace_migration_id = Some(uuid::Uuid::new_v4());
    let mut sessions = crate::session::store::with_cutex_session_store(Clone::clone).unwrap();
    sessions.sessions.insert(id.clone(), record);
    crate::session::store::save_cutex_session_store(&sessions).unwrap();
    let lane = cutex_request_lock(&id).unwrap();
    let (held_tx, held_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let holder = std::thread::spawn(move || {
        let _guard = lane.reserve().unwrap();
        held_tx.send(()).unwrap();
        release_rx.recv().unwrap();
    });
    held_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    let request = SimpleHttpRequest {method:"POST".into(),path:format!("/v2/sessions/{id}/cutex/requests"),
        headers:Default::default(),body:serde_json::to_vec(&json!({"requestId":"disposal-http", "method":"cutex/input/dispose","params":{"inputId":"not-projected-yet"}})).unwrap()};
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let address = listener.local_addr().unwrap();
    let (reply_tx, reply_rx) = std::sync::mpsc::channel();
    let session = id.clone();
    let worker = std::thread::spawn(move || {
        let mut client = TcpStream::connect(address).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let (mut stream, _) = listener.accept().unwrap();
        let mut context = super::tests::safety_http_context();
        context.load_runtime_status = |_| panic!("disposal cannot wait for runtime status");
        let result = handle_cutex_request(
            &mut stream,
            &request,
            context,
            management_v2_repository().unwrap(),
            &session,
            Some(&crate::management::control_plane::HumanManagementPrincipal::authenticated()),
        );
        drop(stream);
        let mut response = String::new();
        client.read_to_string(&mut response).unwrap();
        reply_tx
            .send((result.map_err(|e| e.to_string()), response))
            .unwrap();
    });
    let timely = reply_rx.recv_timeout(Duration::from_secs(2));
    release_tx.send(()).unwrap();
    holder.join().unwrap();
    worker.join().unwrap();
    let (result, response) = timely.expect("dispose must reply while operation lane remains held");
    result.unwrap();
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert!(response.contains("dispositionId"), "{response}");
    assert!(super::super::input_disposal::requested(&id, "not-projected-yet").unwrap());
}

#[test]
fn owner_disposition_is_self_idempotent_but_not_read_only() {
    for method in ["cutex/input/dispose", "cutex/input/dismiss"] {
        assert!(!super::super::request_idempotency::method_needs_idempotency(method));
        assert!(!super::super::request_idempotency::READ_ONLY_METHODS.contains(&method));
        assert!(!workspace_request_needs_lane(method));
    }
    assert!(super::super::request_idempotency::method_needs_idempotency(
        "cutex/input/retry"
    ));
}

include!("receipt_mirror_test_support.rs");

#[test]
fn owner_receipt_interrupt_read_is_scoped_to_session_and_owner() {
    isolated_mirror_test("owner_receipt_interrupt_read_is_scoped_to_session_and_owner", || {
        use crate::management::v2::{input_ledger as ledger, owner_ingress};
        let selected = json!({"inputId":"m","expectedRev":1,"expectedTurnId":"t","expectedRuntimeGeneration":1});
        let receipt = owner_ingress::accept_interrupt("s", "thread", "command", &selected).unwrap();
        let get = |session: &str, owner| ledger::dispatch(session, ledger::GET_METHOD,
            &json!({"interruptRequestId":"command"}), owner);
        assert_eq!(get("s", false).unwrap_err().code, "owner_required");
        assert_eq!(get("other", true).unwrap_err().code, "input_not_found");
        let status = json!({"requestId":"command","sequence":receipt.sequence,"state":"received","outcome":null});
        assert_eq!(get("s", true).unwrap(), status);
        assert_eq!(get("s", true).unwrap(), status);
        let records = ledger::dispatch("s", ledger::GET_METHOD, &json!({"inputIds":["m","command"]}), true).unwrap();
        assert_eq!(records["missing"], json!(["m","command"]));
    });
}

#[test]
fn owner_receipt_unwritten_projection_is_not_a_missing_identity() {
    isolated_mirror_test("owner_receipt_unwritten_projection_is_not_a_missing_identity", || {
        use crate::management::v2::{input_ledger as ledger, owner_ingress};
        let session = "s-pending";
        let get = || ledger::dispatch(session, ledger::GET_METHOD, &json!({"inputIds":["m"]}), true);
        assert_eq!(get().unwrap()["missing"], json!(["m"]));
        let db = rusqlite::Connection::open_with_flags(
            ledger::default_ledger().unwrap().path(), rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE,
        ).unwrap();
        db.execute_batch("CREATE TRIGGER no_mirror BEFORE INSERT ON input_ledger
            WHEN NEW.input_id='m' BEGIN SELECT RAISE(ABORT,'mirror unavailable'); END;").unwrap();
        let body = json!({"clientUserMessageId":"m","strategy":"auto",
            "origin":{"kind":"other","clientId":"desktop"},"input":[{"type":"text","text":"same"}]});
        let receipt = owner_ingress::accept(session, "t", "first", &body, Default::default()).unwrap();
        let error = get().expect_err("open receipt must not be reported missing");
        assert_eq!(error.code, "event_persistence_unavailable");
        assert!(error.retryable);
        db.execute_batch("DROP TRIGGER no_mirror").unwrap();
        let repaired = get().unwrap();
        assert_eq!(repaired["missing"], json!([]));
        assert_eq!(repaired["records"][0]["state"], "received");
        assert_eq!(repaired["records"][0]["inputId"], "m");
        let duplicate = owner_ingress::accept(session, "t", "repeat", &body, Default::default()).unwrap();
        assert!(duplicate.duplicate);
        assert_eq!(receipt.sequence, duplicate.sequence);
        assert_eq!(get().unwrap(), repaired);
    });
}

#[test]
fn owner_ingress_idle_after_stop_keeps_unread_auto_off_timeline() {
    isolated_mirror_test("owner_ingress_idle_after_stop_keeps_unread_auto_off_timeline", || {
        use crate::management::v2::{input_ledger, owner_ingress as ingress, user_input};
        let session = "s-stop-surface";
        let body = |id: &str, strategy: &str| json!({
            "clientUserMessageId": id, "strategy": strategy,
            "origin": {"kind": "other", "clientId": "client-1"},
            "input": [{"type": "text", "text": id}]
        });
        let repository = user_input::user_input_repository().unwrap();
        let mirror = |id: &str, legacy_held, offline| {
            let hint = ingress::MirrorHint { turn_running: false, legacy_held, offline };
            ingress::accept(session, "t", id, &body(id, "auto"), hint).unwrap();
            assert!(ingress::repair_mirror(session, id));
            let result = input_ledger::dispatch(session, input_ledger::GET_METHOD,
                &json!({"inputIds": [id]}), true).unwrap();
            assert_eq!(result["records"][0]["state"], "received");
            result["records"][0]["surface"].clone()
        };
        assert_eq!(mirror("idle", false, false), "timeline");
        assert_eq!(mirror("offline", false, true), "nextUp");
        assert_eq!(mirror("offline-legacy", true, true), "nextUp");
        let queued = ingress::parse_plain(&body("q", "queue")).unwrap();
        repository.enqueue(session, "t", "queue", &queued).unwrap();
        repository.pause(session, "interrupted", Some("previous".into())).unwrap();
        assert!(repository.pause_state(session).unwrap().is_some());
        assert_eq!(mirror("after-stop", false, false), "nextUp");
        assert_eq!(mirror("after-stop-legacy", true, false), "nextUp");
        assert!(repository.pause_state(session).unwrap().is_some());
    });
}

#[test]
fn owner_ingress_validates_shapes_before_persistence_without_sync_fallback() {
    isolated_mirror_test("owner_ingress_validates_shapes_before_persistence_without_sync_fallback", || {
        use crate::management::v2::owner_ingress as ingress;
        let _root = crate::management::users::authenticated_owner_request(true);
        let _scope = crate::management::users::authenticated_owner_input(true);
        ingress::set_running_for_test(true);
        let session = "s-shapes";
        let submit = |id: &str, fields: Value| {
            let mut params = json!({
                "clientUserMessageId": id, "strategy": "auto", "ingress": true,
                "origin": {"kind": "other", "clientId": "client-1"},
                "input": [{"type": "text", "text": "hi"}]
            });
            params.as_object_mut().unwrap().extend(fields.as_object().unwrap().clone());
            let request = ValidatedCutexRequest {
                request_id: format!("req-{id}"),
                method: "cutex/userInput/submit".into(),
                params,
            };
            let mode = ingress::requested_mode(&request.method, &request.params, true)
                .expect("a malformed owner request must never select synchronous submission");
            accept_owner_ingress(session, &json!({"native": {"threadId": "t"}}), &request, mode, Some(false))
        };
        // These previously bypassed ingress at the selector. Verify the actual
        // validator rejects each one before committing any durable receipt.
        for (id, fields, expected) in [
            ("join", json!({"joinDelegation": {}}), "invalid_request"),
            ("batch", json!({"interruptSend": {}}), "invalid_request"),
            ("offline", json!({"startIfOffline": "yes"}), "invalid_request"),
            ("legacy", json!({"allowHeld": 1}), "invalid_request"),
            ("flag", json!({"ingress": "true"}), "invalid_request"),
            ("image", json!({"input": [{"type": "image", "url": "x"}]}), "attachmentUploadRequired"),
            ("empty", json!({"input": []}), "invalid_request"),
            ("turn", json!({"expectedTurnId": 1}), "invalid_request"),
            ("strategy", json!({"strategy": "unknown"}), "invalid_request"),
            ("origin", json!({"origin": {"kind": "desktop", "clientId": "x"}}), "invalid_request"),
            ("client", json!({"origin": {"kind": "other", "clientId": ""}}), "invalid_request"),
            ("unknown", json!({"extra": true}), "invalid_request"),
        ] {
            let failure = submit(id, fields).unwrap_err();
            assert_eq!(failure.code, expected, "{id}");
            assert!(!failure.outcome_unknown && !failure.retryable, "{id}");
            assert!(ingress::find(session, id).unwrap().is_none(), "{id}");
        }
        assert!(ingress::open_received(session).unwrap().is_empty());
        // These formerly excluded shapes are legal. Persist the user's actual
        // intent so the worker can enforce the turn precondition on dispatch.
        for (id, fields) in [
            ("interrupt", json!({"strategy": "interrupt"})),
            ("expected", json!({"expectedTurnId": "t"})),
        ] {
            let receipt = submit(id, fields).unwrap();
            assert_eq!(receipt["durable"], true);
            assert_eq!(receipt["inputId"], id);
        }
        let pending = ingress::open_received(session).unwrap();
        assert_eq!(pending.len(), 2);
        assert_eq!(pending[0].params["strategy"], "interrupt");
        assert_eq!(pending[1].params["expectedTurnId"], "t");
    });
}

#[test]
fn receipt_mirror_reaccept_does_not_attach_previous_failure() {
    isolated_mirror_test("receipt_mirror_reaccept_does_not_attach_previous_failure", || {
        use crate::management::v2::{input_ledger, owner_ingress as ingress, session_coordination};
        let session = "s-reaccept";
        let id = "m";
        let body = json!({
            "clientUserMessageId": id, "strategy": "auto",
            "origin": {"kind": "other", "clientId": "client-1"},
            "input": [{"type": "text", "text": "same"}]
        });
        let first = ingress::accept(session, "t", "original", &body, Default::default()).unwrap();
        assert!(ingress::repair_mirror(session, id));
        let get = || input_ledger::dispatch(session, input_ledger::GET_METHOD,
            &json!({"inputIds": [id]}), true).unwrap();
        assert_eq!(get()["records"][0]["state"], "received");
        let path = crate::config::paths::runtime_dir().unwrap()
            .join("management-v2").join(ingress::DATABASE_FILE);
        let db = rusqlite::Connection::open_with_flags(
            path, rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE,
        ).unwrap();
        assert_eq!(db.execute(
            "UPDATE owner_ingress SET received_at='2000-01-01T00:00:00.000Z'
             WHERE session=?1 AND client_user_message_id=?2 AND seq=?3",
            rusqlite::params![session, id, first.sequence],
        ).unwrap(), 1);
        drop(db);
        ingress::sweep().unwrap();
        let prior = get();
        assert_eq!(prior["records"][0]["state"], "failed");
        assert_eq!(prior["records"][0]["reason"], "admission_timeout");

        // The dispatcher cannot reopen the ledger row for us. Reproduce
        // the actual response-building path, including its duplicate arm.
        let lane = session_coordination::session_lane(session).unwrap();
        let _held = lane.try_lock().unwrap();
        let submit = |request: &str| {
            let mut params = body.clone();
            params["ingress"] = json!(true);
            accept_owner_ingress(session, &json!({"native": {"threadId": "t"}}),
                &ValidatedCutexRequest {
                    request_id: request.into(), method: "cutex/userInput/submit".into(), params,
                }, ingress::Mode::Received, Some(false)).unwrap()
        };
        let fresh = submit("retry");
        let duplicate = submit("duplicate");
        let current = ingress::find(session, id).unwrap().unwrap();
        assert_eq!(current["state"], "received");
        assert!(current["sequence"].as_i64().unwrap() > first.sequence);
        for reply in [&fresh, &duplicate] {
            assert_eq!(reply["sequence"], current["sequence"]);
            assert_eq!(reply["disposition"], "received");
            assert_eq!(reply["durable"], true);
            assert_eq!(reply["appServerAccepted"], false);
        }
        // A slow worker can omit input. Neither path can expose an earlier failure.
        let observed = get();
        let record = &observed["records"][0];
        assert_eq!(record["state"], "waiting", "{observed}");
        assert_eq!(record["reason"], "ownerRetry");
        assert_eq!(record["attempt"], 2);
        assert!(record["error"].is_null());
        assert!(!record["actions"].as_array().unwrap().contains(&json!("retry")));
        assert!(record["rev"].as_u64().unwrap() > prior["records"][0]["rev"].as_u64().unwrap());
        assert!(current["outcome"].is_null());
        assert!(
            [&fresh, &duplicate].iter().all(|reply| reply["input"]["state"] != "failed"),
            "old={prior} fresh={fresh} duplicate={duplicate} get={observed}"
        );
    });
}

#[test]
fn owner_ingress_offline_http_receipt_precedes_busy_session_lane() {
    isolated_mirror_test("owner_ingress_offline_http_receipt_precedes_busy_session_lane", || {
        use crate::management::v2::owner_ingress;
        let id = format!("cutex.offline-http-{}", uuid::Uuid::new_v4());
        let mut record = crate::session::model::CutexSessionRecord::new(
            id.clone(), Some("offline-thread".into()), crate::platform::host::current_host_name(),
            crate::config::env::var("CUTEX_TEST_PRIVATE_HOME").unwrap(), None,
        ).unwrap();
        record.registration_class = crate::agent_bus::model::AgentRegistrationClass::Persistent;
        let mut sessions = crate::session::store::with_cutex_session_store(Clone::clone).unwrap();
        sessions.sessions.insert(id.clone(), record);
        crate::session::store::save_cutex_session_store(&sessions).unwrap();

        // Match owner_ingress::spawn before advertising a running dispatcher.
        // Recover the empty store without starting workers that would drain it.
        crate::management::v2::contract_validation::prepare_cutex_event_validation();
        owner_ingress::recover().unwrap();
        crate::management::v2::contract_validation::request_validator();

        let lane = cutex_request_lock(&id).unwrap();
        let (ready, start) = std::sync::mpsc::channel();
        let (release, done) = std::sync::mpsc::channel();
        let holder = std::thread::spawn(move || {
            let _guard = lane.reserve().unwrap();
            ready.send(()).unwrap();
            done.recv_timeout(Duration::from_secs(45)).unwrap();
        });
        start.recv_timeout(Duration::from_secs(3)).unwrap();
        let mut context = super::tests::safety_http_context();
        context.load_runtime_status = |_| panic!("owner receipt must not wait on runtime status");
        context.load_registry = || panic!("owner receipt must not load the registry");
        let repository = management_v2_repository().unwrap();
        // The outer HTTP dispatcher normally installs this verified root scope.
        let _root = crate::management::users::authenticated_owner_request(true);
        owner_ingress::set_running_for_test(true);
        let mut elapsed_us = Vec::new();
        let mut submit = |request_id: &str, extra: Value| {
            let mut params = json!({
                "clientUserMessageId":"draft", "origin":{"kind":"other","clientId":"desktop"},
                "input":[{"type":"text","text":"offline"}], "strategy":"auto", "startIfOffline":true,
            });
            params.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
            let request = SimpleHttpRequest {
                method:"POST".into(), path:format!("/v2/sessions/{id}/cutex/requests"),
                headers: Default::default(), body: serde_json::to_vec(&json!({
                    "requestId":request_id, "method":"cutex/userInput/submit", "params":params,
                })).unwrap(),
            };
            let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
            let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
            let (mut stream, _) = listener.accept().unwrap();
            let began = Instant::now();
            // The real listener opens this span before calling the handler.
            // Keep the input substeps on slow requests, including fresh IDs.
            let timing = timing::begin(&request, began);
            handle_cutex_request(
                &mut stream, &request, context, repository, &id,
                Some(&crate::management::control_plane::HumanManagementPrincipal::authenticated()),
            ).unwrap();
            drop(stream);
            let mut response = String::new();
            client.read_to_string(&mut response).unwrap();
            let elapsed = began.elapsed();
            drop(timing);
            elapsed_us.push(elapsed.as_micros());
            assert!(response.starts_with("HTTP/1.1 200"), "{response}");
            assert!(elapsed <= Duration::from_millis(300),
                "receipt {} ({request_id}) took {elapsed:?}, slow HTTP samples: {}",
                elapsed_us.len(), crate::management::v2::control_timing::snapshot()["http"]["recentSlow"]);
            let body: Value = serde_json::from_str(response.split_once("\r\n\r\n").unwrap().1).unwrap();
            body["cutex"]["result"].clone()
        };
        let modern = submit("modern", json!({"ingress":true}));
        assert_eq!(modern["disposition"], "received");
        assert_eq!(modern["durable"], true);
        assert_eq!(modern["inputId"], "draft");
        assert_eq!(modern, submit("modern", json!({"ingress":true})));
        for (name, flags) in [("classic", json!({})), ("legacy", json!({"allowHeld":true}))] {
            let old = submit(name, flags);
            assert_eq!(old["heldBy"], "ownerIngress");
            assert!(old.get("sequence").is_none());
        }
        let rows = owner_ingress::open_received(&id).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].sequence, modern["sequence"].as_i64().unwrap());
        assert_eq!(rows[0].thread_id, "offline-thread");
        assert_eq!(rows[0].params["startIfOffline"], true);
        let mut previous = rows[0].sequence;
        for n in 0..100 {
            let message = format!("new-{n}");
            let result = submit(&message, json!({"ingress":true,"clientUserMessageId":message}));
            assert_eq!(result["inputId"], message);
            let current = result["sequence"].as_i64().unwrap();
            assert!(current > previous);
            previous = current;
        }
        assert_eq!(owner_ingress::open_received(&id).unwrap().len(), 101);
        let samples = &mut elapsed_us[4..];
        assert_eq!(samples.len(), 100);
        samples.sort_unstable();
        println!("offline lane held, 100 new messages, handler to HTTP read (us) p50={} p99={} max={}",
            samples[49], samples[98], samples[99]);
        release.send(()).unwrap();
        holder.join().unwrap();
    });
}

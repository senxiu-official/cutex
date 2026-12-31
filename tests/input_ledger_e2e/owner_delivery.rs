//! A real private Management process. Only Native is substituted. Measure
//! durable visibility and the Native call on the same monotonic clock.
use super::*;

fn measured_submit(w: &World, index: usize, id: &str, modern: bool) -> (Instant, Instant, Instant) {
    let reader = db(w, INGRESS, OpenFlags::SQLITE_OPEN_READ_ONLY);
    let sid = w.sid(index).to_owned();
    std::thread::scope(|s| {
        let (ready, started) = std::sync::mpsc::channel();
        let observed = s.spawn(move || {
            let mut exists = reader.prepare(
                "SELECT EXISTS(SELECT 1 FROM owner_ingress WHERE session=?1 AND client_user_message_id=?2)"
            ).unwrap();
            ready.send(()).unwrap();
            let deadline = Instant::now() + T;
            loop {
                if exists.query_row([sid.as_str(), id], |r| r.get::<_, bool>(0)).unwrap() {
                    return Instant::now();
                }
                assert!(Instant::now() < deadline, "no durable receipt for {id}");
                std::thread::sleep(Duration::from_millis(1));
            }
        });
        started.recv().unwrap();
        let start = Instant::now();
        let reply = w
            .submit(index, id, "auto", desktop_options(modern))
            .unwrap();
        let http = Instant::now();
        if modern {
            assert_eq!(reply["disposition"], "received", "{reply}");
        } else {
            assert_eq!(reply["heldBy"], "ownerIngress", "{reply}");
        }
        (start, observed.join().unwrap(), http)
    })
}

fn sample(id: &str, times: (Instant, Instant, Instant), native: Instant, resume: Option<Instant>) {
    let (start, visible, http) = times;
    let us = |t: Instant| t.duration_since(start).as_micros() as i64;
    eprintln!(
        "A4_SAMPLE {}",
        json!({
            "id":id, "visible_us":us(visible), "http_us":us(http), "native_us":us(native),
            "visible_to_native_us":us(native) - us(visible),
            "resume_to_native_us":resume.map(|r| us(native) - us(r)),
        })
    );
}

#[test]
fn two_pending_native_replies_do_not_starve_a_third_session() {
    let w = super::super::admission_fixture::world(
        "ingress-two-blocked",
        WorldSpec::new(&[Kind::Codex; 3]).script(2, auto(300)),
    );
    let _readers = super::super::admission_fixture::ready_readers(&w);
    let held = [
        w.fake(0).hold_next_start_reply(),
        w.fake(1).hold_next_start_reply(),
    ];
    for (index, id) in ["hold-a", "hold-b"].iter().enumerate() {
        w.submit(index, id, "auto", desktop_options(true)).unwrap();
        w.fake(index).wait_call("turn/start", 1, T);
        assert_eq!(row(&w, index, id).unwrap()["state"], "dispatching");
    }
    let later = w
        .submit(0, "later", "queue", desktop_options(true))
        .unwrap();
    assert_eq!(later["disposition"], "received");
    let times = measured_submit(&w, 2, "independent-r328", false);
    // Both replies stay blocked for up to 20 seconds. Progress must not
    // depend on either one. This timeout is a deadlock guard, not an SLO.
    let native = w.fake(2).wait_call("turn/start", 1, Duration::from_secs(5))[0].at;
    sample("independent-r328", times, native, None);
    handed_off(&w, 2, "independent-r328");
    assert_eq!(sent(&w, 2), ["independent-r328"]);
    assert_eq!(sent(&w, 0), ["hold-a"]);
    assert_eq!(row(&w, 0, "later").unwrap()["state"], "received");
    for release in held {
        release.send(()).expect("a blocked Native reply timed out");
    }
    handed_off(&w, 0, "later");
    w.fake(0).complete("completed");
    settled(&w, 0, "later");
    assert_eq!(sent(&w, 0), ["hold-a", "later"]);
    assert_eq!(sent(&w, 1), ["hold-b"]);
}

#[test]
fn paused_delivery_is_timed_separately_from_resume() {
    let w = super::super::admission_fixture::world(
        "ingress-timed-resume",
        WorldSpec::new(&[Kind::Codex])
            .persistent(0)
            .script(0, auto(300)),
    );
    let _readers = super::super::admission_fixture::ready_readers(&w);
    let pause = w
        .daemon
        .cutex(w.sid(0), "cutex/agent/pause", json!({}))
        .unwrap();
    assert_eq!(pause["changed"], true);
    let times = measured_submit(&w, 0, "paused-modern", true);
    let waiting = wait_state("waiting", || w.input_record(0, "paused-modern"));
    assert_eq!(waiting["reason"], "paused");
    assert!(sent(&w, 0).is_empty());
    let resume = Instant::now();
    w.daemon
        .cutex(w.sid(0), "cutex/agent/resume", json!({}))
        .unwrap();
    let native = w.fake(0).wait_call("turn/start", 1, T)[0].at;
    assert!(native >= resume);
    sample("paused-modern", times, native, Some(resume));
    settled(&w, 0, "paused-modern");
    assert_eq!(sent(&w, 0), ["paused-modern"]);
}

#[test]
fn measure_both_desktops_during_a_native_turn() {
    let w = super::super::admission_fixture::world(
        "ingress-timed-turn",
        WorldSpec::new(&[Kind::Codex]),
    );
    let _readers = super::super::admission_fixture::ready_readers(&w);
    w.fake(0).begin_turn();
    w.daemon.wait_active_turn(w.sid(0), true, T);
    let mut expected = Vec::new();
    for n in 0..8 {
        let modern = n % 2 == 1;
        let protocol = if modern { "modern" } else { "r328" };
        let id = format!("active-{protocol}-{n}");
        let times = measured_submit(&w, 0, &id, modern);
        let call = &w.fake(0).wait_call("turn/steer", n + 1, T)[n];
        sample(&id, times, call.at, None);
        handed_off(&w, 0, &id);
        expected.push(id);
        assert_eq!(sent(&w, 0), expected);
    }
    let (status, detail) = w.daemon.http("GET", "/v2/diagnostics/control", None).unwrap();
    assert_eq!(status, 200);
    let counts = &detail["timing"]["ownerIngressDispatch"];
    eprintln!("A4_SCHEDULER {counts}");
    assert_eq!(counts["claimed"], expected.len());
    w.fake(0).complete("completed");
    for id in expected {
        settled(&w, 0, &id);
    }
}

#[test]
fn owner_queue_reconnect_reports_failure_then_delivers_once_on_the_same_generation() {
    let w = World::start("owner-reconnect", WorldSpec::new(&[Kind::Codex]).persistent(0));
    let sid = w.sid(0);
    let runtime = || w.daemon.session(sid)["runtime"].clone();
    let before = runtime()["runtimeGeneration"].clone();
    assert!(before.is_number());
    w.fake(0).begin_turn();
    w.daemon.wait_active_turn(sid, true, T);
    let id = "reconnect-owner";
    w.submit(0, id, "queue", json!({})).unwrap();
    w.wait_state(id, "waiting{explicitQueue}", T);
    w.fake(0).script(|s| s.refuse_connections = true);
    w.fake(0).disconnect_all();
    let until = Instant::now() + Duration::from_secs(60);
    loop {
        let view = runtime();
        if view["ownerQueueReconnectError"] == "owner_queue_reconnect_failed" {
            assert_eq!(view["appServerConnected"], false);
            break;
        }
        assert!(Instant::now() < until, "no visible queue reconnect failure");
        std::thread::sleep(Duration::from_millis(200));
    }
    assert!(sent(&w, 0).is_empty());
    w.fake(0).script(|s| s.refuse_connections = false);
    w.daemon.wait_connected(sid, Duration::from_secs(75));
    let after = runtime();
    assert_eq!(after["runtimeGeneration"], before);
    assert!(after["ownerQueueReconnectError"].is_null());
    w.fake(0).complete("completed");
    w.fake(0).wait_call("turn/start", 1, T);
    w.daemon.wait_active_turn(sid, true, T);
    w.fake(0).complete("completed");
    settled(&w, 0, id);
    assert_eq!(sent(&w, 0), [id]);
}

fn wake_request(w: &World, request_id: &str, notes: &[String]) -> (u16, Value) {
    w.daemon.http("POST", &format!("/v2/sessions/{}/cutex/requests", w.sid(0)), Some(&json!({
        "requestId": request_id,
        "method": "cutex/agentBus/wake",
        "params": {"inputIds": notes}
    }))).unwrap()
}

#[test]
fn read_now_offline_wake_carries_two_pending_notes_once() {
    read_now_offline(true);
}

#[test]
fn read_now_offline_wake_reports_unsupported_and_preserves_notes() {
    read_now_offline(false);
}

fn read_now_offline(carries: bool) {
    let w = World::start("read-now-disconnected", WorldSpec::new(&[Kind::Codex; 2])
        .bus().persistent(0).persistent(1)
        .script(0, Script { owner_input_carries: carries, ..auto(300) }));
    let sid = w.sid(0);
    for text in ["read-now-note-a", "read-now-note-b"] {
        assert!(w.bus_send(1, 0, text, &["--queue-only"]).status.success());
    }
    let notes = super::super::wait_kind(&w, 0, "agentMessage", 2, T);
    assert_eq!(notes.len(), 2);
    for note in &notes { w.wait_state(note, "accepted", T); }
    assert!(w.fake(0).turns().is_empty());
    let before = w.daemon.session(sid)["runtime"]["runtimeGeneration"].clone();
    w.fake(0).script(|s| s.refuse_connections = true);
    w.fake(0).disconnect_all();
    let deadline = Instant::now() + T;
    loop {
        let view = w.daemon.session(sid)["runtime"].clone();
        if view["appServerConnected"] == false {
            assert!(matches!(view["connectionReason"].as_str(), Some("session_offline" | "runtime_disconnected")), "{view}");
            break;
        }
        assert!(Instant::now() < deadline, "{view}");
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(sent(&w, 0).is_empty());
    // The offline submit may reconnect the existing endpoint. Let it
    // accept connections before the explicit owner action, as in S13.
    w.fake(0).script(|s| {
        s.refuse_connections = false;
        s.initialize_delay = Duration::from_secs(2);
    });
    let (code, response) = wake_request(&w, "read-now-two", &notes);
    assert_eq!(code, 200, "{response}");
    let reply = &response["cutex"]["result"];
    assert_eq!(reply["pendingNotes"], 2, "{reply}");
    assert_eq!(reply["started"], false, "{reply}");
    assert_eq!(reply["submit"]["runtimeStarting"], true, "{reply}");
    w.daemon.wait_connected(sid, T);
    let after = w.daemon.session(sid)["runtime"].clone();
    assert_eq!(after["runtimeGeneration"], before);
    assert!(after["connectionReason"].is_null());
    let owner = "agent-bus-wake-read-now-two";
    if !carries {
        let failure = wait_state("failed", || w.input_record(0, owner));
        assert_eq!(failure["error"]["code"], "runtimeRefused");
        assert!(w.wait(T, |t| t.entries.iter().any(|event| {
            let params = &event.payload["params"];
            event.source == "session" && event.payload["method"] == "cutex/userInput/failed"
                && params["clientUserMessageId"] == owner
                && params["error"]["code"] == "read_notes_unsupported"
                && params["error"]["retryable"] == false
        })));
        assert!(sent(&w, 0).is_empty());
        for note in &notes {
            assert_eq!(w.input_record(0, note)["state"], "accepted");
        }
        return;
    }
    settled(&w, 0, owner);
    for note in &notes {
        settled(&w, 0, note);
        assert_eq!(w.fake(0).inbox().iter().filter(|n| n.id == *note && n.persisted).count(), 1);
    }
    let (code, replay) = wake_request(&w, "read-now-two", &notes);
    assert_eq!(code, 200, "{replay}");
    assert_eq!(sent(&w, 0), [owner]);
    assert_eq!(w.fake(0).turns().len(), 1);
}

#[test]
fn read_now_unknown_wake_is_visible_and_not_resent() {
    let w = world("read-now-unknown");
    w.fake(0).script(|s| {
        s.refuse.insert(cutex::management::v2::agent_bus_wake::WAKE_TEXT.into(),
            json!({"code":-32000,"message":"outcome unavailable","data":{"outcomeUnknown":true}}));
    });
    let owner = "agent-bus-wake-read-now-unknown";
    let check = |(status, body): (u16, Value)| {
        assert_eq!(status, 409, "{body}");
        assert_eq!(body["error"]["code"], "request_outcome_unknown");
        assert_eq!(body["error"]["retryable"], false);
        assert_eq!(body["error"]["details"]["resyncRequired"], true);
        assert!(w.daemon.connected(w.sid(0)));
    };
    check(wake_request(&w, "read-now-unknown", &[]));
    w.fake(0).wait_call("turn/start", 1, T);
    wait_state("uncertain", || w.input_record(0, owner));
    w.fake(0).script(|s| s.refuse.clear());
    check(wake_request(&w, "read-now-unknown", &[]));
    assert_eq!(sent(&w, 0), [owner]);
    assert_eq!(w.input_record(0, owner)["state"], "uncertain");
}

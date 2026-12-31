//! Restart the actual held worker with an outstanding private held file.
//! C-010 is authoritative even if a deadline or runtime outage intervenes.
use super::*;
use crate::admission_fixture;
use std::fs;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Recovery {
    Expired,
    Disconnected,
    Readable,
    MissingTurn,
}

fn held_path(w: &World) -> std::path::PathBuf {
    w.daemon
        .home
        .config_dir
        .join("runtime/management-v2/owner-held-inputs.json")
}

fn evidence(w: &World, id: &str, expected: &str) -> Vec<u8> {
    let (indexed, blob): (String, Vec<u8>) = db(w, SOURCE, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .query_row(
            "SELECT delivery,data FROM owner_identities WHERE session=?1 AND id=?2",
            [w.sid(0), id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    let identity: Value = serde_json::from_slice(&blob).unwrap();
    assert_eq!(indexed, expected, "{identity}");
    if expected == "none" {
        assert!(identity["delivery"].is_null(), "{identity}");
    } else {
        assert_eq!(identity["delivery"]["state"], expected, "{identity}");
        assert_eq!(identity["delivery"]["threadId"], w.fake(0).thread);
    }
    blob
}

pub(super) fn assert_original_receipts(w: &World, id: &str, before: &Value) {
    for new_client in [true, false] {
        let result = w
            .submit(0, id, "auto", desktop_options(new_client))
            .unwrap();
        no_delivery(&result);
        if new_client {
            assert_eq!(result["disposition"], "received", "{result}");
            assert_eq!(result["sequence"], before["sequence"], "{result}");
        } else {
            assert_eq!(result["disposition"], "held", "{result}");
            assert_eq!(result["heldBy"], "ownerIngress", "{result}");
        }
        assert_eq!(row(w, 0, id).as_ref(), Some(before));
    }
}

fn assert_no_receipt(w: &World, id: &str, before: &Value) {
    assert!(held_inputs(w).is_empty());
    let queue = w.recorder.read_queue_list(&w.daemon, w.sid(0)).unwrap();
    assert_eq!(queue["items"], json!([]), "{queue}");
    for new_client in [true, false] {
        let error = w
            .submit(0, id, "auto", desktop_options(new_client))
            .unwrap_err();
        assert_eq!(error["status"], 409, "{error}");
        let body = &error["body"];
        assert!(body.pointer("/cutex/result").is_none(), "{body}");
        assert_eq!(body["error"]["code"], "request_outcome_unknown", "{body}");
        assert_eq!(body["error"]["retryable"], false, "{body}");
        assert_eq!(
            body["error"]["details"]["originalCode"], "user_input_outcome_unknown",
            "{body}"
        );
        assert_eq!(row(w, 0, id).as_ref(), Some(before));
        assert_eq!(sent(w, 0), [id]);
    }
}

fn events(w: &World, id: &str, method: &str) -> Vec<Value> {
    w.trace()
        .entries
        .into_iter()
        .filter(|entry| {
            entry.source == "session"
                && entry.payload["method"] == method
                && entry.payload["params"]["clientUserMessageId"] == id
        })
        .map(|entry| entry.payload["params"].clone())
        .collect()
}

fn failures(w: &World, id: &str) -> Vec<Value> {
    events(w, id, "cutex/userInput/failed")
}

fn wait_finished(w: &World, before: &Value) {
    assert!(
        w.wait(T, |_| held_inputs(w).is_empty()),
        "held head not finished: {before}, {:?}",
        held_inputs(w)
    );
}

fn corrupt_identity(w: &World, id: &str, state: &str, original: &[u8]) {
    let changed = db(w, SOURCE, OpenFlags::SQLITE_OPEN_READ_WRITE).execute(
        "UPDATE owner_identities SET data=X'00' WHERE session=?1 AND id=?2 AND delivery=?3 AND data=?4",
        rusqlite::params![w.sid(0),id,state,original]).unwrap();
    assert_eq!(changed, 1);
}

// Simulate an unreadable identity without dropping the table, losing the
// index or keeping any lock open. A worker pass must observe the fault.
// Restore the exact bytes only after the intended runtime state is known.
fn restart(w: &mut World, id: &str, state: &str, mode: Recovery, before: &Value) {
    let path = held_path(w);
    if mode == Recovery::Expired {
        let mut file: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        let head = &mut file["inputs"][0];
        assert_eq!(head["managementRequestId"], before["request"]);
        let now = chrono::Utc::now();
        head["heldSince"] = json!((now - chrono::Duration::seconds(90)).to_rfc3339());
        head["deadline"] = json!((now - chrono::Duration::seconds(30)).to_rfc3339());
        fs::write(&path, serde_json::to_vec(&file).unwrap()).unwrap();
    }
    let held = held_inputs(w);
    assert_eq!(held.len(), 1, "{held:?}");
    assert_eq!(held[0]["clientUserMessageId"], id);
    assert_eq!(held[0]["managementRequestId"], before["request"]);
    let original = evidence(w, id, state);
    let sent_before = sent(w, 0);
    eprintln!(
        "recovery={mode:?} delivery={state} outcome={} calls={sent_before:?}",
        before["outcome"]
    );
    if mode == Recovery::Expired {
        // No other injected fault: this must run the real expiry path,
        // even if a damaged record would have a separate grace period.
        w.daemon.start();
        w.daemon.wait_connected(w.sid(0), T);
    } else {
        corrupt_identity(w, id, state, &original);
        if mode == Recovery::Disconnected {
            w.fake(0).script(|s| s.refuse_connections = true);
        }
        w.daemon.start();
        if mode != Recovery::Disconnected {
            w.daemon.wait_connected(w.sid(0), T);
        }
        let log = w.daemon.home.root.join("logs/management.log");

        assert!(
            w.wait(T, |_| fs::read_to_string(&log).unwrap().lines().any(
                |line| line.contains(w.sid(0))
                    && line.contains("record unreadable")
                    && line.contains("held")
            )),
            "no held worker read failure, {before}, held={:?}, failures={:?}",
            held_inputs(w),
            failures(w, id)
        );
        assert_eq!(
            held_inputs(w),
            held,
            "unreadable evidence must preserve the deadline"
        );
        assert!(failures(w, id).is_empty());
        assert_eq!(sent(w, 0), sent_before);
        assert_eq!(w.daemon.connected(w.sid(0)), mode != Recovery::Disconnected);
        if matches!(mode, Recovery::Readable | Recovery::MissingTurn) {
            // Check the actual native history served during recovery, without
            // forcing the worker to issue any particular RPC for Accepted.
            let mut client = crate::fake_runtime::Client::connect(&w.fake(0).url);
            client.request("initialize", json!({})).unwrap();
            let history = client
                .request(
                    "thread/read",
                    json!({"threadId":w.fake(0).thread,"includeTurns":true}),
                )
                .unwrap();
            let turns = history["thread"]["turns"].as_array().unwrap();
            assert_eq!(turns, &w.fake(0).turns());
            assert_eq!(
                !turns.is_empty(),
                state == "accepted" && mode != Recovery::MissingTurn,
                "{history}"
            );
        }
        let changed = db(w, SOURCE, OpenFlags::SQLITE_OPEN_READ_WRITE).execute(
        "UPDATE owner_identities SET data=?1 WHERE session=?2 AND id=?3 AND delivery=?4 AND data=X'00'",
        rusqlite::params![&original,w.sid(0),id,state]).unwrap();
        assert_eq!(changed, 1);
    }
    wait_finished(w, before);
    assert_eq!(w.daemon.connected(w.sid(0)), mode != Recovery::Disconnected);
    assert_eq!(row(w, 0, id).as_ref(), Some(before));
}

fn reconnect(w: &mut World, mode: Recovery) {
    if mode == Recovery::Disconnected {
        w.fake(0).script(|s| s.refuse_connections = false);
        w.daemon.wait_connected(w.sid(0), Duration::from_secs(60));
    }
}

fn barrier(w: &World, ledger: bool) {
    w.submit(0, "following", "auto", desktop_options(true))
        .unwrap();
    handed_off(w, 0, "following");
    if ledger {
        settled(w, 0, "following");
    }
    assert!(
        w.wait(T, |_| !events(w, "following", "cutex/userInput/submitted")
            .is_empty()),
        "missing following native submission: {:?}",
        sent(w, 0)
    );
}

fn failed_event(w: &World, id: &str, before: &Value) -> Value {
    assert!(
        w.wait(T, |_| !failures(w, id).is_empty()),
        "missing failure: {before}"
    );
    let events = failures(w, id);
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0]["managementRequestId"], before["request"]);
    events.into_iter().next().unwrap()
}

fn unresolved(delivery: &str, mode: Recovery, ledger: bool) {
    let id = "unresolved";
    let (mut w, before) = crash_without_native_reply(delivery, SenderAtCrash::Held { ledger });
    restart(&mut w, id, delivery, mode, &before);
    let failed = failed_event(&w, id, &before);
    let error = &failed["error"];
    assert_eq!(error["code"], "user_input_outcome_unknown", "{failed}");
    assert_eq!(error["retryable"], false, "{failed}");
    if mode == Recovery::Expired {
        assert_eq!(failed["stage"], "admission", "{failed}");
        assert_eq!(
            error["details"]["reason"], "heldExpiredUnresolved",
            "{failed}"
        );
        assert_eq!(error["details"]["outcomeUnknown"], true, "{failed}");
    } else {
        assert_eq!(failed["stage"], "native_request", "{failed}");
        assert_eq!(error["details"]["delivery"], delivery, "{failed}");
        assert_eq!(
            error["details"]["reason"], "heldRerunUnresolved",
            "{failed}"
        );
    }
    if ledger {
        let record = wait_state("uncertain", || w.input_record(0, id));
        assert_eq!(record["reason"], "outcomeUnknown", "{record}");
    } else {
        assert!(!has_feature(&w, "input-ledger-v1"));
    }
    assert_eq!(sent(&w, 0), [id]);
    reconnect(&mut w, mode);
    assert_no_receipt(&w, id, &before);
    barrier(&w, ledger);
    assert_eq!(sent(&w, 0), [id, "following"]);
    assert_eq!(row(&w, 0, id).unwrap(), before);
    assert_eq!(failures(&w, id), [failed]);
    assert!(events(&w, id, "cutex/userInput/submitted").is_empty());
    if ledger {
        assert_eq!(w.input_record(0, id)["state"], "uncertain");
    }
    evidence(&w, id, delivery);
}

pub(super) fn readable_unresolved(delivery: &str) {
    unresolved(delivery, Recovery::Readable, true);
}

#[test]
fn expired_held_send_is_unknown_not_an_admission_timeout() {
    for state in ["sending", "unknown"] {
        unresolved(state, Recovery::Expired, true);
    }
}

#[test]
fn disconnected_held_send_is_unknown_not_a_session_failure() {
    for state in ["sending", "unknown"] {
        unresolved(state, Recovery::Disconnected, true);
    }
}

#[test]
fn ledger_off_unresolved_after_handoff_refuses_both_desktops() {
    for state in ["sending", "unknown"] {
        unresolved(state, Recovery::Readable, false);
    }
}

// A real admission deferral supplies the durable head in both controls.
// For Accepted, save the exact file at native I/O, then allow the native
// response and C-010 commit. Restore only the outstanding head with the
// process stopped, reproducing a crash before held::finish. No acceptance,
// native history, identity or ledger entries are fabricated.
fn control_at_crash(id: &str, accepted: bool, ledger: bool) -> (World, Value) {
    let mut w = admission_fixture::world(
        "ingress-held-control",
        WorldSpec::new(&[Kind::Codex])
            .ledger(ledger)
            .script(0, auto(300)),
    );
    let blocked = admission_fixture::defer(&w);
    let first = w.submit(0, id, "auto", desktop_options(false)).unwrap();
    no_delivery(&first);
    let before = handed_off(&w, 0, id);
    assert_eq!(
        before["outcome"],
        json!({"disposition":"held","heldBy":"hostBusy"}),
        "{before}"
    );
    assert_original_receipts(&w, id, &before);
    admission_fixture::assert_unsent(&w, &[id]);
    evidence(&w, id, "none");
    if accepted {
        let release = w.fake(0).hold_next_start_reply();
        blocked.restore();
        w.fake(0).wait_call("turn/start", 1, T);
        let snapshot = fs::read(held_path(&w)).unwrap();
        evidence(&w, id, "sending");
        release.send(()).unwrap();
        wait_finished(&w, &before);
        w.daemon.wait_active_turn(w.sid(0), false, T);
        if ledger {
            settled(&w, 0, id);
        }
        assert_eq!(sent(&w, 0), [id]);
        evidence(&w, id, "accepted");
        assert!(w.wait(T, |_| !events(&w, id, "cutex/userInput/submitted")
            .is_empty()));
        w.daemon.stop_management();
        fs::write(held_path(&w), snapshot).unwrap();
    } else {
        w.daemon.stop_management();
        blocked.restore();
    }
    (w, before)
}

fn control(mode: Recovery, accepted: bool, ledger: bool) {
    let id = "control";
    let (mut w, before) = control_at_crash(id, accepted, ledger);
    if mode == Recovery::MissingTurn {
        // Native accepted this message. While Management is down remove
        // only its visible native history, not the C-010 commitment.
        let blob = evidence(&w, id, "accepted");
        let stored: Value = serde_json::from_slice(&blob).unwrap();
        let turn = &stored["delivery"]["turnId"];
        assert!(turn.is_string());
        assert_eq!(w.fake(0).turns()[0]["id"], *turn);
        let mut client = crate::fake_runtime::Client::connect(&w.fake(0).url);
        client.request("initialize", json!({})).unwrap();
        let reverted = client
            .request(
                "thread/revert",
                json!({"threadId": w.fake(0).thread, "beforeTurnId":turn}),
            )
            .unwrap();
        assert_eq!(reverted["thread"]["turns"], json!([]), "{reverted}");
        assert_eq!(evidence(&w, id, "accepted"), blob);
    }
    let state = if accepted { "accepted" } else { "none" };
    let original = evidence(&w, id, state);
    restart(&mut w, id, state, mode, &before);
    if accepted || mode == Recovery::Readable {
        if ledger {
            settled(&w, 0, id);
        }
        assert_eq!(sent(&w, 0), [id]);
        evidence(&w, id, "accepted");
    } else {
        let failed = failed_event(&w, id, &before);
        let record = wait_state("failed", || w.input_record(0, id));
        assert_eq!(failed["error"]["retryable"], true, "{failed}");
        if mode == Recovery::Expired {
            assert_eq!(failed["stage"], "admission", "{failed}");
            assert_eq!(failed["error"]["code"], "admission_timeout", "{failed}");
            assert_eq!(failed["error"]["details"]["reason"], "hostBusy", "{failed}");
            assert_eq!(record["reason"], "admission_timeout", "{record}");
        } else {
            assert_eq!(failed["stage"], "native_request", "{failed}");
            assert_eq!(
                failed["error"]["code"], "app_server_unavailable",
                "{failed}"
            );
            assert_eq!(record["reason"], "session_offline", "{record}");
        }
        assert!(sent(&w, 0).is_empty());
        evidence(&w, id, "none");
    }
    if accepted {
        assert_eq!(evidence(&w, id, "accepted"), original);
    }
    reconnect(&mut w, mode);
    if accepted || mode == Recovery::Readable {
        assert_original_receipts(&w, id, &before);
    }
    barrier(&w, ledger);
    assert_eq!(row(&w, 0, id).unwrap(), before);
    let submitted = events(&w, id, "cutex/userInput/submitted");
    if accepted || mode == Recovery::Readable {
        if !accepted && mode == Recovery::Readable {
            check_recovered_following(&w, false);
        } else {
            assert_eq!(sent(&w, 0), [id, "following"]);
        }
        assert_eq!(submitted.len(), 1, "{submitted:?}");
        assert_eq!(submitted[0]["managementRequestId"], before["request"]);
        assert_eq!(submitted[0]["disposition"], "started");
        assert!(failures(&w, id).is_empty(), "{:?}", failures(&w, id));
        if ledger {
            assert_eq!(w.input_record(0, id)["state"], "inContext");
        }
    } else {
        assert_eq!(sent(&w, 0), ["following"]);
        assert!(submitted.is_empty());
        assert_eq!(failures(&w, id).len(), 1);
    }
}

// A recovered start and the following auto submit race the fake's 300 ms
// turn boundary. Only the fake's own pre-enqueue refusal can justify a retry.
fn check_recovered_following(w: &World, force_refusal: bool) {
    let ids = ["control", "following"];
    let records = ids.map(|id| settled(w, 0, id));
    let calls: Vec<_> = w
        .fake(0)
        .calls()
        .into_iter()
        .filter(|c| c.owner_result.is_some())
        .collect();
    let attempts = sent(w, 0);
    assert_eq!(calls.len(), attempts.len());
    assert_eq!(calls[0].method, "turn/start");
    if attempts.len() == 2 {
        assert!(!force_refusal, "the forced steer must be refused");
        assert_eq!(attempts, ids);
    } else {
        assert_eq!(attempts, ["control", "following", "following"]);
        assert_eq!(calls[1].method, "turn/steer");
        assert_eq!(calls[1].params["expectedTurnId"], records[0]["turnId"]);
        assert_eq!(
            calls[1].owner_result,
            Some(Err(json!({"code":-32009,"message":"no active turn"})))
        );
        assert_eq!(calls[2].method, "turn/start");
        assert_ne!(records[0]["turnId"], records[1]["turnId"]);
    }
    let accepted: Vec<_> = calls
        .iter()
        .zip(&attempts)
        .filter(|(call, _)| matches!(call.owner_result, Some(Ok(()))))
        .map(|(_, id)| id.as_str())
        .collect();
    assert_eq!(accepted, ids, "{calls:?}");
    let turns = w.fake(0).turns();
    let mut history = Vec::new();
    for turn in &turns {
        for item in turn["items"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|i| i["type"] == "userMessage")
        {
            let id = item["clientId"].as_str().unwrap();
            let index = ids.iter().position(|expected| *expected == id).unwrap();
            assert_eq!(records[index]["turnId"], turn["id"], "{id}: {turn}");
            history.push(id);
        }
    }
    assert_eq!(history, ids, "{turns:?}");
    let submitted = events(w, "following", "cutex/userInput/submitted");
    assert_eq!(submitted.len(), 1, "{submitted:?}");
    assert_eq!(submitted[0]["turnId"], records[1]["turnId"]);
    assert!(failures(w, "following").is_empty());
}

#[test]
fn following_steer_refused_at_recovered_turn_end_is_started_exactly_once() {
    let id = "control";
    let (mut w, before) = control_at_crash(id, false, true);
    w.fake(0).script(|s| {
        s.auto_complete_after = None;
        s.complete_before_steer = true;
    });
    restart(&mut w, id, "none", Recovery::Readable, &before);
    settled(&w, 0, id);
    w.daemon.wait_active_turn(w.sid(0), true, T);
    assert_eq!(sent(&w, 0), [id]);
    assert_original_receipts(&w, id, &before);
    barrier(&w, true);
    check_recovered_following(&w, true);
    assert_eq!(row(&w, 0, id).unwrap(), before);
    assert_eq!(events(&w, id, "cutex/userInput/submitted").len(), 1);
    assert!(failures(&w, id).is_empty());
    assert!(w.fake(0).complete("completed").is_some());
}

#[test]
fn accepted_held_message_is_never_failed_or_resent() {
    for mode in [
        Recovery::Expired,
        Recovery::Disconnected,
        Recovery::Readable,
    ] {
        control(mode, true, true);
    }
}

#[test]
fn never_sent_held_message_retains_admission_and_offline_semantics() {
    for mode in [
        Recovery::Expired,
        Recovery::Disconnected,
        Recovery::Readable,
    ] {
        control(mode, false, true);
    }
}

#[test]
fn ledger_off_live_held_and_accepted_ids_keep_original_receipts() {
    control(Recovery::Readable, true, false);
}

#[test]
fn accepted_held_message_survives_readable_history_without_its_turn() {
    control(Recovery::MissingTurn, true, true);
}

// The archive gate and native binding are about starting a new send. They
// cannot turn an earlier native operation into a definite routing refusal.
// Use the on-disk ledger since an archived session rejects owner point reads.
fn changed_session(archived: bool, accepted: bool) {
    let (mut w, before) = if accepted {
        control_at_crash("control", true, true)
    } else {
        crash_without_native_reply("unknown", SenderAtCrash::Held { ledger: true })
    };
    let id = if accepted { "control" } else { "unresolved" };
    let delivery = if accepted { "accepted" } else { "unknown" };
    let original = evidence(&w, id, delivery);
    let path = w.daemon.home.config_dir.join("cutex-sessions.json");
    let replacement = uuid::Uuid::new_v4().to_string();
    cutex::session::store::with_locked_session_rows(&path, |rows| {
        let record = rows.session_mut(w.sid(0)).unwrap();
        assert_eq!(
            record.codex_session_id.as_deref(),
            Some(w.fake(0).thread.as_str())
        );
        if archived {
            record.archive_state = cutex::session::model::CutexSessionArchiveState::Retired;
            record.retired_at = Some(chrono::Utc::now().to_rfc3339());
        } else {
            record.codex_session_id = Some(replacement.clone());
        }
        // Retire the old runtime binding together with the change.
        record.app_server_runtime = None;
        record.runtime_pid = None;
        record.current_runtime_agent_id = None;
        rows.commit()?;
        Ok(())
    })
    .unwrap();
    w.daemon.start();
    wait_finished(&w, &before);
    w.daemon.stop_management();
    cutex::session::store::with_locked_session_rows(&path, |rows| {
        let record = rows.session(w.sid(0)).unwrap();
        if archived {
            assert!(record.is_retired());
        } else {
            assert_eq!(record.codex_session_id.as_ref(), Some(&replacement));
        }
        Ok(())
    })
    .unwrap();
    let raw: String = db(&w, "input-ledger.sqlite3", OpenFlags::SQLITE_OPEN_READ_ONLY)
        .query_row(
            "SELECT record_json FROM input_ledger WHERE session=?1 AND input_id=?2",
            [w.sid(0), id],
            |row| row.get(0),
        )
        .unwrap();
    let record: Value = serde_json::from_str(&raw).unwrap();
    if accepted {
        assert_eq!(record["state"], "inContext", "{record}");
    } else {
        assert_eq!(record["state"], "uncertain", "{record}");
        assert_eq!(record["reason"], "outcomeUnknown", "{record}");
    }
    assert_eq!(evidence(&w, id, delivery), original);
    assert_eq!(row(&w, 0, id).unwrap(), before);
    assert_eq!(sent(&w, 0), [id]);
}

#[test]
fn archive_does_not_turn_an_earlier_held_send_into_a_route_failure() {
    for accepted in [true, false] {
        changed_session(true, accepted);
    }
}

#[test]
fn a_new_native_binding_cannot_clear_the_old_held_send() {
    for accepted in [true, false] {
        changed_session(false, accepted);
    }
}

// Leave the damaged identity in place through the final native barrier.
// Both desktop clients must now get a storage error, not the old receipt
// and not admission as a fresh send.
fn assert_storage_error(w: &World, id: &str, state: &str, before: &Value) {
    assert!(held_inputs(w).is_empty());
    let initial = sent(w, 0);
    for new_client in [false, true] {
        let error = w
            .submit(0, id, "auto", desktop_options(new_client))
            .unwrap_err();
        assert_eq!(error["status"], 503, "{error}");
        assert!(error["body"].pointer("/cutex/result").is_none());
        assert_eq!(
            error["body"]["error"]["code"], "event_persistence_unavailable",
            "{error}"
        );
        assert_eq!(error["body"]["error"]["retryable"], true, "{error}");
        assert_eq!(row(w, 0, id).as_ref(), Some(before));
        assert_eq!(sent(w, 0), initial);
    }
    let retained: i64 = db(w,SOURCE,OpenFlags::SQLITE_OPEN_READ_ONLY).query_row(
        "SELECT count(*) FROM owner_identities WHERE session=?1 AND id=?2 AND delivery=?3 AND data=X'00'",
        [w.sid(0),id,state], |r|r.get(0)).unwrap();
    assert_eq!(
        retained, 1,
        "a damaged identity must not be cleared or replaced"
    );
}

fn wait_unreadable(w: &World, started: Instant, id: &str, before: &Value, stage: &str) {
    // Leave room for the next worker or expiry pass after the 30 s grace,
    // but never wait for the 60 s admission budget to free a blocked head.
    assert!(
        w.wait(Duration::from_secs(45), |_| held_inputs(w).is_empty()
            && !failures(w, id).is_empty()),
        "damaged head never resolved: {before}, held={:?}, failures={:?}",
        held_inputs(w),
        failures(w, id)
    );
    assert!(
        started.elapsed() >= Duration::from_secs(30),
        "unreadable grace skipped"
    );
    let failed = failed_event(w, id, before);
    assert_eq!(failed["stage"], stage, "{failed}");
    assert_eq!(
        failed["error"]["code"], "user_input_outcome_unknown",
        "{failed}"
    );
    assert_eq!(failed["error"]["retryable"], false, "{failed}");
    assert_eq!(
        failed["error"]["details"]["reason"], "deliveryRecordUnreadable",
        "{failed}"
    );
    if stage == "admission" {
        assert_eq!(
            failed["error"]["details"]["outcomeUnknown"], true,
            "{failed}"
        );
    }
    let record = wait_state("uncertain", || w.input_record(0, id));
    assert_eq!(record["reason"], "outcomeUnknown", "{record}");
    assert!(
        !w.trace()
            .path(id)
            .iter()
            .any(|label| label.starts_with("failed")),
        "{:?}",
        w.trace().path(id)
    );
}

#[test]
fn corrupt_sending_cannot_block_stop_or_the_following_healthy_message() {
    let id = "unresolved";
    let (mut w, before) =
        crash_without_native_reply("sending", SenderAtCrash::Held { ledger: true });
    corrupt_identity(&w, id, "sending", &evidence(&w, id, "sending"));
    let started = Instant::now();
    w.daemon.start();
    w.daemon.wait_connected(w.sid(0), T);
    let log = w.daemon.home.root.join("logs/management.log");
    assert!(w.wait(T, |_| fs::read_to_string(&log)
        .unwrap()
        .contains("held admission: record unreadable")));
    let turn = w.fake(0).begin_turn();
    w.daemon.wait_active_turn(w.sid(0), true, T);
    let next = "healthy-after-broken";
    w.submit(0, next, "auto", desktop_options(true)).unwrap();
    let tail = handed_off(&w, 0, next);
    assert_eq!(tail["outcome"]["heldBy"], "hostBusy", "{tail}");
    assert_eq!(held_inputs(&w).len(), 2);
    w.stop_owner(0);
    let interrupts = w.fake(0).calls_of("turn/interrupt");
    assert_eq!(interrupts.len(), 1);
    assert_eq!(interrupts[0].params["turnId"], turn);
    assert_eq!(w.fake(0).turns()[0]["status"], "interrupted");
    assert!(fs::read_to_string(&log)
        .unwrap()
        .contains("held parking at stop"));
    let parked = w.recorder.read_queue_list(&w.daemon, w.sid(0)).unwrap();
    assert_eq!(parked["paused"], true, "{parked}");
    assert_eq!(parked["asksPaused"]["stopHold"], true, "{parked}");
    assert_eq!(parked["items"].as_array().unwrap().len(), 1, "{parked}");
    assert_eq!(parked["items"][0]["clientUserMessageId"], next, "{parked}");
    assert_eq!(held_inputs(&w)[0]["clientUserMessageId"], id);
    assert_eq!(sent(&w, 0), [id]);
    // Do not lift Stop to let recovery make progress.
    wait_unreadable(&w, started, id, &before, "native_request");
    assert_storage_error(&w, id, "sending", &before);
    assert_eq!(sent(&w, 0), [id]);
    w.resume_owner(0);
    settled(&w, 0, next);
    assert_eq!(sent(&w, 0), [id, next]);
    assert_eq!(w.fake(0).calls_of("turn/interrupt").len(), 1);
    assert_eq!(failures(&w, id).len(), 1);
    assert_storage_error(&w, id, "sending", &before);
}

#[test]
fn expired_unreadable_head_cannot_hide_a_healthy_timeout_in_the_same_session() {
    let id = "broken-expiry";
    let next = "healthy-expiry";
    let mut w = admission_fixture::world(
        "ingress-broken-expiry",
        WorldSpec::new(&[Kind::Codex]).script(0, auto(300)),
    );
    let blocked = admission_fixture::defer(&w);
    for key in [id, next] {
        w.submit(0, key, "auto", desktop_options(true)).unwrap();
        let receipt = handed_off(&w, 0, key);
        assert_eq!(receipt["outcome"]["heldBy"], "hostBusy", "{receipt}");
    }
    let before = row(&w, 0, id).unwrap();
    w.daemon.stop_management();
    blocked.restore();
    let path = held_path(&w);
    let mut file: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    let rows = file["inputs"].as_array_mut().unwrap();
    assert_eq!(rows.len(), 2);
    let now = chrono::Utc::now();
    for (head, key) in rows.iter_mut().zip([id, next]) {
        assert_eq!(head["clientUserMessageId"], key);
        head["heldSince"] = json!((now - chrono::Duration::seconds(90)).to_rfc3339());
        head["deadline"] = json!((now - chrono::Duration::seconds(30)).to_rfc3339());
    }
    fs::write(path, serde_json::to_vec(&file).unwrap()).unwrap();
    corrupt_identity(&w, id, "none", &evidence(&w, id, "none"));
    let started = Instant::now();
    w.daemon.start();
    w.daemon.wait_connected(w.sid(0), T);
    wait_timeout_event(&w, next, "hostBusy");
    let timeout = wait_state("failed", || w.input_record(0, next));
    assert_eq!(timeout["reason"], "admission_timeout");
    assert_eq!(held_inputs(&w).len(), 1);
    assert_eq!(held_inputs(&w)[0]["clientUserMessageId"], id);
    assert!(failures(&w, id).is_empty());
    wait_unreadable(&w, started, id, &before, "admission");
    assert_storage_error(&w, id, "none", &before);
    assert!(sent(&w, 0).is_empty());
    barrier(&w, true);
    assert_eq!(sent(&w, 0), ["following"]);
    assert_eq!(failures(&w, id).len(), 1);
    assert_eq!(failures(&w, next).len(), 1);
    assert_storage_error(&w, id, "none", &before);
}

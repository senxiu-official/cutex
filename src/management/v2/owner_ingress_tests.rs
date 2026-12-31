use super::*;
use crate::management::users::{self, Principal};
use crate::profiles::lifecycle::tests::TestHome;

fn params(id: &str, text: &str) -> Value {
    json!({
        "clientUserMessageId": id,
        "origin": {"kind": "other", "clientId": "client-1"},
        "strategy": "auto",
        "input": [{"type": "text", "text": text}],
    })
}

// Fixture setup may target the latest receipt. Production transitions must
// use the sequence from the original snapshot.
fn transition(session: &str, id: &str, from: &[&str], to: &str, outcome: Option<&Value>) -> anyhow::Result<bool> {
    let Some((_, sequence)) = find_row(session, id)? else { return Ok(false) };
    ReceiptKey { session, id, sequence }.transition(from, to, outcome)
}

struct Owner(Option<Principal>);
impl Owner {
    fn new() -> Self {
        let previous = users::current_principal();
        users::set_current_principal(Some(Principal::Owner));
        Self(previous)
    }
}
impl Drop for Owner {
    fn drop(&mut self) {
        users::set_current_principal(self.0.take());
        set_running_for_test(false);
    }
}

fn home() -> TestHome {
    let home = TestHome::new();
    reset_for_test();
    home
}

#[test]
fn only_authenticated_owner_submits_take_ingress_without_sync_fallback() {
    // Owner::drop resets the process-wide dispatcher flag. Match the store fixtures.
    let _running_guard = crate::config::paths::test_home_env_lock();
    let _owner = Owner::new();
    set_running_for_test(true);
    let mut flagged = params("m-1", "hi");
    flagged[FLAG] = json!(true);
    let mut legacy = params("m-1", "hi");
    legacy["allowHeld"] = json!(true);
    // Not an authenticated owner input scope yet.
    assert_eq!(requested_mode(SUBMIT, &flagged, true), None);
    let _scope = users::authenticated_owner_input(true);
    assert_eq!(requested_mode(SUBMIT, &flagged, true), Some(Mode::Received));
    assert_eq!(requested_mode(SUBMIT, &legacy, true), Some(Mode::LegacyHeld));
    assert_eq!(requested_mode(SUBMIT, &params("m-1", "hi"), true), Some(Mode::LegacyHeld), "cold capability cache");
    assert_eq!(requested_mode(SUBMIT, &flagged, false), None, "not the owner");
    assert_eq!(requested_mode("cutex/userInput/queue/update", &flagged, true), None);
    assert_eq!(requested_mode(INTERRUPT, &flagged, true), None, "submit flags cannot negotiate an interrupt receipt");
    for (key, value) in [("strategy", json!("interrupt")), ("expectedTurnId", json!("t")),
                         ("joinDelegation", json!({})), ("interruptSend", json!({})), ("startIfOffline", json!("yes")),
                         ("allowHeld", json!(1)),
                         ("input", json!([{"type": "image", "url": "x"}])), ("input", json!([]))] {
        let mut other = flagged.clone();
        other[key] = value;
        // Shape validation happens inside ingress. No malformed input
        // may accidentally opt into a synchronous submission.
        assert_eq!(requested_mode(SUBMIT, &other, true), Some(Mode::Received), "{key}");
    }
    // r328 sends startIfOffline:true on every ledger message (online or not).
    let mut r328 = legacy.clone();
    r328["startIfOffline"] = json!(true);
    assert_eq!(requested_mode(SUBMIT, &r328, true), Some(Mode::LegacyHeld));
    let mut offline_capable = flagged.clone();
    offline_capable["startIfOffline"] = json!(true);
    assert_eq!(requested_mode(SUBMIT, &offline_capable, true), Some(Mode::Received));
    assert_eq!(route_params(&offline_capable)["startIfOffline"], true, "kept for the route");
    let mut queued = flagged.clone();
    queued["strategy"] = json!("queue");
    assert_eq!(requested_mode(SUBMIT, &queued, true), Some(Mode::Received));
    set_running_for_test(false);
    assert_eq!(requested_mode(SUBMIT, &flagged, true), None, "no dispatcher, no ingress");
}

#[test]
fn b2_queue_attempt_is_durable_and_legacy_explicit_inserts_still_work() {
    use crate::management::v2::control_timing::http::input::capture_claim;
    let _home = home();
    let db_path = path().unwrap();
    std::fs::create_dir_all(db_path.parent().unwrap()).unwrap();
    let legacy = Connection::open(&db_path).unwrap();
    legacy.execute_batch(&SCHEMA.replace("dispatched_seq INTEGER, ", "")).unwrap();
    assert!(!legacy.column_exists(None, "owner_ingress", "dispatched_seq").unwrap());
    // Old writers can leave a receipt before migration or after rollback.
    let write_old = |id: &str, seq: i64| {
        legacy.execute("INSERT INTO owner_ingress(session,client_user_message_id,seq,
            management_request_id,thread_id,strategy,body_sha256,params,received_at,state,updated_at)
            VALUES('private-session',?1,?2,'private-id','private-thread','auto','private-sha',
            '{}',?3,'received',?3)", params![id, seq, now()]).unwrap();
    };
    write_old("m-1", 1);
    assert_eq!(heads().unwrap().len(), 1);
    // Prepare a real statement on the already-open legacy connection.
    // SQLite's metadata-only lookup can still have the old schema cached.
    assert_eq!(legacy.query_row("SELECT dispatched_seq FROM owner_ingress WHERE seq=1",
        [], |row| row.get::<_, Option<i64>>(0)).unwrap(), None);
    write_old("m-2", 2);
    let request = uuid::Uuid::new_v4().to_string();
    let claim = |id| capture_claim(&request, chrono::Duration::seconds(10), || {
        assert!(transition("private-session", id, &[RECEIVED], DISPATCHING, None).unwrap());
    });
    for id in ["m-1", "m-2"] {
        let first = claim(id);
        assert_eq!(first["requestId"], request);
        assert_eq!(first["ingressAttempt"], "first");
        assert_eq!(first["queueSlow"], true);
        assert!(!first.to_string().contains("private"));
        assert!(transition("private-session", id, &[DISPATCHING], RECEIVED, None).unwrap());
        // Requeue in the same millisecond and reopen the database.
        legacy.execute("UPDATE owner_ingress SET updated_at=received_at WHERE client_user_message_id=?1", [id]).unwrap();
        reset_for_test();
        let retry = claim(id);
        assert_eq!(retry["ingressAttempt"], "retry");
        assert_eq!(retry["queueSlow"], false);
        assert_eq!(retry["ingressAgeMs"], 10_000);
        assert!(transition("private-session", id, &[DISPATCHING], HANDED_OFF, None).unwrap());
    }
}

#[test]
fn accept_is_durable_idempotent_ordered_and_refuses_a_changed_input() {
    let _home = home();
    let first = accept("s-1", "thread-1", "req-1", &params("m-1", "one"), MirrorHint::default()).unwrap();
    assert_eq!((first.state.as_str(), first.duplicate), (RECEIVED, false));
    let again = accept("s-1", "thread-1", "req-1b", &params("m-1", "one"), MirrorHint::default()).unwrap();
    assert_eq!((again.sequence, again.duplicate), (first.sequence, true));
    assert!(matches!(accept("s-1", "thread-1", "req-1c", &params("m-1", "changed"), MirrorHint::default()), Err(AcceptError::Conflict)));
    let second = accept("s-1", "thread-1", "req-2", &params("m-2", "two"), MirrorHint::default()).unwrap();
    let other = accept("s-2", "thread-2", "req-3", &params("m-1", "one"), MirrorHint::default()).unwrap();
    assert!(first.sequence < second.sequence && second.sequence < other.sequence);
    // Durable: a new connection (process restart) reads the same rows.
    reset_for_test();
    let stored = find("s-1", "m-1").unwrap().unwrap();
    assert_eq!(stored["state"], RECEIVED);
    assert_eq!(stored["sequence"], first.sequence);
    let heads = heads().unwrap();
    assert_eq!(heads.iter().map(|h| (h.session.as_str(), h.client_user_message_id.as_str())).collect::<Vec<_>>(),
        vec![("s-1", "m-1"), ("s-2", "m-1")]);
    assert_eq!(heads[0].management_request_id, "req-1");
    assert_eq!(heads[0].params, params("m-1", "one"));
    assert!(has_open("s-1").unwrap() && !has_open("s-3").unwrap());
}

#[test]
fn host_busy_after_receipt_is_one_worker_result_with_the_original_request_id() {
    use crate::management::v2::control_timing::{self, admission::Reason, file_log::capture_busy, http};
    use crate::platform::lock_accounting::{Attempt, Kind, Lock};
    let _home = home();
    let id = uuid::Uuid::new_v4().to_string();
    let receipt = accept("s-1", "thread", &id, &params("m-1", "secret-input"), MirrorHint::default()).unwrap();
    let before = control_timing::snapshot()["http"]["hostBusyBackground"]["ingressResult"]["held"].as_u64().unwrap();
    let records = capture_busy(|| {
        for mode in [Mode::Received, Mode::LegacyHeld] {
            let request = crate::http::server::SimpleHttpRequest {
                method: "POST".into(), path: "/v2/sessions/s-1/cutex/requests".into(),
                headers: Default::default(), body: Vec::new(),
            };
            let _scope = http::begin(&request, Instant::now());
            http::bind(&json!({"method":SUBMIT,"requestId":id}));
            http::ingress();
            http::response(200);
            http::json_written(&json!({"cutex":{"result":result(mode, "m-1", &receipt)}}));
        }
        let head = heads().unwrap().pop().unwrap();
        assert!(transition("s-1", "m-1", &[RECEIVED], DISPATCHING, None).unwrap());
        let busy = json!({"disposition":"held","heldBy":"hostBusy","input":"secret-input"});
        {
            let _scope = http::worker(&head.management_request_id);
            drop(Attempt::begin(Lock::Authority, Kind::Try));
            Reason::AuthorityBusy.count();
            hand_off(&head, &busy).unwrap();
        }
        // A second worker with fresh TLS cannot double count the same row.
        let _scope = http::worker(&head.management_request_id);
        hand_off(&head, &busy).unwrap();
    });
    let after = control_timing::snapshot();
    assert!(after["http"]["hostBusyBackground"]["ingressResult"]["held"].as_u64().unwrap() > before);
    assert_eq!(records.len(), 1);
    let row = &records[0];
    assert_eq!(row["event"], "host_busy");
    assert_eq!(row["stage"], "ingressResult");
    assert_eq!(row["disposition"], "held");
    assert_eq!(row["requestId"], id);
    assert_eq!(row["lastAdmissionSignal"], "AuthorityBusy");
    assert_eq!(row["lastFailedTry"]["requestId"], id);
    assert_eq!(row["lastFailedTry"]["acquired"], false);
    assert!(!row.to_string().contains("secret"));
    assert_eq!(find("s-1","m-1").unwrap().unwrap()["state"], HANDED_OFF);
}

#[test]
fn the_session_head_blocks_later_records_until_handed_off() {
    let _home = home();
    accept("s-1", "thread-1", "req-1", &params("m-1", "one"), MirrorHint::default()).unwrap();
    accept("s-1", "thread-1", "req-2", &params("m-2", "two"), MirrorHint::default()).unwrap();
    assert!(transition("s-1", "m-1", &[RECEIVED], DISPATCHING, None).unwrap());
    assert!(!transition("s-1", "m-1", &[RECEIVED], DISPATCHING, None).unwrap(), "compare-and-set");
    let initial_heads = heads().unwrap();
    assert_eq!(initial_heads.len(), 1);
    assert_eq!((initial_heads[0].client_user_message_id.as_str(), initial_heads[0].state.as_str()), ("m-1", DISPATCHING));
    assert!(transition("s-1", "m-1", &[DISPATCHING], HANDED_OFF, Some(&json!({"disposition": "started"}))).unwrap());
    let heads = heads().unwrap();
    assert_eq!(heads[0].client_user_message_id, "m-2");
    assert_eq!(find("s-1", "m-1").unwrap().unwrap()["outcome"]["disposition"], "started");
}

#[test]
fn restart_reruns_a_dispatching_record_and_keeps_settled_ones() {
    let _home = home();
    accept("s-1", "thread-1", "req-1", &params("m-1", "one"), MirrorHint::default()).unwrap();
    accept("s-1", "thread-1", "req-2", &params("m-2", "two"), MirrorHint::default()).unwrap();
    transition("s-1", "m-1", &[RECEIVED], DISPATCHING, None).unwrap();
    transition("s-1", "m-1", &[DISPATCHING], UNCERTAIN, Some(&json!({"outcomeUnknown": true}))).unwrap();
    transition("s-1", "m-2", &[RECEIVED], DISPATCHING, None).unwrap();
    reset_for_test();
    recover().unwrap();
    // The uncertain record is never re-run; the interrupted dispatch is.
    assert_eq!(find("s-1", "m-1").unwrap().unwrap()["state"], UNCERTAIN);
    assert_eq!(find("s-1", "m-2").unwrap().unwrap()["state"], RECEIVED);
    assert_eq!(heads().unwrap()[0].client_user_message_id, "m-2");
}

#[test]
fn a_session_backlog_is_bounded_with_an_explicit_error() {
    let _home = home();
    for n in 0..MAX_PENDING_PER_SESSION {
        accept("s-1", "thread-1", &format!("req-{n}"), &params(&format!("m-{n}"), "x"), MirrorHint::default()).unwrap();
    }
    assert!(matches!(accept("s-1", "thread-1", "req-x", &params("m-x", "x"), MirrorHint::default()), Err(AcceptError::Full)));
    // A repeated identity still answers; another session is not affected.
    assert!(accept("s-1", "thread-1", "req-0", &params("m-0", "x"), MirrorHint::default()).unwrap().duplicate);
    accept("s-2", "thread-2", "req-y", &params("m-y", "x"), MirrorHint::default()).unwrap();
}

#[test]
fn results_never_claim_delivery() {
    let receipt = Receipt { sequence: 7, received_at: "2026-12-27T00:00:00.000Z".into(), state: RECEIVED.into(), duplicate: false };
    let received = result(Mode::Received, "m-1", &receipt);
    assert_eq!(received["disposition"], "received");
    assert_eq!((received["durable"].clone(), received["sequence"].clone(), received["inputId"].clone()),
        (json!(true), json!(7), json!("m-1")));
    assert_eq!(received["appServerAccepted"], false);
    assert!(received["turnId"].is_null() && received["nativeRequestId"].is_null());
    let held = result(Mode::LegacyHeld, "m-1", &receipt);
    assert_eq!((held["disposition"].clone(), held["heldBy"].clone()), (json!("held"), json!("ownerIngress")));
    assert_eq!(held["heldSince"], "2026-12-27T00:00:00.000Z");
    assert_eq!(held["heldUntil"], "2026-12-27T00:01:00.000Z");
    assert_eq!(held["appServerAccepted"], false);
}

#[test]
fn route_params_drop_the_flag_and_allow_held() {
    let mut flagged = params("m-1", "hi");
    flagged[FLAG] = json!(true);
    let route = route_params(&flagged);
    assert!(route.get(FLAG).is_none());
    assert_eq!(route["allowHeld"], true);
    let mut parsed = route.clone();
    parsed.as_object_mut().unwrap().remove("allowHeld");
    assert!(crate::management::v2::user_input::parse_user_input_submit_params(&parsed).is_ok());
    assert_eq!(body_sha256(&json!([{"type": "text", "text": "hi"}])),
        body_sha256(&flagged["input"]));
}

#[test]
fn a_legacy_held_client_keeps_its_held_view_without_host_busy() {
    use crate::management::v2::input_ledger::InputState;
    use crate::management::v2::input_ledger_owner::{new_input, plan, Step};
    use crate::management::v2::user_input::UserInputStrategy;
    let create = new_input(UserInputStrategy::Auto, &[json!({"type": "text", "text": "hi"})]);
    let nexts = plan(None, &Step::HeldIngress, Some(&create));
    let states: Vec<_> = nexts.iter().map(|next| (next.state, next.reason.clone())).collect();
    assert_eq!(states, vec![(InputState::Received, None), (InputState::Held, Some("ownerIngress".to_string()))]);
    assert!(crate::management::v2::input_ledger::HELD_REASONS.contains(&"ownerIngress"));
}

fn age(session: &str, id: &str) {
    let old = (Utc::now() - chrono::Duration::from_std(DISPATCH_BUDGET).unwrap() - chrono::Duration::seconds(1))
        .to_rfc3339_opts(SecondsFormat::Millis, true);
    with_db(|db| {
        db.execute("UPDATE owner_ingress SET received_at=?3 WHERE session=?1 AND client_user_message_id=?2",
            params![session, id, old])?;
        Ok(())
    }).unwrap();
}

fn background_counts() -> Value {
    crate::management::v2::control_timing::snapshot()["http"]["hostBusyBackground"].clone()
}

fn admission_busy() -> crate::management::v2::user_input::UserInputExecutionError {
    crate::management::v2::server::admission_busy_user_input_error("queue", anyhow::anyhow!("private error"))
}

#[test]
fn admission_busy_counts_one_committed_retry_before_success_and_no_replay() {
    use crate::management::v2::control_timing::{admission::Reason, file_log::capture_busy, http};
    let _home = home();
    let id = uuid::Uuid::new_v4().to_string();
    accept("s-1", "thread", &id, &params("m-1", "private input"), MirrorHint::default()).unwrap();
    let before = background_counts()["ingressRetry"].as_u64().unwrap();
    let mut handed_off = 0;
    let rows = capture_busy(|| {
        let head = heads().unwrap().pop().unwrap();
        assert!(transition("s-1", "m-1", &[RECEIVED], DISPATCHING, None).unwrap());
        {
            let _worker = http::worker(&id);
            Reason::AuthorityBusy.count();
            dispatch_error(&head, &admission_busy(), false).unwrap();
        }
        assert_eq!(find("s-1", "m-1").unwrap().unwrap()["state"], RECEIVED);
        // Even a fresh worker cannot count the old callback twice.
        dispatch_error(&head, &admission_busy(), false).unwrap();
        for _ in 0..2 {
            if transition("s-1", "m-1", &[RECEIVED], DISPATCHING, None).unwrap() {
                let _worker = http::worker(&head.management_request_id);
                handed_off += 1;
                hand_off(&head, &json!({"disposition":"started"})).unwrap();
            }
        }
    });
    assert_eq!(handed_off, 1);
    assert_eq!(find("s-1", "m-1").unwrap().unwrap()["state"], HANDED_OFF);
    assert_eq!(background_counts()["ingressRetry"], before + 1);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["stage"], "ingressRetry");
    assert_eq!(rows[0]["requestId"], id);
    assert_eq!(rows[0]["lastAdmissionSignal"], "AuthorityBusy");
    assert!(!rows[0].to_string().contains("private"));
}

#[test]
fn retry_cleanup_probes_only_deferred_sessions_and_retains_uncertain_backoff() {
    let until = Instant::now() + Duration::from_millis(250);
    let retry = Mutex::new(HashMap::from([("waiting".to_owned(), until)]));
    prune_retry(&retry, "other", |_| panic!("unnecessary ingress read"));
    assert_eq!(retry.lock().unwrap().get("waiting"), Some(&until));
    prune_retry(&retry, "waiting", |_| Ok(true));
    assert_eq!(retry.lock().unwrap().get("waiting"), Some(&until));
    prune_retry(&retry, "waiting", |_| anyhow::bail!("store unreadable"));
    assert_eq!(retry.lock().unwrap().get("waiting"), Some(&until));
    let newer = until + Duration::from_secs(1);
    prune_retry(&retry, "waiting", |_| {
        let mut next = retry.try_lock().expect("no retry lock across DB probe");
        next.insert("waiting".into(), newer);
        Ok(false)
    });
    assert_eq!(retry.lock().unwrap().get("waiting"), Some(&newer));
    prune_retry(&retry, "waiting", |session| {
        assert!(retry.try_lock().is_ok(), "no mutex during ingress read");
        assert_eq!(session, "waiting");
        Ok(false)
    });
    assert!(retry.lock().unwrap().is_empty());
    prune_retry(&retry, "waiting", |_| panic!("already cleared"));
}

#[test]
fn admission_busy_no_retry_on_zero_rows_or_failed_commit() {
    use crate::management::v2::control_timing::file_log::capture_busy;
    let _home = home();
    accept("s", "thread", "r", &params("m", "one"), MirrorHint::default()).unwrap();
    let head = heads().unwrap().pop().unwrap();
    assert!(transition("s", "m", &[RECEIVED], DISPATCHING, None).unwrap());
    let before = background_counts()["ingressRetry"].clone();
    let rows = capture_busy(|| {
        with_db(|db| {
            db.execute_batch("CREATE TEMP TRIGGER skip_write BEFORE UPDATE ON owner_ingress
                BEGIN SELECT RAISE(IGNORE); END;")?;
            Ok(())
        }).unwrap();
        dispatch_error(&head, &admission_busy(), false).unwrap();
        // The update itself succeeds, but COMMIT fails on a deferred FK.
        with_db(|db| {
            db.execute_batch("DROP TRIGGER skip_write;
                PRAGMA foreign_keys=ON;
                CREATE TEMP TABLE parent(id INTEGER PRIMARY KEY);
                CREATE TEMP TABLE child(id INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED);
                CREATE TEMP TRIGGER fail_commit AFTER UPDATE ON owner_ingress
                BEGIN INSERT INTO child VALUES(1); END;")?;
            Ok(())
        }).unwrap();
        assert!(dispatch_error(&head, &admission_busy(), false).is_err());
        assert!(!retry_after().lock().unwrap().contains_key("s"));
    });
    reset_for_test();
    assert_eq!(find("s", "m").unwrap().unwrap()["state"], DISPATCHING);
    assert!(rows.is_empty());
    assert_eq!(background_counts()["ingressRetry"], before);
}

#[test]
fn admission_busy_terminal_is_separate_from_retries_and_other_busy_reasons() {
    use crate::management::v2::control_timing::file_log::capture_busy;
    let _home = home();
    let before = background_counts();
    let rows = capture_busy(|| {
        for (name, accepted) in [("direct", false), ("sweep", false), ("published", true), ("other", false)] {
            accept(name, "thread", name, &params("m", "one"), MirrorHint::default()).unwrap();
            if name == "direct" { age(name, "m"); }
            let head = heads().unwrap().into_iter().find(|h| h.session == name).unwrap();
            assert!(transition(name, "m", &[RECEIVED], DISPATCHING, None).unwrap());
            let mut error = admission_busy();
            if name == "other" { error.details["reason"] = json!("pa_lifecycle_busy"); }
            dispatch_error(&head, &error, accepted).unwrap();
            if matches!(name, "sweep" | "other") {
                age(name, "m");
                sweep().unwrap();
                sweep().unwrap();
            }
            assert_eq!(find(name, "m").unwrap().unwrap()["state"], FAILED);
        }
    });
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[0]["stage"], "ingressTerminal");
    assert_eq!(rows[0]["disposition"], "expired");
    assert_eq!(rows[1]["stage"], "ingressRetry");
    assert_eq!(rows[2]["stage"], "ingressTerminal");
    assert_eq!(rows[2]["disposition"], "expired");
    assert_eq!(rows[1]["requestId"], rows[2]["requestId"]);
    assert_eq!(rows[3]["disposition"], "failed");
    let after = background_counts();
    assert_eq!(after["ingressRetry"], before["ingressRetry"].as_u64().unwrap() + 1);
    for (field, count) in [("expired", 2_u64), ("failed", 1_u64)] {
        assert_eq!(after["ingressTerminal"][field], before["ingressTerminal"][field].as_u64().unwrap() + count);
    }
}

#[test]
fn a_repeated_identity_answers_by_state_and_a_failed_one_is_received_again() {
    let _home = home();
    let hint = MirrorHint::default();
    crate::management::v2::owner_held::reset_for_test();
    let first = accept("s-1", "thread-1", "req-1", &params("m-1", "one"), hint).unwrap();
    // handedOff while the route still owns it (here: the held queue):
    // the earlier receipt, nothing received again.
    let record = select_pending("session=?1 AND client_user_message_id=?2", &[&"s-1", &"m-1"]).unwrap().remove(0);
    transition("s-1", "m-1", &[RECEIVED], DISPATCHING, None).unwrap();
    crate::management::v2::owner_held::hold(as_held(&record)).unwrap();
    transition("s-1", "m-1", &[DISPATCHING], HANDED_OFF, Some(&json!({"disposition": "held"}))).unwrap();
    let again = accept("s-1", "thread-1", "req-1b", &params("m-1", "one"), hint).unwrap();
    assert!(again.duplicate);
    assert_eq!((again.sequence, again.state.as_str()), (first.sequence, HANDED_OFF));
    // N2: the held turn ended without any native operation (no C-010
    // record, no held input, no queue item): received again, new sequence.
    crate::management::v2::owner_held::finish("s-1", "m-1").unwrap();
    let lost = accept("s-1", "thread-1", "req-1c", &params("m-1", "one"), hint).unwrap();
    assert!(!lost.duplicate);
    assert!(lost.sequence > first.sequence);
    assert_eq!(find("s-1", "m-1").unwrap().unwrap()["state"], RECEIVED);
    // While that new receipt is open, a repeat answers it (no third copy).
    let open = accept("s-1", "thread-1", "req-1d", &params("m-1", "one"), hint).unwrap();
    assert!(open.duplicate && open.sequence == lost.sequence);
    // uncertain: never a fresh receipt (a native operation may have begun).
    accept("s-1", "thread-1", "req-2", &params("m-2", "two"), hint).unwrap();
    transition("s-1", "m-2", &[RECEIVED], DISPATCHING, None).unwrap();
    transition("s-1", "m-2", &[DISPATCHING], UNCERTAIN, Some(&json!({"outcomeUnknown": true}))).unwrap();
    assert!(matches!(accept("s-1", "thread-1", "req-2b", &params("m-2", "two"), hint), Err(AcceptError::OutcomeUnknown)));
    // failed (nothing sent): received again behind later input, a new sequence.
    let third = accept("s-1", "thread-1", "req-3", &params("m-3", "three"), hint).unwrap();
    transition("s-1", "m-3", &[RECEIVED], FAILED, Some(&json!({"code": "x"}))).unwrap();
    let retried = accept("s-1", "thread-1", "req-3b", &params("m-3", "three"), MirrorHint { turn_running: true, legacy_held: true, offline: false }).unwrap();
    assert!(!retried.duplicate);
    assert!(retried.sequence > third.sequence);
    assert_eq!(retried.state, RECEIVED);
    let record = find("s-1", "m-3").unwrap().unwrap();
    assert_eq!(record["state"], RECEIVED);
    assert!(record["outcome"].is_null());
    // A changed body is still a conflict whatever the state.
    assert!(matches!(accept("s-1", "thread-1", "req-3c", &params("m-3", "other"), hint), Err(AcceptError::Conflict)));
}

#[test]
fn an_overdue_record_fails_visibly_and_counts_as_a_rollback_blocker_until_then() {
    let _home = home();
    accept("s-1", "thread-1", "req-1", &params("m-1", "one"), MirrorHint::default()).unwrap();
    let cutex_home = path().unwrap().parent().unwrap().parent().unwrap().parent().unwrap().to_path_buf();
    assert_eq!(rollback_blockers_at(&cutex_home).unwrap(), 1);
    age("s-1", "m-1");
    sweep().unwrap();
    let record = find("s-1", "m-1").unwrap().unwrap();
    assert_eq!(record["state"], FAILED);
    assert_eq!(record["outcome"]["code"], super::super::owner_held::ADMISSION_TIMEOUT_CODE);
    assert!(!has_open("s-1").unwrap());
    assert_eq!(rollback_blockers_at(&cutex_home).unwrap(), 0);
}

// Both a worker and the sweep can retain the first snapshot while another
// worker times it out. A retry of the same body is a new receipt behind N.
fn reaccept_expired() -> (Pending, Receipt) {
    let hint = MirrorHint::default();
    let mut message = params("m", "same");
    message["strategy"] = json!("queue");
    accept("s", "old-thread", "old-request", &message, hint).unwrap();
    age("s", "m");
    let stale = heads().unwrap().remove(0);
    let next = accept("s", "thread", "next", &params("n", "next"), hint).unwrap();
    expire(&overdue().unwrap().remove(0)).unwrap();
    let retry = accept("s", "thread", "retry", &message, hint).unwrap();
    assert!(stale.sequence < next.sequence && next.sequence < retry.sequence);
    (stale, retry)
}

#[test]
fn stale_ingress_worker_cannot_claim_a_later_receipt_ahead_of_its_predecessor() {
    let _home = home();
    let (stale, retry) = reaccept_expired();
    let lane = super::super::session_coordination::session_lane("s").unwrap();
    let reservation = lane.try_lock().unwrap();
    dispatch_head(super::super::server::personal_assistant_fixture_context(), &stale, None, &reservation).unwrap();
    let open = open_received("s").unwrap();
    assert_eq!(open.iter().map(|row| row.management_request_id.as_str()).collect::<Vec<_>>(), ["next", "retry"]);
    assert_eq!(open[1].sequence, retry.sequence);
    assert_eq!(open[1].thread_id, "thread");
    assert_eq!(open[1].params["strategy"], "queue");
}

#[test]
fn stale_ingress_expiry_cannot_fail_a_later_receipt() {
    let _home = home();
    let (stale, retry) = reaccept_expired();
    expire(&stale).unwrap();
    let row = find("s", "m").unwrap().unwrap();
    assert_eq!(row["sequence"], retry.sequence);
    assert_eq!(row["state"], RECEIVED);
    assert_eq!(row["outcome"], Value::Null);
}

#[test]
fn stale_ingress_sweep_cannot_reset_a_new_claim_of_the_same_sequence() {
    use crate::management::v2::user_input::{user_input_repository, InputDelivery};
    let _home = home();
    let session = "s-reclaim";
    let message = params("m", "same");
    let receipt = accept(session, "thread", "req", &message, MirrorHint::default()).unwrap();
    assert!(transition(session, "m", &[RECEIVED], DISPATCHING, None).unwrap());
    let lane = super::super::session_coordination::session_lane(session).unwrap();
    let reservation = lane.try_lock().unwrap();
    // A synchronous drain recovered a stranded claim and is sending again
    // under the same reservation. There is no native evidence yet.
    assert!(transition(session, "m", &[DISPATCHING], RECEIVED, None).unwrap());
    assert!(transition(session, "m", &[RECEIVED], DISPATCHING, None).unwrap());
    sweep().unwrap();
    assert_eq!(find_row(session, "m").unwrap(), Some((DISPATCHING.into(), receipt.sequence)));

    let repository = user_input_repository().unwrap();
    repository.register_identity(session, &parse_plain(&message).unwrap()).unwrap();
    let sending = InputDelivery::Sending { thread_id: "thread".into(), since: now() };
    assert!(repository.set_delivery(session, "m", None, Some(sending)).unwrap());
    sweep().unwrap();
    assert_eq!(find_state(session, "m").unwrap().as_deref(), Some(DISPATCHING));
    drop(reservation);
    sweep().unwrap();
    assert_eq!(find_state(session, "m").unwrap().as_deref(), Some(UNCERTAIN));
    assert!(matches!(accept(session, "thread", "retry", &message, MirrorHint::default()), Err(AcceptError::OutcomeUnknown)));
}

#[test]
fn stale_settlement_cannot_take_a_new_dispatch_with_identical_request_fields() {
    let _home = home();
    let stale = dispatching("retry");
    assert!(stale.key().transition(&[DISPATCHING], FAILED, None).unwrap());
    let current = dispatching("retry");
    assert!(current.sequence > stale.sequence);
    hand_off(&stale, &json!({"disposition": "started"})).unwrap();
    assert!(!mark_parked(&stale).unwrap());
    dispatch_error(&stale, &admission_busy(), false).unwrap();
    settle_interrupted(stale.key()).unwrap();
    assert_eq!(find_row("s-1", "retry").unwrap(), Some((DISPATCHING.into(), current.sequence)));
}

#[test]
fn a_stranded_dispatch_without_delivery_evidence_is_run_again() {
    let _home = home();
    accept("s-1", "thread-1", "req-1", &params("m-1", "one"), MirrorHint::default()).unwrap();
    transition("s-1", "m-1", &[RECEIVED], DISPATCHING, None).unwrap();
    // Not held by a worker: the sweep consults C-010 (none) and requeues.
    sweep().unwrap();
    assert_eq!(find("s-1", "m-1").unwrap().unwrap()["state"], RECEIVED);
}

#[test]
fn no_store_file_means_nothing_open() {
    let _home = home();
    assert!(!has_open("s-1").unwrap());
    assert!(open_received("s-1").unwrap().is_empty());
    assert!(!path().unwrap().exists(), "a read does not create the store");
}

#[test]
fn a_disposed_identity_is_refused_from_the_own_record_without_the_sidecar() {
    let _home = home();
    let hint = MirrorHint::default();
    accept("s-1", "thread-1", "req-1", &params("m-1", "one"), hint).unwrap();
    transition("s-1", "m-1", &[RECEIVED], DISPATCHING, None).unwrap();
    transition("s-1", "m-1", &[DISPATCHING], FAILED, Some(&json!({"code": "input_disposed"}))).unwrap();
    assert!(matches!(accept("s-1", "thread-1", "req-1b", &params("m-1", "one"), hint), Err(AcceptError::Disposed)));
    assert_eq!(find("s-1", "m-1").unwrap().unwrap()["state"], FAILED);
}

#[test]
fn disposal_is_final_even_while_its_projection_or_retry_is_busy() {
    let _home = home();
    let hint = MirrorHint::default();
    let submit = |text| accept("s-1", "thread-1", "req", &params("m-1", text), hint);
    let receipt = submit("one").unwrap();
    transition("s-1", "m-1", &[RECEIVED], DISPATCHING, None).unwrap();
    let fence = identity_fence("s-1", "m-1");
    let projection = fence.wait_for_projection();
    let key = ReceiptKey { session: "s-1", id: "m-1", sequence: receipt.sequence };
    assert!(commit_transition(key, &[DISPATCHING], FAILED, Some(&json!({"code":"input_disposed"}))).unwrap().is_some());
    assert!(matches!(submit("one"), Err(AcceptError::Disposed)));
    assert!(matches!(submit("changed"), Err(AcceptError::Conflict)));
    drop(projection);
    let _retry = fence.begin_retry("s-1", "m-1").unwrap().unwrap();
    assert!(matches!(submit("one"), Err(AcceptError::Disposed)));
    assert!(matches!(submit("changed"), Err(AcceptError::Conflict)));
    assert_eq!(find_row("s-1", "m-1").unwrap(), Some((FAILED.into(), receipt.sequence)));
}

#[test]
fn requests_the_route_parser_refuses_never_take_ingress() {
    // Owner::drop resets the process-wide dispatcher flag. Match the store fixtures.
    let _running_guard = crate::config::paths::test_home_env_lock();
    let _owner = Owner::new();
    set_running_for_test(true);
    let _scope = users::authenticated_owner_input(true);
    let mut flagged = params("m-1", "hi");
    flagged[FLAG] = json!(true);
    let mut bad_origin = flagged.clone();
    bad_origin["origin"] = json!({"kind": "desktop", "clientId": "c"});
    assert!(parse_plain(&bad_origin).is_err());
    let mut no_client = flagged.clone();
    no_client["origin"] = json!({"kind": "other", "clientId": ""});
    assert!(parse_plain(&no_client).is_err());
    assert_eq!(requested_mode(SUBMIT, &flagged, true), Some(Mode::Received));
}

#[test]
fn rollback_counts_uncertain_records_without_native_evidence() {
    let _home = home();
    accept("s-1", "thread-1", "req-1", &params("m-1", "one"), MirrorHint::default()).unwrap();
    transition("s-1", "m-1", &[RECEIVED], DISPATCHING, None).unwrap();
    transition("s-1", "m-1", &[DISPATCHING], UNCERTAIN, Some(&json!({"outcomeUnknown": true}))).unwrap();
    let cutex_home = path().unwrap().parent().unwrap().parent().unwrap().parent().unwrap().to_path_buf();
    // No C-010 record says a native operation began: an older build could
    // not tell this input from one never sent.
    assert_eq!(rollback_blockers_at(&cutex_home).unwrap(), 1);
    transition("s-1", "m-1", &[UNCERTAIN], HANDED_OFF, None).unwrap();
    assert_eq!(rollback_blockers_at(&cutex_home).unwrap(), 0);
}

#[test]
fn transport_flags_never_stop_the_ledger_mirror_parse() {
    let mut r328 = params("m-1", "hi");
    r328["allowHeld"] = json!(true);
    r328["startIfOffline"] = json!(true);
    assert!(parse_plain(&r328).is_ok());
    let mut flagged = params("m-1", "hi");
    flagged[FLAG] = json!(true);
    flagged["startIfOffline"] = json!(true);
    assert!(parse_plain(&flagged).is_ok());
}

#[test]
fn the_held_shape_of_a_desktop_record_parses_for_stop_and_recovery() {
    let _home = home();
    for (n, extra) in [json!({"allowHeld": true, "startIfOffline": true}), json!({"ingress": true, "startIfOffline": true})]
        .into_iter().enumerate()
    {
        let mut sent = params("m-1", "hi");
        for (key, value) in extra.as_object().unwrap() {
            sent[key] = value.clone();
        }
        let id = format!("m-{n}");
        sent["clientUserMessageId"] = json!(id);
        accept("s-1", "thread-1", "req", &sent, MirrorHint::default()).unwrap();
        let record = open_received("s-1").unwrap().into_iter().find(|r| r.client_user_message_id == id).unwrap();
        let held = as_held(&record);
        assert!(crate::management::v2::user_input::parse_user_input_submit_params(&held.params).is_ok(), "{}", held.params);
        // The stored record keeps what the client sent.
        assert_eq!(record.params["startIfOffline"], true);
    }
}

#[test]
fn a_waiting_stop_is_visible_until_it_has_the_lane() {
    assert!(!stop_is_waiting("s-stop"));
    let first = stop_waiting("s-stop");
    let second = stop_waiting("s-stop");
    assert!(stop_is_waiting("s-stop") && !stop_is_waiting("s-other"));
    drop(first);
    assert!(stop_is_waiting("s-stop"));
    drop(second);
    assert!(!stop_is_waiting("s-stop"));
}

#[test]
fn last_waiting_stop_notifies_deferred_ingress_after_a_scan() {
    let _home = home();
    let session = "wait-stop-wake";
    accept(session, "thread", "req", &params("item", "body"), Default::default()).unwrap();
    let first = stop_waiting(session);
    let last = stop_waiting(session);
    drop(first);
    let context = super::super::server::personal_assistant_fixture_context();
    assert_eq!(scheduler::scan(context).unwrap(), scheduler::Scan::Blocked);
    let seen = *signal().0.lock().unwrap();
    drop(last);
    assert_ne!(*signal().0.lock().unwrap(), seen, "last Stop waiter left ingress asleep");
    assert_eq!(find_state(session, "item").unwrap().as_deref(), Some(RECEIVED));
}

/// A request saw a lost hand-off (no route evidence) at sequence N; before
/// its transaction, another request received the identity again (N+1) and
/// that copy was handed off to the route again. Resuming, the old request
/// must answer the current receipt: no third receipt, nothing to dispatch.
#[test]
fn a_stale_lost_snapshot_never_receives_a_redelivered_identity_again() {
    let _home = home();
    crate::management::v2::owner_held::reset_for_test();
    let hint = MirrorHint::default();
    let first = accept("s-1", "thread-1", "req-1", &params("m-1", "one"), hint).unwrap();
    transition("s-1", "m-1", &[RECEIVED], DISPATCHING, None).unwrap();
    transition("s-1", "m-1", &[DISPATCHING], HANDED_OFF, Some(&json!({"disposition": "held"}))).unwrap();
    // Nothing owns it now: the next accept takes the "lost" snapshot.
    let second = std::rc::Rc::new(std::cell::Cell::new(0i64));
    let seen = second.clone();
    after_ownership_snapshot_for_test(move || {
        let again = accept("s-1", "thread-1", "req-2", &params("m-1", "one"), MirrorHint::default()).unwrap();
        assert!(!again.duplicate && again.sequence > first.sequence);
        seen.set(again.sequence);
        let record = select_pending("session=?1 AND client_user_message_id=?2", &[&"s-1", &"m-1"]).unwrap().remove(0);
        assert!(transition("s-1", "m-1", &[RECEIVED], DISPATCHING, None).unwrap());
        crate::management::v2::owner_held::hold(as_held(&record)).unwrap();
        assert!(transition("s-1", "m-1", &[DISPATCHING], HANDED_OFF, Some(&json!({"disposition": "held"}))).unwrap());
    });
    let stale = accept("s-1", "thread-1", "req-1b", &params("m-1", "one"), hint).unwrap();
    assert!(stale.duplicate, "the stale request must not receive the identity again");
    assert_eq!((stale.sequence, stale.state.as_str()), (second.get(), HANDED_OFF));
    let stored = find("s-1", "m-1").unwrap().unwrap();
    assert_eq!((stored["state"].clone(), stored["sequence"].clone()), (json!(HANDED_OFF), json!(second.get())));
    // Nothing is open for the dispatcher: no second delivery.
    assert!(!has_open("s-1").unwrap());
    assert!(heads().unwrap().is_empty());
    crate::management::v2::owner_held::finish("s-1", "m-1").unwrap();
}

fn route_disposed() -> crate::management::v2::user_input::UserInputExecutionError {
    crate::management::v2::user_input::UserInputExecutionError {
        stage: "route".into(), code: "input_disposed".into(), message: "disposed".into(),
        retryable: false, details: json!({}), outcome_unknown: false,
    }
}

fn dispatching(id: &str) -> Pending {
    accept("s-1", "thread-1", &format!("req-{id}"), &params(id, id), MirrorHint::default()).unwrap();
    assert!(transition("s-1", id, &[RECEIVED], DISPATCHING, None).unwrap());
    select_pending("session=?1 AND client_user_message_id=?2", &[&"s-1", &id]).unwrap().remove(0)
}

/// review-4 B2: after the route accepted the input, `input_disposed` is
/// never retried automatically, and it is permanent only with this
/// message's own recorded disposal.
#[test]
fn an_accepted_input_disposed_is_permanent_only_with_its_own_disposal_record() {
    let _home = home();
    let ledger = super::super::input_disposal::default_ledger_path().unwrap();
    // 1. No disposal record (e.g. another message of the batch was disposed).
    let head = dispatching("no-record");
    dispatch_error(&head, &route_disposed(), true).unwrap();
    let stored = find("s-1", "no-record").unwrap().unwrap();
    assert_eq!((stored["state"].clone(), stored["outcome"]["code"].clone()), (json!(FAILED), json!("disposition_unavailable")));
    assert!(!has_open("s-1").unwrap(), "not retried automatically");
    let again = accept("s-1", "thread-1", "req-again-1", &params("no-record", "no-record"), MirrorHint::default()).unwrap();
    assert!(!again.duplicate && again.state == RECEIVED, "the owner may resend the same id");
    transition("s-1", "no-record", &[RECEIVED], HANDED_OFF, None).unwrap();
    // 2. This message really disposed: permanent.
    let head = dispatching("disposed");
    super::super::input_disposal::request_at(&ledger, "s-1", "disposed", Utc::now()).unwrap();
    dispatch_error(&head, &route_disposed(), true).unwrap();
    assert_eq!(find("s-1", "disposed").unwrap().unwrap()["outcome"]["code"], "input_disposed");
    assert!(matches!(accept("s-1", "thread-1", "req-again-2", &params("disposed", "disposed"), MirrorHint::default()),
        Err(AcceptError::Disposed)));
    // 3. The disposition store cannot be read: not proof of disposal.
    let sidecar = ledger.with_file_name("input-dispositions.sqlite3");
    for suffix in ["", "-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{}{suffix}", sidecar.display()));
    }
    std::fs::create_dir_all(&sidecar).unwrap();
    let head = dispatching("unreadable");
    dispatch_error(&head, &route_disposed(), true).unwrap();
    assert_eq!(find("s-1", "unreadable").unwrap().unwrap()["outcome"]["code"], "disposition_unavailable");
    let again = accept("s-1", "thread-1", "req-again-3", &params("unreadable", "unreadable"), MirrorHint::default()).unwrap();
    assert!(!again.duplicate && again.state == RECEIVED);
    std::fs::remove_dir_all(&sidecar).unwrap();
}

/// An unknown outcome after acceptance stays uncertain: never received
/// again and never resent, whatever its code.
#[test]
fn an_accepted_unknown_outcome_is_never_received_again() {
    let _home = home();
    let head = dispatching("maybe-sent");
    let mut unknown = route_disposed();
    unknown.outcome_unknown = true;
    dispatch_error(&head, &unknown, true).unwrap();
    assert_eq!(find("s-1", "maybe-sent").unwrap().unwrap()["state"], UNCERTAIN);
    assert!(matches!(accept("s-1", "thread-1", "req-again", &params("maybe-sent", "maybe-sent"), MirrorHint::default()),
        Err(AcceptError::OutcomeUnknown)));
}

/// review-4 B1: a Stop treats an unreadable ingress store as pending
/// instead of failing before the native interrupt.
#[test]
fn an_unreadable_ingress_store_counts_as_pending_for_a_stop() {
    let _home = home();
    assert!(!has_open_for_stop("s-1"), "no store, nothing pending");
    let file = path().unwrap();
    std::fs::create_dir_all(&file).unwrap(); // a directory: opening the store fails
    reset_for_test();
    assert!(has_open("s-1").is_err());
    assert!(has_open_for_stop("s-1"));
    std::fs::remove_dir_all(&file).unwrap();
    reset_for_test();
}

/// review-6 B3/B4 with real C-010 and held records: the ingress answer and
/// the held expiry evidence follow what C-010 says, never a fake receipt
/// or a "not sent".
#[test]
fn a_handed_off_identity_follows_its_native_delivery_record() {
    use crate::management::v2::owner_held::{self, ExpiryEvidence};
    use crate::management::v2::user_input::{user_input_repository, InputDelivery};
    // Own session and id: the process-wide C-010 repository can outlive a
    // test home, and its records must not leak into tests that reuse s-1.
    let _home = home();
    owner_held::reset_for_test();
    let hint = MirrorHint::default();
    let first = accept("s-c010", "thread-1", "req-1", &params("m-c010", "one"), hint).unwrap();
    let record = select_pending("session=?1 AND client_user_message_id=?2", &[&"s-c010", &"m-c010"]).unwrap().remove(0);
    transition("s-c010", "m-c010", &[RECEIVED], DISPATCHING, None).unwrap();
    transition("s-c010", "m-c010", &[DISPATCHING], HANDED_OFF, Some(&json!({"disposition": "held"}))).unwrap();
    let repository = user_input_repository().unwrap();
    repository.register_identity("s-c010", &parse_plain(&params("m-c010", "one")).unwrap()).unwrap();
    assert_eq!(owner_held::expiry_evidence("s-c010", "m-c010"), ExpiryEvidence::NotSent);
    let sending = InputDelivery::Sending { thread_id: "thread-1".into(), since: now() };
    assert!(repository.set_delivery("s-c010", "m-c010", None, Some(sending.clone())).unwrap());
    assert_eq!(owner_held::expiry_evidence("s-c010", "m-c010"), ExpiryEvidence::Unknown);
    // Nobody holds it, a native send began: 409, no receipt, row unchanged.
    for mode in [json!({"ingress": true}), json!({"allowHeld": true})] {
        let mut sent = params("m-c010", "one");
        for (key, value) in mode.as_object().unwrap() {
            sent[key] = value.clone();
        }
        assert!(matches!(accept("s-c010", "thread-1", "req-again", &sent, hint), Err(AcceptError::OutcomeUnknown)));
    }
    let stored = find("s-c010", "m-c010").unwrap().unwrap();
    assert_eq!((stored["state"].clone(), stored["sequence"].clone()), (json!(HANDED_OFF), json!(first.sequence)));
    // Still held by the worker: the earlier receipt.
    owner_held::hold(as_held(&record)).unwrap();
    assert!(accept("s-c010", "thread-1", "req-held", &params("m-c010", "one"), hint).unwrap().duplicate);
    owner_held::finish("s-c010", "m-c010").unwrap();
    // Native accepted it: the earlier receipt; expiry settles as delivered.
    let unknown = InputDelivery::Unknown { thread_id: "thread-1".into(), since: now() };
    assert!(repository.set_delivery("s-c010", "m-c010", Some(&sending), Some(unknown.clone())).unwrap());
    assert!(matches!(accept("s-c010", "thread-1", "req-unknown", &params("m-c010", "one"), hint), Err(AcceptError::OutcomeUnknown)));
    let accepted = InputDelivery::Accepted { thread_id: "thread-1".into(), turn_id: Some("turn-1".into()), accepted_at: now() };
    assert!(repository.set_delivery("s-c010", "m-c010", Some(&unknown), Some(accepted)).unwrap());
    assert_eq!(owner_held::expiry_evidence("s-c010", "m-c010"), ExpiryEvidence::Delivered(Some("turn-1".into())));
    let receipt = accept("s-c010", "thread-1", "req-accepted", &params("m-c010", "one"), hint).unwrap();
    assert!(receipt.duplicate && receipt.sequence == first.sequence);
}

#[test]
fn an_unreadable_held_record_gets_a_bounded_grace_that_a_good_read_resets() {
    use crate::management::v2::owner_held::{readable_again, unreadable_past_grace, UNREADABLE_GRACE};
    assert!(UNREADABLE_GRACE <= std::time::Duration::from_secs(60), "bounded below the held budget");
    assert!(!unreadable_past_grace("s-grace", "m-1"), "the first unreadable read waits");
    assert!(!unreadable_past_grace("s-grace", "m-1"));
    assert!(!unreadable_past_grace("s-grace", "m-2"), "per input");
    readable_again("s-grace", "m-1");
    readable_again("s-grace", "m-2");
    assert!(!unreadable_past_grace("s-grace", "m-1"), "a good read starts over");
    readable_again("s-grace", "m-1");
}

#[test]
fn background_lease_and_device_are_scoped_to_one_dispatch_even_on_unwind() {
    let _home = home();
    let mut head = dispatching("current");
    head.client_token_id = Some("absent-device".into());
    let command = super::super::user_input::UserInputSubmitCommand {
        management_request_id: head.management_request_id.clone(),
        cutex_session_id: head.session.clone(),
        thread_id: head.thread_id.clone(),
        params: parse_plain(&head.params).unwrap(),
    };
    assert!(!is_background_head(&command));
    {
        let _scope = background(&head);
        assert!(is_background_head(&command));
        assert!(!dispatch_authorized(&command));
        for field in 0..4 {
            let mut other = command.clone();
            match field {
                0 => other.cutex_session_id.push('x'),
                1 => other.management_request_id.push('x'),
                2 => other.thread_id.push('x'),
                _ => other.params.client_user_message_id.push('x'),
            }
            assert!(!is_background_head(&other));
            assert!(dispatch_authorized(&other), "must not inherit a different sender");
        }
        let mut nested = head.clone();
        nested.management_request_id.push('x');
        assert!(std::panic::catch_unwind(|| {
            let _inner = background(&nested);
            panic!("abort nested dispatch");
        }).is_err());
        assert!(is_background_head(&command));
        assert!(!dispatch_authorized(&command));
    }
    assert!(!is_background_head(&command));
    assert!(dispatch_authorized(&command));
}

#[test]
fn expiry_skips_stop_snapshot_and_keeps_queued_receipt_unknown_on_both_paths() {
    let _home = home();
    let repository = super::super::user_input::user_input_repository().unwrap();
    for session in ["sweep", "dispatch"] {
        let message = params("m", "original");
        let receipt = accept(session, "thread", "req", &message, MirrorHint::default()).unwrap();
        age(session, "m");
        let lane = super::super::session_coordination::session_lane(session).unwrap();
        let reservation = lane.try_lock().unwrap();
        let snapshot = open_received(session).unwrap().remove(0);
        sweep().unwrap();
        assert_eq!(find_state(session, "m").unwrap().as_deref(), Some(RECEIVED));
        repository.enqueue(session, "thread", "req", &parse_plain(&message).unwrap()).unwrap();
        assert!(repository.delivery(session, "m").unwrap().is_none());
        sweep().unwrap();
        assert_eq!(find_state(session, "m").unwrap().as_deref(), Some(RECEIVED));
        if session == "dispatch" {
            dispatch_head(super::super::server::personal_assistant_fixture_context(), &snapshot, None, &reservation).unwrap();
        }
        drop(reservation);
        sweep().unwrap();
        assert_eq!(find_row(session, "m").unwrap(), Some((UNCERTAIN.into(), receipt.sequence)));
        let refusal = check_stop_retry(session, "m").unwrap_err();
        assert!(refusal.outcome_unknown && !refusal.retryable);
        assert_eq!(refusal.code, "user_input_outcome_unknown");
        assert!(check_stop_retry(session, "other").is_ok());
        assert!(matches!(accept(session, "thread", "retry", &message, MirrorHint::default()), Err(AcceptError::OutcomeUnknown)));
        assert_eq!(repository.list(session).unwrap().1.len(), 1);
        assert!(repository.delivery(session, "m").unwrap().is_none());
    }
}

#[test]
fn interrupted_stop_never_replays_even_after_the_queue_item_is_removed() {
    let _home = home();
    let repository = super::super::user_input::user_input_repository().unwrap();
    for (session, claimed) in [("snapshot", false), ("worker", true)] {
        let message = params("m", "original");
        let receipt = accept(session, "thread", "req", &message, MirrorHint::default()).unwrap();
        let record = open_received(session).unwrap().remove(0);
        if claimed {
            assert!(record.key().transition(&[RECEIVED], DISPATCHING, None).unwrap());
        }
        assert!(begin_parking(&record, claimed).unwrap());
        repository.enqueue(session, "thread", "req", &parse_plain(&message).unwrap()).unwrap();
        let (rev, queue) = repository.list(session).unwrap();
        if claimed {
            assert!(repository.remove(session, &queue[0].queue_id, rev).unwrap().is_some());
        }
        recover().unwrap();
        sweep().unwrap();
        assert_eq!(find_row(session, "m").unwrap(), Some((UNCERTAIN.into(), receipt.sequence)));
        let refusal = check_stop_retry(session, "m").unwrap_err();
        assert!(refusal.outcome_unknown && !refusal.retryable);
        assert_eq!(refusal.code, "user_input_outcome_unknown");
        assert!(check_stop_retry(session, "other").is_ok());
        assert_eq!(repository.list(session).unwrap().1.len(), usize::from(!claimed));
        assert!(matches!(accept(session, "thread", "retry", &message, MirrorHint::default()), Err(AcceptError::OutcomeUnknown)));
    }
}

include!("receipt_mirror_test_support.rs");

// Park a real MirrorJob between enqueue and execution without stalling the
// ledger, the session lane or the expiry worker. The probe runs in a child.
fn park_mirror_job(session: &str, body: &Value) -> impl FnOnce() {
    use std::sync::mpsc;
    let warm = params("warm", "other session");
    let receipt = accept("warm", "t", "warm", &warm, MirrorHint::default()).unwrap();
    schedule_mirror("warm", "warm", receipt.sequence);
    let (intercept, held) = mpsc::sync_channel(1);
    let sender = mirror_queue().lock().unwrap().replace(intercept).unwrap();
    let id = body["clientUserMessageId"].as_str().unwrap();
    let (_, seq) = find_row(session, id).unwrap().unwrap();
    schedule_mirror(session, id, seq);
    let mut job = held.try_recv().expect("enqueue must return immediately");
    *mirror_queue().lock().unwrap() = Some(sender.clone());
    move || {
        // The HTTP receiver has returned. Only add a completion
        // channel, leaving the original job and the real worker intact.
        let (done, finished) = mpsc::sync_channel(1);
        job.done = Some(done);
        assert!(sender.send(job).is_ok(), "live mirror worker");
        finished.recv_timeout(Duration::from_secs(5)).expect("mirror did not finish");
    }
}

#[test]
fn receipt_mirror_open_job_creates_the_ordinary_record_before_expiry() {
    isolated_mirror_test("receipt_mirror_open_job_creates_the_ordinary_record_before_expiry", || {
        use crate::management::v2::input_ledger;
        let session = "s-ordinary";
        let body = params("m", "ordinary");
        let hint = MirrorHint::default();
        accept(session, "t", "original", &body, hint).unwrap();
        let release = park_mirror_job(session, &body);
        let ledger = input_ledger::default_ledger().unwrap();
        let read = || ledger.get(session, &["m".into()]).unwrap().records.remove(0);
        release();
        assert_eq!(read().state, input_ledger::InputState::Received);
        age(session, "m");
        sweep().unwrap();
        let failed = read();
        assert_eq!(failed.state, input_ledger::InputState::Failed);
        assert_eq!(failed.reason.as_deref(), Some("admission_timeout"));
        assert_eq!(failed.attempt, 1);
    });
}

#[test]
fn receipt_mirror_late_job_cannot_recreate_received_after_expiry() {
    isolated_mirror_test("receipt_mirror_late_job_cannot_recreate_received_after_expiry", || {
        use crate::management::v2::{input_ledger, repository};
        let session = "s-late";
        let body = params("m", "late");
        let hint = MirrorHint::default();
        let receipt = accept(session, "t", "original", &body, hint).unwrap();
        let release = park_mirror_job(session, &body);
        let ledger = input_ledger::default_ledger().unwrap();
        let read = || ledger.get(session, &["m".into()]).unwrap().records;
        assert!(read().is_empty());
        age(session, "m");
        sweep().unwrap();
        assert_eq!(find_row(session, "m").unwrap(), Some((FAILED.into(), receipt.sequence)));
        let events = repository::management_v2_repository().unwrap().page(repository::ReplayQuery {
            cutex_session_id: Some(session.into()), ..Default::default()
        }).unwrap().events;
        assert!(events.iter().any(|event| {
            event.correlation.management_request_id.as_deref() == Some("original")
                && event.correlation.client_user_message_id.as_deref() == Some("m")
                && event.cutex.as_ref().is_some_and(|cutex|
                    cutex.method == "cutex/userInput/failed"
                    && cutex.params["error"]["code"] == "admission_timeout")
        }));
        assert!(!repair_mirror(session, "m"));
        let before = read();
        release();
        assert_eq!(read(), before, "a stale job cannot change the already failed receipt");
        assert_eq!(find_row(session, "m").unwrap(), Some((FAILED.into(), receipt.sequence)));
    });
}

#[test]
fn receipt_mirror_late_job_cannot_apply_an_older_legacy_hint_to_a_new_receipt() {
    isolated_mirror_test("receipt_mirror_late_job_cannot_apply_an_older_legacy_hint_to_a_new_receipt", || {
        use crate::management::v2::input_ledger;
        let session = "s-new";
        let body = params("m", "same");
        let legacy = MirrorHint { turn_running: true, legacy_held: true, offline: false };
        let first = accept(session, "t", "first", &body, legacy).unwrap();
        let release = park_mirror_job(session, &body);
        age(session, "m");
        sweep().unwrap();
        assert_eq!(find_row(session, "m").unwrap(), Some((FAILED.into(), first.sequence)));
        let retry = accept(session, "t", "retry", &body, MirrorHint::default()).unwrap();
        assert!(!retry.duplicate && retry.sequence > first.sequence);
        release();
        // The first timeout is now mirrored even before the worker runs.
        // It must remain a real failure until the new receipt's projection.
        let ledger = input_ledger::default_ledger().unwrap();
        assert_eq!(ledger.get(session, &["m".into()]).unwrap().records[0].state,
            input_ledger::InputState::Failed);
        let result = input_ledger::dispatch(session, input_ledger::GET_METHOD,
            &json!({"inputIds": ["m"]}), true).unwrap();
        assert_eq!(result["records"][0]["state"], "waiting", "{result}");
        assert_eq!(result["records"][0]["reason"], "ownerRetry", "{result}");
        assert_eq!(result["records"][0]["attempt"], 2);
        assert_eq!(find_row(session, "m").unwrap(), Some((RECEIVED.into(), retry.sequence)));
    });
}

#[test]
fn receipt_mirror_previous_failure_cannot_trigger_an_extra_resubmit() {
    isolated_mirror_test("receipt_mirror_previous_failure_cannot_trigger_an_extra_resubmit", || {
        use crate::management::v2::{input_ledger, input_ledger_settle as settle};
        let mut observations = Vec::new();
        for (session, saved) in [("no-payload", false), ("saved-payload", true)] {
            let body = params("m", "same");
            let first = accept(session, "t", "first", &body, MirrorHint::default()).unwrap();
            assert!(repair_mirror(session, "m"));
            if saved {
                // The ordinary submit route saves this before routeAccepted.
                settle::remember_owner_submit(session, "m", &body);
            }
            age(session, "m");
            sweep().unwrap();
            let ledger = input_ledger::default_ledger().unwrap();
            let read = || ledger.get(session, &["m".into()]).unwrap().records.remove(0);
            let prior = read();
            assert_eq!(prior.state, input_ledger::InputState::Failed);
            let new = accept(session, "t", "new", &body, MirrorHint::default()).unwrap();
            assert!(new.sequence > first.sequence && !new.duplicate);
            assert_eq!(find_row(session, "m").unwrap(), Some((RECEIVED.into(), new.sequence)));
            let mut calls = 0;
            let outcome = settle::retry(true, session, &json!({"inputId":"m", "expectedRev":prior.rev}), &mut |payload| {
                assert_eq!(payload["input"], body["input"]);
                calls += 1;
                Ok(json!({}))
            }).map_err(|error| error.code);
            observations.push((session, calls, outcome, read() == prior));
        }
        assert!(observations.iter().all(|(_, calls, outcome, unchanged)| *calls == 0 && *unchanged
            && matches!(outcome, Err(code) if code == "input_not_retryable")), "{observations:?}");
    });
}

#[test]
fn receipt_mirror_restart_second_timeout_then_success() {
    isolated_mirror_test("receipt_mirror_restart_second_timeout_then_success", || {
        use crate::management::v2::{input_ledger::{self as il, InputState}, input_ledger_owner as owner,
            user_input::UserInputDisposition};
        let session = "s-repeat";
        let body = params("m", "same");
        let legacy = MirrorHint { turn_running: true, legacy_held: true, offline: false };
        let ledger = il::default_ledger().unwrap();
        let read = || ledger.get(session, &["m".into()]).unwrap().records.remove(0);
        accept(session, "t", "first", &body, legacy).unwrap();
        assert!(repair_mirror(session, "m"));
        assert_eq!(read().state, InputState::Held);
        assert_eq!(read().reason.as_deref(), Some("ownerIngress"));
        age(session, "m");
        sweep().unwrap();
        let first = read();
        assert_eq!(first.state, InputState::Failed);
        assert!(ledger.mirror_resend(session, "m", "other-epoch", first.rev).is_err());
        assert_eq!(first, read());

        let second = accept(session, "t", "second", &body, legacy).unwrap();
        reset_for_test();
        assert!(find(session, "m").unwrap().unwrap()["outcome"].is_null());
        let get = il::dispatch(session, il::GET_METHOD, &json!({"inputIds":["m"]}), true).unwrap();
        assert_eq!(get["records"][0]["reason"], "ownerRetry");
        assert_eq!(read().attempt, 2);
        age(session, "m");
        sweep().unwrap();
        let failure = read();
        assert_eq!(failure.state, InputState::Failed);
        assert_eq!(failure.reason.as_deref(), Some("admission_timeout"));
        assert!(failure.rev > first.rev);
        assert_eq!(failure.attempt, 2);
        assert!(!mirror_open(session, "m", Some(second.sequence)));
        assert_eq!(read(), failure);

        accept(session, "t", "third", &body, MirrorHint::default()).unwrap();
        let head = heads().unwrap().pop().unwrap();
        assert!(head.retry_mirror);
        assert!(mirror_open(session, "m", Some(head.sequence)));
        assert!(head.key().transition(&[RECEIVED], DISPATCHING, None).unwrap());
        let parsed = parse_plain(&body).unwrap();
        owner::native_sending(session, &parsed, false);
        owner::native_accepted(session, &parsed, UserInputDisposition::Started, Some("turn"), false);
        hand_off(&head, &json!({"disposition":"started"})).unwrap();
        let success = read();
        assert_eq!(success.state, InputState::InContext);
        assert_eq!(success.attempt, 3);
        assert!(success.rev > failure.rev);
        assert_eq!(find(session, "m").unwrap().unwrap()["outcome"]["disposition"], "started");
    });
}

#[test]
fn receipt_mirror_prior_dismiss_wins_and_explicit_retry_still_works() {
    isolated_mirror_test("receipt_mirror_prior_dismiss_wins_and_explicit_retry_still_works", || {
        use crate::management::v2::{input_ledger as il, input_ledger_settle as settle};
        let ledger = il::default_ledger().unwrap();
        for session in ["dismiss", "explicit", "again", "unmirrored"] {
            let body = params("m", "same");
            let read = || ledger.get(session, &["m".into()]).unwrap().records.remove(0);
            accept(session, "t", "first", &body, Default::default()).unwrap();
            assert!(repair_mirror(session, "m"));
            settle::remember_owner_submit(session, "m", &body);
            age(session, "m");
            sweep().unwrap();
            let old = read();
            assert_eq!(old.state, il::InputState::Failed);
            if session == "explicit" {
                let mut calls = 0;
                settle::retry(true, session, &json!({"inputId":"m","expectedRev":old.rev}), &mut |_| {
                    calls += 1;
                    assert!(matches!(accept(session, "t", "racing", &body, Default::default()), Err(AcceptError::Pending)));
                    Ok(json!({}))
                }).unwrap();
                assert_eq!(calls, 1);
                assert_eq!(read().attempt, 2);
                continue;
            }
            let receipt = accept(session, "t", "second", &body, Default::default()).unwrap();
            if session == "unmirrored" {
                age(session, "m");
                sweep().unwrap();
                let terminal = read();
                assert_eq!(terminal.state, il::InputState::Failed);
                assert_eq!(terminal.attempt, 2);
                assert!(terminal.rev > old.rev);
            } else if session == "dismiss" {
                il::dismiss_one(ledger, session, "m", old.rev).unwrap();
                repair_mirror(session, "m");
                assert_eq!(read().state, il::InputState::Discarded);
            } else {
                // A real failure occurred after the new receipt, before the
                // delayed mirror. The old proof may never reopen it.
                assert!(repair_mirror(session, "m"));
                crate::management::v2::input_ledger_owner::ingress_failed(session, "m", false);
                let real = read();
                assert_eq!(real.state, il::InputState::Failed);
                assert!(mirror_open(session, "m", Some(receipt.sequence)));
                let error = il::dispatch(session, il::GET_METHOD, &json!({"inputIds":["m"]}), true).unwrap_err();
                assert_eq!(error.code, "event_persistence_unavailable");
                assert_eq!(read(), real);
            }
        }
    });
}

#[test]
fn receipt_mirror_reaccept_and_duplicate_bounded_behind_writer() {
    isolated_mirror_test("receipt_mirror_reaccept_and_duplicate_bounded_behind_writer", || {
        use crate::management::v2::input_ledger as il;
        // Opening a pre-change database must add the proof column before
        // either intake or a pending scan can run.
        let db_path = path().unwrap();
        std::fs::create_dir_all(db_path.parent().unwrap()).unwrap();
        let db = Connection::open(db_path).unwrap();
        db.execute_batch(&SCHEMA.replace("prior_failure TEXT, ", "")).unwrap();
        assert!(!db.column_exists(None, "owner_ingress", "prior_failure").unwrap());
        drop(db);
        let session = "s-locked";
        let body = params("m", "same");
        let old = accept(session, "t", "first", &body, Default::default()).unwrap();
        // A synchronous point repair can finish ahead of the queued job.
        // Join that job as well before setting up an already failed receipt.
        // A busy sweep correctly leaves the old sequence open (tested below).
        let finish_mirror = park_mirror_job(session, &body);
        assert!(repair_mirror(session, "m"));
        age(session, "m");
        finish_mirror();
        sweep().unwrap();
        assert_eq!(find_row(session, "m").unwrap(), Some((FAILED.into(), old.sequence)));
        let ledger = il::default_ledger().unwrap();
        let writer = Connection::open(ledger.path()).unwrap();
        writer.execute_batch("BEGIN IMMEDIATE").unwrap();
        for duplicate in [false, true] {
            let start = Instant::now();
            let receipt = accept(session, "t", "again", &body, Default::default()).unwrap();
            assert_eq!(receipt.duplicate, duplicate);
            assert!(receipt.sequence > old.sequence);
            schedule_mirror(session, "m", receipt.sequence);
            let elapsed = start.elapsed();
            assert!(elapsed < Duration::from_millis(100), "{elapsed:?}");
        }
        writer.execute_batch("ROLLBACK").unwrap();
        let get = il::dispatch(session, il::GET_METHOD, &json!({"inputIds":["m"]}), true).unwrap();
        assert_eq!(get["records"][0]["reason"], "ownerRetry");
        assert_eq!(get["records"][0]["attempt"], 2);
    });
}

#[test]
fn late_mirror_keeps_duplicate_until_expiry_wakes_and_settles() {
    isolated_mirror_test("late_mirror_keeps_duplicate_until_expiry_wakes_and_settles", || {
        use std::sync::mpsc;
        let session = "late-expiry";
        let body = params("m", "same");
        let old = accept(session, "t", "first", &body, Default::default()).unwrap();
        assert!(repair_mirror(session, "m"));
        age(session, "m");

        // Force the queued projection to acquire after the point read and
        // before the sweep. Keep it there until the duplicate is answered.
        let (entered, acquired) = mpsc::channel();
        let (release, resume) = mpsc::channel();
        let deadline = Duration::from_secs(5);
        let worker = std::thread::spawn(move || {
            MIRROR_ACQUIRED.set(Some(Box::new(move || {
                entered.send(()).unwrap();
                resume.recv_timeout(deadline).expect("sweep blocked behind the mirror");
            })));
            mirror_open(session, "m", Some(old.sequence))
        });
        acquired.recv_timeout(deadline).unwrap();
        let started = Instant::now();
        sweep().unwrap();
        let yielded = started.elapsed();
        let pending = accept(session, "t", "still-open", &body, Default::default()).unwrap();
        assert!(pending.duplicate);
        assert_eq!(pending.sequence, old.sequence);
        assert_eq!(pending.state, RECEIVED);
        assert_eq!(open_received(session).unwrap().len(), 1);
        let seen = *signal().0.lock().unwrap();
        release.send(()).unwrap();
        assert_eq!(wait(seen, deadline), seen.wrapping_add(1));
        assert!(worker.join().unwrap());
        sweep().unwrap();
        assert_eq!(find_row(session, "m").unwrap(), Some((FAILED.into(), old.sequence)));
        let retry = accept(session, "t", "retry", &body, Default::default()).unwrap();
        assert!(!retry.duplicate && retry.sequence > old.sequence);
        let replay = accept(session, "t", "duplicate", &body, Default::default()).unwrap();
        assert!(replay.duplicate && replay.sequence == retry.sequence);
        eprintln!("late mirror: sweep={yielded:?} old={} retry={} duplicate={}",
            old.sequence, retry.sequence, replay.sequence);
    });
}

#[test]
fn a1_all_shapes_r328_image_and_unflagged_submit_take_durable_route() {
    // Owner::drop resets the process-wide dispatcher flag. Match the store fixtures.
    let _running_guard = crate::config::paths::test_home_env_lock();
    let _owner = Owner::new();
    let _scope = users::authenticated_owner_input(true);
    set_running_for_test(true);
    let mut message = params("m", "caption");
    message["input"].as_array_mut().unwrap().push(json!({"type":"image", "url":"data:image/png;base64,AA=="}));
    message["allowHeld"] = json!(true);
    message["startIfOffline"] = json!(true);
    assert_eq!(requested_mode(SUBMIT, &message, true), Some(Mode::LegacyHeld));
    message.as_object_mut().unwrap().remove("allowHeld");
    assert_eq!(requested_mode(SUBMIT, &message, true), Some(Mode::LegacyHeld));
    message["strategy"] = json!("interrupt");
    message["expectedTurnId"] = json!("turn");
    assert_eq!(requested_mode(SUBMIT, &message, true), Some(Mode::LegacyHeld));
    assert_eq!(requested_mode(SUBMIT, &message, false), None);
}

#[test]
fn a1_all_shapes_same_id_cannot_replace_submit_semantics() {
    let _home = home();
    let message = params("m", "caption");
    let submit = |value: &Value| accept("s", "thread", "request", value, Default::default());
    let first = submit(&message).unwrap();
    for (key, field) in [
        ("origin", json!({"kind":"other", "clientId":"changed"})),
        ("strategy", json!("queue")),
        ("expectedTurnId", json!("another-turn")),
        ("joinDelegation", json!({"expectedTurnId":"turn","delegationId":"d"})),
        ("mentionGrants", json!({"version":1,"items":[]})),
        ("interruptSend", json!({"expectedTurnId":"turn","inputIds":["x"]})),
    ] {
        let mut changed = message.clone();
        changed[key] = field;
        assert!(matches!(submit(&changed), Err(AcceptError::Conflict)), "{key}");
    }
    let mut retry = message.clone();
    retry["allowHeld"] = json!(true);
    retry[FLAG] = json!(true);
    assert_eq!(submit(&retry).unwrap().sequence, first.sequence);
    assert_eq!(heads().unwrap().len(), 1);
}

#[test]
fn a1_stop_retains_full_media_and_grant_suffix_until_explicit_resume() {
    let _home = home();
    let mut original = params("media", "caption");
    original["input"].as_array_mut().unwrap().push(json!({"type":"localImage","path":"/temporary"}));
    original["mentionGrants"] = json!({"intent":"keep-this-envelope"});
    let mut frozen = original.clone();
    frozen["input"][1]["path"] = json!("/frozen");
    let first = accept_prepared("s", "t", "r", &original, &frozen, Default::default()).unwrap();
    assert_eq!(existing_payload("s", "media", &original).unwrap(), Some(frozen.clone()));
    let second = accept("s", "t", "r2", &params("text", "later"), Default::default()).unwrap();
    let snapshot = open_received("s").unwrap();
    let head = snapshot[0].clone();
    for row in &snapshot { assert!(hold_at_stop(row, false).unwrap()); }
    assert!(heads().unwrap().is_empty());
    assert!(scheduler::candidates().unwrap().is_empty());
    assert!(scheduler::selected("s", first.sequence).unwrap().is_none());
    assert!(!still_active(&head).unwrap());
    assert!(!head.key().transition(&[RECEIVED], DISPATCHING, None).unwrap());
    age("s", "media");
    age("s", "text");
    reset_for_test();
    recover().unwrap();
    sweep().unwrap();
    assert!(heads().unwrap().is_empty());
    assert!(overdue().unwrap().is_empty());
    assert!(resume_stopped("s").unwrap());
    assert!(!resume_stopped("s").unwrap());
    let resumed = heads().unwrap().remove(0);
    assert_eq!(scheduler::candidates().unwrap(), [("s".into(), first.sequence, false)]);
    let selected = scheduler::selected("s", first.sequence).unwrap().unwrap();
    assert_eq!(selected.received_at, resumed.received_at);
    assert_eq!(selected.params, frozen);
    assert_eq!(resumed.params, frozen);
    assert_eq!(resumed.sequence, first.sequence);
    assert!(overdue().unwrap().is_empty());
    assert!(resumed.key().transition(&[RECEIVED], HANDED_OFF, None).unwrap());
    assert_eq!(scheduler::candidates().unwrap(), [("s".into(), second.sequence, false)]);
    assert_eq!(heads().unwrap()[0].sequence, second.sequence);
}

#[test]
fn a1_stop_rejects_turn_selection_without_queueing_the_draft() {
    let _home = home();
    let mut draft = params("draft", "body");
    draft["strategy"] = json!("interrupt");
    draft["expectedTurnId"] = json!("previous-turn");
    draft["interruptSend"] = json!({"inputIds":["prior"]});
    accept("s", "t", "r", &draft, Default::default()).unwrap();
    let head = heads().unwrap().remove(0);
    assert!(hold_at_stop(&head, false).unwrap());
    let state = find("s", "draft").unwrap().unwrap();
    assert_eq!(state["state"], FAILED);
    assert_eq!(state["outcome"]["code"], "turn_conflict");
    assert!(!resume_stopped("s").unwrap());
    assert!(heads().unwrap().is_empty());
}

#[test]
fn a1_interrupt_request_namespace_and_uncertain_recovery() {
    let _home = home();
    let batch = json!({"inputIds":["draft"],"expectedTurnId":"t","expectedRuntimeGeneration":3});
    let first = accept_interrupt("s", "thread", "same", &batch).unwrap();
    let ordinary = accept("s", "thread", "r", &params("same", "text"), Default::default()).unwrap();
    assert_ne!(first.sequence, ordinary.sequence);
    assert!(matches!(
        accept("s", "thread", "forged", &params(&interrupt_key("same"), "text"), Default::default()),
        Err(AcceptError::Conflict)
    ));
    let head = heads().unwrap().remove(0);
    assert_eq!(head.method(), INTERRUPT);
    assert_eq!(head.params, batch);
    assert!(head.key().transition(&[RECEIVED], DISPATCHING, None).unwrap());
    reset_for_test();
    recover().unwrap();
    let result = find_interrupt("s", "same").unwrap().unwrap();
    assert_eq!(result["state"], UNCERTAIN);
    assert_eq!(result["outcome"]["outcomeUnknown"], true);
    let replay = accept_interrupt("s", "thread", "same", &batch).unwrap();
    assert!(replay.duplicate);
    assert_eq!(replay.sequence, first.sequence);
    assert_eq!(heads().unwrap()[0].sequence, ordinary.sequence);
    assert_eq!(heads().unwrap()[0].method(), SUBMIT);
}

#[test]
fn a1_interrupt_draft_cannot_replay_after_dispatch_crash_without_delivery_row() {
    let _home = home();
    let mut draft = params("m", "body");
    draft["expectedTurnId"] = json!("previous-turn");
    draft["strategy"] = json!("interrupt");
    accept("s", "thread", "req", &draft, Default::default()).unwrap();
    let head = heads().unwrap().remove(0);
    assert!(head.key().transition(&[RECEIVED], DISPATCHING, None).unwrap());
    settle_interrupted(head.key()).unwrap();
    assert_eq!(find_state("s", "m").unwrap().as_deref(), Some(UNCERTAIN));
    assert!(check_stop_retry("s", "m").unwrap_err().outcome_unknown);
    assert!(matches!(accept("s", "thread", "other", &draft, Default::default()),
        Err(AcceptError::OutcomeUnknown)));
}

#[test]
fn dispatch_scans_only_session_keys_and_keeps_stranded_heads_in_front() {
    let _home = home();
    let start = |session: &str, id: &str| {
        accept(session, "thread", id, &params(id, "body"), MirrorHint::default()).unwrap().sequence
    };
    let first = start("a", "first");
    let second = start("a", "second");
    let other = start("b", "other");
    let third = start("c", "third");
    assert_eq!(scheduler::candidates().unwrap(), [("a".into(), first, false), ("b".into(), other, false), ("c".into(), third, false)]);
    assert!(transition("a", "first", &[RECEIVED], DISPATCHING, None).unwrap());
    with_db(|db| {
        // This payload cannot be decoded as a String. No other session
        // should need to materialize it or wait behind its reservation.
        db.execute("UPDATE owner_ingress SET params=x'ff' WHERE seq=?1", [other])?;
        Ok(())
    }).unwrap();
    assert_eq!(scheduler::candidates().unwrap(), [("a".into(), first, true), ("b".into(), other, false), ("c".into(), third, false)]);
    assert!(scheduler::selected("b", other).is_err());
    assert!(scheduler::selected("a", first).unwrap().is_none());
    assert!(scheduler::selected("a", third).unwrap().is_none());
    assert_eq!(scheduler::selected("c", third).unwrap().unwrap().params, params("third", "body"));
    let stop = stop_waiting("c");
    let lane = super::super::session_coordination::session_lane("b").unwrap();
    let held = lane.try_lock().unwrap();
    let context = super::super::server::personal_assistant_fixture_context();
    assert_eq!(scheduler::scan(context).unwrap(), scheduler::Scan::Blocked);
    assert_eq!(find_state("c", "third").unwrap().as_deref(), Some(RECEIVED));
    drop((stop, held));
    assert!(transition("a", "first", &[DISPATCHING], HANDED_OFF, None).unwrap());
    assert_eq!(scheduler::candidates().unwrap()[0], ("a".into(), second, false));
}

#[test]
fn http_drain_requeues_or_exposes_successor_without_the_idle_timeout() {
    let _home = home();
    for retry in [true, false] {
        let session = if retry { "http-retry" } else { "http-later" };
        let lane = super::super::session_coordination::session_lane(session).unwrap();
        let owner = lane.reserve().unwrap();
        accept(session, "t", "req", &params("first", "one"), MirrorHint::default()).unwrap();
        let first = heads().unwrap().into_iter().find(|h| h.session == session).unwrap();
        first.key().transition(&[RECEIVED], DISPATCHING, None).unwrap();
        let _http = dispatch_scope(&first, false);
        if !retry {
            accept(session, "t", "next", &params("second", "two"), MirrorHint::default()).unwrap();
        }
        // Consume all previous receipts' wakeups while HTTP still owns the
        // first claim, then release HTTP precisely between scan and wait.
        let (ready, observed) = std::sync::mpsc::channel();
        std::thread::scope(|threads| {
            let worker = threads.spawn(move || {
                let seen = *signal().0.lock().unwrap();
                let context = super::super::server::personal_assistant_fixture_context();
                let outcome = scheduler::scan(context).unwrap();
                ready.send(()).unwrap();
                let changed = wait(seen, Duration::from_secs(1));
                (outcome, changed != seen)
            });
            observed.recv_timeout(Duration::from_secs(5)).unwrap();
            if retry {
                dispatch_error(&first, &admission_busy(), false).unwrap();
            } else {
                hand_off(&first, &json!({"disposition":"started"})).unwrap();
            }
            drop(owner);
            let (outcome, woke) = worker.join().unwrap();
            assert_eq!(outcome, scheduler::Scan::Blocked, "a dispatch in progress is not idle");
            assert!(woke, "HTTP left work behind without notifying a worker");
        });
        let next = heads().unwrap().into_iter().find(|h| h.session == session).unwrap();
        assert_eq!(next.client_user_message_id, if retry { "first" } else { "second" });
        assert_eq!(next.state, RECEIVED);
        assert!(next.key().transition(&[RECEIVED], DISPATCHING, None).unwrap());
        hand_off(&next, &json!({"disposition":"queued"})).unwrap();
    }
}

#[test]
fn cold_scan_prepares_validation_before_ticket_and_fails_in_receipt_order() {
    isolated_mirror_test("cold_scan_prepares_validation_before_ticket_and_fails_in_receipt_order", || {
        use super::super::{contract_validation, repository, session_coordination::session_lane};
        let context = super::super::server::personal_assistant_fixture_context();
        assert_eq!(scheduler::scan(context).unwrap(), scheduler::Scan::Empty);
        assert!(!contract_validation::event_validation_ready());
        let session = "cutex.cold-ingress";
        for id in ["first", "second"] {
            accept(session, "t", id, &params(id, "missing session"), MirrorHint::default()).unwrap();
        }
        let lane = session_lane(session).unwrap();
        let control = lane.reserve().unwrap();
        let start = Instant::now();
        // The worker cannot get a ticket. It must still prepare the
        // validator, without claiming a row or producing a failure.
        let scan = std::thread::spawn(move || scheduler::scan(context)).join().unwrap().unwrap();
        let preparation = start.elapsed();
        assert_eq!(scan, scheduler::Scan::Blocked);
        assert!(contract_validation::event_validation_ready());
        assert_eq!(open_received(session).unwrap().len(), 2);
        drop(control);
        let start = Instant::now();
        let events = repository::management_v2_repository().unwrap();
        let opening = start.elapsed();
        assert_eq!(events.checkpoint().unwrap().sequence, 0);
        let start = Instant::now();
        for id in ["first", "second"] {
            assert_eq!(scheduler::scan(context).unwrap(), scheduler::Scan::Progress);
            assert_eq!(find_state(session, id).unwrap().as_deref(), Some(FAILED));
        }
        assert_eq!(scheduler::scan(context).unwrap(), scheduler::Scan::Empty);
        let elapsed = start.elapsed();
        let page = events.page(Default::default()).unwrap();
        let failures: Vec<_> = page.events.iter().filter_map(|event| {
            let msg = event.cutex.as_ref()?;
            (msg.method == "cutex/userInput/failed").then_some((
                event.correlation.management_request_id.as_deref(),
                event.correlation.client_user_message_id.as_deref(),
            ))
        }).collect();
        assert_eq!(failures, [(Some("first"), Some("first")), (Some("second"), Some("second"))]);
        eprintln!("cold ingress: blocked_scan={preparation:?} first_open={opening:?} two_failures={elapsed:?}");
    });
}

#[test]
fn busy_mirror_yields_before_claim_and_wakes_fifo_without_a_lane_waiter() {
    isolated_mirror_test("busy_mirror_yields_before_claim_and_wakes_fifo_without_a_lane_waiter", || {
        let _owner = Owner::new();
        set_running_for_test(true);
        let session = "mirror-lane";
        for (target, id) in [(session, "first"), (session, "second"), ("another", "first")] {
            accept(target, "t", id, &params(id, "one"), MirrorHint::default()).unwrap();
        }
        let fence = identity_fence(session, "first");
        let projection = fence.wait_for_projection();
        let lane = super::super::session_coordination::session_lane(session).unwrap();
        let context = super::super::server::personal_assistant_fixture_context();
        let (done, completion) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            // Other sessions still run. The next scan must park, not spin.
            assert_eq!(scheduler::scan(context).unwrap(), scheduler::Scan::Progress);
            assert_eq!(scheduler::scan(context).unwrap(), scheduler::Scan::Blocked);
            let lane = super::super::session_coordination::session_lane(session).unwrap();
            let owner = lane.reserve().unwrap();
            assert!(!drain_session(context, session, Some(&owner)));
            drop(owner);
            done.send(()).unwrap();
        });
        let completed = completion.recv_timeout(Duration::from_secs(5));
        if completed.is_err() {
            drop(projection);
            worker.join().unwrap();
            panic!("the dispatcher waited for projection");
        }
        worker.join().unwrap();
        assert_eq!(find_state("another", "first").unwrap().as_deref(), Some(FAILED));
        let stop = stop_waiting(session);
        let owner = lane.try_lock().unwrap();
        assert_eq!(lane.snapshot().unwrap().waiting, 0);
        let head = scheduler::drain_head(session).unwrap().unwrap();
        assert_eq!(head.client_user_message_id, "first");
        assert_eq!(head.state, RECEIVED);
        assert_eq!(open_received(session).unwrap().len(), 2);
        let seen = *signal().0.lock().unwrap();
        drop(projection);
        assert_eq!(*signal().0.lock().unwrap(), seen.wrapping_add(1));
        drop(owner);
        assert_eq!(scheduler::scan(context).unwrap(), scheduler::Scan::Blocked);
        drop(stop);
        assert_eq!(scheduler::scan(context).unwrap(), scheduler::Scan::Progress);
        assert_eq!(find_state(session, "first").unwrap().as_deref(), Some(FAILED));
        assert_eq!(find_state(session, "second").unwrap().as_deref(), Some(RECEIVED));
    });
}

#[test]
fn a_busy_ingress_scan_registers_a_lane_release_wake_without_a_ticket() {
    let _home = home();
    let session = "lane-wake";
    accept(session, "t", "req", &params("id", "one"), MirrorHint::default()).unwrap();
    let lane = super::super::session_coordination::session_lane(session).unwrap();
    let owner = lane.reserve().unwrap();
    let nested = lane.reserve().unwrap();
    let seen = *signal().0.lock().unwrap();
    let context = super::super::server::personal_assistant_fixture_context();
    assert_eq!(scheduler::scan(context).unwrap(), scheduler::Scan::Blocked);
    drop(nested);
    assert!(lane.held_by_current_thread());
    drop(owner);
    assert_ne!(*signal().0.lock().unwrap(), seen, "release did not wake the blocked dispatcher");
    let _next = lane.try_lock().expect("notification must not reserve an ingress ticket");
}

#[test]
fn synchronous_drain_finds_a_stranded_claim_beyond_the_restored_page() {
    let _home = home();
    let session = "drain-restore";
    let page = MAX_PENDING_PER_SESSION * 4;
    with_db(|db| {
        db.execute("WITH RECURSIVE ids(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM ids WHERE n<=?2)
            INSERT INTO owner_ingress(session,client_user_message_id,seq,management_request_id,thread_id,
                strategy,body_sha256,params,received_at,state,updated_at)
            SELECT ?1, 'm'||n, n, 'req', 'thread', 'auto', 'hash', '{}', ?3,
                CASE WHEN n>?2 THEN 'dispatching' ELSE 'received' END, ?3 FROM ids",
            params![session, page, now()])?;
        Ok(())
    }).unwrap();
    assert_eq!(scheduler::candidates().unwrap(), [(session.into(), page + 1, true)]);
    let blocked = scheduler::drain_head(session).unwrap().unwrap();
    assert_eq!((blocked.sequence, blocked.state.as_str()), (page + 1, DISPATCHING));
    assert!(blocked.key().transition(&[DISPATCHING], HANDED_OFF, None).unwrap());
    assert_eq!(scheduler::drain_head(session).unwrap().unwrap().sequence, 1);
    assert!(scheduler::drain_head("empty").unwrap().is_none());
}

#[test]
fn old_scan_must_recheck_restored_fifo_and_respect_any_inflight_send() {
    let _home = home();
    let session = "resume-race";
    let insert = |id: &str| {
        accept(session, "thread", id, &params(id, "body"), MirrorHint::default()).unwrap().sequence
    };
    let first = insert("old");
    // Model the change in eligibility without relying on Stop's storage
    // representation. Only explicit resume can restore the original sequence.
    let set_eligible = |visible: bool| {
        with_db(|db| {
            db.execute("UPDATE owner_ingress SET state=?1 WHERE seq=?2",
                params![if visible { RECEIVED } else { HANDED_OFF }, first])?;
            Ok(())
        }).unwrap();
    };
    set_eligible(false);
    let second = insert("new");
    assert_eq!(scheduler::candidates().unwrap(), [(session.into(), second, false)]);
    assert!(scheduler::selected(session, second).unwrap().is_some());
    set_eligible(true);
    assert!(scheduler::selected(session, second).unwrap().is_none());
    assert_eq!(scheduler::candidates().unwrap(), [(session.into(), first, false)]);
    set_eligible(false);
    assert!(transition(session, "new", &[RECEIVED], DISPATCHING, None).unwrap());
    set_eligible(true);
    assert_eq!(scheduler::candidates().unwrap(), [(session.into(), second, true)]);
    assert!(scheduler::selected(session, first).unwrap().is_none());
    assert!(transition(session, "new", &[DISPATCHING], HANDED_OFF, None).unwrap());
    assert!(scheduler::selected(session, first).unwrap().is_some());
}

#[test]
fn a1_retained_ingress_reports_stop_hold_even_if_the_first_mirror_was_missed() {
    isolated_mirror_test("a1_retained_ingress_reports_stop_hold_even_if_the_first_mirror_was_missed", || {
        let mut body = params("m", "caption");
        body["input"].as_array_mut().unwrap().push(json!({"type":"localImage","path":"/frozen"}));
        accept("paused", "thread", "r", &body, Default::default()).unwrap();
        let head = heads().unwrap().remove(0);
        assert!(hold_at_stop(&head, false).unwrap());
        assert!(repair_mirror("paused", "m"));
        let record = super::super::input_ledger::default_ledger().unwrap()
            .get("paused", &["m".to_owned()]).unwrap().records.remove(0);
        assert_eq!(record.state, super::super::input_ledger::InputState::Waiting);
        assert_eq!(record.reason.as_deref(), Some("stopHold"));
        assert!(pending_identity("paused", "m").unwrap());
        assert!(heads().unwrap().is_empty());
        assert!(resume_stopped("paused").unwrap());
        let resumed = heads().unwrap().remove(0);
        finish_failed(&resumed, &[RECEIVED], "owner_authorization_revoked", "revoked", false).unwrap();
        let failed = super::super::input_ledger::default_ledger().unwrap()
            .get("paused", &["m".to_owned()]).unwrap().records.remove(0);
        assert_eq!(failed.state, super::super::input_ledger::InputState::Failed);
        assert_eq!(failed.reason.as_deref(), Some("notDelivered"));
    });
}

fn seed_resumed_media(session: &str) {
    let mut image = params("old-1", "screenshot");
    image["input"].as_array_mut().unwrap().push(json!({"type":"localImage","path":"/frozen"}));
    accept(session, "t", "r1", &image, Default::default()).unwrap();
    // Four parked groups of 256 followed by one active input, in a bulk fixture
    // setup. Restoring the groups exceeds the old scan cap of 1024.
    with_db(|db| {
        db.execute_batch("UPDATE owner_ingress SET stop_held=1 WHERE seq=1;
            WITH RECURSIVE n(i) AS (VALUES(2) UNION ALL SELECT i+1 FROM n WHERE i<1025)
            INSERT INTO owner_ingress(session,client_user_message_id,seq,management_request_id,
                thread_id,strategy,body_sha256,params,received_at,state,updated_at,stop_held)
            SELECT session,'old-'||i,i,'r'||i,thread_id,strategy,body_sha256,
                json_set(params,'$.clientUserMessageId','old-'||i),received_at,state,updated_at,i<=1024
            FROM owner_ingress,n WHERE seq=1;")?;
        Ok(())
    }).unwrap();
    assert!(resume_stopped(session).unwrap());
}

#[test]
fn stop_after_resume_visits_all_1025_receipts_but_not_a_concurrent_arrival() {
    let _home = home();
    let session = "many-stops";
    seed_resumed_media(session);
    // Match the production listener's ready boundary, even when running
    // just this lower-level Stop test in a completely fresh process.
    super::super::contract_validation::prepare_cutex_event_validation();
    let lane = super::super::user_input::session_input_lock(session).unwrap();
    let stop = lane.reserve().unwrap();
    let _ledger = super::super::input_ledger::pin_enabled(Some(false));
    let mut snapshot = stop_receipts(session).unwrap();
    let mut first = snapshot.next_page().unwrap();
    assert_eq!(first.len(), 1024);
    assert!(first.iter().enumerate().all(|(index, row)| row.sequence == index as i64 + 1));
    retain_stop_page(&mut first).unwrap();
    assert!(first.is_empty());
    // A concurrent resume needs this same session reservation, but a Submit
    // can still commit and must not be swept into the second page.
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let resume = super::super::user_input::session_input_lock(session).unwrap();
            assert!(resume.try_lock().is_err());
        }).join().unwrap();
    });
    let fresh = accept(session, "t", "fresh", &params("fresh", "new task"), Default::default()).unwrap();
    let mut last = snapshot.next_page().unwrap();
    assert_eq!(last.len(), 1);
    assert_eq!(last[0].sequence, 1025);
    retain_stop_page(&mut last).unwrap();
    assert!(last.is_empty());
    assert!(snapshot.next_page().unwrap().is_empty());
    let remaining = open_received(session).unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].sequence, fresh.sequence);
    drop(stop);
    let _resume = lane.try_lock().unwrap();
    assert!(resume_stopped(session).unwrap());
    let all = open_received(session).unwrap();
    assert_eq!(all.len(), 1026);
    assert!(all.iter().enumerate().all(|(index, row)| row.sequence == index as i64 + 1));
    // Exercise the actual Stop with the original 1025 receipts. Exclude
    // the concurrent arrival from this second round.
    assert!(all.last().unwrap().key().transition(&[RECEIVED], HANDED_OFF, None).unwrap());
    let queue = super::super::user_input::user_input_repository().unwrap();
    let events = super::super::repository::management_v2_repository().unwrap();
    let request = super::super::server::ValidatedCutexRequest {
        request_id: "stop".into(), method: super::super::queue_pause::STOP_METHOD.into(), params: json!({}),
    };
    STOP_PAGE_WRITES.with(|writes| writes.borrow_mut().clear());
    let began = Instant::now();
    let mut rpc = None;
    super::super::queue_pause::dispatch_stop(events, queue, |_, _| {
        rpc = Some(began.elapsed());
        assert!(queue.pause_state(session).unwrap().is_some());
        assert!(STOP_PAGE_WRITES.with(|writes| writes.borrow().is_empty()));
        Ok(Some("running".into()))
    }, session, &json!({"native":{"threadId":"t"},"runtime":{"appServerConnected":true}}), &request).unwrap();
    let total = began.elapsed();
    let writes = STOP_PAGE_WRITES.with(|writes| writes.take());
    println!("1025 receipts: interrupt={:?} page commits={writes:?} total={total:?}", rpc.unwrap());
    assert!(rpc.unwrap() <= Duration::from_millis(300));
    assert_eq!(writes.iter().map(|(count,_)| *count).collect::<Vec<_>>(), [1024, 1]);
    assert!(open_received(session).unwrap().is_empty());
    assert!(!has_open(session).unwrap());
    assert!(queue.list(session).unwrap().1.is_empty());
    assert!(resume_stopped(session).unwrap());
    assert_eq!(open_received(session).unwrap().len(), 1025);
}

#[test]
fn first_stop_on_fresh_management_listener_with_1025_receipts() {
    isolated_mirror_test("first_stop_on_fresh_management_listener_with_1025_receipts", || {
        use crate::management::listeners::ListenSpec;
        use std::io::{Read, Write};
        use std::net::TcpStream;
        // This child has its own listener threads. Compare process CPU with
        // wall time to distinguish CPU work from time off CPU. Only wall
        // time decides the assertion, even when the CPU clock is unavailable.
        #[cfg(target_os = "linux")]
        fn process_cpu() -> Option<Duration> {
            let mut time = std::mem::MaybeUninit::<libc::timespec>::uninit();
            // SAFETY: the output buffer is writable and only read on success.
            let time = unsafe {
                if libc::clock_gettime(libc::CLOCK_PROCESS_CPUTIME_ID, time.as_mut_ptr()) != 0 {
                    return None;
                }
                time.assume_init()
            };
            Some(Duration::new(time.tv_sec as u64, time.tv_nsec as u32))
        }
        #[cfg(not(target_os = "linux"))]
        fn process_cpu() -> Option<Duration> { None }
        static RPC: OnceLock<(Instant, Option<Duration>)> = OnceLock::new();
        let session = format!("cutex.{}", uuid::Uuid::new_v4());
        let mut record = crate::session::model::CutexSessionRecord::new(
            session.clone(), Some("t".into()), crate::platform::host::current_host_name(),
            crate::config::env::var("CUTEX_TEST_PRIVATE_HOME").unwrap(), None,
        ).unwrap();
        record.registration_class = crate::agent_bus::model::AgentRegistrationClass::Persistent;
        record.runtime_generation = 7;
        let mut sessions = crate::session::store::with_cutex_session_store(Clone::clone).unwrap();
        sessions.sessions.insert(session.clone(), record);
        crate::session::store::save_cutex_session_store(&sessions).unwrap();
        seed_resumed_media(&session);
        let mut context = super::super::server::personal_assistant_fixture_context();
        context.load_runtime_status = |id| Ok(Some(crate::app_server::manager::AppServerManagedRuntimeStatus {
            cutex_session_id: id.into(), thread_id: "t".into(), runtime_generation: 7,
            connected: true, active_turn_id: Some("original".into()), active_turn_observed_at: None,
            background_work: None, claude_diagnostics: None, work: Default::default(),
            thread_status: None, thread_status_observed_at: None, thread_settings: None,
            thread_settings_source: None, thread_settings_complete: false, thread_settings_observed_at: None,
            runtime_workspace_roots: None, instruction_sources: None, resume_snapshot_observed_at: None,
            same_service_context_v1: false, event_method_counts: Default::default(),
            initialized_user_agent: None, last_event_at: None, last_error: None,
        }));
        context.interrupt_active_turn = |_, thread, owner, _| {
            RPC.set((Instant::now(), process_cpu())).unwrap();
            assert_eq!(thread, "t");
            assert!(owner);
            Ok(Some("original".into()))
        };
        let port = crate::config::instance::allocate_isolated_port().unwrap();
        let addr = std::net::SocketAddr::from(([127, 0, 0, 1], port));
        let (tx, rx) = std::sync::mpsc::channel();
        let token = uuid::Uuid::new_v4().to_string();
        let root = token.clone();
        let began = Instant::now();
        // The enclosing fixture runs in a dedicated process. Its only
        // listener is private loopback and exits with this child.
        std::thread::spawn(move || {
            crate::management::server::run_management_server_on_ready(
                &[ListenSpec::Socket(addr)], None, Some(root), |_, _| {}, context,
                || tx.send(Instant::now()).unwrap(),
            ).unwrap();
        });
        let ready = rx.recv_timeout(Duration::from_secs(60)).unwrap();
        let body = json!({"requestId":"first-stop","method":"cutex/turn/stop","params":{}}).to_string();
        let request = format!("POST /v2/sessions/{session}/cutex/requests HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
        let cpu_before = process_cpu();
        let sent = Instant::now();
        let mut client = TcpStream::connect(addr).unwrap();
        client.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
        client.write_all(request.as_bytes()).unwrap();
        let mut response = String::new();
        client.read_to_string(&mut response).unwrap();
        let elapsed = sent.elapsed();
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        let body: Value = serde_json::from_str(response.split_once("\r\n\r\n").unwrap().1).unwrap();
        assert_eq!(body["cutex"]["result"]["interruptedTurnId"], "original", "{body}");
        assert_eq!(body["cutex"]["result"]["paused"], true, "{body}");
        let (called, cpu_at_rpc) = *RPC.get().unwrap();
        let rpc = called - sent;
        let cpu = cpu_at_rpc.zip(cpu_before).and_then(|(end, start)| end.checked_sub(start));
        println!("management ready={:?}, first Stop connect to native={rpc:?}, process CPU={cpu:?}, HTTP complete={elapsed:?}",
            ready - began);
        assert!(rpc <= Duration::from_millis(300));
        assert!(!has_open(&session).unwrap());
    });
}

#[test]
fn restart_after_stop_deadline_preserves_unsent_inputs_and_native_evidence() {
    isolated_mirror_test("restart_after_stop_deadline_preserves_unsent_inputs_and_native_evidence", || {
        use super::super::user_input::{user_input_repository, InputDelivery};
        let queue = user_input_repository().unwrap();
        let body = params("m", "prior");
        let prepare = |session: &str| {
            let receipt = accept(session, "t", "r", &body, Default::default()).unwrap();
            age(session, "m");
            queue.stop_queue(session, Some("old".into()), true).unwrap();
            reset_for_test();
            receipt.sequence
        };
        let context = super::super::server::personal_assistant_fixture_context();
        let worker = prepare("expired-worker");
        assert!(pass(context).unwrap());
        let cleanup = prepare("expired-sweep");
        sweep().unwrap();
        for (session, seq) in [("expired-worker", worker), ("expired-sweep", cleanup)] {
            assert_eq!(find_row(session, "m").unwrap(), Some((RECEIVED.into(), seq)));
            assert!(!has_open(session).unwrap());
            assert!(pending_identity(session, "m").unwrap());
            assert!(queue.list(session).unwrap().1.is_empty());
            assert!(queue.delivery(session, "m").unwrap().is_none());
        }
        for (session, delivery, terminal) in [
            ("expired-sending", InputDelivery::Sending { thread_id: "t".into(), since: now() }, UNCERTAIN),
            ("expired-unknown", InputDelivery::Unknown { thread_id: "t".into(), since: now() }, UNCERTAIN),
            ("expired-accepted", InputDelivery::Accepted {
                thread_id: "t".into(), turn_id: Some("done".into()), accepted_at: now(),
            }, HANDED_OFF),
        ] {
            let seq = prepare(session);
            queue.register_identity(session, &parse_plain(&body).unwrap()).unwrap();
            assert!(queue.set_delivery(session, "m", None, Some(delivery)).unwrap());
            if session == "expired-unknown" {
                // A real stranded claim must go through interrupted settlement,
                // never through the new claim's pre-invocation expiry path.
                assert!(transition(session, "m", &[RECEIVED], DISPATCHING, None).unwrap());
            }
            if session == "expired-sending" { assert!(pass(context).unwrap()); }
            sweep().unwrap();
            assert_eq!(find_row(session, "m").unwrap(), Some((terminal.into(), seq)));
            assert!(!resume_stopped(session).unwrap());
            assert!(queue.delivery(session, "m").unwrap().is_some());
        }
        assert!(heads().unwrap().is_empty());
        for (session, seq) in [("expired-worker", worker), ("expired-sweep", cleanup)] {
            assert!(resume_stopped(session).unwrap());
            let restored = open_received(session).unwrap().remove(0);
            assert_eq!(restored.sequence, seq);
            assert_eq!(restored.params, body);
        }
    });
}

#[test]
fn interrupted_stop_before_parking_recovers_without_replaying_owner_media() {
    isolated_mirror_test("interrupted_stop_before_parking_recovers_without_replaying_owner_media", || {
        let session = "crash-after-interrupt";
        let mut image = params("img", "screenshot");
        image["input"].as_array_mut().unwrap().push(json!({"type":"localImage","path":"/frozen"}));
        let original = accept(session, "t", "r", &image, Default::default()).unwrap();
        let queue = super::super::user_input::user_input_repository().unwrap();
        let events = super::super::repository::management_v2_repository().unwrap();
        let request = super::super::server::ValidatedCutexRequest {
            request_id: "stop".into(), method: super::super::queue_pause::STOP_METHOD.into(), params: json!({}),
        };
        let mut interrupted = false;
        let crash = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            super::super::queue_pause::dispatch_stop(events, queue, |_, _| {
                assert!(queue.pause_state(session).unwrap().is_some());
                interrupted = true;
                panic!("simulate crash after native interrupt and before parking");
            }, session, &json!({"native":{"threadId":"t"},"runtime":{"appServerConnected":true}}), &request)
        }));
        assert!(crash.is_err() && interrupted);
        reset_for_test();
        let head = heads().unwrap().remove(0);
        assert_eq!(head.sequence, original.sequence);
        assert!(head.key().transition(&[RECEIVED], DISPATCHING, None).unwrap());
        assert!(super::super::queue_pause::recover_after_stop(&as_held(&head), Some(&head)).unwrap());
        assert!(heads().unwrap().is_empty());
        assert!(queue.list(session).unwrap().1.is_empty());
        assert!(resume_stopped(session).unwrap());
        let restored = heads().unwrap().remove(0);
        assert_eq!(restored.sequence, original.sequence);
        assert_eq!(restored.params, image);
    });
}

#[test]
fn a1_stop_does_not_block_new_owner_text_or_interrupt_and_resume_rechecks_fifo() {
    let _home = home();
    let mut media = params("media", "caption");
    media["input"].as_array_mut().unwrap().push(json!({"type":"localImage","path":"/frozen"}));
    let old = accept("s", "t", "old", &media, Default::default()).unwrap();
    assert!(hold_at_stop(&heads().unwrap()[0], false).unwrap());
    assert!(pending_identity("s", "media").unwrap());
    assert!(!has_open("s").unwrap());
    let fresh = accept("s", "t", "new", &params("new", "change course"), Default::default()).unwrap();
    let mut draft = params("now", "interrupt");
    draft["strategy"] = json!("interrupt");
    draft["expectedTurnId"] = json!("current");
    let turn = accept("s", "t", "turn", &draft, Default::default()).unwrap();
    let batch = json!({"inputIds":["other"],"expectedTurnId":"current","expectedRuntimeGeneration":3});
    let selection = accept_interrupt("s", "t", "batch", &batch).unwrap();
    assert!(old.sequence < fresh.sequence && fresh.sequence < turn.sequence && turn.sequence < selection.sequence);
    let active = heads().unwrap().remove(0);
    assert_eq!(active.sequence, fresh.sequence);
    assert!(still_head(&active).unwrap());
    assert!(active.key().transition(&[RECEIVED], DISPATCHING, None).unwrap());
    assert!(active.key().transition(&[DISPATCHING], HANDED_OFF, None).unwrap());
    // Completing the new owner command does not unpark the old screenshot.
    assert_eq!(find_state("s", "media").unwrap().as_deref(), Some(RECEIVED));
    assert!(!open_received("s").unwrap().iter().any(|r| r.sequence == old.sequence));
    let stale = heads().unwrap().remove(0);
    assert_eq!(stale.sequence, turn.sequence);
    // Simulate a crash after claiming the new turn but before settlement.
    assert!(stale.key().transition(&[RECEIVED], DISPATCHING, None).unwrap());
    assert!(resume_stopped("s").unwrap());
    let restored = open_received("s").unwrap().remove(0);
    assert_eq!(restored.sequence, old.sequence);
    assert_eq!(restored.params, media);
    assert_eq!(heads().unwrap()[0].state, DISPATCHING);
    assert!(!still_head(&restored).unwrap());
    assert!(stale.key().transition(&[DISPATCHING], HANDED_OFF, None).unwrap());
    assert!(still_head(&restored).unwrap());
    assert!(!still_head(&stale).unwrap());
    assert_eq!(heads().unwrap()[0].sequence, old.sequence);
}

thread_local! {
    static MEDIA_HOLDS: std::cell::RefCell<Option<Vec<Duration>>> = const { std::cell::RefCell::new(None) };
}
pub(super) struct LaneTime(pub(super) Instant);
impl Drop for LaneTime {
    fn drop(&mut self) {
        MEDIA_HOLDS.with(|holds| {
            if let Some(samples) = holds.borrow_mut().as_mut() {
                samples.push(self.0.elapsed());
            }
        });
    }
}

#[test]
fn slow_attachment_yields_to_same_session_controls() {
    use super::super::{owner_ingress_media as media, session_coordination::session_lane};
    use std::sync::mpsc;
    const SESSION: &str = "cutex.media-lane";
    let home = home();
    let _owner = Owner::new();
    let mut record = crate::session::model::CutexSessionRecord::new(
        SESSION.into(), Some("thread".into()), crate::platform::host::current_host_name(),
        home.root().to_string_lossy().into_owned(), None,
    ).unwrap();
    record.registration_class = crate::agent_bus::model::AgentRegistrationClass::Persistent;
    let mut store = crate::session::model::CutexSessionStore::default();
    store.sessions.insert(SESSION.into(), record);
    crate::session::store::save_cutex_session_store(&store).unwrap();
    let raw = home.root().join("slow.gif");
    std::fs::write(&raw, b"GIF89a\x02\0\x03\0demo").unwrap();
    let mut body = params("m", "inspect");
    body["input"].as_array_mut().unwrap().push(json!({"type":"localImage","path":raw}));
    let frozen = media::preflight(SESSION, &body).unwrap();
    let path = PathBuf::from(frozen["input"][1]["path"].as_str().unwrap());
    accept_prepared(SESSION, "thread", "req", &body, &frozen, MirrorHint::default()).unwrap();

    // Exercise the same unbounded reserve used by the three control requests.
    let (tx, rx) = mpsc::channel();
    let (probe, result) = mpsc::channel();
    media::BEFORE_READ.set(Some(Box::new(move || {
        let lane = session_lane(SESSION).unwrap();
        let held = lane.held_by_current_thread();
        let started = Instant::now();
        for control in ["stop", "pause", "resume"] {
            let tx = tx.clone();
            let lane = lane.clone();
            std::thread::spawn(move || {
                let wait = Instant::now();
                let _guard = lane.reserve().unwrap();
                tx.send((control, wait.elapsed())).unwrap();
            });
        }
        std::thread::sleep(Duration::from_millis(300));
        // Force terminal rejection before any call to the fixture runtime.
        std::fs::write(path, b"GIF89a\x02\0\x03\0twin").unwrap();
        probe.send((held, started.elapsed(), rx.try_iter().collect::<Vec<_>>(), rx)).unwrap();
    })));
    let context = super::super::server::personal_assistant_fixture_context();
    MEDIA_HOLDS.with(|holds| holds.replace(Some(Vec::new())));
    scheduler::scan(context).unwrap();
    let samples = MEDIA_HOLDS.with(|holds| holds.take().unwrap());
    let (held, stall, mut early, rx) = result.try_recv().unwrap_or_else(|_| panic!("no read: {:?}", find(SESSION, "m")));
    let count = early.len();
    early.extend(rx);
    eprintln!("media stall={stall:?} lane_holds={samples:?} lane_held={held} before_release={count} reserve={early:?}");
    assert_eq!(count, 3);
    assert!(!held);
    assert_eq!(find_state(SESSION, "m").unwrap().as_deref(), Some(FAILED));
}

#[test]
fn media_inspection_keeps_the_receipt_unclaimed_and_yields_to_stop_and_drain() {
    use super::super::{owner_ingress_media as media, session_coordination::session_lane};
    let home = home();
    let _owner = Owner::new();
    set_running_for_test(true);
    let raw = home.root().join("inspect.gif");
    std::fs::write(&raw, b"GIF89a\x02\0\x03\0demo").unwrap();
    let mut body = params("image", "inspect");
    body["input"].as_array_mut().unwrap().push(json!({"type":"localImage","path":raw}));
    let frozen = media::preflight("s", &body).unwrap();
    let receipt = accept_prepared("s", "thread", "req", &body, &frozen, MirrorHint::default()).unwrap();
    let context = super::super::server::personal_assistant_fixture_context();
    let lane = session_lane("s").unwrap();
    let reservation = lane.reserve().unwrap();
    assert!(!drain_session(context, "s", Some(&reservation)));
    drop(reservation);
    media::BEFORE_READ.set(Some(Box::new(move || {
        // A second worker skips this session even with its lane available.
        assert_eq!(scheduler::scan(context).unwrap(), scheduler::Scan::Blocked);
        let _guard = lane.try_lock().unwrap();
        let original = scheduler::selected("s", receipt.sequence).unwrap().unwrap();
        assert_eq!(original.state, RECEIVED);
        assert!(hold_at_stop(&original, false).unwrap());
    })));
    // A busy mirror must not force an image read on every inspection wake.
    let fence = identity_fence("s", "image");
    let projection = fence.wait_for_projection();
    assert_eq!(scheduler::scan(context).unwrap(), scheduler::Scan::Blocked);
    let hook = media::BEFORE_READ.take().expect("image read before projection became available");
    media::BEFORE_READ.set(Some(hook));
    drop(projection);
    assert_eq!(scheduler::scan(context).unwrap(), scheduler::Scan::Blocked);
    assert_eq!(find_state("s", "image").unwrap().as_deref(), Some(RECEIVED));
    assert!(resume_stopped("s").unwrap());

    // Another Stop followed by resume during inspection keeps the same
    // sequence but changes the admission epoch. Discard the stale result.
    media::BEFORE_READ.set(Some(Box::new(move || {
        let lane = session_lane("s").unwrap();
        let _guard = lane.try_lock().unwrap();
        let original = heads().unwrap().remove(0);
        std::thread::sleep(Duration::from_millis(5));
        assert!(hold_at_stop(&original, false).unwrap());
        assert!(resume_stopped("s").unwrap());
        assert!(!still_active(&original).unwrap());
    })));
    assert_eq!(scheduler::scan(context).unwrap(), scheduler::Scan::Blocked);
    assert_eq!(find_state("s", "image").unwrap().as_deref(), Some(RECEIVED));
    // The fixture has no live recipient. The next worker must be able to
    // claim and fail it once, without leaving the inspection marker behind.
    assert_eq!(scheduler::scan(context).unwrap(), scheduler::Scan::Progress);
    assert_eq!(find_state("s", "image").unwrap().as_deref(), Some(FAILED));
    assert_eq!(scheduler::scan(context).unwrap(), scheduler::Scan::Empty);
}

#[test]
fn six_slow_image_heads_leave_two_workers_for_text_and_do_not_spin() {
    use super::super::owner_ingress_media as media;
    use std::sync::mpsc;
    let home = home();
    let _owner = Owner::new();
    let raw = home.root().join("slow-pool.gif");
    std::fs::write(&raw, b"GIF89a\x02\0\x03\0demo").unwrap();
    for i in 0..6 {
        let session = format!("cutex.image-{i}");
        let mut body = params("image", "inspect");
        body["input"].as_array_mut().unwrap().push(json!({"type":"localImage","path":raw}));
        let frozen = media::preflight(&session, &body).unwrap();
        accept_prepared(&session, "thread", "req", &body, &frozen, MirrorHint::default()).unwrap();
    }
    // Both text heads are behind all six image heads in the global scan.
    for session in ["cutex.text-a", "cutex.text-b"] {
        accept(session, "thread", "req", &params("plain", "next"), MirrorHint::default()).unwrap();
    }

    let context = super::super::server::personal_assistant_fixture_context();
    let (entered, observed) = mpsc::channel();
    let mut workers = Vec::new();
    for _ in 0..scheduler::WORKERS {
        let (tx, rx) = mpsc::channel();
        let notify = entered.clone();
        let worker = std::thread::spawn(move || {
            let image = notify.clone();
            media::BEFORE_READ.set(Some(Box::new(move || {
                image.send("image").unwrap();
                rx.recv_timeout(Duration::from_secs(30)).unwrap();
            })));
            let scan = scheduler::scan(context).unwrap();
            if media::BEFORE_READ.take().is_some() {
                notify.send("text").unwrap();
            }
            scan
        });
        workers.push((tx, worker));
    }
    drop(entered);
    let arrivals: Vec<_> = (0..scheduler::WORKERS)
        .map(|_| observed.recv_timeout(Duration::from_secs(15)).unwrap()).collect();
    // Fixture sessions have no live runtime. A terminal failure proves the
    // text reached the route, while every image is still unclaimed.
    let text_done = ["cutex.text-a", "cutex.text-b"].iter()
        .all(|id| find_state(id, "plain").unwrap().as_deref() == Some(FAILED));
    let waiting = heads().unwrap();
    let generation = *signal().0.lock().unwrap();
    let saturated = scheduler::scan(context).unwrap();
    let unchanged = *signal().0.lock().unwrap() == generation;
    // Saturation and text progress were observed with all readers stalled.
    // Finish one reader at a time so teardown does not race four independent
    // receipt commits against the SQLite writer's busy deadline.
    for (release, worker) in workers {
        let _ = release.send(());
        assert_eq!(worker.join().unwrap(), scheduler::Scan::Progress);
    }
    assert_eq!(arrivals.iter().filter(|&&v| v == "image").count(), 4, "{arrivals:?}");
    assert_eq!(arrivals.iter().filter(|&&v| v == "text").count(), 2, "{arrivals:?}");
    assert!(text_done);
    assert_eq!(waiting.len(), 6);
    assert!(waiting.iter().all(|row| row.state == RECEIVED));
    assert_eq!(saturated, scheduler::Scan::Blocked);
    assert!(unchanged, "saturation alone must not wake the next scan");
    assert_ne!(*signal().0.lock().unwrap(), generation, "a reader released its slot");
    assert_eq!(heads().unwrap().len(), 2);
    assert_eq!(scheduler::scan(context).unwrap(), scheduler::Scan::Progress);
    assert_eq!(scheduler::scan(context).unwrap(), scheduler::Scan::Progress);
    assert_eq!(scheduler::scan(context).unwrap(), scheduler::Scan::Empty);
    for i in 0..6 {
        assert_eq!(find_state(&format!("cutex.image-{i}"), "image").unwrap().as_deref(), Some(FAILED));
    }
}

#[test]
fn slow_media_config_and_canonical_paths_precede_lane_reentry() {
    use super::super::{owner_ingress_media as media, session_coordination::session_lane};
    const SESSION: &str = "cutex.final-media";
    let home = home();
    let _owner = Owner::new();
    let raw = home.root().join("slow-final.gif");
    std::fs::write(&raw, b"GIF89a\x02\0\x03\0demo").unwrap();
    let mut body = params("image", "check final paths");
    body["input"].as_array_mut().unwrap().push(json!({"type":"localImage","path":raw}));
    let frozen = media::preflight(SESSION, &body).unwrap();
    accept_prepared(SESSION, "thread", "req", &body, &frozen, MirrorHint::default()).unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    media::BEFORE_FINISH.set(Some(Box::new(move || {
        let lane = session_lane(SESSION).unwrap();
        let held = lane.held_by_current_thread();
        let start = Instant::now();
        let stop = std::thread::spawn(move || {
            let wait = Instant::now();
            let _reserve = lane.reserve().unwrap();
            wait.elapsed()
        });
        std::thread::sleep(Duration::from_millis(200));
        let ready = stop.is_finished();
        tx.send((held, ready, start.elapsed(), stop)).unwrap();
    })));
    scheduler::scan(super::super::server::personal_assistant_fixture_context()).unwrap();
    let (held, ready, stall, stop) = rx.try_recv().unwrap();
    let wait = stop.join().unwrap();
    eprintln!("final config/path stall={stall:?} held={held} reserve={wait:?} before_release={ready}");
    assert!(!held && ready);
    assert_eq!(find_state(SESSION, "image").unwrap().as_deref(), Some(FAILED));
}

thread_local! {
    pub(super) static MIRROR_ACQUIRED: std::cell::Cell<Option<Box<dyn FnOnce()>>> = const { std::cell::Cell::new(None) };
}

// Stall a real point repair only after it has taken the identity. Return
// once it either took that reservation or declined to race settlement.
fn slow_repair(session: &'static str) -> (bool, std::thread::JoinHandle<bool>) {
    let (send, recv) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(move || {
        let acquired = send.clone();
        MIRROR_ACQUIRED.set(Some(Box::new(move || {
            acquired.send(true).unwrap();
            std::thread::sleep(Duration::from_millis(300));
        })));
        let result = repair_mirror(session, "m");
        let _ = send.send(false);
        result
    });
    (recv.recv_timeout(Duration::from_secs(5)).unwrap(), worker)
}

#[test]
fn mirror_racing_claim_and_sweep_preserves_one_failure_per_receipt() {
    isolated_mirror_test("mirror_racing_claim_and_sweep_preserves_one_failure_per_receipt", || {
        use super::super::{input_ledger, repository, session_coordination::session_lane};
        const FAILED_SESSION: &str = "missing-on-dispatch";
        const EXPIRED_SESSION: &str = "expired-before-dispatch";
        let _owner = Owner::new();
        let mut context = super::super::server::personal_assistant_fixture_context();
        super::super::contract_validation::prepare_cutex_event_validation();
        let ledger = input_ledger::default_ledger().unwrap();
        let events = repository::management_v2_repository().unwrap();
        let first = accept(FAILED_SESSION, "t", "failed", &params("m", "one"), MirrorHint::default()).unwrap();
        thread_local! {
            static RACE: std::cell::Cell<Option<(bool, std::thread::JoinHandle<bool>)>> = const { std::cell::Cell::new(None) };
        }
        context.load_registry = || {
            assert_eq!(find_state(FAILED_SESSION, "m").unwrap().as_deref(), Some(DISPATCHING));
            RACE.set(Some(slow_repair(FAILED_SESSION)));
            Ok(Default::default())
        };
        let start = Instant::now();
        assert_eq!(scheduler::scan(context).unwrap(), scheduler::Scan::Progress);
        let dispatch = start.elapsed();
        let (acquired, repair) = RACE.take().unwrap();
        let repaired = repair.join().unwrap();
        assert_eq!(find_row(FAILED_SESSION, "m").unwrap(), Some((FAILED.into(), first.sequence)));
        let second = accept(EXPIRED_SESSION, "t", "expired", &params("m", "two"), MirrorHint::default()).unwrap();
        age(EXPIRED_SESSION, "m");
        let snapshot = overdue().unwrap().remove(0);
        let (occupied, repair) = slow_repair(EXPIRED_SESSION);
        assert!(occupied);
        let start = Instant::now();
        expire(&snapshot).unwrap();
        let expiry = start.elapsed();
        let lane = session_lane(EXPIRED_SESSION).unwrap();
        let control = lane.try_lock().unwrap();
        let state = find_state(EXPIRED_SESSION, "m").unwrap();
        let running = !repair.is_finished();
        eprintln!("mirror race: dispatch={dispatch:?} reacquired={acquired} expiry={expiry:?} control_before_release={running} state={state:?}");
        drop(control);
        assert!(repair.join().unwrap());
        sweep().unwrap();
        sweep().unwrap();
        assert_eq!(find_row(EXPIRED_SESSION, "m").unwrap(), Some((FAILED.into(), second.sequence)));
        for session in [FAILED_SESSION, EXPIRED_SESSION] {
            let read = ledger.get(session, &["m".into()]).unwrap();
            assert_eq!(read.records[0].state, input_ledger::InputState::Failed);
            assert!(!repair_mirror(session, "m"));
            let page = events.page(repository::ReplayQuery {
                cutex_session_id: Some(session.into()), ..Default::default()
            }).unwrap();
            assert_eq!(page.events.iter().filter(|event| event.cutex.as_ref()
                .is_some_and(|msg| msg.method == "cutex/userInput/failed")).count(), 1);
        }
        assert!(!acquired && !repaired);
        assert!(running);
        assert_eq!(state.as_deref(), Some(RECEIVED));
    });
}

#[test]
fn routed_stop_replays_only_the_matching_deferred_mirror() {
    isolated_mirror_test("routed_stop_replays_only_the_matching_deferred_mirror", || {
        use super::super::input_ledger;
        let session = "retained-route";
        let mut image = params("m", "caption");
        image["input"].as_array_mut().unwrap().push(json!({"type":"localImage","path":"/frozen"}));
        let receipt = accept(session, "t", "r", &image, Default::default()).unwrap();
        let head = heads().unwrap().remove(0);
        let fence = identity_fence(session, "m");
        let lane = super::super::session_coordination::session_lane(session).unwrap();
        let _reservation = lane.try_lock().unwrap();
        let projection = fence.project(ProjectionMode::TryIngress).unwrap();
        assert!(head.key().transition(&[RECEIVED], DISPATCHING, None).unwrap());
        assert!(mirror_locked(session, "m", Some(receipt.sequence)));
        let route = projection.route(head.key());
        let (tx, rx) = std::sync::mpsc::sync_channel(4);
        *mirror_queue().lock().unwrap() = Some(tx);
        assert!(hold_at_stop(&head, true).unwrap());
        let job = rx.try_recv().unwrap();
        assert!(!mirror_open(session, "m", Some(receipt.sequence + 1)));
        assert!(!fence.state.lock().unwrap().mirror_deferred);
        assert!(!mirror_open(session, "m", Some(job.sequence)));
        assert!(fence.state.lock().unwrap().mirror_deferred);
        assert!(rx.try_recv().is_err());
        drop(route);
        let retry = rx.try_recv().unwrap();
        assert_eq!(retry.sequence, receipt.sequence);
        assert!(mirror_open(&retry.session, &retry.id, Some(retry.sequence)));
        assert!(rx.try_recv().is_err());
        let ledger = input_ledger::default_ledger().unwrap();
        let row = ledger.get(session, &["m".into()]).unwrap().records.remove(0);
        assert_eq!(row.reason.as_deref(), Some("stopHold"));
        assert_eq!(row.state, input_ledger::InputState::Waiting);
        assert!(resume_stopped(session).unwrap());
        assert_eq!(heads().unwrap()[0].sequence, receipt.sequence);
    });
}

#[test]
fn startup_prepares_event_schema_before_workers_and_listener() {
    isolated_mirror_test("startup_prepares_event_schema_before_workers_and_listener", || {
        use super::super::contract_validation;
        let context = super::super::server::personal_assistant_fixture_context();
        assert!(!contract_validation::event_validation_ready());
        let start = Instant::now();
        spawn(context).unwrap();
        let startup = start.elapsed();
        assert!(running() && contract_validation::event_validation_ready());
        let port = crate::config::instance::allocate_isolated_port().unwrap();
        let addr = std::net::SocketAddr::from(([127, 0, 0, 1], port));
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            crate::management::server::run_management_server_on_ready(
                &[crate::management::listeners::ListenSpec::Socket(addr)], None,
                Some(uuid::Uuid::new_v4().to_string()), |_, _| {}, context,
                || tx.send(Instant::now()).unwrap(),
            ).unwrap();
        });
        let ready = rx.recv_timeout(Duration::from_secs(60)).unwrap();
        let sent = Instant::now();
        accept("missing", "t", "r", &params("m", "first"), Default::default()).unwrap();
        while find_state("missing", "m").unwrap().as_deref() != Some(FAILED) {
            assert!(sent.elapsed() < Duration::from_secs(10));
            std::thread::sleep(Duration::from_millis(1));
        }
        eprintln!("worker startup={startup:?} listener ready={:?} first receipt to failed CAS={:?}",
            ready - start, sent.elapsed());
    });
}

#[test]
fn rejected_inspection_still_checks_device_binding_turn_and_stop() {
    let home = home();
    let _owner = Owner::new();
    let session = "cutex.reject-image";
    let mut record = crate::session::model::CutexSessionRecord::new(
        session.into(), Some("thread".into()), crate::platform::host::current_host_name(),
        home.root().to_string_lossy().into_owned(), None,
    ).unwrap();
    record.registration_class = crate::agent_bus::model::AgentRegistrationClass::Persistent;
    let mut store = crate::session::model::CutexSessionStore::default();
    store.sessions.insert(session.into(), record);
    crate::session::store::save_cutex_session_store(&store).unwrap();
    let context = super::super::server::personal_assistant_fixture_context();
    let queue = super::super::user_input::user_input_repository().unwrap();
    for (id, code) in [("device", "owner_authorization_revoked"), ("binding", "thread_changed"),
        ("turn", "turn_conflict"), ("stop", "stopHold")] {
        let mut image = params(id, "caption");
        image["input"].as_array_mut().unwrap().push(json!({"type":"localImage","path":"/missing"}));
        if id == "turn" { image["expectedTurnId"] = json!("gone"); }
        let thread = if id == "binding" { "rebound" } else { "thread" };
        let receipt = accept(session, thread, id, &image, Default::default()).unwrap();
        if id == "device" {
            with_db(|db| Ok(db.execute("UPDATE owner_ingress SET client_token_id='revoked' WHERE seq=?",
                [receipt.sequence])?)).unwrap();
        }
        if id == "stop" { queue.stop_queue(session, None, true).unwrap(); }
        assert!(pass(context).unwrap());
        let row = find(session, id).unwrap().unwrap();
        assert_eq!(row["sequence"], receipt.sequence);
        if id == "stop" {
            assert_eq!(row["state"], RECEIVED);
            assert!(!has_open(session).unwrap());
            assert!(resume_stopped(session).unwrap());
            assert_eq!(heads().unwrap()[0].params, image);
        } else {
            assert_eq!(row["state"], FAILED);
            assert_eq!(row["outcome"]["code"], code);
        }
        assert!(queue.delivery(session, id).unwrap().is_none());
    }
    assert!(queue.list(session).unwrap().1.is_empty());
}

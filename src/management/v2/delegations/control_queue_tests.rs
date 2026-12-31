use super::*;
use crate::profiles::lifecycle::tests::TestHome;

fn seed(db: &Connection, path: &str, body: Value, device: Option<&str>) {
    let request = SimpleHttpRequest {
        method: "POST".into(),
        path: path.into(),
        headers: Default::default(),
        body: serde_json::to_vec(&body).unwrap(),
    };
    let (operation, digest) = identity(&request, &parse_path(path).unwrap(), &body).unwrap();
    db.execute(
        "INSERT INTO owner_controls(action_id,operation,digest,state,path,body,device,admit_until)
        VALUES(?1,?2,?3,'received',?4,?5,?6,unixepoch()+?7) ON CONFLICT(action_id) DO NOTHING",
        params![
            body["actionId"].as_str().unwrap(),
            operation,
            digest,
            path,
            body.to_string(),
            device,
            ADMIT_SECONDS
        ],
    )
    .unwrap();
}

pub(crate) fn dispatch_once(route: &str, body: Value) -> Outcome {
    let db = open(&path().unwrap()).unwrap();
    seed(&db, route, body, None);
    let job = claim(&db).unwrap().unwrap();
    let result = job.run();
    complete(&db, &job, &result).unwrap();
    result
}

fn fixture() -> (TestHome, Connection, String) {
    let home = TestHome::new();
    let store = AskStore::open_default().unwrap();
    let id = store
        .with_state(|s| {
            s.create_ask(
                crate::asks::store::tests::new_ask("create", "fixture"),
                Utc::now(),
            )
            .unwrap()
            .0
            .ask_id
        })
        .unwrap();
    let db = open(&path().unwrap()).unwrap();
    (home, db, format!("/v2/delegations/{id}/stop"))
}

pub(crate) fn wait_idle() {
    let start = Instant::now();
    while WORKERS.active(&path().unwrap()) {
        assert!(start.elapsed() < Duration::from_secs(5));
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn settle_first_blocks_delayed_control_and_repeated_settle_returns_same_receipt() {
    let (_home, db, path) = fixture();
    let result = project_lookup("late", "delegation.stop", true)
        .unwrap()
        .unwrap();
    assert_eq!(result["result"]["settled"], true);
    let late = super::super::tests::post_control(&path, json!({"actionId":"late"}));
    assert_eq!(late.0, 409);
    assert_eq!(late.1["error"]["code"], "idempotency_conflict");
    assert_eq!(
        project_lookup("late", "delegation.stop", true)
            .unwrap()
            .unwrap(),
        result
    );
    assert!(claim(&db).unwrap().is_none());
}

#[test]
fn recover_only_unclaimed_and_keep_interrupted_unknown_unsettleable() {
    let (home, db, path) = fixture();
    let root = home.root().join(".cutex");
    seed(&db, &path, json!({"actionId":"interrupted"}), None);
    let _job = claim(&db).unwrap().unwrap();
    db.execute(
        "UPDATE owner_controls SET pid=0 WHERE action_id='interrupted'",
        [],
    )
    .unwrap();
    seed(&db, &path, json!({"actionId":"unclaimed"}), None);
    assert_eq!(rollback_blockers_at(&root).unwrap(), 2);
    recover().unwrap();
    wait_idle();
    let status = project_lookup("interrupted", "delegation.stop", true)
        .unwrap()
        .unwrap();
    assert_eq!(status["status"], "unknown");
    assert_eq!(status["outcomeUnknown"], true);
    assert_eq!(original("interrupted").unwrap()["status"], "notFound");
    assert_eq!(lookup("unclaimed").unwrap().unwrap()["status"], "found");
    let replay = super::super::tests::post_control(&path, json!({"actionId":"interrupted"}));
    assert_eq!(replay.1["error"]["code"], "outcome_unknown");
    assert_eq!(rollback_blockers_at(&root).unwrap(), 1);
    assert!(claim(&db).unwrap().is_none());
    assert_eq!(db.query_row("SELECT COUNT(*) FROM owner_controls WHERE path IS NOT NULL OR device IS NOT NULL OR body IS NOT NULL",[],|r|r.get::<_,i64>(0)).unwrap(),0);
}

#[test]
fn recover_claim_with_prior_ask_commit_and_no_double_stop() {
    let (_home, db, path) = fixture();
    seed(&db, &path, json!({"actionId":"stopped"}), None);
    let job = claim(&db).unwrap().unwrap();
    let out = job.run().unwrap();
    db.execute(
        "UPDATE owner_controls SET pid=0 WHERE action_id='stopped'",
        [],
    )
    .unwrap();
    recover().unwrap();
    wait_idle();
    assert_eq!(entry(&db, "stopped").unwrap().unwrap().state, "done");
    assert_eq!(
        lookup("stopped").unwrap().unwrap()["result"]["receipt"],
        out["receipt"]
    );
    assert!(claim(&db).unwrap().is_none());
}

#[test]
fn device_authority_rechecked_at_dispatch_and_after_waiting() {
    use crate::management::client_tokens::DeviceScope;
    let (_home, db, path) = fixture();
    let tokens = ClientTokenStore::open_default().unwrap();
    let issued = tokens.issue("test").unwrap();
    let users = UserStore::beside(&tokens);
    users
        .bind_token(&issued.token_id, Some("owner"), "root")
        .unwrap();
    let token = issued.token_id.as_str();
    seed(&db, &path, json!({"actionId":"revoked"}), Some(token));
    let changed = authorized(Some(token), || {
        tokens.set_scope(token, DeviceScope::Read).unwrap();
        check_device()?;
        panic!("narrowed device escaped device check")
    });
    assert_eq!(changed.unwrap_err().code, "control_retry");
    assert!(!dispatching());
    let job = claim(&db).unwrap().unwrap();
    let result = job.run();
    assert_eq!(result.as_ref().unwrap_err().code, "unauthorized");
    complete(&db, &job, &result).unwrap();
    let status = lookup("revoked").unwrap().unwrap();
    assert_eq!(status["status"], "failed");
    assert_eq!(status["error"]["code"], "unauthorized");
    assert_eq!(original("revoked").unwrap()["status"], "notFound");
    tokens.set_scope(token, DeviceScope::Full).unwrap();
    users.bind_token(token, None, "root").unwrap();
    assert_eq!(
        authorized(Some(token), || panic!("unbound device executed"))
            .unwrap_err()
            .code,
        "unauthorized"
    );
    tokens.revoke(token).unwrap();
    assert_eq!(
        authorized(Some(token), || panic!("revoked device executed"))
            .unwrap_err()
            .code,
        "unauthorized"
    );
}

#[test]
fn device_setup_failures_are_final_only_before_dispatch() {
    use std::fs;
    let (home, db, path) = fixture();
    let tokens = ClientTokenStore::open_default().unwrap();
    let id = tokens.issue("watch-failure").unwrap().token_id;
    let users = UserStore::beside(&tokens);
    users.bind_token(&id, Some("owner"), "root").unwrap();
    let failed = |action: &str| {
        seed(&db, &path, json!({"actionId":action}), Some(&id));
        let job = claim(&db).unwrap().unwrap();
        let result = job.run();
        assert_eq!(
            result.as_ref().unwrap_err().code,
            "device_check_unavailable"
        );
        assert_eq!(disposition(&result), Disposition::Failed);
        complete(&db, &job, &result).unwrap();
        let status = lookup(action).unwrap().unwrap();
        assert_eq!(status["status"], "failed");
        assert_eq!(status["error"]["code"], "device_check_unavailable");
        assert_eq!(original(action).unwrap()["status"], "notFound");
        assert_eq!(
            rollback_blockers_at(&home.root().join(".cutex")).unwrap(),
            0
        );
        assert!(!dispatching());
    };
    let path = users.path();
    let saved = path.with_extension("saved");
    fs::rename(&path, &saved).unwrap();
    fs::create_dir(&path).unwrap();
    failed("watch-failed");
    fs::remove_dir(&path).unwrap();
    fs::write(&path, b"{").unwrap();
    failed("read-failed");
    // A result read can follow a committed effect. Do not recast it.
    assert_eq!(
        authorized(Some(&id), || panic!("bad store accepted"))
            .unwrap_err()
            .code,
        "persistence_unavailable"
    );
    fs::remove_file(&path).unwrap();
    fs::rename(&saved, &path).unwrap();
    let result = authorized_job(Some(&id), Value::Null, |_| {
        Err(unavailable("after dispatch"))
    });
    assert_eq!(disposition(&result), Disposition::Unknown);
}

#[test]
fn device_usage_updates_do_not_requeue_owner_controls() {
    use std::cell::Cell;
    let (_home, _, _) = fixture();
    let tokens = ClientTokenStore::open_default().unwrap();
    let id = tokens.issue("usage").unwrap().token_id;
    let users = UserStore::beside(&tokens);
    users.bind_token(&id, Some("owner"), "root").unwrap();
    let attempts = Cell::new(0);
    let result = authorized_job(Some(&id), json!({"actionId":"usage"}), |body| {
        attempts.set(attempts.get() + 1);
        if attempts.get() == 1 {
            tokens.record_use_from(&id, Some("127.0.0.1"));
            tokens.record_use_from(&id, Some("127.0.0.2"));
            let usage = std::fs::read_to_string(tokens.dir().join("usage.json")).unwrap();
            assert!(usage.contains("127.0.0.2"));
            let sibling = users.path().with_extension("tmp");
            std::fs::write(&sibling, b"sibling").unwrap();
            std::fs::rename(sibling, users.path().with_extension("other")).unwrap();
        }
        check_device()?;
        Ok(body)
    });
    assert_eq!(result.unwrap()["actionId"], "usage");
    #[cfg(unix)]
    assert_eq!(attempts.get(), 1);
    #[cfg(windows)]
    assert!(attempts.get() <= 2);
}

#[test]
fn device_directory_retry_is_bounded_and_reauthorizes() {
    use std::cell::Cell;
    let (_home, _, _) = fixture();
    let tokens = ClientTokenStore::open_default().unwrap();
    let id = tokens.issue("rearm").unwrap().token_id;
    UserStore::beside(&tokens)
        .bind_token(&id, Some("owner"), "root")
        .unwrap();
    let attempts = Cell::new(0);
    let result = with_directory_retry(Value::Null, |_| {
        attempts.set(attempts.get() + 1);
        authorized(Some(&id), || {
            tokens.revoke(&id).unwrap();
            check_device()?;
            panic!("revocation missed")
        })
    });
    assert_eq!(attempts.get(), 2);
    assert_eq!(result.unwrap_err().code, "unauthorized");
    for (error, count) in [
        (retry(), 2),
        (unavailable("unknown"), 1),
        (AskError::new("control_retry", "unrelated"), 1),
    ] {
        attempts.set(0);
        let result = with_directory_retry(Value::Null, |_| {
            attempts.set(attempts.get() + 1);
            Err(error.clone())
        });
        assert_eq!(result.unwrap_err(), error);
        assert_eq!(attempts.get(), count);
    }
}

/// A directory can move away and back with both original file stamps
/// intact. An authorization spanning that interval must be reacquired.
#[cfg(unix)]
#[test]
fn device_revalidation_latches_even_when_the_original_path_is_restored() {
    use crate::platform::file_stamp::FileStamp;
    let (_home, _, _) = fixture();
    let tokens = ClientTokenStore::open_default().unwrap();
    let id = tokens.issue("restore-path").unwrap().token_id;
    UserStore::beside(&tokens)
        .bind_token(&id, Some("owner"), "root")
        .unwrap();
    let previous = FileStamp::of(&tokens.tokens_path()).unwrap();
    let changed = authorized(Some(&id), || {
        let dir = tokens.dir();
        let moved = dir.with_extension("moved");
        std::fs::rename(dir, &moved).unwrap();
        std::fs::rename(&moved, dir).unwrap();
        assert_eq!(FileStamp::of(&tokens.tokens_path()), Some(previous));
        let answer = check_device();
        assert_eq!(check_device().is_err(), answer.is_err());
        answer?;
        Ok(Value::Null)
    });
    assert_eq!(changed.unwrap_err().code, "control_retry");
    assert!(!dispatching());
    authorized(Some(&id), || {
        check_device()?;
        Ok(Value::Null)
    })
    .unwrap();
}

#[test]
fn device_change_from_another_process_discards_the_whole_draft() {
    use crate::asks::{
        operations::{self, EffectState},
        store::AskState,
    };
    use crate::management::client_tokens::DeviceScope;
    const NAME: &str = "management::v2::delegations::control_queue::tests::device_change_from_another_process_discards_the_whole_draft";
    if crate::test_support::test_runs_in_private_home(NAME) {
        return;
    }
    let tokens = ClientTokenStore::open_default().unwrap();
    let users = UserStore::beside(&tokens);
    if let Ok(id) = crate::config::env::var("CUTEX_TEST_CHANGE_DEVICE") {
        match crate::config::env::var("CUTEX_TEST_DEVICE_OP").unwrap().as_str() {
            "downgrade" => {
                tokens.set_scope(&id, DeviceScope::Read).unwrap();
            }
            "unbind" => {
                users.bind_token(&id, None, "root").unwrap();
            }
            "revoke" => {
                tokens.revoke(&id).unwrap();
            }
            _ => unreachable!(),
        }
        return;
    }

    for op in ["downgrade", "unbind", "revoke"] {
        let id = tokens.issue("cross-process").unwrap().token_id;
        users.bind_token(&id, Some("owner"), "root").unwrap();
        let change = || {
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", NAME, "--test-threads=1", "--nocapture"])
                .env_remove("TETHYS_UNE_TEST_CHANGE_DEVICE")
                .env("CUTEX_TEST_CHANGE_DEVICE", &id)
                .env_remove("TETHYS_UNE_TEST_DEVICE_OP")
                .env("CUTEX_TEST_DEVICE_OP", op)
                .status()
                .unwrap();
            assert!(status.success());
        };
        // In-memory state only. No real writer is held across a child process.
        let mut state = AskState::default();
        let before = state.clone();
        let mut edited = false;
        let result = authorized(Some(&id), || {
            if op == "downgrade" {
                change();
            }
            operations::execute(
                &mut state,
                "owner",
                "continuation.resume",
                op,
                &json!({}),
                Utc::now(),
                |draft| {
                    edited = true;
                    draft.wait_cancel.insert("test".into(), 1);
                    change();
                    Ok((json!({}), EffectState::Committed))
                },
            )
        });
        assert_eq!(result.unwrap_err().code, "control_retry");
        assert_eq!(edited, op != "downgrade");
        assert_eq!(state, before);
        assert!(!dispatching());
        assert_eq!(
            authorized(Some(&id), || panic!("revoked device executed"))
                .unwrap_err()
                .code,
            "unauthorized"
        );
    }
}

#[test]
fn missing_owner_store_is_never_recreated_by_device_revalidation() {
    let (_home, _, _) = fixture();
    let tokens = ClientTokenStore::open_default().unwrap();
    let id = tokens.issue("missing-store").unwrap().token_id;
    let users = UserStore::beside(&tokens);
    users.bind_token(&id, Some("owner"), "root").unwrap();
    for path in [users.path(), tokens.tokens_path()] {
        std::fs::remove_file(&path).unwrap();
        let result = authorized(Some(&id), || panic!("missing authority accepted"));
        assert_eq!(result.unwrap_err().code, "unauthorized");
        assert!(!path.exists());
        authorized(None, || {
            check_device()?;
            Ok(Value::Null)
        })
        .unwrap();
    }
}

#[test]
fn reject_non_control_or_untyped_credentials_before_persistence() {
    let (_home, db, path) = fixture();
    for body in [
        json!({"actionId":"bad","authorization":"test-only"}),
        json!({"actionId":"browser:x"}),
        json!({"actionId":"bad/path"}),
    ] {
        let result = super::super::tests::post_control(&path, body);
        assert_eq!(result.1["error"]["code"], "invalid_arguments");
    }
    assert!(claim(&db).unwrap().is_none());
}

#[test]
fn startup_recognizes_earlier_settlement_even_if_journal_ack_was_lost() {
    let (_home, db, path) = fixture();
    let prior = project_lookup("settled", "delegation.stop", true)
        .unwrap()
        .unwrap();
    db.execute(
        "UPDATE owner_controls SET state='settling' WHERE action_id='settled'",
        [],
    )
    .unwrap();
    recover().unwrap();
    wait_idle();
    assert_eq!(lookup("settled").unwrap().unwrap(), prior);
    let result = super::super::tests::post_control(&path, json!({"actionId":"settled"}));
    assert_eq!(result.1["error"]["code"], "idempotency_conflict");
    assert!(claim(&db).unwrap().is_none());
}

#[test]
fn precommit_retry_stays_pending_even_if_not_from_preparation_busy() {
    let (_home, db, path) = fixture();
    seed(&db, &path, json!({"actionId":"precommit"}), None);
    for error in [
        AskError::new(crate::asks::pause_admission::ADMISSION_BUSY_CODE, "busy"),
        AskError::new("temporary_precondition", "try later").with(json!({"retryable":true})),
    ] {
        let job = claim(&db).unwrap().unwrap();
        complete(&db, &job, &Err(error)).unwrap();
        let row = entry(&db, "precommit").unwrap().unwrap();
        assert_eq!(row.state, "received");
        assert_eq!(row.reply().unwrap_err().code, "control_pending");
    }
    let job = claim(&db).unwrap().unwrap();
    let interrupted =
        AskError::new("persistence_unavailable", "lost commit").with(json!({"retryable":true}));
    complete(&db, &job, &Err(interrupted)).unwrap();
    assert_eq!(lookup("precommit").unwrap().unwrap()["status"], "unknown");
    assert!(claim(&db).unwrap().is_none());
    assert_eq!(
        disposition(&Err(AskError::new("admission_busy", "uncertain")
            .with(json!({"outcomeUnknown":true,"retryable":true})))),
        Disposition::Unknown
    );
}

type Blocked = (mpsc::SyncSender<()>, mpsc::Receiver<()>);
static BLOCK: Mutex<Option<Blocked>> = Mutex::new(None);

pub(super) fn before_dispatch(action: &str) {
    if action == "held-before-authority" {
        let hook = BLOCK.lock().unwrap().take();
        if let Some((ready, release)) = hook {
            ready.send(()).unwrap();
            release.recv_timeout(Duration::from_secs(10)).unwrap();
        }
    }
}

#[test]
fn stop_lane_runs_while_other_project_waits_before_authority() {
    let (_home, db, path) = fixture();
    seed(
        &db,
        "/v2/projects/elsewhere/pause",
        json!({"actionId":"held-before-authority","expectedEpoch":0}),
        None,
    );
    let (ready, started) = mpsc::sync_channel(1);
    let (finish, release) = mpsc::channel();
    *BLOCK.lock().unwrap() = Some((ready, release));
    wake(&super::path().unwrap(), false, None).unwrap();
    started.recv_timeout(Duration::from_secs(5)).unwrap();
    let response = super::super::tests::post_control(&path, json!({"actionId":"urgent-stop"}));
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(4)
        && lookup("urgent-stop").unwrap().unwrap()["status"] == "pending"
    {
        std::thread::sleep(Duration::from_millis(10));
    }
    let before = lookup("urgent-stop").unwrap().unwrap();
    let held = entry(&db, "held-before-authority").unwrap().unwrap();
    finish.send(()).unwrap();
    wait_idle();
    assert_eq!(held.state, "executing");
    assert_eq!(before["status"], "found", "{response:?}");
    assert_eq!(before["result"]["receipt"]["operation"], "delegation.stop");
}

#[test]
fn same_lane_retry_yields_to_later_stops() {
    let (_home, db, path) = fixture();
    seed(&db, &path, json!({"actionId":"busy"}), None);
    seed(&db, &path, json!({"actionId":"later"}), None);
    let first = claim_lane(&db, true, 0).unwrap().unwrap();
    complete(&db, &first, &Err(retry())).unwrap();
    let second = claim_lane(&db, true, first.seq).unwrap().unwrap();
    assert_eq!(second.action, "later");
    assert_eq!(claim_lane(&db, true, 0).unwrap().unwrap().action, "busy");
}

#[test]
fn damaged_journal_fences_controls_but_management_start_can_continue() {
    let _home = TestHome::new();
    let file = path().unwrap();
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    std::fs::write(&file, b"invalid sqlite test journal").unwrap();
    start();
    let (status, response) = super::super::tests::post_control(
        "/v2/delegations/absent/stop",
        json!({"actionId":"offline"}),
    );
    assert_eq!(status, 409, "{response}");
    assert_eq!(response["error"]["code"], "persistence_unavailable");
    let (status, response) = super::super::tests::post_with_headers(
        "/v2/delegations/absent/stop",
        json!({"actionId":"offline"}),
        true,
    );
    assert_eq!(status, 503, "{response}");
    assert_eq!(response["error"]["code"], "persistence_unavailable");
    assert!(project_lookup("offline", "delegation.stop", true).is_err());
    assert!(lookup("offline").is_err());
    assert_eq!(original("offline").unwrap()["status"], "notFound");
    std::fs::rename(&file, file.with_extension("damaged-test-fixture")).unwrap();
    assert!(available().is_err());
    assert!(!file.exists());
}

fn grant(id: &str) -> Value {
    json!({"actionId":id,"purpose":"review",
        "requesterRef":{"hostId":"host","id":"requester"},
        "targetRefs":[{"hostId":"host","id":"x"},{"hostId":"host","id":"y"}],
        "rootDelegationRef":{"hostId":"host","id":"root"},
        "expiresAt":"2035-12-01T00:00:00Z"})
}

fn register_grant(
    db: &Connection,
    body: Value,
    device: Option<&str>,
    repeat: Option<&str>,
) -> Result<String, AskError> {
    let request = SimpleHttpRequest {
        method: "POST".into(),
        path: "/v2/projects/p/delegation-grants".into(),
        headers: repeat
            .map(|id| [("x-cutex-repeat-grant".to_string(), id.to_string())].into())
            .unwrap_or_default(),
        body: serde_json::to_vec(&body).unwrap(),
    };
    let route = parse_path(&request.path).unwrap();
    let (op, digest) = identity(&request, &route, &body)?;
    register(
        db,
        &request,
        &route,
        &body,
        device,
        body["actionId"].as_str().unwrap(),
        op,
        &digest,
    )
    .map(|row| row.action)
}

#[test]
fn legacy_duplicate_grant_needs_same_source_and_an_explicit_completed_repeat() {
    let (_home, db, _) = fixture();
    assert_eq!(
        register_grant(&db, grant("first"), None, None).unwrap(),
        "first"
    );
    let mut second = grant("second");
    second["targetRefs"].as_array_mut().unwrap().reverse();
    second["maxUses"] = json!(1);
    second["expiresAt"] = json!("2035-12-01T01:00:00+01:00");
    assert_eq!(
        register_grant(&db, grant("first"), None, None).unwrap(),
        "first"
    );
    let (http, reply) =
        super::super::tests::post_control("/v2/projects/p/delegation-grants", second.clone());
    assert_eq!(http, 409, "{reply}");
    assert_eq!(reply["error"]["code"], "outcome_unknown");
    assert_eq!(reply["error"]["details"]["actionId"], "first");
    assert!(reply["error"]["details"].get("accepted").is_none());
    assert!(entry(&db, "second").unwrap().is_none());
    let (http, reply) = super::super::tests::post_with_headers(
        "/v2/projects/p/delegation-grants",
        second.clone(),
        true,
    );
    assert_eq!(http, 409);
    assert_eq!(reply["error"]["code"], "control_duplicate");
    assert_eq!(reply["error"]["details"]["actionId"], "first");
    assert_eq!(reply["error"]["details"]["status"], "pending");
    for state in ["received", "executing", "unknown", "done"] {
        db.execute(
            "UPDATE owner_controls SET state=?1,done_at=unixepoch() WHERE action_id='first'",
            [state],
        )
        .unwrap();
        let refused = register_grant(
            &db,
            second.clone(),
            None,
            Some(if state == "done" { "wrong" } else { "first" }),
        )
        .unwrap_err();
        assert_eq!(refused.code, "control_duplicate");
        assert!(entry(&db, "second").unwrap().is_none());
    }
    assert_eq!(
        register_grant(&db, second, None, Some("first")).unwrap(),
        "second"
    );
    db.execute(
        "UPDATE owner_controls SET state='done',done_at=unixepoch()-121 WHERE action_id='second'",
        [],
    )
    .unwrap();
    // Time alone never confirms a legacy response. Only a negotiated client
    // understands the deliberate repeat window.
    assert_eq!(
        register_grant(&db, grant("after-window"), None, None)
            .unwrap_err()
            .code,
        "control_duplicate"
    );
    let path = "/v2/projects/p/delegation-grants";
    let request = SimpleHttpRequest {
        method: "POST".into(),
        path: path.into(),
        headers: [("x-cutex-control-pending".into(), "1".into())].into(),
        body: vec![],
    };
    let route = parse_path(path).unwrap();
    let after = grant("after-window");
    let (op, digest) = identity(&request, &route, &after).unwrap();
    assert_eq!(
        register(
            &db,
            &request,
            &route,
            &after,
            None,
            "after-window",
            op,
            &digest
        )
        .unwrap()
        .action,
        "after-window"
    );
    let mut different = grant("different");
    different["expiresAt"] = json!("2035-12-02T00:00:00Z");
    assert_eq!(
        register_grant(&db, different, None, None).unwrap(),
        "different"
    );
    assert_ne!(
        grant_key(&Route::Grants("p".into()), &grant("a"), None).unwrap(),
        grant_key(&Route::Grants("q".into()), &grant("b"), None).unwrap()
    );
}

#[test]
fn duplicate_grant_never_discloses_prior_id_to_another_or_revoked_source() {
    use crate::management::{
        client_tokens::VerifiedClientToken, listeners::set_current_client_token,
    };
    let (_home, db, _) = fixture();
    let store = ClientTokenStore::open_default().unwrap();
    let issued = store.issue("grant-test").unwrap();
    let token = issued.token_id.as_str();
    UserStore::beside(&store)
        .bind_token(token, Some("owner"), "root")
        .unwrap();
    register_grant(&db, grant("device-private"), Some(token), None).unwrap();
    assert_eq!(
        register_grant(&db, grant("local"), None, None).unwrap(),
        "local"
    );
    let mismatch = register_grant(&db, grant("new"), Some(token), None).unwrap_err();
    assert_eq!(mismatch.code, "unauthorized");
    assert!(mismatch.extra.is_null());
    set_current_client_token(Some(VerifiedClientToken::test_token(token)));
    let same = register_grant(&db, grant("new"), Some(token), None).unwrap_err();
    store.revoke(token).unwrap();
    let revoked = register_grant(&db, grant("new"), Some(token), None).unwrap_err();
    set_current_client_token(None);
    assert_eq!(same.extra["actionId"], "device-private");
    assert_eq!(revoked.code, "unauthorized");
    assert!(revoked.extra.is_null());
}

#[test]
fn concurrent_legacy_grants_reserve_exactly_one_id() {
    let (_home, db, _) = fixture();
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
    let jobs = ["grant1", "grant2"].map(|id| {
        let start = barrier.clone();
        let file = path().unwrap();
        std::thread::spawn(move || {
            let db = open(&file).unwrap();
            start.wait();
            register_grant(&db, grant(id), None, None)
        })
    });
    let outcomes = jobs.map(|job| job.join().unwrap());
    assert_eq!(
        outcomes.iter().filter(|r| r.is_ok()).count(),
        1,
        "{outcomes:?}"
    );
    let id = outcomes.iter().find_map(|o| o.as_ref().ok()).unwrap();
    let conflict = outcomes.iter().find_map(|o| o.as_ref().err()).unwrap();
    assert_eq!(conflict.code, "control_duplicate");
    assert_eq!(conflict.extra["actionId"].as_str(), Some(id.as_str()));
    assert_eq!(claim(&db).unwrap().unwrap().action, *id);
    assert!(claim(&db).unwrap().is_none());
}

fn commit_grant(db: &Connection, store: &AskStore, body: &Value) -> Value {
    let path = "/v2/projects/p/delegation-grants";
    register_grant(db, body.clone(), None, None).unwrap();
    let job = claim(db).unwrap().unwrap();
    let now = Utc::now() - chrono::Duration::days(2);
    let result = store
        .with_state(|state| {
            operations::execute(
                state,
                "owner",
                "grant.create",
                "first",
                &json!({"operation":"grant.create","path":path,"body":body}),
                now,
                |s| {
                    let input: routing::CreateGrantRequest = parse(&body)?;
                    let root = routing::RootStatus::VerifiedOpen(input.root_delegation_ref.clone());
                    let ctx = routing::RoutingContext {
                        project_id: "p".into(),
                        authority_epoch: 1,
                        current_director: None,
                        actor: routing::RoutingActor::Owner,
                        operator_may_route: false,
                    };
                    let grant = s
                        .routing
                        .create_grant("grant123", &ctx, &input, &root, now)
                        .map_err(route_error)?;
                    Ok((json!({"grant":grant_view(&grant)}), EffectState::Committed))
                },
            )
        })
        .unwrap()
        .unwrap();
    complete(db, &job, &Ok(result.clone())).unwrap();

    result
}

#[test]
fn only_a_committed_and_terminal_grant_releases_an_unanswered_legacy_write() {
    for reason in ["used", "revoked", "expired", "root_closed"] {
        let (_home, db, _) = fixture();
        let store = AskStore::open_default().unwrap();
        let mut first = grant("first");
        first["expiresAt"] = if reason == "expired" {
            json!(Utc::now() - chrono::Duration::days(1))
        } else {
            Value::Null
        };
        commit_grant(&db, &store, &first);
        let mut next = first.clone();
        next["actionId"] = json!("second");
        if reason != "expired" {
            assert_eq!(
                register_grant(&db, next.clone(), None, None)
                    .unwrap_err()
                    .code,
                "control_duplicate"
            );
        }
        store
            .with_state(|s| {
                let grant = s.routing.grants.get_mut("grant123").unwrap();
                match reason {
                    "used" => {
                        grant.used_count = 1;
                        grant.consumption = Some(routing::GrantConsumption {
                            grant_id: grant.id.clone(),
                            action_id: "used".into(),
                            requester_ref: grant.requester_ref.clone(),
                            delegation_ref: grant.root_delegation_ref.clone(),
                            request_digest: "digest".into(),
                            consumed_at: Utc::now(),
                        });
                    }
                    "revoked" => grant.revoked_at = Some(Utc::now()),
                    "root_closed" => grant.root_closed_at = Some(Utc::now()),
                    _ => {}
                }
            })
            .unwrap();
        if reason == "revoked" {
            db.execute(
                "UPDATE owner_controls SET legacy_writes=NULL WHERE action_id='first'",
                [],
            )
            .unwrap();
        }
        db.execute("UPDATE owner_controls SET state='unknown',done_at=unixepoch()-600 WHERE action_id='first'",[]).unwrap();
        assert_eq!(
            register_grant(&db, next.clone(), None, None)
                .unwrap_err()
                .code,
            "control_duplicate"
        );
        db.execute(
            "UPDATE owner_controls SET state='done',done_at=unixepoch() WHERE action_id='first'",
            [],
        )
        .unwrap();
        assert_eq!(
            register_grant(&db, next.clone(), None, None).unwrap(),
            "second",
            "{reason}"
        );
        next["actionId"] = json!("third");
        assert_eq!(
            register_grant(&db, next, None, None).unwrap_err().code,
            "control_duplicate"
        );
        assert_eq!(claim(&db).unwrap().unwrap().action, "second");
        assert!(claim(&db).unwrap().is_none());
    }
}

#[test]
fn expired_busy_owner_control_cannot_be_requeued_or_run_after_recovery() {
    let (_home, db, path) = fixture();
    seed(&db, &path, json!({"actionId":"expire"}), None);
    db.execute(
        "UPDATE owner_controls SET admit_until=unixepoch()-1 WHERE action_id='expire'",
        [],
    )
    .unwrap();
    let job = claim(&db).unwrap().unwrap();
    complete(
        &db,
        &job,
        &Err(AskError::new("admission_busy", "still waiting")),
    )
    .unwrap();
    assert_eq!(lookup("expire").unwrap().unwrap()["status"], "failed");
    recover().unwrap();
    wait_idle();
    assert!(claim(&db).unwrap().is_none());
    assert_eq!(original("expire").unwrap()["status"], "notFound");
    assert_eq!(
        lookup("expire").unwrap().unwrap()["error"]["code"],
        "admission_busy"
    );
    assert!(
        project_lookup("expire", "delegation.stop", true)
            .unwrap()
            .unwrap()["result"]["settled"]
            == true
    );
}

#[test]
fn expired_admission_preserves_authoritative_success_and_unknown_claims() {
    let (_home, db, path) = fixture();
    seed(&db, &path, json!({"actionId":"committed"}), None);
    let mut job = claim(&db).unwrap().unwrap();
    let result = job.run().unwrap();
    job.admit_until = 0;
    // A reply could be lost before the current claimant discovers an
    // earlier successful AskStore commit. That receipt always wins.
    assert!(!complete(&db, &job, &Err(retry())).unwrap());
    assert_eq!(
        lookup("committed").unwrap().unwrap()["result"]["receipt"],
        result["receipt"]
    );
    seed(&db, &path, json!({"actionId":"ambiguous"}), None);
    let mut uncertain = claim(&db).unwrap().unwrap();
    uncertain.admit_until = 0;
    let lost =
        Err(AskError::new("admission_busy", "possibly started")
            .with(json!({"outcomeUnknown":true})));
    assert!(!complete(&db, &uncertain, &lost).unwrap());
    assert_eq!(lookup("ambiguous").unwrap().unwrap()["status"], "unknown");
    assert_eq!(
        project_lookup("ambiguous", "delegation.stop", true)
            .unwrap()
            .unwrap()["status"],
        "unknown"
    );
}

#[test]
fn expired_and_undated_unclaimed_stops_never_start_after_restart() {
    let (_home, db, path) = fixture();
    for id in ["undated", "expired"] {
        seed(&db, &path, json!({"actionId":id}), None);
    }
    db.execute("UPDATE owner_controls SET admit_until=CASE WHEN action_id='expired' THEN unixepoch()-600 END",[]).unwrap();
    recover().unwrap();
    wait_idle();
    for id in ["undated", "expired"] {
        let item = lookup(id).unwrap().unwrap();
        assert_eq!(item["status"], "failed", "{item}");
        assert_eq!(item["error"]["code"], "admission_busy");
        assert_eq!(original(id).unwrap()["status"], "notFound");
        assert_eq!(
            super::super::tests::post_with_headers(&path, json!({"actionId":id}), true).1["error"]
                ["code"],
            "control_failed"
        );
    }
    assert!(claim(&db).unwrap().is_none());
    assert!(AskStore::open_default()
        .unwrap()
        .snapshot()
        .unwrap()
        .asks
        .values()
        .all(|a| a.is_open()));
}

#[test]
fn deadline_prevents_mutation_after_an_authority_wait_and_does_not_leak() {
    let mut s = crate::asks::store::AskState::default();
    let old = ADMISSION_END.replace(Some(Utc::now().timestamp() - 1));
    let result = operations::execute(
        &mut s,
        "owner",
        "delegation.stop",
        "late",
        &json!({}),
        Utc::now(),
        |_| panic!("expired mutation ran"),
    );
    ADMISSION_END.set(old);
    assert_eq!(result.unwrap_err().code, "admission_busy");
    assert!(s.actions.is_empty());
    assert!(check_admission().is_ok());
}

#[test]
fn requeue_and_same_id_do_not_extend_the_initial_admission_deadline() {
    let (_home, db, _) = fixture();
    register_grant(&db, grant("once"), None, None).unwrap();
    let job = claim(&db).unwrap().unwrap();
    assert!(!expired(job.admit_until));
    assert!(complete(&db, &job, &Err(retry())).unwrap());
    db.execute("UPDATE owner_controls SET admit_until=unixepoch()+4", [])
        .unwrap();
    let until: i64 = db
        .query_row(
            "SELECT admit_until FROM owner_controls WHERE action_id='once'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    register_grant(&db, grant("once"), None, None).unwrap();
    let again = claim(&db).unwrap().unwrap();
    assert_eq!(again.admit_until, until);
}

#[test]
fn legacy_grant_collision_requires_a_verified_receipt_and_does_not_alias_action_ids() {
    let (_home, db, _) = fixture();
    let path = "/v2/projects/p/delegation-grants";
    let body = grant("first");
    let store = AskStore::open_default().unwrap();
    let result = commit_grant(&db, &store, &body);
    let old = super::super::tests::post_control(path, grant("second"));
    assert_eq!(old.0, 409);
    assert_eq!(old.1["error"]["code"], "outcome_unknown", "{old:?}");
    assert_eq!(old.1["error"]["details"]["actionId"], "first");
    assert!(old.1.get("receipt").is_none());
    assert!(entry(&db, "second").unwrap().is_none());
    assert_eq!(original("second").unwrap()["status"], "notFound");
    // A concurrent same-id success cannot clear an earlier unanswered write.
    assert_eq!(super::super::tests::post_control(path, body).1, result);
    assert_eq!(
        super::super::tests::post_control(path, grant("second")).0,
        409
    );
    // The original request now successfully writes its own committed result.
    legacy_grant_written(&result).unwrap();
    let modern = super::super::tests::post_with_headers(path, grant("second"), true);
    assert_eq!(modern.1["error"]["code"], "control_duplicate");
    // A journal flag alone cannot stand in for a grant or receipt.
    let resource = store
        .with_state(|s| s.routing.grants.remove("grant123").unwrap())
        .unwrap();
    assert_eq!(
        super::super::tests::post_control(path, grant("second")).0,
        409
    );
    store
        .with_state(|s| s.routing.grants.insert("grant123".into(), resource))
        .unwrap();
    // The original server-side synchronous success permits a distinct new
    // legacy action. That new id gets its own claim, never the previous receipt.
    assert_eq!(
        register_grant(&db, grant("second"), None, None).unwrap(),
        "second"
    );
    assert_eq!(claim(&db).unwrap().unwrap().action, "second");
    assert!(claim(&db).unwrap().is_none());
}

#[test]
fn original_decline_replays_without_a_new_legacy_error_class() {
    let (_home, db, path) = fixture();
    let body = json!({"actionId":"declined"});
    seed(&db, &path, body.clone(), None);
    let job = claim(&db).unwrap().unwrap();
    complete(&db, &job, &Err(AskError::new("unauthorized", "revoked"))).unwrap();
    let old = super::super::tests::post_control(&path, body.clone());
    let modern = super::super::tests::post_with_headers(&path, body, true);
    assert_eq!(old.0, 409);
    assert_eq!(old.1["error"]["code"], "unauthorized");
    assert_eq!(modern.1["error"]["code"], "control_failed");
    assert_eq!(
        http_lookup("declined", false).unwrap().unwrap()["status"],
        "notFound"
    );
    assert_eq!(
        http_lookup("declined", true).unwrap().unwrap()["status"],
        "failed"
    );
    assert!(claim(&db).unwrap().is_none());
}

#[test]
fn legacy_stop_waits_for_the_business_receipt_across_a_short_authority_hold() {
    if crate::test_support::test_runs_in_private_home(
        "management::v2::delegations::control_queue::tests::legacy_stop_waits_for_the_business_receipt_across_a_short_authority_hold",
    ) {
        return;
    }
    let (_home, db, path) = fixture();
    let fence = crate::agent_management::AgentManagementStore::open_default()
        .unwrap()
        .lock_mutations()
        .unwrap();
    let body = json!({"actionId":"old-client"});
    let request = body.clone();
    let route = path.clone();
    let call = std::thread::spawn(move || super::super::tests::post_control(&route, request));
    let before = Instant::now();
    while entry(&db, "old-client").unwrap().is_none() {
        assert!(before.elapsed() < Duration::from_secs(5));
        std::thread::sleep(Duration::from_millis(2));
    }
    assert!(!call.is_finished());
    drop(fence);
    let (status, reply) = call.join().unwrap();
    wait_idle();
    assert_eq!(status, 200, "{reply}");
    assert_eq!(reply["receipt"]["actionId"], "old-client");
    assert_eq!(reply["receipt"]["operation"], "delegation.stop");
    assert!(reply.get("accepted").is_none());
    assert_eq!(
        original("old-client").unwrap()["result"]["receipt"],
        reply["receipt"]
    );
    assert_eq!(
        super::super::tests::post_control(&path, body).1["receipt"],
        reply["receipt"]
    );
}

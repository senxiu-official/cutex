// Each case has a private test process. Real owner ingress, route selection,
// C-010 and hold persistence. The test substitutes runtime status and native I/O.
// Use the dispatcher's real pass or synchronous drain, never a timing label.
use super::*;
use cutex::management::{
    client_tokens, listeners,
    v2::{control_timing, owner_held, owner_ingress as ingress},
};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc, OnceLock,
};
use std::time::{Duration, Instant};

const OTHER: &str = "cutex.concurrent-writer";
const ID: &str = "same-message";
const GUARD: Duration = Duration::from_secs(3);
static CALLS: AtomicUsize = AtomicUsize::new(0);
static CASE: OnceLock<Case> = OnceLock::new();
static ENTERED: OnceLock<()> = OnceLock::new();

#[derive(Debug)]
enum Case {
    Register,
    Settle,
    Long,
    Pause,
    Revoke { token: String, long: bool },
    DrainRevoke { token: String },
    Unknown,
    Sqlite,
    SessionBusy,
}

fn snapshot() -> Value {
    control_timing::snapshot()["admission"].take()
}

fn send(
    command: &UserInputSubmitCommand,
    method: &str,
    params: Value,
    disposition: UserInputDisposition,
) -> Result<UserInputSubmitExecution, UserInputExecutionError> {
    let queue = user_input_repository().unwrap();
    let case = CASE.get().unwrap();
    let session = command.cutex_session_id.as_str();
    let path = cutex::config::paths::runtime_dir()
        .unwrap()
        .join("management-v2/owner-input.sqlite3");
    let reserve = || {
        send_recorded(
            queue,
            &|cmd, method, _, _| {
                assert_eq!(method, "turn/start");
                assert!(matches!(
                    queue.delivery(session, ID).unwrap(),
                    Some(InputDelivery::Sending { .. })
                ));
                CALLS.fetch_add(1, Ordering::SeqCst);
                if matches!(case, Case::Unknown) {
                    return Err(execution_error_message(
                        "native_request",
                        "user_input_outcome_unknown",
                        "test: native reply lost",
                        false,
                        true,
                    ));
                }
                Ok(started(cmd))
            },
            command,
            method,
            params,
            disposition,
        )
    };

    if let Case::DrainRevoke { token } = case {
        // The caller was replaced with the verified sender of the receipt.
        // Revoke that exact device before C-010. After drain returns the
        // original caller must be restored (asserted in run).
        assert_eq!(listeners::current_client_token().unwrap().token_id, *token);
        assert!(ingress::dispatch_authorized(command));
        assert!(client_tokens::ClientTokenStore::open_default()
            .unwrap()
            .revoke(token)
            .unwrap());
        let before = snapshot();
        let result = reserve();
        let after = snapshot();
        eprintln!(
            "synchronous drain after device revocation: reservations={}, writer waits={}",
            after["phases"]["DeliveryReservation"]["started"],
            after["phases"]["DeliveryWriterQueue"]["started"]
        );
        assert_eq!(
            after["phases"]["DeliveryWriterQueue"],
            before["phases"]["DeliveryWriterQueue"]
        );
        assert_eq!(
            after["phases"]["DeliveryReservation"]["started"]
                .as_u64()
                .unwrap(),
            before["phases"]["DeliveryReservation"]["started"]
                .as_u64()
                .unwrap()
                + 1
        );
        ENTERED.set(()).unwrap();
        return result;
    }

    if matches!(case, Case::Sqlite) {
        let mut other = rusqlite::Connection::open(path).unwrap();
        let tx = other
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .unwrap();
        let before = snapshot();
        let start = Instant::now();
        let result = reserve();
        let elapsed = start.elapsed();
        tx.rollback().unwrap();
        let after = snapshot();
        assert_eq!(
            after["reasons"]["DeliverySqliteBusy"].as_u64().unwrap(),
            before["reasons"]["DeliverySqliteBusy"].as_u64().unwrap() + 1
        );
        assert_eq!(
            result.as_ref().unwrap_err().details["reason"],
            "admissionBusy"
        );
        assert!(elapsed < Duration::from_millis(100), "{elapsed:?}");
        ENTERED.set(()).unwrap();
        return result;
    }

    let writer = auto_command(OTHER, ID);
    let sending = InputDelivery::Sending {
        thread_id: writer.thread_id.clone(),
        since: Utc::now().to_rfc3339(),
    };
    if matches!(case, Case::Settle) {
        assert_eq!(
            queue.register_identity(OTHER, &writer.params).unwrap(),
            ClientIdentityDecision::New
        );
        assert!(queue
            .set_delivery(OTHER, ID, None, Some(sending.clone()))
            .unwrap());
    }
    // open_at reuses the repository's Arc<StoreDb>. A TEMP trigger on its
    // writer signals only after the selected session's actual INSERT or UPDATE.
    let db = cutex::store::StoreDb::open_at(&cutex::store::domain::OWNER_INPUT, &path).unwrap();
    let (entered, ready) = mpsc::sync_channel(0);
    let (release, wait) = mpsc::channel();
    db.write(|tx| {
        tx.sql().create_scalar_function(
            "park_writer",
            0,
            rusqlite::functions::FunctionFlags::SQLITE_UTF8,
            move |_| {
                entered.send(()).unwrap();
                wait.recv_timeout(GUARD).unwrap();
                Ok(1_i64)
            },
        )?;
        let (target, verb, delivery) = match case {
            Case::Pause | Case::Revoke { long: false, .. } => (session, "UPDATE", "sending"),
            Case::Settle => (OTHER, "UPDATE", "accepted"),
            _ => (OTHER, "INSERT", "none"),
        };
        tx.sql().execute_batch(&format!(
            "CREATE TEMP TRIGGER park_identity AFTER {verb} ON owner_identities
             WHEN NEW.session='{target}' AND NEW.id='{ID}' AND NEW.delivery='{delivery}'
             BEGIN SELECT park_writer(); END;"
        ))?;
        Ok(())
    })
    .unwrap();
    if matches!(case, Case::Pause | Case::Revoke { long: false, .. }) {
        // Invalidate this input during its actual sending transaction.
        // Waiting for an unrelated writer instead can exhaust the 20 ms
        // lease before the pause or revocation commits. Long covers expiry.
        assert!(ingress::dispatch_authorized(command));
        let result = std::thread::scope(|scope| {
            let invalidate = scope.spawn(move || {
                ready.recv_timeout(GUARD).unwrap();
                match case {
                    Case::Pause => {
                        let changed = queue
                            .ask_store()
                            .with_state(|state| {
                                cutex::asks::agent_pause::pause(
                                    state,
                                    session,
                                    "owner",
                                    None,
                                    Utc::now(),
                                )
                            })
                            .unwrap();
                        assert_eq!(changed["changed"], true);
                    }
                    Case::Revoke { token, .. } => {
                        assert!(client_tokens::ClientTokenStore::open_default()
                            .unwrap().revoke(token).unwrap());
                    }
                    _ => unreachable!(),
                }
                release.send(()).unwrap();
            });
            let result = reserve();
            invalidate.join().unwrap();
            result
        });
        if matches!(case, Case::Revoke { .. }) {
            assert_eq!(result.as_ref().unwrap_err().code, "owner_authorization_revoked");
        }
        ENTERED.set(()).unwrap();
        return result;
    }
    let before = snapshot();

    let (done, finished) = mpsc::channel();
    let result = std::thread::scope(|scope| {
        let write = scope.spawn(|| {
            if matches!(case, Case::Settle) {
                assert!(queue
                    .set_delivery(
                        OTHER,
                        ID,
                        Some(&sending),
                        Some(InputDelivery::Accepted {
                            thread_id: writer.thread_id.clone(),
                            turn_id: Some("other-turn".into()),
                            accepted_at: Utc::now().to_rfc3339()
                        })
                    )
                    .unwrap());
            } else {
                assert_eq!(
                    queue.register_identity(OTHER, &writer.params).unwrap(),
                    ClientIdentityDecision::New
                );
            }
        });
        ready.recv_timeout(GUARD).unwrap();
        // A nested request under the same lane must not inherit a wait.
        // The baseline predates DeliveryWriterQueue, so compare the before
        // and after values rather than requiring that phase to exist.
        if matches!(case, Case::Long) {
            for field in 0..4 {
                let mut other = command.clone();
                match field {
                    0 => other.cutex_session_id = OTHER.into(),
                    1 => other.thread_id.push_str("-changed"),
                    2 => other.management_request_id.push_str("-changed"),
                    _ => other.params.client_user_message_id.push_str("-changed"),
                }
                let error = send_recorded(
                    queue,
                    &|_, _, _, _| panic!("mismatched command sent"),
                    &other,
                    "turn/start",
                    json!({}),
                    UserInputDisposition::Started,
                )
                .unwrap_err();
                if field == 0 {
                    // The contended writer grants no lease for any mismatch.
                    // A sender bound to this session cannot be deferred into
                    // another session's queue or held store.
                    assert_eq!(error.code, "owner_authorization_revoked");
                    assert!(!error.retryable && !error.outcome_unknown);
                } else {
                    assert_eq!(error.details["reason"], "admissionBusy");
                }
            }
            let after = snapshot();
            assert_eq!(
                before["phases"]["DeliveryWriterQueue"],
                after["phases"]["DeliveryWriterQueue"]
            );
            assert_eq!(
                after["reasons"]["DeliveryWriterBusy"].as_u64().unwrap(),
                before["reasons"]["DeliveryWriterBusy"].as_u64().unwrap() + 4
            );
        }
        let baseline = snapshot();
        let previous = baseline["phases"]["DeliveryReservation"]["started"]
            .as_u64()
            .unwrap();
        let unblock = scope.spawn(move || {
            // This is an isolated process. Only this input can start the
            // reservation phase. Never rely on a sleep to cause overlap.
            let start = Instant::now();
            while snapshot()["phases"]["DeliveryReservation"]["started"]
                .as_u64()
                .unwrap()
                == previous
            {
                assert!(start.elapsed() < GUARD, "reservation never ran");
                std::thread::yield_now();
            }
            match case {
                Case::Register | Case::Settle | Case::Unknown => {
                    std::thread::sleep(Duration::from_millis(1))
                }
                Case::Long => finished.recv_timeout(Duration::from_secs(1)).unwrap(),
                Case::Revoke { token, long: true } => {
                    assert!(client_tokens::ClientTokenStore::open_default()
                        .unwrap()
                        .revoke(token)
                        .unwrap());
                    finished.recv_timeout(Duration::from_secs(1)).unwrap();
                }
                Case::Pause | Case::Sqlite | Case::SessionBusy | Case::DrainRevoke { .. }
                | Case::Revoke { long: false, .. } => unreachable!(),
            }
            release.send(()).unwrap();
        });
        let start = Instant::now();
        let result = reserve();
        let elapsed = start.elapsed();
        let _ = done.send(());
        unblock.join().unwrap();
        write.join().unwrap();
        if matches!(case, Case::Long) {
            assert_eq!(queue.ingress_evidence(OTHER, ID).unwrap(), (false, None));
            assert!(owner_held::find(OTHER, ID).unwrap().is_none());
            assert_eq!(
                result.as_ref().unwrap_err().details["reason"],
                "admissionBusy"
            );
            assert!(elapsed < Duration::from_millis(200), "{elapsed:?}");
        }
        let after = snapshot();
        if matches!(case, Case::Long | Case::Revoke { long: true, .. }) {
            assert_eq!(
                after["phases"]["DeliveryTransaction"]["started"],
                baseline["phases"]["DeliveryTransaction"]["started"]
            );
            assert_eq!(
                after["reasons"]["DeliveryWriterBusy"].as_u64().unwrap(),
                baseline["reasons"]["DeliveryWriterBusy"].as_u64().unwrap() + 1
            );
        }
        eprintln!(
            "reservation and send {elapsed:?}, result={:?}, writer queue ns={}, transaction starts={}, local busy count={}",

            result
                .as_ref()
                .map(|r| r.disposition)
                .map_err(|e| &e.details["reason"]),
            after["phases"]["DeliveryWriterQueue"]["sumNs"],
            after["phases"]["DeliveryTransaction"]["started"],
            after["reasons"]["DeliveryWriterBusy"]
        );
        result
    });
    assert_eq!(
        matches!(
            queue.delivery(OTHER, ID).unwrap(),
            Some(InputDelivery::Accepted { .. })
        ),
        matches!(case, Case::Settle)
    );
    ENTERED.set(()).unwrap();
    result
}

fn dispatch(
    command: UserInputSubmitCommand,
) -> Result<UserInputSubmitExecution, UserInputExecutionError> {
    assert!(command.has_fresh_registration_proof());
    assert_eq!(
        ingress::find(&command.cutex_session_id, ID)
            .unwrap()
            .unwrap()["state"],
        "dispatching"
    );
    assert!(owner_held::allow_held());
    // Isolate the zero-wait session probe, after ingress authorization and
    // before route selection. No C-010 delivery or native send may start.
    let busy = matches!(CASE.get(), Some(Case::SessionBusy)).then(|| {
        use cutex::session::store::{cutex_sessions_path, session_database_path};
        let path = session_database_path(&cutex_sessions_path().unwrap());
        let db = rusqlite::Connection::open(path).unwrap();
        db.execute_batch("PRAGMA locking_mode=EXCLUSIVE; BEGIN EXCLUSIVE;").unwrap();
        db
    });
    let result = route_submit(
        &command,
        user_input_repository().unwrap(),
        None,
        true,
        &send,
        &no_flush,
    );
    if let Some(db) = busy {
        assert_eq!(result.as_ref().unwrap_err().code, HELD_SIGNAL);
        assert_eq!(snapshot()["reasons"]["SessionProbeBusy"], 1);
        db.execute_batch("ROLLBACK").unwrap();
        drop(db);
        ENTERED.set(()).unwrap();
    }
    match result {
        Err(error) if error.code == HELD_SIGNAL => crate::cli_app::owner_admission::hold(&command),
        result => result,
    }
}

fn run(mut case: Case) {
    let session = format!("cutex.{}", Uuid::new_v4());
    let thread = session.trim_start_matches("cutex.");
    let mut record = cutex::session::model::CutexSessionRecord::new(
        session.clone(),
        Some(thread.into()),
        current_host_name(),
        std::env::var("HOME").unwrap(),
        None,
    )
    .unwrap();
    record.registration_class = cutex::agent_bus::model::AgentRegistrationClass::LocalOnly;
    record.runtime_generation = 1;
    record.exposed_to_backend = false;
    let mut store = cutex::session::model::CutexSessionStore::default();
    store.sessions.insert(session.clone(), record);
    cutex::session::store::save_cutex_session_store(&store).unwrap();
    management_v2_repository()
        .unwrap()
        .materialize_recovery_reset(&[], true)
        .unwrap();
    let queue = user_input_repository().unwrap();
    // Warm the Ask store so a late pause commits one presence change.
    queue
        .ask_store()
        .with_state(|state| state.next_seq += 1)
        .unwrap();
    let mut context = super::super::control_load_tests::http_context();
    context.handle_user_input = dispatch;
    let params = json!({"clientUserMessageId":ID, "strategy":"auto","origin":{"kind":"other","clientId":"desktop"},
        "input":[{"type":"text","text":"owner","text_elements":[]}]});
    let owner_device = || {
        let tokens = client_tokens::ClientTokenStore::open_default().unwrap();
        let issued = tokens.issue("claim-test").unwrap();
        use cutex::management::users::{UserStore, OWNER};
        UserStore::beside(&tokens)
            .bind_token(&issued.token_id, Some(OWNER), "cli")
            .unwrap();
        let mut req = cutex::http::server::SimpleHttpRequest {
            method: "POST".into(),
            path: "/".into(),
            headers: [("authorization".into(), format!("Bearer {}", issued.token))].into(),
            body: vec![],
        };
        client_tokens::authenticate_management_request_from(&mut req, Some("fixture"), &tokens, None).unwrap()
            .unwrap()
    };
    if let Case::Revoke {
        token: token_id, ..
    }
    | Case::DrainRevoke { token: token_id } = &mut case
    {
        let device = owner_device();
        *token_id = device.token_id.clone();
        listeners::set_current_client_token(Some(device));
    }
    let receipt = ingress::accept(&session, thread, "claim", &params, Default::default()).unwrap();
    listeners::set_current_client_token(None);
    CASE.set(case).unwrap();
    if let Some(Case::DrainRevoke { token }) = CASE.get() {
        // Keep both background workers out of this session. This isolated
        // test process exits with them, after the synchronous route settles.
        let lane = cutex::management::v2::session_coordination::session_lane(&session).unwrap();
        let reservation = lane.reserve().unwrap();
        ingress::spawn(context).unwrap();
        let caller = owner_device();
        assert_ne!(caller.token_id, *token);
        listeners::set_current_client_token(Some(caller.clone()));
        assert!(ingress::drain_session(
            context,
            &session,
            Some(&reservation)
        ));
        assert_eq!(
            listeners::current_client_token().unwrap().token_id,
            caller.token_id
        );
        listeners::set_current_client_token(None);
    } else {
        assert!(ingress::pass(context).unwrap());
    }
    let row = ingress::find(&session, ID).unwrap().unwrap();
    assert!(
        ENTERED.get().is_some(),
        "fixture never reached reservation: {row}"
    );
    let held = owner_held::find(&session, ID).unwrap().is_some();
    let calls = || CALLS.load(Ordering::SeqCst);
    eprintln!("outcome={} held={held} calls={}", row["outcome"], calls());
    match CASE.get().unwrap() {
        Case::Register | Case::Settle => {
            assert_eq!(row["outcome"]["disposition"], "started", "{row}");
            assert!(!held);
            assert!(matches!(
                queue.delivery(&session, ID).unwrap(),
                Some(InputDelivery::Accepted { .. })
            ));
            let replay =
                ingress::accept(&session, thread, "retry", &params, Default::default()).unwrap();
            assert!(replay.duplicate);
            assert_eq!(replay.sequence, receipt.sequence);
            assert!(!ingress::pass(context).unwrap());
            assert_eq!(calls(), 1);
        }
        Case::SessionBusy => {
            use crate::cli_app::owner_admission::admit_one;
            assert_eq!(row["state"], ingress::HANDED_OFF);
            assert_eq!(row["outcome"], json!({"disposition":"held","heldBy":"hostBusy"}));
            assert!(held);
            assert_eq!(calls(), 0);
            assert!(queue.delivery(&session, ID).unwrap().is_none());

            // Use the real held worker and C-010 send path. The HTTP fixture
            // supplies a busy native turn and rejects duplicate native sends.
            let native = super::super::control_load_tests::http_context().handle_user_input;
            assert!(admit_one(&|command| {
                assert_eq!(command.params.client_user_message_id, ID);
                let result = native(command)?;
                assert_eq!(result.disposition, UserInputDisposition::Steered);
                CALLS.fetch_add(1, Ordering::SeqCst);
                Ok(result)
            }).unwrap());
            assert_eq!(calls(), 1);
            assert!(!owner_held::has_session(&session).unwrap());
            assert!(matches!(queue.delivery(&session, ID).unwrap(),
                Some(InputDelivery::Accepted { turn_id: Some(turn), .. }) if turn == "busy-turn"));
            let replay = ingress::accept(&session, thread, "retry", &params, Default::default()).unwrap();
            assert!(replay.duplicate);
            assert_eq!(replay.sequence, receipt.sequence);
            assert!(!ingress::pass(context).unwrap());
            assert!(!admit_one(&|_| panic!("already delivered")).unwrap());
            assert_eq!(calls(), 1);
        }
        Case::Long | Case::Sqlite => {
            assert_eq!(
                row["outcome"],
                json!({"disposition":"held","heldBy":"hostBusy"})
            );
            assert!(held);
            assert_eq!(calls(), 0);
            assert!(queue.delivery(&session, ID).unwrap().is_none());
        }
        Case::Unknown => {
            assert_eq!(row["state"], "uncertain", "{row}");
            assert_eq!(row["outcome"]["outcomeUnknown"], true);
            assert!(!held);
            assert!(matches!(
                queue.delivery(&session, ID).unwrap(),
                Some(InputDelivery::Unknown { .. })
            ));
            assert!(matches!(
                ingress::accept(&session, thread, "retry", &params, Default::default()),
                Err(ingress::AcceptError::OutcomeUnknown)
            ));
            assert!(!ingress::pass(context).unwrap());
            assert_eq!(calls(), 1);
        }
        Case::Pause | Case::Revoke { .. } | Case::DrainRevoke { .. } => {
            if matches!(CASE.get(), Some(Case::Pause)) {
                assert_eq!(row["outcome"]["disposition"], "queued", "{row}");
                let queued = queue.list(&session).unwrap().1;
                assert_eq!(queued.len(), 1);
                assert_eq!(queued[0].client_user_message_id, ID);
            } else {
                assert_eq!(
                    row["outcome"]["code"], "owner_authorization_revoked",
                    "{row}"
                );
                assert_eq!(row["state"], "failed");
                assert!(
                    !held,
                    "an unauthorised input must not escape to a held worker"
                );
                assert!(queue.list(&session).unwrap().1.is_empty());
            }
            assert_eq!(calls(), 0);
            assert!(queue.delivery(&session, ID).unwrap().is_none());
        }
    }
}

macro_rules! claim_test {
    ($name:ident, $case:expr) => {
        #[test]
        fn $name() {
            if !test_runs_in_private_home(concat!("ingress_claim::", stringify!($name))) {
                run($case);
            }
        }
    };
}
claim_test!(short_registration_does_not_hold_ingress, Case::Register);
claim_test!(short_settlement_does_not_hold_ingress, Case::Settle);
claim_test!(long_writer_still_defers, Case::Long);
claim_test!(sqlite_writer_still_defers, Case::Sqlite);
claim_test!(busy_session_probe_hands_off_and_recovers_once, Case::SessionBusy);
claim_test!(pause_during_reservation_vetoes_send, Case::Pause);
claim_test!(
    device_revocation_during_reservation_vetoes_send,
    Case::Revoke {
        token: String::new(),
        long: false
    }
);
claim_test!(
    device_revocation_before_timeout_must_not_escape_to_held,
    Case::Revoke {
        token: String::new(),
        long: true
    }
);
claim_test!(lost_reply_after_short_writer_does_not_replay, Case::Unknown);
claim_test!(
    synchronous_drain_rechecks_device_after_initial_authorization,
    Case::DrainRevoke {
        token: String::new()
    }
);

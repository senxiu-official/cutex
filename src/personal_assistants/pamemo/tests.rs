use rusqlite::{ErrorCode, TransactionBehavior};
use super::*;
use crate::agent_bus::model::AgentRegistrationClass;
use crate::agent_management::AgentManagementInvocation;
use crate::personal_assistants::{Config, Fault, Update};
use crate::profiles::lifecycle::tests::TestHome;
use crate::role_revision::CutexSessionId;
use crate::session::{
    model::CutexSessionRecord,
    store::{load_cutex_session_store, save_cutex_session_store},
};

fn error(result: Result<Value>, code: &str) {
    let error = result.unwrap_err();
    assert_eq!(error.downcast_ref::<Fault>().map(|fault| fault.0), Some(code), "{error:#}");
}

fn revision_conflict(result: Result<Value>, revision: u64) {
    let error = result.unwrap_err();
    let (status, body) = crate::personal_assistants::tools::error_response(&error);
    assert_eq!(status, 409);
    assert_eq!(body["error"]["code"], "pin_revision_conflict");
    assert_eq!(body["error"]["details"]["currentRevision"], revision);
    assert!(body["error"]["message"].as_str().unwrap().contains(&format!("revision {revision}")));
}

fn in_test_child(test: &str) -> bool {
    const CHILD: &str = "CUTEX_PAMEMO_TEST_CHILD";
    if crate::config::env::var_os(CHILD).is_some() {
        return true;
    }
    let test = format!("personal_assistants::pamemo::tests::{test}");
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", &test, "--test-threads=1"])
        .env_remove(crate::config::env::current_name(CHILD).as_ref())
        .env(CHILD, "1")
        .output().unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success() && stdout.contains("1 passed"), "{stdout}
{}", String::from_utf8_lossy(&output.stderr));
    false
}

struct Fixture {
    _home: TestHome,
    store: Store,
    caller: VerifiedCaller,
}

impl Fixture {
    fn new() -> Self {
        let home = TestHome::new();
        let store = Store::open_default().unwrap();
        let assistant = store.begin("owner", "create", Config {
            name: "Memo assistant".into(),
            profile: "fixture".into(),
            home_instance_id: crate::management::instance::instance_id(),
            project_ids: Default::default(),
        }, |_| Ok(())).unwrap();
        let session = CutexSessionId::new(format!("cutex.{}", uuid::Uuid::new_v4())).unwrap();
        store.bind(&assistant.id, session.as_str()).unwrap();
        let mut record = CutexSessionRecord::new(
            session.as_str().into(), Some("memo-thread".into()),
            crate::platform::host::current_host_name(), ".".into(), None,
        ).unwrap();
        record.creation_action = Some(format!("human-agent:personal-assistant-{}", assistant.id));
        record.runtime_generation = 3;
        record.current_runtime_agent_id = Some("memo-runtime".into());
        record.agent_enabled = true;
        record.registration_class = AgentRegistrationClass::Persistent;
        let mut sessions = load_cutex_session_store().unwrap();
        sessions.sessions.insert(session.as_str().into(), record);
        save_cutex_session_store(&sessions).unwrap();
        let caller = VerifiedCaller::verify(AgentManagementInvocation {
            caller_cutex_session: session,
            caller_runtime_agent_id: "memo-runtime".into(),
        }, 3, "memo-thread").unwrap();
        Self { _home: home, store, caller }
    }

    fn call(&self, args: Value) -> Result<Value> {
        call(&self.store, &self.caller, NAME, &args)
    }

    fn configure(&self, action: &str, update: Update) {
        let id = self.caller.assistant_id();
        let row = self.store.get(id).unwrap();
        self.store.configure("owner", id, action, row.revision, &update, |_| Ok(())).unwrap();
    }

    fn grant(&self, action: &str, read: bool, write: bool) {
        self.configure(action, Update::Parity { parity: parity::Settings {
            memo_read: read,
            memo_write: write,
            ..Default::default()
        } });
    }
}

#[test]
fn pamemo_lifecycle_requires_current_capability_and_exact_revision() {
    if !in_test_child("pamemo_lifecycle_requires_current_capability_and_exact_revision") {
        return;
    }
    let fixture = Fixture::new();
    let create = json!({"op":"create","actionId":"new","memo":{"kind":"note","title":"A memo"}});
    assert_eq!(fixture.call(json!({"op":"list"})).unwrap()["pins"], json!([]));
    error(fixture.call(create.clone()), "assistant_capability_disabled");
    fixture.grant("grant-write", false, true);
    error(fixture.call(json!({"op":"list"})), "assistant_capability_disabled");
    let created = fixture.call(create.clone()).unwrap();
    assert_eq!(created["revision"], 1);
    assert_eq!(fixture.call(create.clone()).unwrap(), created);
    let mut different = create.clone();
    different["memo"]["title"] = json!("Different note");
    error(fixture.call(different), "idempotency_conflict");
    let pin_id = &created["pinId"];
    error(fixture.call(json!({"op":"read","pinId":pin_id})), "assistant_capability_disabled");

    fixture.grant("grant-read", true, true);
    let original = fixture.call(json!({"op":"read","pinId":pin_id})).unwrap();
    assert_eq!(original["pin"]["author"], "agent");
    assert_eq!(original["pin"]["agentId"], fixture.caller.session_id().as_str());
    assert_eq!(original["pin"]["agentName"], "Memo assistant");
    let update = json!({"op":"update","actionId":"update","pinId":pin_id,"expectedRevision":1,
        "memo":{"title":"Edited memo","links":[]}});
    let edited = fixture.call(update.clone()).unwrap();
    assert_eq!(edited["revision"], 2);
    assert_eq!(fixture.call(update).unwrap(), edited);
    assert_eq!(fixture.call(json!({"op":"read","pinId":pin_id})).unwrap()["pin"]["title"], "Edited memo");
    revision_conflict(fixture.call(json!({"op":"resolve","pinId":pin_id,"expectedRevision":1,
        "actionId":"stale","state":"done"})), 2);
    let resolve = json!({"op":"resolve","pinId":pin_id,"expectedRevision":2,"actionId":"done","state":"done"});
    let closed = fixture.call(resolve.clone()).unwrap();
    assert_eq!(closed["resolvedBy"], "personalAssistant");
    assert_eq!(closed["revision"], 3);
    assert_eq!(fixture.call(json!({"op":"list"})).unwrap()["pins"], json!([]));
    let resolved = fixture.call(json!({"op":"list","state":"all"})).unwrap();
    assert_eq!(resolved["pins"][0]["pinId"], closed["pinId"]);
    assert_eq!(resolved["pins"][0]["revision"], closed["revision"]);

    fixture.grant("revoke-write", true, false);
    error(fixture.call(resolve), "assistant_capability_disabled");
    error(fixture.call(json!({"op":"read","pinId":"pin-not-found"})), "pin_not_found");

    let mut sessions = load_cutex_session_store().unwrap();
    sessions.sessions.get_mut(fixture.caller.session_id().as_str()).unwrap().runtime_generation += 1;
    save_cutex_session_store(&sessions).unwrap();
    error(fixture.call(json!({"op":"list"})), "current_agent_required");
}

#[test]
fn pamemo_pins_contention_releases_pa_writer_and_rechecks_revocation() {
    if !in_test_child("pamemo_pins_contention_releases_pa_writer_and_rechecks_revocation") {
        return;
    }
    let fixture = Fixture::new();
    fixture.grant("enable-memos", true, true);
    let pins = OwnerPinsStore::open_default().unwrap();
    let mut prepared = pins.memo_write_connection().unwrap();
    let mut competitor = pins.memo_write_connection().unwrap();
    let mut held = Some(competitor.test_connection().transaction_with_behavior(TransactionBehavior::Immediate).unwrap());

    let mut waits = 0;
    let result = with_prepared_write(
        &fixture.store,
        &fixture.caller,
        &mut prepared,
        |connection, timeout| {
            waits += 1;
            let configured: i64 = connection.test_connection().pragma_query_value(None, "busy_timeout", |row| row.get(0))?;
            assert_eq!(configured, 0);
            assert!(!timeout.is_zero() && timeout <= WRITE_BUSY_TIMEOUT);

            // The pins writer is still held. A different PA connection can
            // already acquire its writer and the owner can revoke the grant.
            let mut probe = fixture.store.connection().unwrap();
            probe.busy_timeout(Duration::ZERO)?;
            probe.transaction_with_behavior(TransactionBehavior::Immediate)?.rollback()?;
            fixture.grant("revoke-memos", true, false);
            held.take().expect("competing pins writer").rollback()?;
            connection.wait(timeout)
        },
        |_, _| panic!("memo mutation ran after revocation"),
    );
    error(result, "assistant_capability_disabled");
    assert_eq!(waits, 1);
    assert_eq!(pins.owner_list(false, None, 1).unwrap().open_count, 0);
}

#[test]
fn pamemo_pins_retry_holds_pa_grant_through_memo_and_receipt_commit() {
    if !in_test_child("pamemo_pins_retry_holds_pa_grant_through_memo_and_receipt_commit") {
        return;
    }
    let fixture = Fixture::new();
    fixture.grant("enable-memos", true, true);
    let pins = OwnerPinsStore::open_default().unwrap();
    let mut prepared = pins.memo_write_connection().unwrap();
    let mut competitor = pins.memo_write_connection().unwrap();
    let mut held = Some(competitor.test_connection().transaction_with_behavior(TransactionBehavior::Immediate).unwrap());
    let memo = json!({"kind":"note","title":"Retried memo"});
    let args = json!({"op":"create","actionId":"retry","memo":memo});
    let action = receipt_action("retry");
    let digest = crate::approvals::request_digest(&json!([NAME,args]));
    let request = checked_memo(memo.as_object().unwrap().clone()).unwrap();

    let (receipt, pin) = with_prepared_write(
        &fixture.store,
        &fixture.caller,
        &mut prepared,
        |connection, timeout| {
            held.take().expect("competing pins writer").rollback()?;
            connection.wait(timeout)?;
            let configured: i64 = connection.test_connection().pragma_query_value(None, "busy_timeout", |row| row.get(0))?;
            assert_eq!(configured, 0, "the retry must remain nonblocking under the grant");
            Ok(())
        },
        |tx, agent| {
            let mut probe = fixture.store.connection().unwrap();
            probe.busy_timeout(Duration::ZERO)?;
            assert!(matches!(
                probe.transaction_with_behavior(TransactionBehavior::Immediate),
                Err(error) if error.sqlite_error_code() == Some(ErrorCode::DatabaseBusy)
            ));
            OwnerPinsStore::pa_create(tx, agent, request, &action, &digest, Utc::now())
        },
    ).unwrap();

    assert_eq!(receipt["pinId"], pin.unwrap().pin_id);
    assert_eq!(fixture.call(args).unwrap(), receipt);
    assert_eq!(pins.owner_list(false, None, 1).unwrap().open_count, 1);
}

#[test]
fn pamemo_update_preserves_owner_note_even_when_assigned_to_caller() {
    if !in_test_child("pamemo_update_preserves_owner_note_even_when_assigned_to_caller") {
        return;
    }
    let fixture = Fixture::new();
    fixture.grant("grant-write", true, true);
    let pins = OwnerPinsStore::open_default().unwrap();
    let actor = fixture.caller.session_id().as_str();
    let original = pins.owner_create_note("owner-note", "Original title", Some("Original detail"),
        Some(actor), Utc::now()).unwrap();
    let update = json!({"op":"update","actionId":"owner-note-edit","pinId":original.pin_id,
        "expectedRevision":original.revision,"memo":{"title":"Revised title","detail":"Revised detail",
        "links":[{"target":"cutex:artifact/fixture"}]}});
    let refusal = fixture.call(update).unwrap_err();
    let (status, body) = crate::personal_assistants::tools::error_response(&refusal);
    assert_eq!(status, 403);
    assert_eq!(body["error"]["code"], "owner_note_immutable");

    let (notes, _) = pins.owner_notes_for_agent(actor, "", 5).unwrap();
    assert_eq!(notes, vec![original]);
}

#[test]
fn pamemo_delegated_answer_stays_attributed_and_out_of_owner_delivery() {
    if !in_test_child("pamemo_delegated_answer_stays_attributed_and_out_of_owner_delivery") {
        return;
    }
    let fixture = Fixture::new();
    fixture.grant("grant-write", true, true);
    let pins = OwnerPinsStore::open_default().unwrap();
    let author = AgentCaller {
        agent_id: format!("cutex.{}", uuid::Uuid::new_v4()),
        agent_name: Some("Question author".into()),
        turn_id: None,
    };
    let request = owner_pins::tool::request(json!({"kind":"decide","title":"Choose a window",
        "options":[{"label":"Morning"},{"label":"Afternoon"}],"allowCustom":false})).unwrap();
    let (_, pin) = pins.agent_write(&author, request, "create", "fixture", Utc::now()).unwrap();
    let pin = pin.unwrap();
    let id = &pin.pin_id;

    error(fixture.call(json!({"op":"update","actionId":"extra-identity","pinId":id,"expectedRevision":1,
        "memo":{"title":"Edited window","agentId":"owner"}})), "invalid_arguments");
    error(fixture.call(json!({"op":"update","actionId":"edit","pinId":id,"expectedRevision":1,
        "memo":{"title":"Edited window","options":[{"label":"Saturday"},{"label":"Sunday"}]}})), "pin_not_owned");
    assert_eq!(pins.read_memo(id).unwrap(), pin);
    fixture.grant("write-only", false, true);
    // A write-only PA supplying a stale revision cannot use update to learn
    // the current revision of a memo authored by another agent.
    let stale = fixture.call(json!({"op":"update","actionId":"stale-edit","pinId":id,"expectedRevision":2,
        "memo":{"title":"Edited window"}})).unwrap_err();
    let (status, body) = crate::personal_assistants::tools::error_response(&stale);
    assert_eq!(status, 403);
    assert_eq!(body["error"]["code"], "pin_not_owned");
    assert!(body["error"].get("details").is_none());

    error(fixture.call(json!({"op":"answer","actionId":"fake-identity","pinId":id,"expectedRevision":1,
        "optionIndex":0,"actor":"owner"})), "invalid_arguments");
    error(fixture.call(json!({"op":"answer","actionId":"extra-fields","pinId":id,"expectedRevision":1,
        "optionIndex":0,"text":"Both"})), "invalid_arguments");
    error(fixture.call(json!({"op":"answer","actionId":"custom","pinId":id,"expectedRevision":1,
        "text":"Another time"})), "pin_custom_answer_disabled");

    revision_conflict(fixture.call(json!({"op":"answer","actionId":"stale-answer","pinId":id,
        "expectedRevision":2,"optionIndex":0})), 1);

    let answer = json!({"op":"answer","actionId":"answer","pinId":id,"expectedRevision":1,"optionIndex":0,
        "note":"Scheduling preference"});
    let receipt = fixture.call(answer.clone()).unwrap();
    let assistant = fixture.caller.session_id().as_str();
    assert_eq!(receipt["answeredBy"], "personalAssistant");
    assert_eq!(receipt["answeredBySessionId"], assistant);
    assert_eq!(receipt["resolvedBy"], "personalAssistant");
    assert_eq!(receipt["delivery"], "memoOnly");
    assert_eq!(fixture.call(answer).unwrap(), receipt);
    assert!(pins.pending_replies(Utc::now()).unwrap().is_empty());

    let restarted = OwnerPinsStore::open_default().unwrap();
    let own_view = owner_pins::tool::handle_with(&restarted, &author, true, "owner_pins",
        json!({"state":"all"}), "list", Utc::now());
    assert_eq!(own_view["pins"][0]["answeredBy"], "personalAssistant");
    assert_eq!(own_view["pins"][0]["answeredBySessionId"], assistant);
    assert_eq!(own_view["pins"][0]["answer"]["label"], "Morning");

    fixture.grant("read-and-write", true, true);
    let memo_view = fixture.call(json!({"op":"read","pinId":id})).unwrap();
    assert_eq!(memo_view["pin"]["answeredBy"], "personalAssistant");
    assert_eq!(memo_view["pin"]["answeredBySessionId"], assistant);

    let owner_answer = || AnswerInput::Option { index: 0, note: Some("Scheduling preference".into()) };
    assert!(matches!(restarted.owner_answer(id, 1, owner_answer(), Utc::now()), Err(PinError::AnswerConflict)));
    let (reopened, revoked) = restarted.set_state_for_client(id, State::Open, Some(2), Utc::now(), false).unwrap();
    assert_eq!(reopened.revision, 3);
    assert!(revoked.is_none());
    let answered = restarted.owner_answer(id, 3, owner_answer(), Utc::now()).unwrap();
    assert_eq!(answered.resolved_by.as_deref(), Some("owner"));
    let decision = answered.decision.unwrap();
    assert_eq!(decision.answered_by, Some(AnswerActor::Owner));
    assert_eq!(decision.answered_by_session_id, None);
    assert_eq!(restarted.pending_replies(Utc::now()).unwrap().len(), 1);
}

fn approve_delete(pending: &Value) -> crate::approvals::ApprovalRecord {
    let approvals = crate::approvals::ApprovalStore::open_default().unwrap();
    let id = pending["approval_id"].as_str().unwrap();
    let _owner = crate::management::users::authenticated_owner_request(true);
    approvals.decide_as(id, true, None, Some(crate::approvals::ApprovalDecider {
        by: "owner".into(),
        connection: None,
        peer: None,
        client: Default::default(),
    }), Utc::now()).unwrap()
}

#[test]
fn pamemo_delete_checks_revision_and_waits_for_owner_card() {
    if !in_test_child("pamemo_delete_checks_revision_and_waits_for_owner_card") {
        return;
    }
    let fixture = Fixture::new();
    fixture.grant("grant-write", true, true);
    let created = fixture.call(json!({"op":"create","actionId":"create-for-delete",
        "memo":{"kind":"note","title":"Memo awaiting approval","detail":"Private memo body"}})).unwrap();
    let pin_id = &created["pinId"];
    let delete = json!({"op":"delete","pinId":pin_id,"expectedRevision":1,"actionId":"delete-memo"});
    let mut stale = delete.clone();
    stale["expectedRevision"] = json!(2);
    revision_conflict(fixture.call(stale), 1);
    let mut claimed = delete.clone();
    claimed["approvalId"] = json!("claimed approval");
    error(fixture.call(claimed), "invalid_arguments");
    let awaiting = fixture.call(delete.clone()).unwrap();
    assert_eq!(awaiting["code"], "approval_required");
    assert!(awaiting["approval_id"].as_str().is_some_and(|id| !id.is_empty()));
    assert_eq!(fixture.call(json!({"op":"read","pinId":pin_id})).unwrap()["pin"]["revision"], 1);
    let retried = fixture.call(delete.clone()).unwrap();
    assert_eq!(retried["approval_id"], awaiting["approval_id"]);
    let approved = approve_delete(&awaiting);
    assert_eq!(approved.details["targetTitle"], "Memo awaiting approval");
    assert!(!approved.details.to_string().contains("Private memo body"));
    assert!(!awaiting.to_string().contains("Memo awaiting approval"));
    fixture.grant("revoke", true, false);
    error(fixture.call(delete.clone()), "assistant_capability_disabled");
    assert_eq!(fixture.call(json!({"op":"read","pinId":pin_id})).unwrap()["pin"]["revision"], 1);

    fixture.grant("enable-again", true, true);
    let receipt = fixture.call(delete.clone()).unwrap();
    assert_eq!(receipt["deleted"], true);
    assert_eq!(fixture.call(delete.clone()).unwrap(), receipt);
    fixture.grant("revoke-again", true, false);
    error(fixture.call(delete), "assistant_capability_disabled");
}

#[test]
fn pamemo_owner_approved_deletes_are_outside_the_write_limit() {
    if !in_test_child("pamemo_owner_approved_deletes_are_outside_the_write_limit") {
        return;
    }
    let fixture = Fixture::new();
    fixture.grant("grant-write", true, true);
    let pins = OwnerPinsStore::open_default().unwrap();
    let delete_args = |action: &str| {
        let pin = pins.owner_create_note(action, action, None, None, Utc::now()).unwrap();
        let args = json!({"op":"delete","actionId":action,"pinId":pin.pin_id,"expectedRevision":pin.revision});
        let pending = fixture.call(args.clone()).unwrap();
        assert_eq!(pending["code"], "approval_required");
        approve_delete(&pending);
        args
    };
    let first_delete = delete_args("first-approved");
    let second_delete = delete_args("second-approved");

    let counted_pin = fixture.call(json!({"op":"create","actionId":"counted-memo",
        "memo":{"kind":"note","title":"Count ordinary writes"}})).unwrap();
    let limit = owner_pins::MAX_WRITES_PER_HOUR as u64;
    let update = |revision: u64| fixture.call(json!({
        "op":"update", "actionId":format!("delete-looking-{revision}"),
        "pinId":counted_pin["pinId"], "expectedRevision":revision,
        "memo":{"title":format!("Counted write {revision}")},
    }));
    for revision in 1..(limit - 1) {
        update(revision).unwrap();
    }
    assert_eq!(fixture.call(first_delete).unwrap()["deleted"], true);
    update(limit - 1).unwrap();

    error(update(limit), "rate_limited");
    let deleted = fixture.call(second_delete.clone()).unwrap();
    assert_eq!(deleted["deleted"], true);
    assert_eq!(fixture.call(second_delete).unwrap(), deleted);
    error(update(limit), "rate_limited");
}

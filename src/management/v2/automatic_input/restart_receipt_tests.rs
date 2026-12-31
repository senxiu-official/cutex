//! r360: ordered delegation results across a Claude runtime restart (EVA
//! 12-29, Director session). Generation 7 put a result into turn
//! `turn-69b8` and the adapter persisted its receipt; Management exited
//! before confirming it and the same thread came back as generation 8.
//! Except the lock-wait test, only APIs that predate the fix are used, so
//! these tests also show the old behaviour (the result stays `accepted`
//! forever).

use super::*;
use crate::app_server::external_input::{Delivery, Message, Receipt, Source, SourceKind};
use crate::asks::model::DeliveryState as ResultState;
use crate::asks::store::tests::{new_ask, REQUESTER, TARGET};
use crate::management::v2::agent_bus_state::AgentBusQueuedMessage;
use crate::management::v2::input_ledger::{self, InputState};
use serde_json::json;

const OLD: u64 = 7;
const NEW: u64 = 8;
const THREAD: &str = "thread";
const TURN: &str = "turn-69b8";
/// A turn the owner rewound after the old generation used it.
const REWOUND: &str = "turn-rewound";
const NATIVE: &str = "cutex-ordered-result-restart";

struct Fixture {
    store: AskStore,
    bus: AgentBusMessageRepository,
    queue: AutomaticInputQueue,
    delivery: String,
    submission: crate::asks::scheduler::Submission,
    envelope: Envelope,
    receipt: Receipt,
    /// Passive Agent Bus notes that rode the same batch.
    notes: Vec<Envelope>,
    adapter: std::path::PathBuf,
}

impl Fixture {
    fn new() -> Self {
        Self::with_notes(&[])
    }

    /// One delegation result (the trigger) and `notes` as passive Bus members.
    fn with_notes(notes: &[&str]) -> Self {
        let root = crate::config::paths::runtime_dir().unwrap();
        let management = root.join("management-v2");
        let state_dir = root.join("claude-state");
        std::fs::create_dir_all(&state_dir).unwrap();
        bind_session(&root, &state_dir, NEW);
        input_ledger::set_enabled_override(Some(true));
        let store = AskStore::at_runtime(&root);
        let bus = AgentBusMessageRepository::open(&management).unwrap();
        let queue = AutomaticInputQueue::at_management_root(&management);
        let now = Utc::now();
        let delivery = store.with_state(|state| {
            let (ask, _) = state.create_ask(new_ask("restart-receipt", "work"), now).unwrap();
            delivery::record_answer_delivery(state, &ask, "answer", now).unwrap()
        }).unwrap();
        let text = "## Answer\n\nthe delegation result".to_string();
        let view = json!({"schema":"cutex.delegation-results.v1","data":{"items":[]}});
        let artifact_id = store.put_artifact(text.as_bytes(), "text/plain; charset=utf-8", &[], None, now).unwrap();
        let submission = crate::asks::scheduler::Submission {
            delegation_source_v1: true, message_id: NATIVE.into(), source_agent: None, event_type: "ANSWER",
            text, asks: Vec::new(), attempt: None, view: Some(view.clone()),
        };
        let envelope = submission.envelope(&old_binding(), true).unwrap();
        let prepared = PreparedResult {
            delegation_source_v1: true, source: store.shared().unwrap().deliveries[&delivery].clone(),
            native_message_id: NATIVE.into(), artifact_id, view,
        };
        let notes: Vec<Envelope> = notes.iter().map(|id| note_envelope(id)).collect();
        let mut members = vec![Member { envelope: envelope.clone(), origin: Origin::Result(prepared.clone()) }];
        members.extend(notes.iter().map(|note| Member {
            envelope: note.clone(),
            origin: Origin::Bus { canonical_digest: queue_note(&bus, &note.message.id, now) },
        }));
        let plan = Publication {
            id: format!("{BATCH_ID_PREFIX}restart-fixture"), session: REQUESTER.into(), window_id: 0,
            members, trigger: Some(NATIVE.into()), notes_at_start: false, rides_start: false, result_budget: None,
        };
        queue.stage(&plan).unwrap();
        super::super::reserve_results(&store, REQUESTER, &plan.id, &[prepared], now).unwrap().unwrap();
        let bus_members: Vec<_> = plan.members.iter().filter_map(|member| match &member.origin {
            Origin::Bus { canonical_digest } => Some((canonical_digest.as_str(), &member.envelope)),
            Origin::Result(_) => None,
        }).collect();
        assert!(bus_members.is_empty() || bus.reserve_automatic(REQUESTER, &plan.id, &bus_members).unwrap());
        assert!(queue.change_phase(&plan, PLANNED, SENDING).unwrap());
        // The frozen event is the one cutex would rebuild for recovery.
        let snapshot = store.shared().unwrap();
        let event = &snapshot.events[snapshot.deliveries[&delivery].event_id.as_ref().unwrap()];
        let rebuilt = crate::asks::returns::event_submission(&snapshot, event, submission.text.clone());
        assert_eq!((rebuilt.source(), rebuilt.event_type), (submission.source(), submission.event_type));
        // Generation 7 showed it in the turn: the ledger reads `accepted`.
        let ledger = input_ledger::default_ledger().unwrap();
        for job in crate::asks::ledger::shown_jobs(&snapshot, REQUESTER, NATIVE, TURN) {
            crate::asks::ledger::apply_job(ledger, &job);
        }
        let receipt = receipt_for(&envelope, TURN, 1);
        // The adapter's existing schema; generation 7 finished the turn. The
        // result is an inbox input, a passive note an inbox note.
        let adapter = state_dir.join("state.sqlite3");
        let db = rusqlite::Connection::open(&adapter).unwrap();
        db.execute_batch("CREATE TABLE external_inputs(thread_id TEXT NOT NULL, message_id TEXT NOT NULL,
                envelope TEXT NOT NULL, receipt TEXT, last_status TEXT, PRIMARY KEY(thread_id,message_id));
            CREATE TABLE turns(id TEXT PRIMARY KEY, thread_id TEXT, state TEXT, reverted INTEGER DEFAULT 0);
            CREATE TABLE inputs(thread_id TEXT NOT NULL, message_id TEXT NOT NULL, turn_id TEXT, state TEXT NOT NULL,
                UNIQUE(thread_id,message_id));
            CREATE TABLE notes(thread_id TEXT NOT NULL, message_id TEXT NOT NULL, turn_id TEXT, state TEXT NOT NULL,
                UNIQUE(thread_id,message_id));").unwrap();
        db.execute("INSERT INTO turns(id,thread_id,state) VALUES(?1,?2,'completed')", [TURN, THREAD]).unwrap();
        db.execute("INSERT INTO turns(id,thread_id,state,reverted) VALUES(?1,?2,'completed',1)", [REWOUND, THREAD]).unwrap();
        db.execute("INSERT INTO inputs(thread_id,message_id,turn_id,state) VALUES(?1,?2,?3,'completed')", [THREAD, NATIVE, TURN]).unwrap();
        for stored in std::iter::once(&envelope).chain(&notes) {
            db.execute("INSERT INTO external_inputs(thread_id,message_id,envelope) VALUES(?1,?2,?3)",
                [THREAD, &stored.message.id, &serde_json::to_string(stored).unwrap()]).unwrap();
        }
        for note in &notes {
            db.execute("INSERT INTO notes(thread_id,message_id,turn_id,state) VALUES(?1,?2,?3,'injected')",
                [THREAD, &note.message.id, TURN]).unwrap();
        }
        let fixture = Self { store, bus, queue, delivery, submission, envelope, receipt, notes, adapter };
        assert_eq!(fixture.input(), InputState::Accepted);
        fixture
    }

    fn sql(&self, sql: &str, values: &[&str]) {
        rusqlite::Connection::open(&self.adapter).unwrap().execute(sql, rusqlite::params_from_iter(values)).unwrap();
    }

    fn persist_receipt(&self) {
        self.persist(NATIVE, &self.receipt);
    }

    fn persist(&self, message: &str, receipt: &Receipt) {
        self.sql("UPDATE external_inputs SET receipt=?1 WHERE message_id=?2",
            &[&serde_json::to_string(receipt).unwrap(), message]);
    }

    fn note(&self, id: &str) -> &Envelope {
        self.notes.iter().find(|note| note.message.id == id).unwrap()
    }

    fn input(&self) -> InputState {
        assert!(crate::asks::ledger::flush(std::time::Duration::from_secs(5)));
        input_ledger::default_ledger().unwrap().get(REQUESTER, &[self.delivery.clone()]).unwrap().records.remove(0).state
    }

    fn result(&self) -> crate::asks::model::DeliveryRecord {
        self.store.shared().unwrap().deliveries[&self.delivery].clone()
    }

    fn delivered(&self, note: &str) -> bool {
        self.bus.snapshot_by_message_id(note).unwrap().unwrap().state == "delivered"
    }

    /// Generation 8 is online in the same thread: retire generation 7's batch.
    fn restart(&self, now: DateTime<Utc>) {
        AutomaticInputQueue::for_binding_recovery(&self.bus, REQUESTER).unwrap().unwrap()
            .retire_replaced_bindings(&self.store, &self.bus, REQUESTER, THREAD, NEW, now).unwrap();
        assert!(self.queue.staged(REQUESTER).unwrap().is_none(), "the old batch is retired");
    }
}

fn old_binding() -> crate::launch::stock::ExternalInputBinding {
    crate::launch::stock::ExternalInputBinding {
        version: 1, owner_id: REQUESTER.into(), thread_id: THREAD.into(), runtime_generation: OLD,
        canonical_byte_limit: Default::default(),
    }
}

fn receipt_for(envelope: &Envelope, turn: &str, ordinal: u64) -> Receipt {
    let mut receipt = Receipt {
        schema: "codex.external-input-receipt.v1".into(), receipt_id: String::new(),
        owner_id: envelope.owner_id.clone(), thread_id: envelope.thread_id.clone(),
        message_id: envelope.message.id.clone(), semantic_sha256: envelope.semantic_sha256.clone(),
        response_item_id: envelope.message.id.clone(), turn_id: turn.into(), ordinal: ordinal as _,
    };
    receipt.receipt_id = receipt.digest_id();
    receipt
}

fn note_envelope(id: &str) -> Envelope {
    with_text(id, &format!("text of {id}"))
}

/// A passive note envelope of generation 7, sealed with its own digest.
fn with_text(id: &str, text: &str) -> Envelope {
    let mut envelope = Envelope {
        version: 1, owner_id: REQUESTER.into(), thread_id: THREAD.into(), runtime_generation: OLD,
        message: Message {
            images: vec![], id: id.into(), source: Source { kind: SourceKind::Agent, id: TARGET.into() },
            event_type: "message".into(), delivery: Delivery::Passive, text: text.into(),
        },
        view: None, semantic_sha256: String::new(),
    };
    envelope.semantic_sha256 = envelope.digest();
    envelope
}

fn queue_note(bus: &AgentBusMessageRepository, id: &str, now: DateTime<Utc>) -> String {
    let digest = "a".repeat(64);
    bus.record_queued_isolated(AgentBusQueuedMessage {
        owner_cutex_session_id: REQUESTER.into(), message_id: id.into(),
        from_cutex_session_id: Some(TARGET.into()), to_cutex_session_id: REQUESTER.into(),
        from_runtime_agent_id: None, to_runtime_agent_id: None, delivery_mode: "passive".into(),
        content: format!("text of {id}"), queued_at: now, semantic_sha256: digest.clone(),
        canonical_envelope: serde_json::from_value(json!({
            "id":id,"from":TARGET,"to":REQUESTER,"fromCutexSessionId":TARGET,"toCutexSessionId":REQUESTER,
            "triggerTurn":false,"createdAtEpochSecs":1,"senderKind":"agent","deliveryMode":"passive",
            "content":format!("text of {id}")
        })).unwrap(),
    }).unwrap();
    digest
}

fn bind_session(root: &std::path::Path, state_dir: &std::path::Path, generation: u64) {
    let mut record = crate::session::model::CutexSessionRecord::new(
        REQUESTER.into(), None, crate::platform::host::current_host_name(), root.display().to_string(), None,
    ).unwrap();
    record.runtime_generation = generation;
    record.claude_session = Some(serde_json::from_value(json!({
        "deployment": {"python":root,"adapter_source":root,"claude_cli":root,"claude_home":root,"tui_binary":root},
        "thread_id":THREAD,"state_dir":state_dir,"model":"fixture"
    })).unwrap());
    crate::session::store::with_locked_session_rows(&crate::session::store::cutex_sessions_path().unwrap(), |rows| {
        rows.insert_session(REQUESTER, record);
        rows.commit()?;
        Ok(())
    }).unwrap();
}

/// The incident order: receipt on disk, Management gone before its ACK, the
/// replacement generation retires the batch. It must read the receipt first.
#[test]
fn restart_confirms_the_old_generation_receipt_before_retiring_its_batch() {
    const NAME: &str = "management::v2::automatic_input::manifest::restart_receipt_tests::restart_confirms_the_old_generation_receipt_before_retiring_its_batch";
    if crate::test_support::test_runs_in_private_home(NAME) { return; }
    let f = Fixture::new();
    f.persist_receipt();
    f.restart(Utc::now());
    let result = f.result();
    assert_eq!(result.state, ResultState::Acknowledged, "the persisted receipt confirms the result: {result:?}");
    let state = f.store.shared().unwrap();
    let event = &state.events[result.event_id.as_ref().unwrap()];
    assert_eq!((event.turn_id.as_deref(), event.held_runtime_generation), (Some(TURN), None));
    assert!(state.leases.get(REQUESTER).is_none() && state.next_step_leases.get(REQUESTER).is_none());
    assert_eq!(f.input(), InputState::InContext);
}

/// A batch of one result and several Bus notes where only some members have
/// evidence the adapter itself would report: each member settles on its own
/// receipt, and every other member stays held for the new generation.
#[test]
fn restart_settles_only_the_members_with_valid_durable_receipts() {
    const NAME: &str = "management::v2::automatic_input::manifest::restart_receipt_tests::restart_settles_only_the_members_with_valid_durable_receipts";
    if crate::test_support::test_runs_in_private_home(NAME) { return; }
    let f = Fixture::with_notes(&["note-ok", "note-missing", "note-rewound", "note-other-text", "note-inbox-reverted", "note-inherited"]);
    f.persist_receipt();
    f.persist("note-ok", &receipt_for(f.note("note-ok"), TURN, 2));
    // Its receipt turn was rewound.
    f.persist("note-rewound", &receipt_for(f.note("note-rewound"), REWOUND, 1));
    // The adapter holds another note under the same id: its own envelope and
    // receipt are consistent, only the text differs from what cutex sent.
    let other = with_text("note-other-text", "text the owner never sent");
    assert!(other.validate().is_ok());
    f.sql("UPDATE external_inputs SET envelope=?1 WHERE message_id=?2",
        &[&serde_json::to_string(&other).unwrap(), "note-other-text"]);
    f.persist("note-other-text", &receipt_for(&other, TURN, 3));
    // The receipt turn stands, but the adapter's inbox row says the note is
    // no longer in the selected context, so its `_status` returns no receipt.
    for (note, state, ordinal) in [("note-inbox-reverted", "reverted", 4), ("note-inherited", "inherited", 5)] {
        f.persist(note, &receipt_for(f.note(note), TURN, ordinal));
        f.sql("UPDATE notes SET state=?1 WHERE message_id=?2", &[state, note]);
    }
    f.restart(Utc::now());

    let result = f.result();
    assert_eq!(result.state, ResultState::Acknowledged, "{result:?}");
    assert_eq!(f.input(), InputState::InContext);
    assert!(f.delivered("note-ok"), "a Bus note settles on its old-generation receipt");
    for note in ["note-missing", "note-rewound", "note-other-text", "note-inbox-reverted", "note-inherited"] {
        assert!(!f.delivered(note), "{note}: no valid receipt, not delivered");
    }
}

/// The result has no evidence the adapter would report (a busy input that a
/// rewound turn read), its Bus neighbour does: the note settles, the result
/// is held for its generation and the receipt never confirms it.
#[test]
fn restart_holds_a_result_whose_busy_context_turn_was_rewound() {
    const NAME: &str = "management::v2::automatic_input::manifest::restart_receipt_tests::restart_holds_a_result_whose_busy_context_turn_was_rewound";
    if crate::test_support::test_runs_in_private_home(NAME) { return; }
    let f = Fixture::with_notes(&["note-ok"]);
    f.persist_receipt();
    f.persist("note-ok", &receipt_for(f.note("note-ok"), TURN, 2));
    f.sql("CREATE TABLE busy_inputs(thread_id TEXT NOT NULL, message_id TEXT NOT NULL, context_turn_id TEXT,
        PRIMARY KEY(thread_id,message_id))", &[]);
    f.sql("INSERT INTO busy_inputs VALUES(?1,?2,?3)", &[THREAD, NATIVE, REWOUND]);
    f.restart(Utc::now());

    let held = f.result();
    assert_eq!(held.state, ResultState::QueuedAsEvent, "{held:?}");
    assert_eq!(crate::asks::returns::native_held(&held), Some("runtimeGenerationChanged"));
    assert_eq!(f.input(), InputState::Accepted);
    assert!(f.delivered("note-ok"));
    // Another busy context turn that stands: the same evidence now counts.
    f.sql("UPDATE busy_inputs SET context_turn_id=?1", &[TURN]);
    let runtime = crate::asks::scheduler::tests::FakeRuntime::idle(&[REQUESTER]);
    runtime.set(REQUESTER, |status| status.runtime_generation = NEW);
    let (world, world_dir) = crate::asks::scheduler::tests::world("restart-busy-context");
    let now = Utc::now() + chrono::Duration::seconds(31);
    crate::asks::returns::admit_events(&world, &runtime, &f.store, &mut Default::default(), now).unwrap();
    assert!(runtime.submitted.borrow().is_empty(), "recovery never resubmits");
    assert_eq!(f.result().state, ResultState::Acknowledged);
    drop(world);
    let _ = std::fs::remove_dir_all(world_dir);
}

/// Rows the old code already retired (EVA's three results): a bounded
/// recovery confirms them from the same durable receipt, never resubmits,
/// and leaves any mismatching or missing evidence awaiting confirmation.
#[test]
fn restart_recovers_a_result_retired_before_its_receipt_was_read() {
    const NAME: &str = "management::v2::automatic_input::manifest::restart_receipt_tests::restart_recovers_a_result_retired_before_its_receipt_was_read";
    if crate::test_support::test_runs_in_private_home(NAME) { return; }
    let f = Fixture::new();
    let mut now = Utc::now();
    // No receipt yet when the batch was retired (the adapter wrote it later,
    // or the old code never looked): the result is held for generation 7.
    f.restart(now);
    let held = f.result();
    assert_eq!(held.state, ResultState::QueuedAsEvent);
    assert_eq!(crate::asks::returns::native_held(&held), Some("runtimeGenerationChanged"));
    assert_eq!(f.input(), InputState::Accepted);

    let (world, world_dir) = crate::asks::scheduler::tests::world("restart-held-receipt");
    let runtime = crate::asks::scheduler::tests::FakeRuntime::idle(&[REQUESTER]);
    runtime.set(REQUESTER, |status| status.runtime_generation = NEW);
    let mut recover = |runtime: &crate::asks::scheduler::tests::FakeRuntime| {
        // The held-receipt check runs at most every 30 s per result.
        now += chrono::Duration::seconds(31);
        crate::asks::returns::admit_events(&world, runtime, &f.store, &mut Default::default(), now).unwrap();
    };
    let stays_held = |label: &str, f: &Fixture| {
        assert_eq!(f.result(), held, "{label}: no verified receipt, still held");
        assert_eq!(f.input(), InputState::Accepted, "{label}");
    };
    recover(&runtime);
    stays_held("receipt missing", &f);
    f.persist_receipt();
    f.sql("UPDATE turns SET reverted=1 WHERE id=?1", &[TURN]);
    recover(&runtime);
    stays_held("receipt turn reverted", &f);
    f.sql("UPDATE turns SET reverted=0 WHERE id=?1", &[TURN]);
    for state in ["reverted", "inherited"] {
        f.sql("UPDATE inputs SET state=?1", &[state]);
        recover(&runtime);
        stays_held(&format!("inbox input {state}"), &f);
    }
    f.sql("UPDATE inputs SET state=?1", &["completed"]);
    let stored = serde_json::to_value(&f.envelope).unwrap();
    for (label, mutate) in [
        ("other generation", json!({"runtimeGeneration": OLD - 1})),
        ("other owner", json!({"ownerId": "cutex.other"})),
    ] {
        let mut changed = stored.clone();
        json_patch(&mut changed, &mutate);
        f.sql("UPDATE external_inputs SET envelope=?1", &[&changed.to_string()]);
        recover(&runtime);
        stays_held(label, &f);
    }
    // Another result under the same id, sealed and receipted consistently:
    // only the text comparison tells it apart.
    let other = crate::asks::scheduler::Submission { text: "## Answer\n\nanother result".into(), ..f.submission.clone() }
        .envelope(&old_binding(), true).unwrap();
    let other_receipt = receipt_for(&other, TURN, 1);
    assert!(crate::management::v2::automatic_input::durable_receipts::valid_for(&other_receipt, &other), "the stored evidence is self-consistent");
    f.sql("UPDATE external_inputs SET envelope=?1", &[&serde_json::to_string(&other).unwrap()]);
    f.persist(NATIVE, &other_receipt);
    recover(&runtime);
    stays_held("other text", &f);
    f.persist_receipt();
    f.sql("UPDATE external_inputs SET envelope=?1", &[&stored.to_string()]);
    f.sql("UPDATE external_inputs SET thread_id=?1", &["other-thread"]);
    recover(&runtime);
    stays_held("other thread", &f);
    f.sql("UPDATE external_inputs SET thread_id=?1", &[THREAD]);
    // The runtime moved on again while the session record still names 8.
    runtime.set(REQUESTER, |status| status.runtime_generation = NEW + 1);
    recover(&runtime);
    stays_held("binding changed", &f);
    runtime.set(REQUESTER, |status| status.runtime_generation = NEW);

    // The adapter may add its own fields to the stored envelope; every field
    // cutex sent still has to match.
    let mut extended = stored.clone();
    json_patch(&mut extended, &json!({"futureField": {"kept": true}}));
    f.sql("UPDATE external_inputs SET envelope=?1", &[&extended.to_string()]);
    recover(&runtime);
    assert!(runtime.submitted.borrow().is_empty(), "recovery never resubmits");
    let result = f.result();
    assert_eq!(result.state, ResultState::Acknowledged, "{result:?}");
    assert_eq!(crate::asks::returns::native_held(&result), None);
    let state = f.store.shared().unwrap();
    let event = &state.events[result.event_id.as_ref().unwrap()];
    assert_eq!((event.turn_id.as_deref(), event.held_runtime_generation), (Some(TURN), None));
    assert_eq!(f.input(), InputState::InContext);
    // Recovery is idempotent.
    recover(&runtime);
    assert_eq!(f.result(), result);
    drop(world);
    let _ = std::fs::remove_dir_all(world_dir);
}

/// The replaced batch is read while its session's input lane is held, so the
/// owner's next message may wait on it. A locked adapter database costs one
/// bounded wait for the whole batch, not one per member; the batch then stays
/// held, unconfirmed.
#[test]
fn a_locked_adapter_store_costs_one_bounded_wait_per_batch() {
    const NAME: &str = "management::v2::automatic_input::manifest::restart_receipt_tests::a_locked_adapter_store_costs_one_bounded_wait_per_batch";
    if crate::test_support::test_runs_in_private_home(NAME) { return; }
    let notes: Vec<String> = (0..30).map(|index| format!("note-{index}")).collect();
    let f = Fixture::with_notes(&notes.iter().map(String::as_str).collect::<Vec<_>>());
    f.persist_receipt();
    for (index, note) in notes.iter().enumerate() {
        f.persist(note, &receipt_for(f.note(note), TURN, index as u64 + 2));
    }
    let adapter = crate::management::v2::automatic_input::durable_receipts::ClaudeAdapter::current(REQUESTER).unwrap().unwrap();
    let mut messages = vec![NATIVE];
    messages.extend(notes.iter().map(String::as_str));
    let found = adapter.old_receipts(OLD, &messages).unwrap();
    assert!(found.iter().all(Option::is_some), "unlocked, every member is read in one pass");
    // A writer holds the (rollback-journal) database exclusively.
    let writer = rusqlite::Connection::open(&f.adapter).unwrap();
    writer.execute_batch("BEGIN EXCLUSIVE").unwrap();
    let started = std::time::Instant::now();
    assert!(adapter.old_receipts(OLD, &messages).is_err());
    let waited = started.elapsed();
    // Per member this was 31 waits of 100 ms; one batch read waits once.
    assert!(waited < std::time::Duration::from_millis(1_000), "waited {waited:?}");
    f.restart(Utc::now());
    assert_eq!(f.result().state, ResultState::QueuedAsEvent);
    assert!(notes.iter().all(|note| !f.delivered(note)));
    writer.execute_batch("ROLLBACK").unwrap();
}

fn json_patch(target: &mut serde_json::Value, patch: &serde_json::Value) {
    match (target, patch) {
        (serde_json::Value::Object(target), serde_json::Value::Object(patch)) => {
            for (key, value) in patch {
                json_patch(target.entry(key.clone()).or_insert(serde_json::Value::Null), value);
            }
        }
        (target, patch) => *target = patch.clone(),
    }
}

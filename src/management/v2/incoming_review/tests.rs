use super::*;

struct Fixture {
    path: PathBuf,
    store: Store,
}

impl Fixture {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("ir-{}", uuid::Uuid::new_v4().simple()));
        let store = Store::at(path.join(crate::store::domain::INCOMING_REVIEW.path));
        Self { path, store }
    }

    fn hold(&self, mode: Mode, sender: Option<Sender>) {
        let expected_revision = self.store.hold("a").unwrap().revision;
        self.store.set_hold("a", &HoldRequest { mode, sender, expected_revision, action_id: revision() }).unwrap();
    }

    fn item(&self, id: &str) -> Item {
        let db = self.store.connect(false).unwrap().unwrap();
        read_item(&db, "a", id).unwrap().unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

fn sender(host: &str) -> SourceSender {
    SourceSender {
        identity: Sender { host_id: host.into(), subject_id: "b".into() },
        display_name: "B".into(),
    }
}

fn source(id: &str, host: &str) -> Source {
    Source {
        input_id: id.into(),
        sender: Some(sender(host)),
        kind: "delegationResult".into(),
        received_at: "2026-12-13T00:00:00Z".into(),
        summary: format!("summary for {id}"),
        source: json!({"deliveryId": id, "answerId": format!("answer-{id}")}),
        read_evidence: ReadEvidence::Unclaimed,
        content: Some(format!("content for {id}")),
        answer_artifact: None,
    }
}

fn author() -> NoteAuthor {
    NoteAuthor { kind: "director".into(), display_name: "Director".into() }
}

#[test]
fn event_gate_rejects_a_new_review_database_or_changed_decision() {
    let f = Fixture::new();
    let ids = vec!["item".to_owned()];
    assert!(f.store.with_visible_event("a", &ids, || Ok(true)).unwrap());
    assert!(!f.store.with_visible_event("a", &ids, || {
        f.hold(Mode::All, None);
        Ok(true)
    }).unwrap());
    assert!(f.store.with_visible_event("a", &ids, || Ok(true)).unwrap());
    assert!(!f.store.with_visible_event("a", &ids, || {
        assert!(f.store.capture("a", source("item", "host-1")).unwrap());
        Ok(true)
    }).unwrap());
    assert!(!f.store.with_visible_event("a", &ids, || panic!("blocked item")).unwrap());
}

#[test]
fn precise_sender_rules_and_persisted_per_item_decisions() {
    let f = Fixture::new();
    assert!(!f.store.capture("a", source("first", "host-1")).unwrap());
    f.hold(Mode::Sender, Some(sender("host-1").identity));
    assert!(!f.store.capture("a", source("other-host", "host-2")).unwrap());
    assert!(f.store.capture("a", source("first", "host-1")).unwrap());
    let first_revision = f.item("first").revision;
    assert!(f.store.capture("a", source("second", "host-1")).unwrap());
    f.hold(Mode::Off, None);
    assert!(!f.store.capture("a", source("fresh", "host-1")).unwrap());
    assert!(f.store.is_blocked("a", "first").unwrap());

    let (one, cursor) = f.store.page("a", 0, 1).unwrap();
    assert_eq!(one[0]["inputId"], "first");
    assert_eq!(f.store.page("a", cursor.unwrap(), 1).unwrap().0[0]["inputId"], "second");
    assert!(one[0].get("content").is_none());

    let abandoned = ItemRequest {
        input_id: "first".into(), expected_revision: first_revision, action_id: "abandon-1".into(),
        decision: Decision::Abandon, owner_note: None,
    };
    let first = f.store.decide("a", &abandoned, &author()).unwrap();
    assert_eq!(first["item"]["status"], "abandoned");
    assert!(f.store.abandoned_delivery("first").unwrap());
    assert_eq!(f.store.pending_count("a").unwrap(), 1);
    let abandoned_items = f.store.page_with_status("a", 0, 10, "abandoned").unwrap().0;
    assert_eq!(abandoned_items[0]["inputId"], "first");
    assert!(f.store.is_blocked("a", "first").unwrap());
    assert_eq!(f.store.decide("a", &abandoned, &author()).unwrap(), first);
    let changed = ItemRequest { input_id: "second".into(), ..abandoned };
    let error = f.store.decide("a", &changed, &author()).unwrap_err();
    assert_eq!(error.downcast_ref::<ReviewError>().unwrap().code, "incoming_review_action_id_conflict");

    let release = ItemRequest {
        input_id: "second".into(), expected_revision: f.item("second").revision, action_id: "release-2".into(),
        decision: Decision::Release, owner_note: Some("note text".into()),
    };
    let confirmation = f.store.decide("a", &release, &author()).unwrap();
    let reopened = Store::at(f.store.path.clone());
    let replay = reopened.replay_queue("a", 2).unwrap().pop().unwrap();
    assert_eq!(confirmation["item"]["releasedInputId"], replay.input_id);
    assert_ne!(replay.input_id, "second");
    assert_eq!(replay.source["answerId"], "answer-second");
    assert_eq!(replay.content, "content for second");
    let note = replay.note.unwrap();
    assert_eq!(note.author.kind, "director");
    assert_eq!(note.text, "note text");
    assert_eq!(reopened.decide("a", &release, &author()).unwrap(), confirmation);
    assert_eq!(reopened.replay_queue("a", 2).unwrap().len(), 1);
    reopened.ack_replay("a", &replay.input_id).unwrap();
    assert!(reopened.replay_queue("a", 2).unwrap().is_empty());
}

#[test]
fn revert_keeps_new_capture_and_refuses_uncertain_discard() {
    let f = Fixture::new();
    let prepare = PrepareRequest {
        before_turn_id: "turn-2".into(), expected_revision: 1, action_id: "prepare".into(),
    };
    let review = f.store.start_review("a", &prepare, 1).unwrap();
    assert_eq!(review.phase, Phase::Pausing);
    let id = &review.revert_review_id;
    assert_eq!(f.store.start_review("a", &prepare, 2).unwrap().revert_review_id, *id);

    let mut uncertain = source("uncertain", "host-1");
    uncertain.read_evidence = ReadEvidence::Uncertain;
    assert!(!f.store.capture("a", uncertain).unwrap());
    let err = f.store.decide("a", &ItemRequest {
        input_id: "uncertain".into(), expected_revision: f.item("uncertain").revision,
        action_id: "abandon-uncertain".into(), decision: Decision::Abandon, owner_note: None,
    }, &author()).unwrap_err();
    assert_eq!(err.downcast_ref::<ReviewError>().unwrap().code, "incoming_review_possibly_read");
    assert!(f.store.capture("a", source("concurrent", "host-2")).unwrap());

    f.store.observe_pause("a", id, Some("existing-pause"), true).unwrap();
    let ready = f.store.set_preview("a", id, Preview {
        memory_hints:Default::default(),
        thread_id: "thread-a".into(), removed_turn_ids: vec!["turn-2".into()],
        historical_inputs: vec![source("old-input", "host-1")], outbound_history: Vec::new(),
    }).unwrap();
    assert!(!ready.owns_pause);
    let request = ConfirmRequest {
        revert_review_id: id.clone(), expected_revision: ready.revision, action_id: "confirm".into(),
        retain_input_ids: vec!["old-input".into()], rewind_files: false,
    };
    let (reserved, fresh) = f.store.reserve_confirm("a", &request).unwrap();
    assert!(fresh);
    // r336 compares the serialized request byte for byte on action replay.
    let stored:String=f.store.connect(false).unwrap().unwrap().query_row(
        "SELECT request FROM incoming_action WHERE session='a' AND action_id='confirm'",
        [],|row|row.get(0)).unwrap();
    assert_eq!(stored,serde_json::to_string(&request).unwrap());
    assert_eq!(reserved.phase, Phase::Committing);
    assert!(f.store.capture("a", source("during-commit", "host-3")).unwrap());
    let mut retained = source("old-input", "host-1");
    retained.read_evidence = ReadEvidence::EnteredContext;
    let committed = f.store.finish_confirm("a", id, "confirm", json!({"removedTurnIds": ["turn-2"]}), vec![retained]).unwrap();
    assert_eq!(committed.receipt.unwrap()["retainedInputIds"], json!(["old-input"]));
    let (again, fresh) = f.store.reserve_confirm("a", &request).unwrap();
    assert_eq!(again.phase, Phase::Committed);
    assert!(!fresh);
    f.store.close_review("a", &CloseRequest {
        revert_review_id: id.clone(), expected_revision: committed.revision, action_id: "close".into(),
    }).unwrap();
    assert!(!f.store.capture("a", source("after-close", "host-1")).unwrap());
    assert_eq!(f.item("concurrent").status, Status::Pending);
    assert_eq!(f.item("during-commit").status, Status::Pending);
    assert_eq!(f.item("old-input").source.read_evidence, ReadEvidence::EnteredContext);
}

#[test]
fn prior_poll_is_never_downgraded_to_unclaimed_after_reopen() {
    let f = Fixture::new();
    f.hold(Mode::Off, None);
    let mut message = source("polled", "host-1");
    message.source = json!({"messageId":"polled"});
    assert!(!f.store.capture_with_claim("a", message.clone(), true).unwrap());
    let mut connection = f.store.connect(false).unwrap().unwrap();
    let writer = connection.transaction_with_behavior(TransactionBehavior::Immediate).unwrap();
    assert!(!f.store.capture_with_claim("a", message.clone(), true).unwrap());
    drop(writer);
    f.hold(Mode::All, None);
    let reopened = Store::at(f.store.path.clone());
    assert!(!reopened.capture("a", message).unwrap());
    assert_eq!(f.item("polled").status, Status::PossiblyRead);
}

#[test]
fn bus_claim_sweep_removes_deleted_sources_and_keeps_review_decisions() {
    use crate::management::v2::agent_bus_state::AgentBusMessageRepository;
    let f = Fixture::new();
    let repo = AgentBusMessageRepository::open(&f.path.join("bus")).unwrap();
    f.hold(Mode::Off, None);
    let mut stale = source("deleted", "host-1");
    stale.source = json!({"messageId":"deleted"});
    assert!(!f.store.capture_with_claim("a", stale.clone(), true).unwrap());
    f.hold(Mode::All, None);
    assert!(!f.store.capture("a", stale).unwrap());
    let mut cursor = 0;
    f.store.prune_bus_claims(&repo, &mut cursor).unwrap();
    let db = f.store.connect(false).unwrap().unwrap();
    assert!(!bus_id_claimed(&db, "a", "deleted").unwrap());
    assert_eq!(f.item("deleted").status, Status::PossiblyRead);
}

#[test]
fn confirmation_refusal_and_unknown_outcome_both_allow_review_pause_to_close() {
    if crate::test_support::test_runs_in_private_home(
        "management::v2::incoming_review::tests::confirmation_refusal_and_unknown_outcome_both_allow_review_pause_to_close",
    ) { return; }
    use crate::asks::{agent_pause, store::AskStore};
    use crate::management::v2::user_input::UserInputExecutionError;

    let f = Fixture::new();
    let asks = AskStore::open_default().unwrap();
    let turns = vec!["tail".into()];
    for (session, code, phase) in [
        ("cutex.refused", "history_revert_refused", Phase::Ready),
        ("cutex.unknown", "history_revert_failed", Phase::Committing),
    ] {
        let review = f.store.start_review(session, &PrepareRequest {
            before_turn_id: "tail".into(), expected_revision: 1, action_id: "prepare".into(),
        }, 1).unwrap();
        let id = &review.revert_review_id;
        agent_pause::pause_in_store_with_id(&asks, session, "owner", None, chrono::Utc::now(),
            Some(&review.requested_pause_id)).unwrap();
        f.store.observe_pause(session, id, Some(&review.requested_pause_id), true).unwrap();
        let ready = f.store.set_preview(session, id, Preview {
            memory_hints:Default::default(),
            thread_id: "thread".into(), removed_turn_ids: turns.clone(),
            historical_inputs: Vec::new(), outbound_history: Vec::new(),
        }).unwrap();
        let (reserved, fresh) = f.store.reserve_confirm(session, &ConfirmRequest {
            revert_review_id: id.clone(), expected_revision: ready.revision, action_id: "confirm".into(),
            retain_input_ids: Vec::new(), rewind_files: false,
        }).unwrap();
        assert!(fresh && reserved.phase == Phase::Committing);
        let refusal = UserInputExecutionError {
            stage: "route".into(), code: code.into(), retryable: true, outcome_unknown: false,
            message: "input lane is busy".into(), details: json!({}),
        };
        f.store.record_confirm_refusal(session, id, "confirm", &refusal).unwrap();
        let current = f.store.read_review(session, Some(id)).unwrap().unwrap();
        assert_eq!(current.phase, phase);
        assert_eq!(current.preview.unwrap().removed_turn_ids, turns);
        let closed = f.store.close_review(session, &CloseRequest {
            revert_review_id: id.clone(), expected_revision: current.revision, action_id: "close".into(),
        }).unwrap();
        let receipt = super::api::close_pause(&f.store, session, closed).unwrap();
        assert_eq!(receipt["resumed"], true);
        assert_eq!(receipt["outcomeUnknown"].as_bool(), (phase == Phase::Committing).then_some(true));
        assert!(f.store.read_review(session, None).unwrap().is_none());
        assert!(asks.inspect(|state| !agent_pause::is_paused(state, session)).unwrap());
    }
}

#[test]
fn arrivals_do_not_conflict_with_a_decision_on_another_item() {
    let f = Fixture::new();
    f.hold(Mode::All, None);
    assert!(f.store.capture("a", source("first", "host-1")).unwrap());
    let request = ItemRequest {
        input_id: "first".into(), expected_revision: f.item("first").revision,
        action_id: "release-while-arriving".into(), decision: Decision::Release, owner_note: None,
    };
    let barrier = std::sync::Barrier::new(2);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            barrier.wait();
            for index in 0..12 {
                assert!(f.store.capture("a", source(&format!("new-{index}"), "host-2")).unwrap());
            }
        });
        barrier.wait();
        f.store.decide("a", &request, &author()).unwrap();
    });
    assert_eq!(f.store.page("a", 0, 100).unwrap().0.len(), 12);
    assert_eq!(f.store.replay_queue("a", 2).unwrap().len(), 1);
}

#[test]
fn committed_history_pending_before_first_intent_reopens_and_replays_memory_only() {
    for close in [false,true] {
        let f=Fixture::new();
        let review=f.store.start_review("a",&PrepareRequest{before_turn_id:"t".into(),expected_revision:1,action_id:"prepare".into()},1).unwrap();
        let id=review.revert_review_id;
        let ready=f.store.observe_pause("a",&id,Some("pause"),true).unwrap();
        let request=ConfirmRequest{revert_review_id:id.clone(),expected_revision:ready.revision,action_id:"confirm".into(),retain_input_ids:vec![],rewind_files:false};
        let plan=serde_json::from_value(json!({"selection":{"digest":"digest","ids":["one"]},"key":"project","choices":[{"id":"one","file":"topic.md","head":"version","target":null,"forget":false}]})).unwrap();
        let (reserved,fresh)=f.store.reserve_memory("a",&request,Some(plan)).unwrap();
        assert!(fresh);
        let mut receipt=json!({"removedTurnIds":["t"],"actionId":"committed"});
        // Missing preview fails before any file intent can be created.
        crate::memory::store::history::plan::complete("a",&reserved,&mut receipt);
        assert_eq!(receipt["memory"]["status"],"pending");
        let committed=f.store.finish_confirm("a",&id,"confirm",receipt,vec![]).unwrap();
        if close {
            f.store.close_review("a",&CloseRequest{revert_review_id:id.clone(),expected_revision:committed.revision,action_id:"close".into()}).unwrap();
        }
        let reopened=Store::at(f.path.join(crate::store::domain::INCOMING_REVIEW.path));
        let (session,current)=reopened.unfinished_reverts().unwrap().pop().unwrap();
        let updated=reopened.resume_memory_with(&session,current,|_,review,out|{
            assert_eq!(review.confirm.as_ref().unwrap().action_id,"confirm");
            out["memory"]=json!({"status":"applied"});
            out["actionId"]=json!("must-not-change");
        }).unwrap();
        assert_eq!(updated.phase,if close{Phase::Closed}else{Phase::Committed});
        let (again,fresh)=reopened.reserve_memory("a",&request,updated.memory_plan.clone()).unwrap();
        assert!(!fresh);
        let saved=reopened.resume_memory_with("a",again,|_,_,_| panic!("already applied")).unwrap().receipt.unwrap();
        assert_eq!(saved["actionId"],"committed");
        assert_eq!(saved["memory"]["status"],"applied");
        assert_eq!(saved["removedTurnIds"],json!(["t"]));
        if !close {assert!(reopened.unfinished_reverts().unwrap().is_empty());}
    }
}

#[test]
fn selected_restore_replays_during_migration_before_loading_runtime() {
    let f=Fixture::new();
    let review=f.store.start_review("a",&PrepareRequest{before_turn_id:"t".into(),expected_revision:1,action_id:"prepare".into()},1).unwrap();
    let id=review.revert_review_id;
    let ready=f.store.observe_pause("a",&id,Some("pause"),true).unwrap();
    let request=ConfirmRequest{revert_review_id:id.clone(),expected_revision:ready.revision,action_id:"confirm".into(),retain_input_ids:vec![],rewind_files:false};
    let plan:crate::memory::store::history::plan::Plan=serde_json::from_value(json!({
        "selection":{"digest":"digest","ids":["one"]},"key":"project",
        "choices":[{"id":"one","file":"topic.md","head":"version","target":null,"forget":false}]
    })).unwrap();
    let selection=plan.selection.clone();
    let replay=|req:&ConfirmRequest,actor:Option<&str>,choice| api::confirm_or_replay(&f.store,"a",req,actor,choice,
        |_,_| Err(refusal("history_revert_unsupported",json!({"workspaceMigrationId":"moving"}))));
    let code=|err:anyhow::Error|err.downcast_ref::<ReviewError>().unwrap().code;
    assert_eq!(code(replay(&request,None,Some(selection.clone())).unwrap_err()),"history_revert_unsupported");
    f.store.reserve_memory("a",&request,Some(plan)).unwrap();
    let saved=f.store.finish_confirm("a",&id,"confirm",json!({"removedTurnIds":["t"],
        "memory":{"status":"applied","items":[{"id":"one","createdVersionId":"created"}]}}),vec![]).unwrap().receipt.unwrap();
    assert_eq!(replay(&request,None,Some(selection.clone())).unwrap(),saved);
    let mut other=request.clone();
    other.rewind_files=true;
    assert_eq!(code(replay(&other,None,Some(selection.clone())).unwrap_err()),"incoming_review_action_id_conflict");
    assert_eq!(code(replay(&request,Some("director"),Some(selection.clone())).unwrap_err()),"incoming_review_action_id_conflict");
    assert_eq!(code(replay(&request,None,None).unwrap_err()),"incoming_review_action_id_conflict");
}

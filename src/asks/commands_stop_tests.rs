//! Dispatch regressions use the real durable AskStore and command entrypoint.
use super::*;
use crate::asks::scheduler::{NativeMessageStatus, Submission, SubmitOutcome, TargetStatus};
use crate::asks::scheduler::tests::{world, FakeRuntime};
use crate::asks::store::tests::{new_ask, private_authority, temp_store, TARGET};
use std::{cell::Cell, path::PathBuf, rc::Rc};

struct StopRuntime {
    inner: Rc<FakeRuntime>,
    calls: Cell<usize>,
    lose_response: bool,
    unsupported: bool,
    claim_check: Option<Box<dyn Fn()>>,
}
impl StopRuntime {
    fn new(target: &str) -> Self {
        let inner = Rc::new(FakeRuntime::idle(&[target]));
        inner.set(target, |s| s.active_turn_id = Some("original-turn".into()));
        Self { inner, calls: Cell::new(0), lose_response: false, unsupported: false, claim_check: None }
    }
}
impl AskRuntime for StopRuntime {
    fn target_status(&self, session: &str) -> TargetStatus { self.inner.target_status(session) }
    fn submit_exclusive(&self, session: &str, generation: u64, submission: &Submission) -> SubmitOutcome {
        self.inner.submit_exclusive(session, generation, submission)
    }
    fn message_status(&self, session: &str, generation: u64, submission: &Submission) -> NativeMessageStatus {
        self.inner.message_status(session, generation, submission)
    }
    fn interrupt_keep_gate(&self, _: &str, _: &str) -> anyhow::Result<()> { panic!("unbound legacy interrupt must never run") }
    fn interrupt_exact(&self, session: &str, generation: u64, turn: &str) -> anyhow::Result<()> {
        self.calls.set(self.calls.get() + 1);
        if let Some(check) = &self.claim_check { check(); }
        if self.unsupported { anyhow::bail!("exact_interrupt_unsupported"); }
        self.inner.interrupt_exact(session, generation, turn)?;
        if self.lose_response { anyhow::bail!("response lost after effect"); }
        Ok(())
    }
    fn resume_gate(&self, session: &str, command_id: &str) -> bool { self.inner.resume_gate(session, command_id) }
    fn read_turn(&self, session: &str, turn: &str) -> Option<serde_json::Value> { self.inner.read_turn(session, turn) }
    fn respond_question(&self, session: &str, generation: u64, response_id: &str,
        request_id: &serde_json::Value, response: crate::asks::scheduler::QuestionResponse<'_>) -> RespondOutcome {
        self.inner.respond_question(session,generation,response_id,request_id,response)
    }
}

fn fixture(label: &str) -> (AskStore, PathBuf, String, RuntimeCommand, String) {
    fixture_with_owner(label, false)
}

fn fixture_with_owner(label: &str, owner: bool) -> (AskStore, PathBuf, String, RuntimeCommand, String) {
    let (store, dir) = temp_store(label);
    // The operation lane is process-wide and keyed by session ID.
    let target = format!("cutex.{}", uuid::Uuid::new_v4());
    let (id, command) = prepare_stop(&store, &target, owner);
    (store, dir, id, command, target)
}

fn prepare_stop(store: &AskStore, target: &str, owner: bool) -> (String, RuntimeCommand) {
    let now = Utc::now();
    let id = store.with_state(|state| {
        let mut new = new_ask("stop", "fixture");
        new.project_id = None;
        new.target_cutex_session_id = target.into();
        let id = state.create_ask(new, now).unwrap().0.ask_id;
        let mut attempt = AttemptRecord::submitting(1, "original-native-key".into(), 1, now.to_rfc3339());
        attempt.state = AttemptState::Running;
        attempt.turn_id = Some("original-turn".into());
        let ask = state.asks.get_mut(&id).unwrap();
        ask.execution = ExecutionState::Running;
        ask.attempts.push(attempt);
        state.leases.insert(target.into(), AdmissionLease {
            cutex_session_id: target.into(), holder: LeaseHolder::Ask { ask_id: id.clone(), attempt: 1 },
            native_message_id: "original-native-key".into(), runtime_generation: 1,
            turn_id: Some("original-turn".into()), since: now.to_rfc3339(),
        });
        id
    }).unwrap();
    if owner {
        crate::asks::tools::close_ask_as_owner(store, &id, "stop", false, now).unwrap();
    } else {
        crate::asks::tools::close_ask(store, Some(crate::asks::store::tests::REQUESTER), &id, "stop", now).unwrap();
    }
    let command = RuntimeCommand::StopAttempt { ask_id: id.clone(), attempt: 1 };
    (id, command)
}
fn intent(store: &AskStore, id: &str) -> AttemptStopIntent {
    store.inspect(|s| s.asks[id].current_attempt().unwrap().stop_intent.clone().unwrap()).unwrap()
}

#[test]
fn stop_unknown_active_turn_preserves_pending_until_exact_occurrence_is_known() {
    let (store, dir, id, command, target) = fixture("stop-unknown-active");
    let _instance = private_authority(&dir);
    let runtime = StopRuntime::new(&target);
    runtime.inner.set(&target, |s| s.active_turn_id = None);
    let before = intent(&store, &id);
    assert!(!run(&runtime, &store, &command, Utc::now()).unwrap());
    assert_eq!(intent(&store, &id), before);
    assert!(store.inspect(|s|s.asks[&id].current_attempt().unwrap().stop_requested).unwrap());
    assert_eq!(runtime.calls.get(), 0);
    runtime.inner.set(&target, |s| s.active_turn_id = Some("original-turn".into()));
    assert!(run(&runtime, &store, &command, Utc::now()).unwrap());
    assert_eq!(runtime.calls.get(), 1);
    assert!(!store.inspect(|state| crate::asks::control::stop_held(state, &target)).unwrap());
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn stop_replacement_generation_reusing_turn_is_never_interrupted() {
    let (store, dir, id, command, target) = fixture("stop-replacement-same-turn");
    let _instance = private_authority(&dir);
    let runtime = StopRuntime::new(&target);
    runtime.inner.set(&target, |s| s.runtime_generation = 2);
    assert!(run(&runtime, &store, &command, Utc::now()).unwrap());
    assert_eq!(runtime.calls.get(), 0);
    assert!(runtime.inner.interrupts.borrow().is_empty());
    assert_eq!(intent(&store, &id).outcome, StopDispatchOutcome::Stale);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn stop_restart_after_snapshot_is_rejected_at_exact_rpc_and_not_retried() {
    let (store, dir, id, command, target) = fixture("stop-restart-before-rpc");
    let _instance = private_authority(&dir);
    let runtime = StopRuntime::new(&target);
    let replaced = runtime.inner.clone();
    let replacement_target = target.clone();
    *runtime.inner.status_hook.borrow_mut() = Some(Box::new(move || replaced.set(&replacement_target, |s| s.runtime_generation = 2)));
    assert!(run(&runtime, &store, &command, Utc::now()).unwrap());
    assert_eq!(runtime.calls.get(), 1);
    assert!(runtime.inner.interrupts.borrow().is_empty());
    assert_eq!(intent(&store, &id).outcome, StopDispatchOutcome::Unknown);
    runtime.inner.set(&target, |s| s.runtime_generation = 1);
    assert!(run(&runtime, &AskStore::at(&dir), &command, Utc::now()).unwrap());
    assert_eq!(runtime.calls.get(), 1);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn stop_response_loss_has_durable_claim_before_effect_and_next_tick_never_replays() {
    if crate::asks::store::tests::run_with_private_hot_cache() {
        return;
    }
    let (store, dir, id, command, target) = fixture_with_owner("stop-response-loss", true);
    let _instance = private_authority(&dir);
    let mut runtime = StopRuntime::new(&target);
    runtime.lose_response = true;
    let reopened = AskStore::at(&dir);
    let checked_id = id.clone();
    let checked_target = target.clone();
    let (begin_tx,begin_rx)=std::sync::mpsc::channel();
    let (held_tx,held_rx)=std::sync::mpsc::channel();
    let (release_tx,release_rx)=std::sync::mpsc::channel();
    let roster_dir = dir.clone();
    let lifecycle=std::thread::spawn(move|| {
        let _instance = private_authority(&roster_dir);
        let timeout=std::time::Duration::from_secs(5);
        begin_rx.recv_timeout(timeout).unwrap();
        let roster=crate::agent_management::AgentManagementStore::open_default().unwrap();
        let _fence=roster.try_lock_delivery_mutations().unwrap().expect("RPC must release authority");
        held_tx.send(()).unwrap();
        release_rx.recv_timeout(timeout).unwrap();
    });
    runtime.claim_check = Some(Box::new(move || {
        // This real RPC boundary must own neither AskStore nor authority.
        let checked=crate::asks::pause_admission::try_with_authority(|_| {
            let claim=intent(&reopened,&checked_id);
            assert!(claim.claimed_at.is_some());
            assert_eq!(claim.outcome,StopDispatchOutcome::Claimed);
            reopened.inspect(|state| {
                assert!(crate::asks::control::stop_held(state, &checked_target));
                assert!(!state.pauses[&checked_target].stop_answer_authorized);
            })?;
            Ok(())
        }).unwrap();
        assert!(matches!(checked,crate::asks::pause_admission::Admission::Ready(())));
        begin_tx.send(()).unwrap();
        held_rx.recv_timeout(std::time::Duration::from_secs(5)).unwrap();
    }));
    let (mut world, world_dir) = world("stop-response-loss");
    world.directory = crate::asks::directory::tests::directory(&[
        (crate::asks::store::tests::REQUESTER, "Eva", Some("alpha")),
        (&target, "Kimi", Some("alpha")),
    ]);
    world.inputs.borrow_mut().target.cutex_session_id = target;
    store.with_state(|s|s.notices.clear()).unwrap();
    crate::asks::scheduler::run_commands(&runtime,&store,Utc::now()).unwrap();
    // Result persistence is held, not an excuse to replay the native effect.
    assert!(!store.inspect(|s|s.commands.is_empty()).unwrap());
    assert_eq!(intent(&store,&id).outcome,StopDispatchOutcome::Claimed);
    assert_eq!(runtime.inner.interrupts.borrow().len(),1);
    release_tx.send(()).unwrap();
    lifecycle.join().unwrap();
    crate::asks::scheduler::tick(&world, &runtime, &AskStore::at(&dir), Utc::now()).unwrap();
    assert!(store.inspect(|s|s.commands.is_empty()).unwrap());
    assert_eq!(intent(&store,&id).outcome,StopDispatchOutcome::Unknown);
    let updates=store.inspect(|s|s.notices.iter().filter(|notice|notice.method=="cutex/ask/updated"
        && notice.params["askId"]==id && notice.params["changed"]==json!(["stop"]))
        .map(|notice|notice.params.clone()).collect::<Vec<_>>()).unwrap();
    assert!(updates.len()>=2,"both claim and outcome must invalidate the projection");
    for params in updates {
        let keys=params.as_object().unwrap();
        assert_eq!(keys.len(),3);
        assert!(keys.contains_key("askId")&&keys.contains_key("revision")&&keys.contains_key("changed"));
        assert_eq!(params["changed"],json!(["stop"]));
        let wire=params.to_string();
        for private in ["original-turn","original-native-key","runtimeGeneration","stop_outcome_unknown","response lost"] {
            assert!(!wire.contains(private),"stop invalidation leaked details: {private}");
        }
    }
    assert!(run(&runtime, &AskStore::at(&dir), &command, Utc::now()).unwrap());
    assert_eq!(runtime.calls.get(), 1);
    assert_eq!(runtime.inner.interrupts.borrow().len(), 1);
    let original = intent(&store, &id);
    store.with_state(|s| assert!(capture_stop_intent(s, &id, 1, false, Utc::now()))).unwrap();
    assert_eq!(intent(&store, &id), original);
    let _ = std::fs::remove_dir_all(dir);
    let _ = std::fs::remove_dir_all(world_dir);
}

#[test]
fn unsupported_owner_delegation_stop_releases_only_its_provisional_queue_hold() {
    let (store, dir, id, command, target) = fixture_with_owner("stop-unsupported-owner", true);
    let _instance = private_authority(&dir);
    let mut runtime = StopRuntime::new(&target);
    runtime.unsupported = true;
    let reopened = AskStore::at(&dir);
    let checked_target = target.clone();
    runtime.claim_check = Some(Box::new(move || {
        assert!(reopened.inspect(|state| crate::asks::control::stop_held(state, &checked_target)).unwrap());
    }));
    assert!(run(&runtime, &store, &command, Utc::now()).unwrap());
    assert_eq!(intent(&store, &id).outcome, StopDispatchOutcome::Unsupported);
    assert!(!store.inspect(|state| crate::asks::control::stop_held(state, &target)).unwrap());
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn unsupported_delegation_stop_cannot_park_concurrent_owner_ingress() {
    use crate::management::v2::{owner_ingress as ingress, queue_pause, server, session_coordination, user_input};
    // Both stores must resolve to the private HOME. A standalone temp_store
    // would make recover_held_after_stop read a different stop marker.
    if crate::test_support::test_runs_in_private_home(
        "asks::commands::stop_tests::unsupported_delegation_stop_cannot_park_concurrent_owner_ingress",
    ) { return; }
    ingress::reset_for_test();
    let store = AskStore::open_default().unwrap();
    let (id, command) = prepare_stop(&store, TARGET, true);
    let params = serde_json::json!({
        "clientUserMessageId": "older-owner-message", "strategy": "auto",
        "origin": {"kind": "other", "clientId": "test"},
        "input": [{"type": "text", "text": "already received"}]
    });
    ingress::accept(TARGET, "thread", "request", &params, ingress::MirrorHint::default()).unwrap();
    let pending = ingress::open_received(TARGET).unwrap();
    assert_eq!(pending.len(), 1);
    let held = ingress::as_held(&pending[0]);
    let mut runtime = StopRuntime::new(TARGET);
    runtime.unsupported = true;
    runtime.claim_check = Some(Box::new(|| {
        // Exactly between persisting the provisional stop and learning the
        // interrupt was never forwarded. Run the real dispatcher on a worker.
        assert_eq!(crate::asks::control::pause_state_default(TARGET)["stopHold"], true);
        assert!(session_coordination::session_lane(TARGET).unwrap().held_by_current_thread());
        let progressed = std::thread::spawn(|| {
            ingress::pass(server::personal_assistant_fixture_context()).unwrap()
        }).join().unwrap();
        assert!(!progressed, "worker entered the lane before rollback");
        assert_eq!(ingress::open_received(TARGET).unwrap().len(), 1);
    }));
    assert!(run(&runtime, &store, &command, Utc::now()).unwrap());
    assert_eq!(runtime.calls.get(), 1);
    assert_eq!(intent(&store, &id).outcome, StopDispatchOutcome::Unsupported);
    assert!(!store.inspect(|s| crate::asks::control::stop_held(s, TARGET)).unwrap());
    let lane = session_coordination::session_lane(TARGET).unwrap();
    let _guard = lane.try_lock().expect("stop must release the session");
    assert!(!queue_pause::recover_held_after_stop(&held).unwrap());
    assert!(user_input::user_input_repository().unwrap().pause_state(TARGET).unwrap().is_none());
    assert_eq!(ingress::open_received(TARGET).unwrap().len(), 1);
    ingress::reset_for_test();
}

#[test]
fn stop_claim_survives_crash_before_rpc_and_offline_restart() {
    let (store, dir, id, command, target) = fixture("stop-claim-before-rpc");
    let _instance = private_authority(&dir);
    store.with_state(|s| {
        let record = s.asks.get_mut(&id).unwrap().current_attempt_mut().unwrap();
        let claim = record.stop_intent.as_mut().unwrap();
        claim.claimed_at = Some(Utc::now().to_rfc3339());
        claim.outcome = StopDispatchOutcome::Claimed;
    }).unwrap();
    let runtime = StopRuntime::new(&target);
    runtime.inner.set(&target, |s| s.online = false);
    assert!(run(&runtime, &AskStore::at(&dir), &command, Utc::now()).unwrap());
    assert_eq!(runtime.calls.get(), 0);
    assert!(runtime.inner.target_probes.borrow().is_empty());
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn stop_revalidates_lease_after_status_and_never_stops_another_ask() {
    let (store, dir, id, command, target) = fixture("stop-final-lease");
    let _instance = private_authority(&dir);
    let runtime = StopRuntime::new(&target);
    let other = AskStore::at(&dir);
    *runtime.inner.status_hook.borrow_mut() = Some(Box::new(move || {
        other.with_state(|s| s.leases.get_mut(&target).unwrap().holder = LeaseHolder::Ask { ask_id: "replacement-ask".into(), attempt: 1 }).unwrap();
    }));
    assert!(run(&runtime, &store, &command, Utc::now()).unwrap());
    assert_eq!(runtime.calls.get(), 0);
    assert!(intent(&store, &id).claimed_at.is_none());
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn stop_receipt_pending_binds_only_original_attempt_and_native_key() {
    let (store, dir, id, command, target) = fixture("stop-late-receipt");
    let _instance = private_authority(&dir);
    store.with_state(|s| {
        let record = s.asks.get_mut(&id).unwrap().current_attempt_mut().unwrap();
        record.turn_id = None;
        record.stop_intent.as_mut().unwrap().turn_id = None;
        s.leases.get_mut(&target).unwrap().turn_id = None;
    }).unwrap();
    let runtime = StopRuntime::new(&target);
    assert!(!run(&runtime, &store, &command, Utc::now()).unwrap());
    assert!(runtime.inner.target_probes.borrow().is_empty());
    store.with_state(|s| crate::asks::scheduler::bind_receipt(s, &target, &id, 1, "original-turn", Utc::now())).unwrap();
    assert!(run(&runtime, &store, &command, Utc::now()).unwrap());
    let claim = intent(&store, &id);
    assert_eq!(claim.turn_id.as_deref(), Some("original-turn"));
    assert_eq!(claim.native_message_id, "original-native-key");
    assert_eq!(claim.outcome, StopDispatchOutcome::Submitted);
    assert_eq!(runtime.calls.get(), 1);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn stop_lifecycle_contention_is_deferred_without_probe_claim_or_dispatch() {
    let (store, dir, id, command, target) = fixture("stop-lifecycle-barrier");
    let _instance = private_authority(&dir);
    let lane = crate::management::v2::session_coordination::session_lane(&target).unwrap();
    let lifecycle = lane.lock().unwrap();
    let before = intent(&store, &id);
    let runtime = StopRuntime::new(&target);
    assert!(!run(&runtime, &store, &command, Utc::now()).unwrap());
    assert_eq!(intent(&store, &id), before);
    assert!(runtime.inner.target_probes.borrow().is_empty());
    assert_eq!(runtime.calls.get(), 0);
    drop(lifecycle);
    let held=crate::asks::pause_admission::try_with_authority(|_| {
        assert!(!run(&runtime,&store,&command,Utc::now()).unwrap());
        assert_eq!(intent(&store,&id),before);
        assert!(runtime.inner.target_probes.borrow().is_empty());
        assert_eq!(runtime.calls.get(),0);
        Ok(())
    }).unwrap();
    assert!(matches!(held,crate::asks::pause_admission::Admission::Ready(())));
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn stop_is_maintenance_and_remains_available_while_agent_paused() {
    let (store, dir, id, command, target) = fixture("stop-while-paused");
    let _instance = private_authority(&dir);
    store.with_state(|s| crate::asks::agent_pause::pause(s,&target,"owner",None,Utc::now())).unwrap();
    let runtime = StopRuntime::new(&target);
    assert!(run(&runtime,&store,&command,Utc::now()).unwrap());
    assert_eq!(runtime.calls.get(),1);
    assert_eq!(intent(&store,&id).outcome,StopDispatchOutcome::Submitted);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn attempt_stop_intent_is_additive_for_old_records() {
    let mut wire=serde_json::to_value(AttemptRecord::submitting(1,"key".into(),4,Utc::now().to_rfc3339())).unwrap();
    wire.as_object_mut().unwrap().remove("stopIntent");
    let decoded:AttemptRecord=serde_json::from_value(wire).unwrap();
    assert!(decoded.stop_intent.is_none());
}

#[test]
fn legacy_stop_without_original_intent_is_explicitly_unsupported() {
    let (store, dir, id, command, target) = fixture("stop-no-original-intent");
    let _instance = private_authority(&dir);
    store.with_state(|s| s.asks.get_mut(&id).unwrap().current_attempt_mut().unwrap().stop_intent = None).unwrap();
    let runtime = StopRuntime::new(&target);
    assert!(run(&runtime, &store, &command, Utc::now()).unwrap());
    assert_eq!(runtime.calls.get(), 0);
    assert!(runtime.inner.target_probes.borrow().is_empty());
    assert!(store.inspect(|s| s.asks[&id].current_attempt().unwrap().last_error.as_deref().unwrap().starts_with("stop_unsupported")).unwrap());
    let _ = std::fs::remove_dir_all(dir);
}

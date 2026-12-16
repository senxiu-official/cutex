use super::*;
use crate::maintenance::{Checkpoint, EmergencyRelease, Mode, Phase, Plan, StartOperation};
use chrono::TimeDelta;

#[test]
fn maintenance_recovering_waits_for_the_source_before_restoring_runtimes() {
    let now = Utc::now();
    let mut state = maintenance::State::empty("host-a");
    let plan = Plan {
        plan_id: "rollback".into(), from_version: "old".into(), to_version: "new".into(),
        from_backend: "a".repeat(40), to_backend: "b".repeat(40), mode: Mode::BackendOnly,
    };
    let id = state.start(Actor { kind: ActorKind::Owner, id: "owner".into(), display_name: "Owner".into() }, StartOperation {
        request_id: "start".into(), plan_id: plan.plan_id.clone(), expected_backend: plan.from_backend.clone(),
        mode: Mode::BackendOnly, deadline: None,
    }, std::slice::from_ref(&plan), now).unwrap().operation_id;
    let op = state.operation.as_mut().unwrap();
    op.phase = Phase::Recovering;
    op.restoration_cohort.insert("cutex.stopped".into());
    let blocked = recover_abandoned_runtimes(op, Some(&plan.to_backend), true, || {
        panic!("the candidate being rolled back must not receive a restore request")
    }).unwrap().unwrap();
    assert_eq!(blocked.unavailable, 1);
    assert_eq!(blocked.reason, Some(maintenance::RuntimeRecoveryReason::RollbackSourceRequired));
    let recovered = recover_abandoned_runtimes(op, Some(&plan.from_backend), true, || {
        Ok(maintenance::DaemonRuntimeRecovery { online: 1, ..Default::default() })
    }).unwrap().unwrap();
    assert_eq!(recovered.online, 1);
    assert_eq!(recovered.reason, None);

    state.release_abandoned_operation(id, Some(&plan.to_backend), true, Some(blocked), now).unwrap();
    state.checkpoint(id, state.revision, Checkpoint::BacklogResolved, now).unwrap();
    let result = state.operation.as_ref().unwrap().view(false, false, true);
    assert_eq!(result["phase"], "releasedUnverified");
    assert_eq!(result["rollbackState"], "failed");
    assert_eq!(result["daemonRuntimeRecovery"], json!({
        "online": 0, "unavailable": 1, "intentChanged": 0, "reason": "rollbackSourceRequired",
    }));
}

#[test]
fn force_released_final_replies_publish_once_after_terminal_and_report_retrying() {
    use crate::maintenance::inbox::{Input, Settlement, Source};
    use crate::management::v2::{model::*, native_events::final_reply_id, repository::{EventRepository, ReplayQuery}};

    let scratch = crate::test_support::waste_runtime_scale::Root::new("maintenance-final-reply");
    let root = scratch.path().canonicalize().unwrap();
    #[cfg(windows)]
    crate::platform::private_fs::secure_directory(&root).unwrap();
    let store = Store::open(root.clone(), "host-a".into()).unwrap();
    let events = EventRepository::open(root.join("events"), "host-a").unwrap();
    let now = Utc::now();
    let plan = Plan {
        plan_id: "private".into(), from_version: "old".into(), to_version: "new".into(),
        from_backend: "a".repeat(40), to_backend: "b".repeat(40), mode: Mode::BackendOnly,
    };
    let id = store.update(|state| {
        state.start(Actor { kind: ActorKind::Owner, id: "owner".into(), display_name: "Owner".into() }, StartOperation {
            request_id: "start".into(), plan_id: plan.plan_id.clone(), expected_backend: plan.from_backend.clone(),
            mode: Mode::BackendOnly, deadline: None,
        }, std::slice::from_ref(&plan), now)
    }).unwrap().operation_id;
    store.update(|state| state.checkpoint(id, state.revision, Checkpoint::AdmissionClosed, now)).unwrap();

    let make_reply = |session: &str, text: &str| {
        let mut event = PendingEvent {
            cutex_session_id: session.into(), host_id: "host-a".into(), source: EventSource::AppServer,
            schema: Some(AppServerSchema {
                protocol: "codex".into(), major_version: 1, version: "test".into(), sha256: "a".repeat(64),
                channel: AppServerSchemaChannel::Stable, capabilities: json!({}), extensions: vec![],
            }),
            correlation: EventCorrelation {
                runtime_generation: Some(1), thread_id: Some("thread".into()), turn_id: Some("turn".into()),
                item_id: Some("final".into()), ..Default::default()
            },
            native: Some(NativeMessage { kind: NativeMessageKind::Notification, message: json!({
                "method": "item/completed", "params": {"threadId": "thread", "turnId": "turn", "item": {
                    "id": "final", "type": "agentMessage", "phase": "final_answer", "text": text,
                }},
            }) }),
            cutex: None,
        };
        let event_id = final_reply_id(&event).unwrap().unwrap();
        event.correlation.management_request_id = Some(event_id.clone());
        store.hold_input(&Input {
            source: Source::FinalReply, event_id, recipient: session.into(), created_at: now,
            due_at: None, quota_window: None, payload: serde_json::to_value(&event).unwrap(),
        }, now).unwrap().unwrap();
        event
    };
    let fresh = make_reply("cutex.fresh", "fresh reply");
    let uncertain = make_reply("cutex.uncertain", "already durable");
    store.update(|state| {
        state.request_emergency_release(id, EmergencyRelease::OwnerForceRelease, now)?;
        state.release_abandoned_operation(id, Some(&plan.from_backend), true, None, now)
    }).unwrap();
    let op = store.read().unwrap().operation.unwrap();
    for handoff in store.handoff_heads(&op, now, 0).unwrap() {
        store.forward_completion(&handoff).unwrap();
    }
    store.update(|state| state.checkpoint(id, state.revision, Checkpoint::BacklogResolved, now)).unwrap();
    let two = store.ordinary_completions(now, 0).unwrap();
    assert_eq!(two.len(), 2);
    let replay = two.iter().find(|claim| claim.item.input.recipient == "cutex.uncertain").unwrap();
    store.publication_checkpoint(replay, &events.checkpoint().unwrap()).unwrap();
    let durable = events.append(uncertain).unwrap();
    store.settle_head(replay, Settlement::OutcomeUnknown, now).unwrap();
    assert!(release_final_reply_in(&store, replay, &events).unwrap().is_none());

    let claim = two.iter().find(|claim| claim.item.input.recipient == "cutex.fresh").unwrap();
    store.defer_ordinary_completion(claim, now).unwrap();
    assert!(store.ordinary_completions(now, 0).unwrap().is_empty());
    let later = now + TimeDelta::seconds(2);
    store.defer_ordinary_completion(claim, later).unwrap();
    let op = store.read().unwrap().operation.unwrap();
    assert_eq!(op.phase, Phase::Cancelled);
    let delivery = &op.sessions.iter().find(|row| row.session_id == "cutex.fresh").unwrap().delivery;
    assert_eq!((delivery.ordinary_pending, delivery.publication_failed, delivery.transferred), (1, 1, 0));
    assert!(store.ordinary_completions(later, 0).unwrap().is_empty());
    let retry = store.ordinary_completions(later + TimeDelta::seconds(4), 0).unwrap();
    let written = release_final_reply_in(&store, &retry[0], &events).unwrap().unwrap();
    assert_eq!(written.event_id, final_reply_id(&fresh).unwrap().unwrap());
    let page = events.page(ReplayQuery { stream_id: None, after: None, limit: 10, cutex_session_id: None }).unwrap();
    assert_eq!(page.events.iter().map(|event| event.event_id.as_str()).collect::<Vec<_>>(),
        [durable.event_id.as_str(), written.event_id.as_str()]);
    assert!(store.ordinary_completions(later + TimeDelta::minutes(1), 0).unwrap().is_empty());
    for row in store.read().unwrap().operation.unwrap().sessions {
        assert_eq!((row.delivery.released, row.delivery.ordinary_pending, row.delivery.publication_failed), (1, 0, 0));
    }
}

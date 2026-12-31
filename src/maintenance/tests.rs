use chrono::{TimeDelta, Utc};

use super::*;

fn actor(kind: ActorKind, id: &str) -> Actor {
    Actor {
        kind,
        id: id.into(),
        display_name: id.into(),
    }
}

fn plan() -> Plan {
    Plan {
        plan_id: "approved".into(),
        from_version: "r327".into(),
        to_version: "r328".into(),
        from_backend: "f".repeat(40),
        to_backend: "e".repeat(40),
        mode: Mode::BackendOnly,
    }
}

fn input(plan: &Plan) -> StartOperation {
    StartOperation {
        request_id: "start".into(),
        plan_id: plan.plan_id.clone(),
        expected_backend: plan.from_backend.clone(),
        mode: plan.mode,
        deadline: None,
    }
}

fn code(error: anyhow::Error) -> &'static str {
    error.downcast_ref::<Error>().unwrap().code
}

#[test]
fn maintenance_control_and_read_tools_do_not_join_the_dispatch_drain() {
    let asks = crate::asks::tools::PATH;
    assert!(!super::mcp::needs_dispatch_permit(super::mcp::PATH, b"{}"));
    assert!(!super::mcp::needs_dispatch_permit(
        asks,
        br#"{"tool":"delegation_read"}"#
    ));
    assert!(super::mcp::needs_dispatch_permit(
        asks,
        br#"{"tool":"agent_delegate"}"#
    ));
    assert!(super::mcp::needs_dispatch_permit(
        "/api/messages/send",
        b"{}"
    ));
    assert!(super::mcp::is_delegation_delivery(asks, br#"{"tool":"delegation_deliver"}"#));
    for tool in ["owner_notify", "artifact_publish"] {
        let call = serde_json::to_vec(&serde_json::json!({"tool":tool})).unwrap();
        assert!(super::mcp::is_completion_write(asks, &call));
        assert!(!super::mcp::is_completion_write("/api/messages/send", &call));
    }
    assert!(!super::mcp::is_completion_write(
        asks,
        br#"{"tool":"agent_delegate"}"#
    ));
}

#[test]
fn daemon_restore_permit_requires_the_current_operation_and_exact_stop_receipt() {
    let (_root, store) = scratch();
    let now = Utc::now();
    let plan = plan();
    let id = store.update(|state| {
        state.start(actor(ActorKind::Owner, "owner"), input(&plan), &[plan.clone()], now)
    }).unwrap().operation_id;
    let session = "cutex.stopped";
    let updated_at = "recorded-runtime-update";
    let request_id = takeover_restore_request_id(id, session, 7);
    let other_request_id = takeover_restore_request_id(uuid::Uuid::new_v4(), session, 7);
    // Persist synthetic checkpoints so the admission code reads them from disk.
    store.update(|state| {
        let op = state.operation.as_mut().unwrap();
        op.restoration_cohort.extend([session.into(), "cutex.no-receipt".into()]);
        op.confirmed_stops.insert(session.into(), ConfirmedStop { generation: 7, updated_at: updated_at.into() });
        state.bump_operation();
        Ok(())
    }).unwrap();

    let supervisor = store.supervise().unwrap().unwrap();
    let reserve = || store.reserve_takeover_restore(session, &request_id, Some(7), Some(updated_at));
    for phase in [Phase::Preparing, Phase::Draining, Phase::Snapshotting, Phase::Applying,
                  Phase::Verifying, Phase::Restoring, Phase::Recovering, Phase::Releasing] {
        store.update(|state| {
            state.operation.as_mut().unwrap().phase = phase;
            state.bump_operation();
            Ok(())
        }).unwrap();
        assert!(reserve().is_err(), "a held supervisor lock alone must not admit {phase:?}");
        supervisor.with_takeover_restore(id, || {
            let permit = reserve();
            assert_eq!(permit.is_ok(),
                matches!(phase, Phase::Applying | Phase::Verifying | Phase::Restoring | Phase::Recovering),
                "unexpected error in {phase:?}: {:?}", permit.as_ref().err());
            drop(permit);
            assert!(store.reserve_takeover_restore(session, &other_request_id, Some(7), Some(updated_at)).is_err());
            assert!(store.reserve_takeover_restore(session, &request_id, Some(8), Some(updated_at)).is_err());
            assert!(store.reserve_takeover_restore(session, &request_id, Some(7), Some("changed")).is_err());
            let no_receipt = takeover_restore_request_id(id, "cutex.no-receipt", 7);
            assert!(store.reserve_takeover_restore("cutex.no-receipt", &no_receipt, Some(7), Some(updated_at)).is_err());
        }).unwrap();
        assert!(reserve().is_err(), "completed restore pass must clear the marker");
        if matches!(phase, Phase::Applying | Phase::Verifying) {
            assert!(store.reserve_dispatch_for_restore(Some(session)).is_err());
        }
    }
    store.update(|state| {
        state.request_emergency_release(id, EmergencyRelease::OwnerForceRelease, now)?;
        Ok(())
    }).unwrap();
    supervisor.with_takeover_restore(uuid::Uuid::new_v4(), || assert!(reserve().is_err())).unwrap();
    supervisor.with_takeover_restore(id, || {
        assert!(reserve().is_ok(), "owner-forced Releasing may restore under its active marker");
        store.update(|state| state.release_abandoned_operation(id, Some(&plan.to_backend), true, None, now)).unwrap();
        assert!(reserve().is_err(), "recorded daemon release must close the permit before terminal phase");
    }).unwrap();
}

struct Scratch(std::path::PathBuf);
impl Drop for Scratch {
    fn drop(&mut self) {
        for name in [
            "state.json",
            "state.lock",
            "dispatch.lock",
            "supervisor.lock",
            "supervisor.json",
            "inbox-v1.sqlite3",
            "inbox-v1.sqlite3-wal",
            "inbox-v1.sqlite3-shm",
        ] {
            let _ = std::fs::remove_file(self.0.join(name));
        }
        let _ = std::fs::remove_dir(&self.0);
    }
}

fn scratch() -> (Scratch, Store) {
    let root =
        Scratch(std::env::temp_dir().join(format!("cutex-maintenance-{}", uuid::Uuid::new_v4())));
    let mut directory = std::fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        directory.mode(0o700);
    }
    directory.create(&root.0).unwrap();
    #[cfg(windows)]
    crate::platform::private_fs::secure_directory(&root.0).unwrap();
    let store = Store::open(root.0.clone(), "host-a".into()).unwrap();
    (root, store)
}

#[test]
fn dispatch_lease_drains_older_work_and_the_durable_epoch_blocks_new_work() {
    let (root, store) = scratch();
    let earlier_dispatch = store.reserve_dispatch().unwrap();
    assert!(super::admission::automatic_turn_holds_in(&store, ["a", "b"].into_iter()).unwrap().is_empty());
    let candidate = plan();
    let now = Utc::now();
    let supervisor = store.supervise().unwrap().unwrap();
    supervisor
        .publish(now, std::slice::from_ref(&candidate))
        .unwrap();
    assert!(store.supervisor_status(now).unwrap().is_some());
    assert!(store
        .supervisor_status(now + TimeDelta::seconds(15))
        .unwrap()
        .is_none());
    drop(supervisor);
    assert!(store.supervisor_status(now).unwrap().is_none());
    let receipt = store
        .update(|state| {
            state.start(
                actor(ActorKind::Owner, "owner"),
                input(&candidate),
                &[candidate],
                Utc::now(),
            )
        })
        .unwrap();
    assert!(store.try_dispatch_lock(true).unwrap().is_none());
    drop(earlier_dispatch);
    assert!(store.try_dispatch_lock(true).unwrap().is_some());
    // A newly opened handle (e.g. a restarted daemon) sees the same active
    // epoch, even though the old process and its lock are gone.
    let restarted = Store::open(root.0.clone(), "host-a".into()).unwrap();
    assert_eq!(super::admission::automatic_turn_holds_in(&restarted, ["a", "b"].into_iter()).unwrap().len(), 2);
    let Err(error) = restarted.reserve_dispatch() else {
        panic!("new delivery crossed maintenance")
    };
    assert_eq!(
        error.downcast_ref::<Hold>().unwrap().operation_id,
        Some(receipt.operation_id)
    );
}

#[test]
fn inbox_restarts_with_original_fifo_and_fences_release_receipts() {
    use super::inbox::{Input, Settlement, Source};
    let (root, store) = scratch();
    let now = Utc::now();
    let candidate = plan();
    let id = store
        .update(|state| {
            state.start(
                actor(ActorKind::Owner, "owner"),
                input(&candidate),
                &[candidate],
                now,
            )
        })
        .unwrap()
        .operation_id;
    let entry = |source, name: &str, recipient: &str| Input {
        source,
        event_id: name.into(),
        recipient: recipient.into(),
        created_at: now,
        due_at: None,
        quota_window: None,
        payload: serde_json::Value::Null,
    };
    let first = entry(Source::Alarm, "alarm-a", "recipient-a");
    let first_id = store.hold_input(&first, now).unwrap().unwrap().ordinal;
    assert_eq!(
        store.hold_input(&first, now).unwrap().unwrap().ordinal,
        first_id
    );
    store
        .hold_input(&entry(Source::OwnerInput, "later-a", "recipient-a"), now)
        .unwrap();
    store
        .hold_input(
            &entry(Source::DelegationResult, "result-b", "recipient-b"),
            now,
        )
        .unwrap();
    let ready = |name: &str| Session {
        session_id: name.into(),
        name: name.into(),
        runtime: "native".into(),
        generation: Some(8),
        turn_id: None,
        status: SessionStatus::Ready,
        blocking_reason: None,
        blocked_since: None,
        next_deadline: None,
        last_evidence_at: Some(now),
        delivery: Delivery::default(),
    };
    store
        .update(|state| {
            state.observe(
                id,
                state.revision,
                vec![
                    ready("recipient-a"),
                    ready("recipient-b"),
                    ready("recipient-c"),
                ],
                vec![],
                now,
            )?;
            for step in [
                Checkpoint::AdmissionClosed,
                Checkpoint::SnapshotFence {
                    inventory_complete: true,
                    active_turns: 0,
                    in_flight_dispatches: 0,
                    writers_stopped: true,
                },
                Checkpoint::BeforeApply,
                Checkpoint::CandidateApplied,
                Checkpoint::Healthy,
            ] {
                state.checkpoint(id, state.revision, step, now)?;
            }
            state.observe(
                id,
                state.revision,
                vec![
                    ready("recipient-a"),
                    ready("recipient-b"),
                    ready("recipient-c"),
                ],
                vec![],
                now,
            )?;
            state.checkpoint(id, state.revision, Checkpoint::EnterRelease, now)
        })
        .unwrap();
    let restarted = Store::open(root.0.clone(), "host-a".into()).unwrap();
    assert!(matches!(restarted.reserve_dispatch(), Err(error) if error.is::<Hold>()));
    assert!(restarted.reserve_dispatch_for_restore(Some("recipient-a")).is_ok());
    assert!(matches!(restarted.reserve_dispatch_for_restore(Some("not-in-cohort")), Err(error) if error.is::<Hold>()));
    let op = restarted.read().unwrap().operation.unwrap();
    assert!(restarted.reserve_dispatch_for(Some("recipient-a"), None).is_err());
    assert!(restarted.reserve_dispatch_for(Some("recipient-c"), None).is_ok());
    let held = super::admission::automatic_turn_holds_in(
        &restarted, ["recipient-a", "recipient-b", "recipient-c"].into_iter(),
    ).unwrap();
    assert!(held.contains("recipient-a") && held.contains("recipient-b"));
    assert!(!held.contains("recipient-c"));
    let (alarm_head, ()) = restarted
        .ready_release_head(&op, now, &[Source::Alarm], |_| Ok(Some(())))
        .unwrap()
        .unwrap();
    assert_eq!(alarm_head.ordinal, first_id);
    assert!(restarted
        .ready_release_head(&op, now, &[Source::OwnerInput], |_| Ok(Some(())))
        .unwrap()
        .is_none());
    let selected = restarted.next_head(&op, now).unwrap().unwrap();
    assert_eq!(selected.input.event_id, "result-b");
    assert!(restarted
        .claim_head(selected.clone(), 7, now)
        .unwrap()
        .is_none());
    let result = restarted.claim_head(selected, 8, now).unwrap().unwrap();
    let other = restarted.next_head(&op, now).unwrap().unwrap();
    assert_eq!(other.ordinal, first_id);
    assert!(restarted
        .claim_head(other.clone(), 8, now)
        .unwrap()
        .is_none());
    let next = now + TimeDelta::seconds(1);
    let alarm = restarted.claim_head(other, 8, next).unwrap().unwrap();
    assert!(restarted
        .reserve_claimed_bus_message(
            Source::Alarm,
            "recipient-a",
            8,
            "alarm-a",
            Some(&serde_json::Value::Null)
        )
        .unwrap()
        .is_some());
    assert!(restarted
        .reserve_claimed_bus_message(
            Source::JobCompletion,
            "recipient-a",
            8,
            "alarm-a",
            Some(&serde_json::Value::Null)
        )
        .unwrap()
        .is_none());
    restarted
        .settle_head(&result, Settlement::OutcomeUnknown, next)
        .unwrap();
    restarted
        .settle_head(&alarm, Settlement::Delivered, next)
        .unwrap();
    let claim_after_restart = store.unsettled_claims(id, 0, 8).unwrap();
    assert_eq!(claim_after_restart.len(), 1);
    assert_eq!(claim_after_restart[0].id, result.id);
    let expired = next + TimeDelta::seconds(60);
    let handoffs = restarted.handoff_heads(&op, expired, 0).unwrap();
    let uncertain = handoffs.iter().find(|handoff| handoff.item.input.event_id == "result-b").unwrap();
    assert_eq!(uncertain.claim_id.as_deref(), Some(result.id.to_string().as_str()));
    assert_eq!(
        restarted
            .next_head(&op, next)
            .unwrap()
            .unwrap()
            .input
            .event_id,
        "later-a"
    );
    let view = restarted.read().unwrap().operation.unwrap();
    assert_eq!(
        (
            view.sessions[0].delivery.released,
            view.sessions[0].delivery.pending
        ),
        (1, 1)
    );
    assert_eq!(view.sessions[1].delivery.pending, 1);
    assert_eq!(
        first.delay_minutes(&view, now + TimeDelta::seconds(60)),
        None
    );
    assert_eq!(
        first.delay_minutes(&view, now + TimeDelta::seconds(90)),
        Some(2)
    );

    let next = next + TimeDelta::seconds(1);
    let job = entry(Source::JobCompletion, "job-c", "recipient-c");
    let job = restarted.hold_input(&job, next).unwrap().unwrap();
    restarted
        .update(|state| state.observe(id, state.revision, vec![ready("recipient-c")], vec![], next))
        .unwrap();
    let claim = restarted.claim_head(job, 8, next).unwrap().unwrap();
    assert!(store
        .reserve_claimed_bus_message(
            Source::JobCompletion,
            "recipient-c",
            8,
            "job-c",
            Some(&serde_json::Value::Null)
        )
        .unwrap()
        .is_some());
    assert!(store
        .reserve_claimed_bus_message(
            Source::JobCompletion,
            "recipient-c",
            8,
            "job-c",
            Some(&serde_json::json!({"changed": true}))
        )
        .unwrap()
        .is_none());
    assert!(store
        .reserve_claimed_bus_message(Source::JobCompletion, "recipient-c", 9, "job-c", None)
        .unwrap()
        .is_none());
    assert!(store
        .reserve_claimed_bus_message(Source::JobCompletion, "recipient-a", 8, "job-c", None)
        .unwrap()
        .is_none());
    restarted
        .settle_head(&claim, Settlement::Delivered, next)
        .unwrap();
    assert!(store
        .reserve_claimed_bus_message(Source::JobCompletion, "recipient-c", 8, "job-c", None)
        .unwrap()
        .is_none());

    restarted
        .hold_input(&entry(Source::Alarm, "offline-alarm", "offline"), next)
        .unwrap();
    let offline = Session {
        status: SessionStatus::Offline,
        generation: None,
        ..ready("offline")
    };
    restarted
        .update(|state| state.observe(id, state.revision, vec![offline], vec![], next))
        .unwrap();
    restarted.return_offline_source(Source::Alarm).unwrap();
    let op = restarted.read().unwrap().operation.unwrap();
    let offline = op
        .sessions
        .iter()
        .find(|session| session.session_id == "offline")
        .unwrap();
    assert_eq!(offline.delivery.pending, 0);

    let later = next + TimeDelta::seconds(1);
    let reply = restarted
        .hold_input(&entry(Source::FinalReply, "reply-c", "recipient-c"), later)
        .unwrap()
        .unwrap();
    restarted
        .update(|state| {
            state.observe(
                id,
                state.revision,
                vec![ready("recipient-c")],
                vec![],
                later,
            )
        })
        .unwrap();
    let claim = restarted.claim_head(reply, 8, later).unwrap().unwrap();
    let marker = crate::management::v2::model::EventCheckpoint {
        stream_id: "test-stream".into(),
        sequence: 12,
        cursor: Some("reply-checkpoint".into()),
    };
    assert!(restarted
        .publication_checkpoint(&claim, &marker)
        .unwrap()
        .is_none());
    assert_eq!(
        store.saved_publication_checkpoint(&claim).unwrap(),
        Some(marker.clone())
    );
    assert_eq!(
        restarted.publication_checkpoint(&claim, &marker).unwrap(),
        Some(marker)
    );
    // Even after expiry a shared dispatcher must drain before handoff.
    // A dispatch that starts after the probe wins by changing the claim ID.
    restarted.update(|state| {
        state.observe(id, state.revision, vec![ready("recipient-a")], vec![], expired)
    }).unwrap();
    let shared = restarted.try_dispatch_lock(false).unwrap().unwrap();
    assert!(restarted.handoff_heads(&op, expired, 0).unwrap().is_empty());
    drop(shared);
    let owner_head = |db: &Store| {
        db.handoff_heads(&op, expired, 0).unwrap().into_iter()
            .find(|head| head.item.input.event_id == "later-a").unwrap()
    };
    let mut stale = owner_head(&restarted);
    let shared = restarted.try_dispatch_lock(false).unwrap().unwrap();
    let native = restarted.claim_head(stale.item.clone(), 8, expired).unwrap().unwrap();
    assert!(!store.reserve_owner_handoff(&mut stale).unwrap());
    assert!(!store.complete_handoff(&stale).unwrap());
    restarted.settle_head(&native, Settlement::ConfirmedNoWrite, expired).unwrap();
    drop(shared);

    // A crash between reserving the owner row and recording its queue
    // receipt must preserve the FIFO barrier without keeping a file open.
    let mut pending = owner_head(&restarted);
    assert!(store.reserve_owner_handoff(&mut pending).unwrap());
    assert!(store.try_dispatch_lock(true).unwrap().is_some());
    let later = expired + TimeDelta::seconds(2);
    let sibling = entry(Source::OwnerInput, "sibling-a", "recipient-a");
    let sibling = store.hold_input(&sibling, later).unwrap().unwrap();
    assert!(store.claim_head(pending.item.clone(), 8, later).unwrap().is_none());
    assert!(store.claim_head(sibling.clone(), 8, later).unwrap().is_none());
    let recovery = Store::open(root.0.clone(), "host-a".into()).unwrap();
    let mut recovered = owner_head(&recovery);
    assert!(recovery.reserve_owner_handoff(&mut recovered).unwrap());
    assert!(!store.complete_handoff(&pending).unwrap());
    assert!(recovery.complete_handoff(&recovered).unwrap());
    assert!(!recovery.complete_handoff(&recovered).unwrap());
    assert!(recovery.claim_head(sibling, 8, later).unwrap().is_some());
}

#[test]
fn owner_can_end_maintenance_with_an_unrecognized_running_image() {
    let (_root, store) = scratch();
    let now = Utc::now();
    let candidate = plan();
    let id = store.update(|state| {
        state.start(actor(ActorKind::Owner, "owner"), input(&candidate), &[candidate.clone()], now)
    }).unwrap().operation_id;
    store.update(|state| state.checkpoint(id, state.revision, Checkpoint::AdmissionClosed, now)).unwrap();
    let completion = store.reserve_completion_write().unwrap();
    assert!(store.try_dispatch_lock(true).unwrap().is_none());
    drop(completion);
    store.update(|state| {
        state.request_emergency_release(id, super::EmergencyRelease::OwnerForceRelease, now)
    }).unwrap();
    assert!(matches!(store.reserve_dispatch(), Err(error) if error.is::<Hold>()));
    store.update(|state| state.release_abandoned_operation(id, Some("other-image"), false, None, now)).unwrap();
    let operation = store.read().unwrap().operation.unwrap();
    assert_eq!(operation.phase, super::Phase::Releasing);
    assert_eq!(operation.view(true, true, true)["daemonRelease"]["backend"], "other-image");
    store.update(|state| state.checkpoint(id, state.revision, Checkpoint::BacklogResolved, now)).unwrap();
    assert_eq!(store.read().unwrap().operation.unwrap().phase, super::Phase::Cancelled);
    assert!(store.reserve_dispatch().is_ok());
}

#[test]
fn releasing_forwards_completion_writes_and_isolates_a_malformed_sibling() {
    use super::inbox::{Input, Settlement, Source};
    let (_root, store) = scratch();
    let candidate = plan();
    let now = Utc::now();
    let entry = |source, event_id: &str, recipient: &str| Input {
        source, event_id: event_id.into(), recipient: recipient.into(), created_at: now,
        due_at: None, quota_window: None, payload: serde_json::Value::Null,
    };
    let id = store.update(|state| state.start(actor(ActorKind::Owner, "owner"), input(&candidate), &[candidate.clone()], now))
        .unwrap().operation_id;
    store.update(|state| state.checkpoint(id, state.revision, Checkpoint::AdmissionClosed, now)).unwrap();
    let first = store.hold_input(&entry(Source::FinalReply, "bad", "recipient"), now).unwrap().unwrap();
    store.hold_input(&entry(Source::FinalReply, "reply", "recipient"), now).unwrap().unwrap();
    store.hold_input(&entry(Source::DelegationWrite, "answer", "handler"), now).unwrap().unwrap();
    let db = rusqlite::Connection::open(store.root.join(crate::store::domain::MAINTENANCE_INBOX.path)).unwrap();
    db.execute("UPDATE inbox SET payload=?1 WHERE ordinal=?2", rusqlite::params![&b"unrecognized record"[..], first.ordinal]).unwrap();
    drop(db);
    store.update(|state| {
        state.request_emergency_release(id, super::EmergencyRelease::OwnerForceRelease, now)?;
        state.release_abandoned_operation(id, Some(&candidate.from_backend), false, None, now)
    }).unwrap();
    for _ in 0..2 {
        let op = store.read().unwrap().operation.unwrap();
        for handoff in store.handoff_heads(&op, now, 0).unwrap() {
            store.forward_completion(&handoff).unwrap();
        }
    }
    store.update(|state| {
        let op = state.operation.as_mut().unwrap();
        store.update_delivery_counts(op)?;
        assert_eq!(op.sessions.iter().map(|row| row.delivery.quarantined).sum::<u64>(), 1);
        state.checkpoint(id, state.revision, Checkpoint::BacklogResolved, now)
    }).unwrap();
    let claims = store.ordinary_completions(now, 0).unwrap();
    assert_eq!(claims.iter().map(|claim| claim.item.input.event_id.as_str()).collect::<Vec<_>>(), ["reply", "answer"]);
    for claim in claims {
        store.settle_head(&claim, Settlement::Delivered, now).unwrap();
    }
    assert!(store.ordinary_completions(now, 0).unwrap().is_empty());
}

#[test]
fn drain_deadline_cannot_cancel_cutover_and_daemon_can_finish_abandoned_apply() {
    let mut state = State::empty("host-a");
    let now = Utc::now();
    let candidate = plan();
    let id = state.start(actor(ActorKind::Owner, "owner"), input(&candidate), &[candidate.clone()], now)
        .unwrap().operation_id;
    let late = now + chrono::TimeDelta::minutes(30);
    state.checkpoint(id, state.revision, Checkpoint::AdmissionClosed, now).unwrap();
    state.checkpoint(id, state.revision, Checkpoint::SnapshotFence {
        inventory_complete: true, active_turns: 0, in_flight_dispatches: 0, writers_stopped: true,
    }, now).unwrap();
    for (checkpoint, expected) in [
        (Checkpoint::BeforeApply, super::Phase::Applying),
        (Checkpoint::CandidateApplied, super::Phase::Verifying),
    ] {
        assert!(state.request_emergency_release(id, super::EmergencyRelease::Deadline, late).is_err());
        state.checkpoint(id, state.revision, checkpoint, late).unwrap();
        assert_eq!(state.operation.as_ref().unwrap().phase, expected);
    }
    let mut abandoned: State = serde_json::from_value(serde_json::to_value(&state).unwrap()).unwrap();
    abandoned.release_abandoned_operation(id, Some(&candidate.to_backend), true, None, late).unwrap();
    abandoned.checkpoint(id, abandoned.revision, Checkpoint::BacklogResolved, late).unwrap();
    assert_eq!(abandoned.operation.unwrap().phase, super::Phase::Completed);
    for (running, expected) in [
        (&candidate.from_backend, super::Phase::RolledBack),
        (&candidate.to_backend, super::Phase::ReleasedUnverified),
    ] {
        let mut abandoned: State = serde_json::from_value(serde_json::to_value(&state).unwrap()).unwrap();
        abandoned.checkpoint(id, abandoned.revision, Checkpoint::Recover, late).unwrap();
        abandoned.release_abandoned_operation(id, Some(running), true, None, late).unwrap();
        abandoned.checkpoint(id, abandoned.revision, Checkpoint::BacklogResolved, late).unwrap();
        assert_eq!(abandoned.operation.unwrap().phase, expected);
    }
    state.checkpoint(id, state.revision, Checkpoint::Healthy, late).unwrap();
    state.checkpoint(id, state.revision, Checkpoint::EnterRelease, late).unwrap();
    state.checkpoint(id, state.revision, Checkpoint::BacklogResolved, late).unwrap();
    assert_eq!(state.operation.unwrap().phase, super::Phase::Completed);
}

#[test]
fn start_replay_and_permissions_are_bound_to_the_current_session_grant() {
    let mut state = State::empty("host-a");
    let candidate = plan();
    let now = Utc::now();
    let session = actor(ActorKind::Session, "cutex.session");
    let plans = std::slice::from_ref(&candidate);
    assert_eq!(
        code(
            state
                .start(session.clone(), input(&candidate), plans, now)
                .unwrap_err()
        ),
        "permission_denied"
    );
    let grant = state
        .change_grant(
            &session.id,
            GrantChange {
                expected_revision: 0,
                permissions: [Permission::Start].into(),
            },
        )
        .unwrap();
    let first = state
        .start(session.clone(), input(&candidate), plans, now)
        .unwrap();
    assert_eq!(
        state
            .start(session.clone(), input(&candidate), &[], now)
            .unwrap(),
        first
    );
    let mut changed = input(&candidate);
    changed.deadline = Some(now + TimeDelta::minutes(15));
    assert_eq!(
        code(
            state
                .start(session.clone(), changed, plans, now)
                .unwrap_err()
        ),
        "maintenance_request_conflict"
    );
    assert!(!state.allowed(&session, Permission::Interrupt));
    assert!(!state.allowed(
        &actor(ActorKind::Session, "cutex.another"),
        Permission::Start
    ));
    state
        .change_grant(
            &session.id,
            GrantChange {
                expected_revision: grant.revision,
                permissions: Default::default(),
            },
        )
        .unwrap();
    assert_eq!(
        code(
            state
                .start(session, input(&candidate), plans, now)
                .unwrap_err()
        ),
        "permission_denied"
    );
}

#[test]
fn a_separate_cancel_grant_and_current_revision_are_required() {
    let mut state = State::empty("host-a");
    let candidate = plan();
    let now = Utc::now();
    let owner = actor(ActorKind::Owner, "owner");
    let session = actor(ActorKind::Session, "cutex.session");
    let receipt = state
        .start(owner.clone(), input(&candidate), &[candidate], now)
        .unwrap();
    let grant = state
        .change_grant(
            &session.id,
            GrantChange {
                expected_revision: 0,
                permissions: [Permission::Start, Permission::Interrupt].into(),
            },
        )
        .unwrap();
    let command = Command {
        request_id: "cancel".into(),
        expected_revision: receipt.revision,
        action: Action::Cancel,
        deadline: None,
        target: None,
    };
    assert_eq!(
        code(
            state
                .command(session.clone(), receipt.operation_id, command.clone(), now)
                .unwrap_err()
        ),
        "permission_denied"
    );
    state
        .change_grant(
            &session.id,
            GrantChange {
                expected_revision: grant.revision,
                permissions: [Permission::Start, Permission::Cancel].into(),
            },
        )
        .unwrap();
    state
        .checkpoint(
            receipt.operation_id,
            receipt.revision,
            Checkpoint::AdmissionClosed,
            now,
        )
        .unwrap();
    assert_eq!(
        code(
            state
                .command(session.clone(), receipt.operation_id, command.clone(), now)
                .unwrap_err()
        ),
        "maintenance_revision_conflict"
    );
    let command = Command {
        expected_revision: state.revision,
        ..command
    };
    let cancelled = state
        .command(session.clone(), receipt.operation_id, command.clone(), now)
        .unwrap();
    assert_eq!(
        state
            .command(session, receipt.operation_id, command, now)
            .unwrap(),
        cancelled
    );
    assert_eq!(cancelled.phase, Phase::Draining);
    state
        .checkpoint(
            receipt.operation_id,
            cancelled.revision,
            Checkpoint::CancelledBeforeCutover,
            now,
        )
        .unwrap();
    state
        .checkpoint(
            receipt.operation_id,
            state.revision,
            Checkpoint::EnterRelease,
            now,
        )
        .unwrap();
    state
        .checkpoint(
            receipt.operation_id,
            state.revision,
            Checkpoint::BacklogResolved,
            now,
        )
        .unwrap();
    assert_eq!(state.operation.unwrap().phase, Phase::Cancelled);
}

#[test]
fn supervisor_interrupt_reserves_once_and_never_reissues_an_uncertain_send() {
    let mut state = State::empty("host-a");
    let now = Utc::now();
    let owner = actor(ActorKind::Owner, "owner");
    let candidate = plan();
    let receipt = state
        .start(owner.clone(), input(&candidate), &[candidate], now)
        .unwrap();
    let id = receipt.operation_id;
    state
        .checkpoint(id, receipt.revision, Checkpoint::AdmissionClosed, now)
        .unwrap();
    let target = Target {
        session_id: "cutex.target".into(),
        generation: 3,
        turn_id: "turn-1".into(),
    };
    state
        .observe(
            id,
            state.revision,
            vec![Session {
                session_id: target.session_id.clone(),
                name: "Target".into(),
                runtime: "kimi".into(),
                generation: Some(target.generation),
                turn_id: Some(target.turn_id.clone()),
                status: SessionStatus::WaitingForTurn,
                blocking_reason: Some("active_turn".into()),
                blocked_since: Some(now),
                next_deadline: None,
                last_evidence_at: Some(now),
                delivery: Delivery::default(),
            }],
            vec![],
            now,
        )
        .unwrap();
    let command = Command {
        request_id: "same-interrupt".into(),
        expected_revision: state.revision,
        action: Action::InterruptAgent,
        deadline: None,
        target: Some(target.clone()),
    };
    state.command(owner, id, command, now).unwrap();
    assert!(
        matches!(state.claim_interrupt(id, "same-interrupt").unwrap(),
        InterruptClaim::Reserved(held) if held == target)
    );
    assert!(matches!(
        state.claim_interrupt(id, "same-interrupt").unwrap(),
        InterruptClaim::Existing(InterruptState::Sending)
    ));
    state
        .finish_interrupt(id, "same-interrupt", InterruptState::OutcomeUnknown)
        .unwrap();
    assert!(matches!(
        state.claim_interrupt(id, "same-interrupt").unwrap(),
        InterruptClaim::Existing(InterruptState::OutcomeUnknown)
    ));
    assert!(state.operation.unwrap().pending_commands().is_empty());
}

#[test]
fn drain_timeout_and_active_turns_cannot_authorize_snapshot() {
    let mut state = State::empty("host-a");
    let candidate = plan();
    let now = Utc::now();
    let receipt = state
        .start(
            actor(ActorKind::Owner, "owner"),
            input(&candidate),
            &[candidate],
            now,
        )
        .unwrap();
    let id = receipt.operation_id;
    state
        .checkpoint(id, receipt.revision, Checkpoint::AdmissionClosed, now)
        .unwrap();
    let late = now + TimeDelta::minutes(11);
    state
        .observe(id, state.revision, Vec::new(), Vec::new(), late)
        .unwrap();
    let timed_out = state.revision;
    state
        .observe(id, timed_out, Vec::new(), Vec::new(), late)
        .unwrap();
    assert_eq!(state.revision, timed_out);
    assert_eq!(state.pending_notices.len(), 2);
    let timeout_id = format!("host-a/{id}/drainTimedOut");
    let notice = &state.pending_notices[&timeout_id];
    assert_eq!(notice["eventId"], timeout_id);
    assert_eq!(notice["phase"], "draining");
    state.acknowledge_notice(&timeout_id);
    state
        .observe(id, timed_out, Vec::new(), Vec::new(), late)
        .unwrap();
    assert_eq!(state.pending_notices.len(), 1);
    for (inventory_complete, active_turns, in_flight_dispatches, writers_stopped) in [
        (true, 1, 0, true),
        (true, 0, 1, true),
        (false, 0, 0, true),
        (true, 0, 0, false),
    ] {
        assert!(state
            .checkpoint(
                id,
                timed_out,
                Checkpoint::SnapshotFence {
                    inventory_complete,
                    active_turns,
                    in_flight_dispatches,
                    writers_stopped,
                },
                late
            )
            .is_err());
        assert_eq!(state.operation.as_ref().unwrap().phase, Phase::Draining);
        assert_eq!(state.revision, timed_out);
    }
    state
        .checkpoint(
            id,
            timed_out,
            Checkpoint::SnapshotFence {
                inventory_complete: true,
                active_turns: 0,
                in_flight_dispatches: 0,
                writers_stopped: true,
            },
            late,
        )
        .unwrap();
    assert_eq!(state.operation.as_ref().unwrap().phase, Phase::Snapshotting);
}

fn begin_release_for_test(store: &Store, request: &str, at: Timestamp) -> uuid::Uuid {
    let candidate = plan();
    store
        .update(|state| {
            let mut start = input(&candidate);
            start.request_id = request.into();
            let id = state
                .start(
                    actor(ActorKind::Owner, "owner"),
                    start,
                    std::slice::from_ref(&candidate),
                    at,
                )?
                .operation_id;
            state.observe(
                id,
                state.revision,
                vec![Session {
                    session_id: "recipient".into(),
                    name: "Recipient".into(),
                    runtime: "native".into(),
                    generation: Some(2),
                    turn_id: None,
                    status: SessionStatus::Ready,
                    blocking_reason: None,
                    blocked_since: None,
                    next_deadline: None,
                    last_evidence_at: Some(at),
                    delivery: Delivery::default(),
                }],
                vec![],
                at,
            )?;
            for step in [
                Checkpoint::AdmissionClosed,
                Checkpoint::SnapshotFence {
                    inventory_complete: true,
                    active_turns: 0,
                    in_flight_dispatches: 0,
                    writers_stopped: true,
                },
                Checkpoint::BeforeApply,
                Checkpoint::CandidateApplied,
                Checkpoint::Healthy,
                Checkpoint::EnterRelease,
            ] {
                state.checkpoint(id, state.revision, step, at)?;
            }
            Ok(id)
        })
        .unwrap()
}

#[test]
fn a_source_retry_gets_a_new_ordinal_in_a_later_maintenance_operation() {
    use super::inbox::{Input, Settlement, Source};
    let (root, store) = scratch();
    let now = Utc::now();
    let begin = |request: &str, at| begin_release_for_test(&store, request, at);
    let held = |event_id: &str| Input {
        source: Source::Alarm,
        event_id: event_id.into(),
        recipient: "recipient".into(),
        created_at: now,
        due_at: Some(now),
        quota_window: None,
        payload: serde_json::json!("same text"),
    };
    let original = begin("first-operation", now);
    let transferred = store.hold_input(&held("retry"), now).unwrap().unwrap();
    let delivered = store.hold_input(&held("success"), now).unwrap().unwrap();
    let first_claim = store
        .claim_head(transferred.clone(), 2, now)
        .unwrap()
        .unwrap();
    store
        .settle_head(&first_claim, Settlement::Transferred, now)
        .unwrap();
    let later = now + TimeDelta::seconds(1);
    let done_claim = store
        .claim_head(delivered.clone(), 2, later)
        .unwrap()
        .unwrap();
    store
        .settle_head(&done_claim, Settlement::Delivered, later)
        .unwrap();
    let supervisor = store.supervise().unwrap().unwrap();
    let revision = store.read().unwrap().revision;
    let (scan, operation) = store.begin_source_scan().unwrap().unwrap();
    assert_eq!(operation.operation_id, original);
    assert!(supervisor.checkpoint(original, revision, Checkpoint::BacklogResolved, later).is_err());
    drop(scan);
    supervisor.checkpoint(original, revision, Checkpoint::BacklogResolved, later).unwrap();
    assert!(store.begin_source_scan().unwrap().is_none());

    // Exercise the same migration path as files from the original schema,
    // including their globally unique source-id index and existing receipts.
    let raw = rusqlite::Connection::open(root.0.join("inbox-v1.sqlite3")).unwrap();
    raw.execute_batch("CREATE UNIQUE INDEX original_identity ON inbox(source,event_id,recipient); PRAGMA user_version=0;").unwrap();
    drop(raw);

    let second = begin("second-operation", later);
    let retried = store.hold_input(&held("retry"), later).unwrap().unwrap();
    assert_eq!(retried.operation_id, second);
    assert!(retried.ordinal > delivered.ordinal);
    assert_eq!(retried.input.created_at, now);
    assert_eq!(
        store
            .hold_input(&held("retry"), later)
            .unwrap()
            .unwrap()
            .ordinal,
        retried.ordinal
    );
    let original_receipt = store.hold_input(&held("success"), later).unwrap().unwrap();
    assert_eq!(original_receipt.operation_id, original);
    assert_eq!(original_receipt.ordinal, delivered.ordinal);
    let view = store.read().unwrap().operation.unwrap();
    assert_eq!(view.sessions[0].delivery.pending, 1);
}

#[test]
fn readiness_timeout_releases_other_sessions_but_keeps_unresolved_backlog() {
    let mut state = State::empty("host-a");
    let candidate = plan();
    let now = Utc::now();
    let receipt = state
        .start(
            actor(ActorKind::Owner, "owner"),
            input(&candidate),
            &[candidate],
            now,
        )
        .unwrap();
    let id = receipt.operation_id;
    for step in [
        Checkpoint::AdmissionClosed,
        Checkpoint::SnapshotFence {
            inventory_complete: true,
            active_turns: 0,
            in_flight_dispatches: 0,
            writers_stopped: true,
        },
        Checkpoint::BeforeApply,
        Checkpoint::CandidateApplied,
        Checkpoint::Healthy,
    ] {
        state.checkpoint(id, state.revision, step, now).unwrap();
    }
    let unavailable = Session {
        session_id: "cutex.session".into(),
        name: "Agent".into(),
        runtime: "kimi".into(),
        generation: None,
        turn_id: None,
        status: SessionStatus::Unavailable,
        blocking_reason: Some("not_connected".into()),
        blocked_since: Some(now),
        next_deadline: None,
        last_evidence_at: Some(now),
        delivery: Delivery {
            pending: 1,
            ..Delivery::default()
        },
    };
    state
        .observe(
            id,
            state.revision,
            vec![unavailable.clone()],
            Vec::new(),
            now,
        )
        .unwrap();
    assert!(state
        .checkpoint(id, state.revision, Checkpoint::EnterRelease, now)
        .is_err());
    let late = now + TimeDelta::minutes(5);
    state
        .checkpoint(id, state.revision, Checkpoint::EnterRelease, late)
        .unwrap();
    assert!(state
        .checkpoint(id, state.revision, Checkpoint::Recover, late)
        .is_err());
    assert!(state
        .checkpoint(id, state.revision, Checkpoint::BacklogResolved, late)
        .is_err());
    let delivered = Session {
        delivery: Delivery {
            released: 1,
            ..Delivery::default()
        },
        status: SessionStatus::Ready,
        ..unavailable
    };
    state
        .observe(id, state.revision, vec![delivered], Vec::new(), late)
        .unwrap();
    state
        .checkpoint(id, state.revision, Checkpoint::BacklogResolved, late)
        .unwrap();
    assert_eq!(state.operation.unwrap().phase, Phase::Completed);
}

#[test]
fn owner_handoff_crash_never_requeues_an_unknown_send_or_strands_the_next_epoch() {
    use super::inbox::{Input, Settlement, Source};
    for unknown in [false, true] {
        let (root, store) = scratch();
        let now = Utc::now();
        let id = begin_release_for_test(&store, "original", now);
        let input_row = |event_id: &str| Input {
            source: Source::OwnerInput,
            event_id: event_id.into(),
            recipient: "recipient".into(),
            created_at: now,
            due_at: None,
            quota_window: None,
            payload: serde_json::json!({"requestId":event_id}),
        };
        let first = store.hold_input(&input_row("first"), now).unwrap().unwrap();
        let next = store.hold_input(&input_row("next"), now).unwrap().unwrap();
        let native = store.claim_head(first.clone(), 2, now).unwrap().unwrap();
        if unknown {
            store
                .settle_head(&native, Settlement::OutcomeUnknown, now)
                .unwrap();
        }
        let late = now + TimeDelta::seconds(61);
        let head = |db: &Store| {
            let op = db.read().unwrap().operation.unwrap();
            db.handoff_heads(&op, late, 0)
                .unwrap()
                .into_iter()
                .next()
                .unwrap()
        };
        let mut first_head = head(&store);
        assert!(first_head.was_dispatched);
        assert!(!store.reserve_owner_handoff(&mut first_head).unwrap());
        // Simulate death before recording any owner-queue handoff receipt.
        let restarted = Store::open(root.0.clone(), "host-a".into()).unwrap();
        let current = head(&restarted);
        assert!(current.was_dispatched);
        let claims = restarted.unsettled_claims(id, 0, 10).unwrap();
        assert_eq!(claims.len(), 1);
        assert_eq!(claims[0].id, native.id);
        assert_eq!(claims[0].generation, 2);
        assert!(restarted
            .claim_head(next.clone(), 2, late)
            .unwrap()
            .is_none());
        assert!(restarted.quarantine_unknown_owner(&current).unwrap());
        assert!(!restarted.quarantine_unknown_owner(&current).unwrap());
        let raw = rusqlite::Connection::open(root.0.join("inbox-v1.sqlite3")).unwrap();
        let saved: (String, String, String) = raw
            .query_row(
                "SELECT state,claim_id,generation FROM inbox WHERE ordinal=?1",
                [first.ordinal],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(
            saved,
            ("quarantined".into(), native.id.to_string(), "2".into())
        );
        drop(raw);
        let mut pending = head(&restarted);
        assert_eq!(pending.item.ordinal, next.ordinal);
        assert!(!pending.was_dispatched);
        assert!(restarted.reserve_owner_handoff(&mut pending).unwrap());
        let recovery = Store::open(root.0.clone(), "host-a".into()).unwrap();
        let supervisor = recovery.supervise().unwrap().unwrap();
        let revision = recovery.read().unwrap().revision;
        assert!(supervisor
            .checkpoint(id, revision, Checkpoint::BacklogResolved, late)
            .is_err());
        let candidate = plan();
        let mut replacement = input(&candidate);
        replacement.request_id = "premature".into();
        let error = recovery
            .update(|state| {
                state.start(
                    actor(ActorKind::Owner, "owner"),
                    replacement,
                    &[candidate],
                    late,
                )
            })
            .unwrap_err();
        assert_eq!(code(error), "maintenance_in_progress");
        let mut recovered = head(&recovery);
        assert!(recovery.reserve_owner_handoff(&mut recovered).unwrap());
        assert!(!store.complete_handoff(&pending).unwrap());
        assert!(recovery.complete_handoff(&recovered).unwrap());
        let revision = recovery.read().unwrap().revision;
        supervisor
            .checkpoint(id, revision, Checkpoint::BacklogResolved, late)
            .unwrap();
        let second = begin_release_for_test(&recovery, "next-epoch", late);
        assert_ne!(second, id);
        let prior = recovery
            .hold_input(&input_row("first"), late)
            .unwrap()
            .unwrap();
        assert_eq!(prior.ordinal, first.ordinal);
        assert_eq!(prior.operation_id, id);
        let fresh = recovery
            .hold_input(&input_row("fresh"), late)
            .unwrap()
            .unwrap();
        assert!(recovery.claim_head(fresh, 2, late).unwrap().is_some());
    }
}

use super::*;
use crate::asks::store::tests::{new_ask, temp_store, TARGET};
use crate::config::instance::{scoped_test_selection, Selection};
use crate::store::db::WriteBusy;
use std::time::Duration;

#[test]
fn offline_enqueue_waits_outside_ask_for_local_and_peer_writer() {
    for expected in [WriteBusy::LocalWriter, WriteBusy::Sqlite] {
        let (asks, dir) = temp_store("enqueue-no-ask-hold");
        // Enqueue rechecks dispositions through the selected instance after
        // each busy or stale plan. Selection is local to each calling thread.
        let selection = Selection::Custom(dir.join("instance"));
        let _instance = scoped_test_selection(selection.clone());
        asks.with_state(|s| {
            s.wait_cancel.insert(TARGET.into(), 1);
        })
        .unwrap();
        let holder = asks.queue_repository().unwrap();
        let submit = asks.queue_repository().unwrap();
        let (busy_tx, busy_rx) = std::sync::mpsc::channel();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            let contend = || {
                scope.spawn(move || {
                    let _instance = scoped_test_selection(selection);
                    enqueue::ON_BUSY.set(Some(busy_tx));
                    let result =
                        submit.enqueue_from_submit(TARGET, "thread", "req", &params("offline"));
                    done_tx.send(result).unwrap();
                });
                assert_eq!(
                    busy_rx.recv_timeout(Duration::from_secs(10)).unwrap(),
                    expected
                );
                assert!(ask_lock_is_free(&dir));
                assert!(done_rx.try_recv().is_err());
                // A real independent ask write can finish before the owner
                // writer is released. This edit changes no numbered items.
                asks.with_state(|s| {
                    s.wait_cancel.insert(TARGET.into(), 2);
                })
                .unwrap();
            };
            match expected {
                WriteBusy::LocalWriter => holder
                    .db
                    .write(|_| {
                        contend();
                        Ok(())
                    })
                    .unwrap(),
                WriteBusy::Sqlite => {
                    let peer = rusqlite::Connection::open(holder.db.path()).unwrap();
                    peer.execute_batch("BEGIN IMMEDIATE").unwrap();
                    contend();
                    peer.execute_batch("ROLLBACK").unwrap();
                }
            }
            assert!(matches!(
                done_rx
                    .recv_timeout(Duration::from_secs(10))
                    .unwrap()
                    .unwrap(),
                QueueEnqueueDecision::Queued(_)
            ));
        });
        drop(holder);
        let reopened = asks.queue_repository().unwrap();
        assert!(matches!(
            reopened
                .enqueue_from_submit(TARGET, "thread", "again", &params("offline"))
                .unwrap(),
            QueueEnqueueDecision::Deduplicated(_)
        ));
        assert_eq!(reopened.list(TARGET).unwrap().1.len(), 1);
        drop(reopened);
        fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn explicit_queue_survives_unrelated_ask_writes_after_every_plan() {
    use crate::asks::store::AskStore;
    use std::cell::Cell;
    use std::rc::Rc;

    fn interleave(asks: AskStore, runs: Rc<Cell<u32>>) {
        enqueue::AFTER_PLAN.set(Some(Box::new(move || {
            let n = runs.get() + 1;
            runs.set(n);
            let mut other = new_ask(&format!("unrelated-{n}"), "busy agent");
            // Each write stays below the per-target queue cap even on
            // the old path, which exhausted all 64 planning attempts.
            other.target_cutex_session_id = format!("cutex.other-{n}");
            asks.with_state(|s| {
                s.create_ask(other, Utc::now()).unwrap();
            })
            .unwrap();
            if n < 65 {
                interleave(asks, runs);
            }
        })));
    }

    let (asks, dir) = temp_store("enqueue-other-session");
    asks.with_state(|s| {
        s.wait_cancel.insert(TARGET.into(), 1);
    })
    .unwrap();
    let repo = asks.queue_repository().unwrap();
    let runs = Rc::new(Cell::new(0));
    interleave(asks.clone(), runs.clone());
    let input = params("explicit queue");
    let result = repo.enqueue_from_submit(TARGET, "thread", "request", &input);
    enqueue::AFTER_PLAN.take();
    assert!(matches!(result.unwrap(), QueueEnqueueDecision::Queued(_)));
    assert_eq!(runs.get(), 1);
    drop(repo);
    let reopened = asks.queue_repository().unwrap();
    assert!(matches!(
        reopened.enqueue(TARGET, "thread", "retry", &input).unwrap(),
        QueueEnqueueDecision::Deduplicated(_)
    ));
    assert_eq!(reopened.list(TARGET).unwrap().1.len(), 1);
    drop(reopened);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn enqueue_proof_rejects_both_sides_of_an_ask_retarget() {
    let (asks, dir) = temp_store("enqueue-ask-retarget");
    let id = asks
        .with_state(|s| {
            s.create_ask(new_ask("retarget", "first"), Utc::now())
                .unwrap()
                .0
                .ask_id
        })
        .unwrap();
    let before = asks.enqueue_snapshot().unwrap();
    asks.with_state(|s| {
        s.asks.get_mut(&id).unwrap().target_cutex_session_id = "cutex.other".into();
    })
    .unwrap();
    for target in [TARGET, "cutex.other"] {
        assert!(asks
            .commit_enqueue::<()>(target, &before, || panic!("ask entered or left this queue"))
            .unwrap()
            .is_none());
    }
    assert_eq!(
        asks.commit_enqueue("cutex.third", &before, || Ok(())).unwrap(),
        Some(())
    );
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn offline_enqueue_replans_when_numbering_changes_behind_its_snapshot() {
    let (asks, dir) = temp_store("enqueue-numbering");
    asks.with_state(|s| {
        s.wait_cancel.insert(TARGET.into(), 1);
    })
    .unwrap();
    let repo = asks.queue_repository().unwrap();
    let other = repo.ask_store();
    enqueue::AFTER_PLAN.set(Some(Box::new(move || {
        assert!(ask_lock_is_free(other.dir()));
        other
            .with_state(|s| {
                s.create_ask(new_ask("before", "earlier"), Utc::now())
                    .unwrap();
            })
            .unwrap();
    })));
    repo.enqueue_from_submit(TARGET, "thread", "request", &params("later"))
        .unwrap();
    let state = repo.dump();
    let rows = &state.sessions[TARGET].admission.snapshot.items;
    assert_eq!(
        rows.iter().map(|r| r.kind.as_str()).collect::<Vec<_>>(),
        ["ask", "owner"]
    );
    drop(repo);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn offline_enqueue_rechecks_first_seen_and_stop_before_bypassing_pause() {
    let (asks, dir) = temp_store("enqueue-stop");
    let repo = asks.queue_repository().unwrap();
    let mut p = params("before stop");
    p.strategy = UserInputStrategy::Auto;
    repo.register_identity(TARGET, &p).unwrap();
    let pause = asks.queue_repository().unwrap();
    enqueue::AFTER_PLAN.set(Some(Box::new(move || {
        pause
            .stop_queue(TARGET, Some("stopped-turn".into()), true)
            .unwrap();
    })));
    let QueueEnqueueDecision::Queued(item) = repo
        .enqueue_from_submit(TARGET, "thread", "req", &p)
        .unwrap()
    else {
        panic!("missing enqueue");
    };
    assert!(!item.bypass_pause);
    drop(repo);
    let repo = asks.queue_repository().unwrap();
    assert!(repo.next_flushable(TARGET, false).unwrap().is_none());
    assert!(repo.resume(TARGET).unwrap().is_some());
    assert_eq!(
        repo.next_flushable(TARGET, false)
            .unwrap()
            .unwrap()
            .2
            .queue_id,
        item.queue_id
    );
    drop(repo);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn unread_steer_rejects_late_unknown_and_commits_duplicate_recovery_once() {
    let (asks, dir) = temp_store("enqueue-steer");
    let repo = asks.queue_repository().unwrap();
    let input = params("steer");
    let id = &input.client_user_message_id;
    let accepted = InputDelivery::Accepted {
        thread_id: "thread".into(),
        turn_id: Some("turn".into()),
        accepted_at: Utc::now().to_rfc3339(),
    };
    let unknown = InputDelivery::Unknown {
        thread_id: "thread".into(),
        since: Utc::now().to_rfc3339(),
    };
    repo.enqueue(TARGET, "thread", "req", &input).unwrap();
    assert!(repo
        .set_delivery(TARGET, id, None, Some(accepted.clone()))
        .unwrap());
    let other = asks.queue_repository().unwrap();
    let change = (id.clone(), accepted.clone(), unknown.clone());
    enqueue::AFTER_PLAN.set(Some(Box::new(move || {
        assert!(other
            .set_delivery(TARGET, &change.0, Some(&change.1), Some(change.2))
            .unwrap());
    })));
    let recover =
        || repo.enqueue_unread_steer_after_stop(TARGET, "thread", "recover", &input, &accepted);
    assert!(recover().unwrap_err().is::<QueueInputAlreadySubmitted>());
    assert_eq!(repo.delivery(TARGET, id).unwrap().as_ref(), Some(&unknown));
    assert!(repo.pause_state(TARGET).unwrap().is_none());
    assert!(repo
        .set_delivery(TARGET, id, Some(&unknown), Some(accepted.clone()))
        .unwrap());
    assert!(matches!(
        recover().unwrap(),
        QueueEnqueueDecision::Deduplicated(_)
    ));
    assert!(recover().unwrap_err().is::<QueueInputAlreadySubmitted>());
    drop(repo);
    let reopened = asks.queue_repository().unwrap();
    assert!(reopened.delivery(TARGET, id).unwrap().is_none());
    assert_eq!(
        reopened
            .pause_state(TARGET)
            .unwrap()
            .unwrap()
            .turn_id
            .as_deref(),
        Some("turn")
    );
    assert_eq!(reopened.list(TARGET).unwrap().1.len(), 1);
    drop(reopened);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn offline_enqueue_prunes_expired_identity_in_the_same_session() {
    let (asks, dir) = temp_store("enqueue-prune");
    let repo = asks.queue_repository().unwrap();
    repo.register_identity(TARGET, &params("old")).unwrap();
    repo.register_identity(TARGET, &params_with_id("other", "old"))
        .unwrap();
    repo.mutate(|state| {
        for identity in state
            .sessions
            .get_mut(TARGET)
            .unwrap()
            .identities
            .values_mut()
        {
            identity.first_seen_at = (Utc::now() - chrono::Duration::days(40)).to_rfc3339();
        }
        Ok(())
    })
    .unwrap();
    assert!(matches!(
        repo.enqueue_from_submit(TARGET, "thread", "req", &params("new"))
            .unwrap(),
        QueueEnqueueDecision::Queued(_)
    ));
    assert_eq!(repo.dump().sessions[TARGET].identities.len(), 1);
    assert_eq!(
        repo.register_identity(TARGET, &params("new")).unwrap(),
        ClientIdentityDecision::Existing
    );
    drop(repo);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn offline_enqueue_expiry_is_bounded_but_never_misses_the_requested_identity() {
    let (asks, dir) = temp_store("enqueue-expiry-batch");
    let repo = asks.queue_repository().unwrap();
    let input = params_with_id("z-target", "new");
    repo.register_identity(TARGET, &params_with_id("z-target", "old"))
        .unwrap();
    repo.mutate(|store| {
        let identities = &mut store.sessions.get_mut(TARGET).unwrap().identities;
        let mut old = identities["z-target"].clone();
        old.first_seen_at = (Utc::now() - chrono::Duration::days(40)).to_rfc3339();
        for n in 0..24 {
            identities.insert(format!("history-{n}"), old.clone());
        }
        identities.insert("z-target".into(), old);
        Ok(())
    })
    .unwrap();
    assert!(matches!(
        repo.enqueue_from_submit(TARGET, "thread", "req", &input)
            .unwrap(),
        QueueEnqueueDecision::Queued(_)
    ));
    assert_eq!(repo.dump().sessions[TARGET].identities.len(), 9);
    assert_eq!(
        repo.register_identity(TARGET, &input).unwrap(),
        ClientIdentityDecision::Existing
    );
    assert_eq!(repo.dump().sessions[TARGET].identities.len(), 1);
    drop(repo);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn first_enqueue_holds_the_ask_barrier_even_before_the_first_ask() {
    let (asks, dir) = temp_store("first-enqueue-barrier");
    let empty = asks.enqueue_snapshot().unwrap();
    assert_eq!(
        asks.commit_enqueue(TARGET, &empty, || Ok(ask_lock_is_free(&dir)))
            .unwrap(),
        Some(false)
    );
    asks.with_state(|state| {
        state.wait_cancel.insert(TARGET.into(), 1);
    })
    .unwrap();
    assert!(asks
        .commit_enqueue::<()>(TARGET, &empty, || panic!("stale plan"))
        .unwrap()
        .is_none());
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn offline_enqueue_rejects_unverified_and_orphaned_asks_before_and_after_planning() {
    let (asks, dir) = temp_store("enqueue-damaged-asks");
    let repo = asks.queue_repository().unwrap();
    let empty = asks.enqueue_snapshot().unwrap();
    asks.with_state(|s| {
        s.wait_cancel.insert(TARGET.into(), 1);
    })
    .unwrap();
    let path = dir.join(crate::management::v2::hot_store::DATABASE_FILE);
    let db = rusqlite::Connection::open(path).unwrap();
    for damage in [
        "UPDATE hot_store_meta SET verified=0 WHERE store='asks'",
        "PRAGMA foreign_keys=OFF; UPDATE hot_store_meta SET store='orphan' WHERE store='asks'",
    ] {
        db.execute_batch(damage).unwrap();
        assert!(asks
            .commit_enqueue::<()>(TARGET, &empty, || panic!("unverified plan"))
            .is_err());
        assert!(repo
            .enqueue(TARGET, "thread", "request", &params("blocked"))
            .is_err());
        assert!(repo.list(TARGET).unwrap().1.is_empty());
    }
    drop(db);
    drop(repo);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn interrupt_offline_exhausts_64_queue_plans_without_committing() {
    use std::cell::Cell;
    use std::rc::Rc;
    fn interleave(other: UserInputRepository, runs: Rc<Cell<u32>>) {
        enqueue::AFTER_PLAN.set(Some(Box::new(move || {
            let n = runs.get() + 1;
            runs.set(n);
            other
                .stop_queue(TARGET, Some(format!("new-stop-{n}")), true)
                .unwrap();
            if n < 64 {
                interleave(other, runs);
            }
        })));
    }

    let (asks, dir) = temp_store("interrupt-64");
    let _instance = scoped_test_selection(Selection::Custom(dir.join("instance")));
    let repo = asks.queue_repository().unwrap();
    let p = params("interrupted");
    let id = &p.client_user_message_id;
    repo.register_identity(TARGET, &p).unwrap();
    let prior = InputDelivery::Accepted {
        thread_id: "thread".into(),
        turn_id: Some("turn".into()),
        accepted_at: Utc::now().to_rfc3339(),
    };
    assert!(repo
        .set_delivery(TARGET, id, None, Some(prior.clone()))
        .unwrap());
    let runs = Rc::new(Cell::new(0));
    interleave(asks.queue_repository().unwrap(), runs.clone());
    let transfer = |queue: &UserInputRepository| {
        queue.enqueue_after_interrupt(
            TARGET,
            "thread",
            "interrupt",
            &p,
            Some(&prior),
            Some("turn"),
        )
    };
    let error = transfer(&repo).unwrap_err();
    enqueue::AFTER_PLAN.take();
    assert_eq!(runs.get(), 64, "early exit while replanning: {error:#}");
    assert!(
        error.is::<crate::asks::pause_admission::Deferred>(),
        "{error:#}"
    );
    eprintln!("interrupt offline: {} stale plans, {error}", runs.get());
    drop(repo);
    let reopened = asks.queue_repository().unwrap();
    assert_eq!(
        reopened.delivery(TARGET, id).unwrap().as_ref(),
        Some(&prior)
    );
    assert!(reopened.list(TARGET).unwrap().1.is_empty());
    // Reopen after exhaustion and commit once. Reusing the stale
    // acceptance cannot undo the history check or create a second item.
    assert!(matches!(
        transfer(&reopened).unwrap(),
        QueueEnqueueDecision::Queued(_)
    ));
    drop(reopened);
    let reopened = asks.queue_repository().unwrap();
    assert!(transfer(&reopened)
        .unwrap_err()
        .is::<QueueInputAlreadySubmitted>());
    assert!(matches!(reopened.delivery(TARGET, id).unwrap(),
        Some(InputDelivery::Accepted { turn_id: Some(turn), .. }) if turn == "interruptSend:turn"));
    assert_eq!(reopened.list(TARGET).unwrap().1.len(), 1);
    drop(reopened);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn interrupt_offline_replan_rechecks_revoked_sender_before_transfer() {
    if crate::test_support::test_runs_in_private_home(
        "management::v2::user_input::tests::enqueue_contention::interrupt_offline_replan_rechecks_revoked_sender_before_transfer",
    ) { return; }
    use crate::management::{
        client_tokens::{ClientTokenStore, DeviceScope},
        users,
        v2::owner_interrupt_ingress,
    };
    let tokens = ClientTokenStore::open_default().unwrap();
    let id = tokens
        .issue_scoped("offline test", DeviceScope::Full)
        .unwrap()
        .token_id;
    assert!(users::UserStore::beside(&tokens)
        .principal_for_token(&id)
        .is_owner());
    let _owner = users::authenticated_owner_request(true);
    let _input = users::authenticated_owner_input(true);
    let _sender = owner_interrupt_ingress::enter_sender(
        TARGET,
        "cutex/input/interruptSend",
        &json!({}),
        Some(&id),
    )
    .unwrap();
    let (asks, dir) = temp_store("interrupt-revoke");
    let repo = asks.queue_repository().unwrap();
    let p = params("revoke between plans");
    let message = &p.client_user_message_id;
    let prior = InputDelivery::Accepted {
        thread_id: "thread".into(),
        turn_id: Some("turn".into()),
        accepted_at: Utc::now().to_rfc3339(),
    };
    repo.register_identity(TARGET, &p).unwrap();
    assert!(repo
        .set_delivery(TARGET, message, None, Some(prior.clone()))
        .unwrap());
    let other = asks.queue_repository().unwrap();
    enqueue::AFTER_PLAN.set(Some(Box::new(move || {
        other.stop_queue(TARGET, Some("stop".into()), true).unwrap();
        assert!(tokens.revoke(&id).unwrap());
    })));
    let error = repo
        .enqueue_after_interrupt(TARGET, "thread", "request", &p, Some(&prior), Some("turn"))
        .unwrap_err();
    assert_eq!(
        error
            .downcast_ref::<UserInputExecutionError>()
            .unwrap()
            .code,
        "owner_authorization_revoked"
    );
    drop(repo);
    let reopened = asks.queue_repository().unwrap();
    assert_eq!(reopened.delivery(TARGET, message).unwrap(), Some(prior));
    assert!(reopened.list(TARGET).unwrap().1.is_empty());
    drop(reopened);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn interrupt_offline_commits_owner_priority_with_the_history_guard() {
    for barrier in ["ordinary", "in_flight", "ask"] {
        let (asks, dir) = temp_store("offline-owner-priority");
        let repo = asks.queue_repository().unwrap();
        for id in ["q0", "q1"] {
            repo.enqueue(TARGET, "thread", id, &params_with_id(id, id)).unwrap();
        }
        if barrier == "in_flight" {
            assert!(repo.set_delivery(TARGET, "q1", None, Some(InputDelivery::Sending {
                thread_id: "thread".into(), since: Utc::now().to_rfc3339(),
            })).unwrap());
        }
        if barrier == "ask" {
            asks.with_state(|state| {
                state.create_ask(new_ask("between", "work"), Utc::now()).unwrap();
            }).unwrap();
        }
        let p = params_with_id("m1", "interrupted");
        repo.register_identity(TARGET, &p).unwrap();
        let prior = InputDelivery::Accepted {
            thread_id: "thread".into(), turn_id: Some("turn".into()), accepted_at: Utc::now().to_rfc3339(),
        };
        assert!(repo.set_delivery(TARGET, "m1", None, Some(prior.clone())).unwrap());
        let QueueEnqueueDecision::Queued(item) = repo.enqueue_after_interrupt(
            TARGET, "thread", "req", &p, Some(&prior), Some("turn"),
        ).unwrap() else { panic!("expected a new queue row") };
        // No follow-up write is allowed to repair the queue after restart.
        drop(repo);
        let repo = asks.queue_repository().unwrap();
        let (_, queued) = repo.list(TARGET).unwrap();
        let ids: Vec<_> = queued.iter().map(|item| item.client_user_message_id.as_str()).collect();
        let expected = if barrier == "ordinary" { ["m1", "q0", "q1"] } else { ["q0", "q1", "m1"] };
        assert_eq!(ids, expected, "{barrier}");
        assert!(item.bypass_pause);
        assert_eq!(queued[item.position as usize].queue_id, item.queue_id);
        assert!(queued[item.position as usize].bypass_pause);
        let snapshot = repo.numbered_admission(TARGET).unwrap();
        assert!(snapshot.items.iter().filter(|row| row.kind == "owner").map(|row| &row.id)
            .eq(queued.iter().map(|row| &row.queue_id)));
        if barrier == "ask" {
            assert_eq!(snapshot.items[2].kind, "ask");
        }
        assert!(matches!(repo.delivery(TARGET, "m1").unwrap(),
            Some(InputDelivery::Accepted { turn_id: Some(turn), .. }) if turn == "interruptSend:turn"));
        // The ordinary queue editor still cannot move a guarded delivery.
        if barrier == "ordinary" {
            let error = repo.move_admission_item(TARGET, &item.queue_id, snapshot.order_revision, None, false).unwrap_err();
            assert!(matches!(error.downcast_ref::<QueueMoveError>(), Some(QueueMoveError::DeliveryBlocked(_))));
        }
        drop(repo);
        fs::remove_dir_all(dir).unwrap();
    }
}

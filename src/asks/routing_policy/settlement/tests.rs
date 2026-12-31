use super::*;
use crate::asks::{
    lifecycle,
    model::{CloseOutcome, ExecutionState},
    routing_policy::{RoutingActor, RoutingRef},
    store::{
        tests::{new_ask, temp_store, REQUESTER, TARGET},
        AskStore,
    },
};
use chrono::{DateTime, Utc};

fn at() -> DateTime<Utc> {
    "2026-10-23T00:00:00Z".parse().unwrap()
}

pub(crate) fn attach_review(s: &mut AskState, id: &str, key: &str) {
    let host = integration::local_host_id();
    let ask = s.asks.get_mut(id).unwrap();
    ask.routing_approval_id = Some(key.into());
    s.routing.approvals.insert(
        key.into(),
        RoutingApproval {
            id: key.into(),
            project_id: ask.project_id.clone().unwrap(),
            delegation_ref: RoutingRef::new(&host, id).unwrap(),
            request_digest: ask
                .routing_request
                .as_ref()
                .map(|r| r.digest().unwrap())
                .unwrap_or_else(|| "test-digest".into()),
            policy_revision: 0,
            authority_epoch: 3,
            revision: 1,
            state: ApprovalState::Pending,
            requested_by: RoutingActor::Agent {
                reference: RoutingRef::new(host, REQUESTER).unwrap(),
                name: None,
            }
            .audit(),
            decided_by: None,
            decision_authority: None,
            decision_note: None,
            created_at: at(),
            decided_at: None,
        },
    );
}

fn create(s: &mut AskState, key: &str) -> String {
    let id = s.create_ask(new_ask(key, "review"), at()).unwrap().0.ask_id;
    attach_review(s, &id, key);
    id
}
fn close(s: &mut AskState, id: &str, outcome: CloseOutcome, execution: ExecutionState) {
    s.update_ask(id, at(), |a| {
        a.execution = execution;
        a.closed = Some(outcome);
        a.closed_at = Some(crate::asks::now_rfc3339(at()));
    })
    .unwrap();
}
fn assert_cancelled_record(s: &AskState, key: &str) {
    let a = &s.routing.approvals[key];
    assert_eq!((a.state, a.revision), (ApprovalState::Cancelled, 2));
    assert!(a.decided_by.is_none() && a.decided_at.is_none() && a.decision_authority.is_none());
    assert!(!pending(s, a, &integration::local_host_id()));
}
fn assert_cancelled(s: &AskState, key: &str) {
    assert_cancelled_record(s, key);
    assert_eq!(
        s.notices
            .iter()
            .filter(|n| n.method == integration::ROUTING_CHANGED
                && n.params["resourceId"] == key
                && n.params["revision"] == 2)
            .count(),
        1
    );
}

#[test]
fn transaction_covers_direct_close_stop_interruption_and_supersession() {
    let (store, _dir) = temp_store("routing-close");
    let (a, b, c, d) = store
        .with_state(|s| {
            (
                create(s, "answer"),
                create(s, "stop"),
                create(s, "interrupt"),
                create(s, "indirect"),
            )
        })
        .unwrap();
    store
        .with_state(|s| {
            close(s, &a, CloseOutcome::Completed, ExecutionState::Answered);
            crate::asks::tools::close_in_state(s, None, &b, "stop", false, at()).unwrap();
            s.update_ask(&c, at(), |ask| ask.execution = ExecutionState::Interrupted);
            let ask = s.asks.get_mut(&d).unwrap();
            ask.execution = ExecutionState::Interrupted;
            ask.closed = Some(CloseOutcome::Stopped);
            ask.closed_at = Some(crate::asks::now_rfc3339(at()));
        })
        .unwrap();
    let state = store.snapshot().unwrap();
    for key in ["answer", "stop", "indirect"] {
        assert_cancelled(&state, key);
    }
    assert!(pending(
        &state,
        &state.routing.approvals["interrupt"],
        &integration::local_host_id()
    ));
    store
        .with_state(|s| {
            let mut next = new_ask("follow-up", "after interruption");
            next.follow_up_of = Some(c.clone());
            s.create_ask(next, at()).unwrap();
        })
        .unwrap();
    let state = store.snapshot().unwrap();
    assert_eq!(state.asks[&c].closed, Some(CloseOutcome::Superseded));
    assert_cancelled(&state, "interrupt");
}

#[test]
fn requester_archive_preserves_live_work_target_archive_closes_it() {
    let (store, _dir) = temp_store("routing-retirement");
    let id = store.with_state(|s| create(s, "retired")).unwrap();
    assert!(lifecycle::settle_retired_target(&store, REQUESTER, at())
        .unwrap()
        .is_empty());
    let state = store.snapshot().unwrap();
    assert!(pending(
        &state,
        &state.routing.approvals["retired"],
        &integration::local_host_id()
    ));
    assert_eq!(
        lifecycle::settle_retired_target(&store, TARGET, at()).unwrap(),
        vec![id]
    );
    assert_cancelled(&store.snapshot().unwrap(), "retired");
}

#[test]
fn legacy_sweep_is_paged_and_preserves_unknown_foreign_and_decided_rows() {
    let host = integration::local_host_id();
    let mut state = AskState::default();
    for i in 0..PAGE + 1 {
        let id = create(&mut state, &format!("a{i:03}"));
        close(
            &mut state,
            &id,
            CloseOutcome::Completed,
            ExecutionState::Failed,
        );
    }
    let live = create(&mut state, "live");
    let missing = create(&mut state, "missing");
    state.asks.remove(&missing);
    for key in [
        "foreign",
        "replaced",
        "other",
        "approved",
        "denied",
        "stale",
        "cancelled",
    ] {
        let id = create(&mut state, key);
        close(
            &mut state,
            &id,
            CloseOutcome::Completed,
            ExecutionState::Failed,
        );
        let a = state.routing.approvals.get_mut(key).unwrap();
        match key {
            "foreign" => a.delegation_ref = RoutingRef::new("different-host", id).unwrap(),
            "replaced" => state.asks.get_mut(&id).unwrap().routing_approval_id = Some("new".into()),
            "other" => a.project_id = "other".into(),
            _ => {
                a.state = match key {
                    "approved" => ApprovalState::Approved,
                    "denied" => ApprovalState::Denied,
                    "stale" => ApprovalState::Stale,
                    _ => ApprovalState::Cancelled,
                };
                a.decision_note = Some("keep history".into());
            }
        }
    }
    let original = state.routing.approvals.clone();
    assert!(!pending(&state, &original["a000"], &host));
    assert!(current(&state.asks[&live], &original["live"], &host));
    sweep(&mut state, &host, |_| Ok(vec![])).unwrap();
    assert!(needs_sweep(&state));
    assert_cancelled_record(&state, "a000");
    assert_eq!(
        state
            .notices
            .iter()
            .filter(|n| n.method == integration::ROUTING_CHANGED)
            .count(),
        1
    );
    assert_eq!(
        state.routing.approvals["a064"].state,
        ApprovalState::Pending
    );
    let saved = state.clone();
    assert!(sweep(&mut state, &host, |_| anyhow::bail!("cold unavailable")).is_err());
    assert_eq!(state, saved);
    sweep(&mut state, &host, |ids| {
        assert_eq!(ids, &[missing.as_str()]);
        Ok(vec![])
    })
    .unwrap();
    assert_cancelled_record(&state, "a064");
    assert_eq!(
        state
            .notices
            .iter()
            .filter(|n| n.method == integration::ROUTING_CHANGED)
            .count(),
        2
    );
    for (key, approval) in &original {
        if !key
            .strip_prefix('a')
            .is_some_and(|n| n.parse::<usize>().is_ok())
        {
            assert_eq!(approval, &state.routing.approvals[key]);
        }
    }
    let completed = state.clone();
    sweep(&mut state, &host, |_| panic!("repeated migration")).unwrap();
    assert_eq!(state, completed);
}

#[test]
fn durable_sweep_reads_cold_history_without_promoting_or_mutating_the_ask() {
    // Delivery routing reads the default ownership store even for a private AskStore.
    if crate::test_support::test_runs_in_private_home(
        "asks::routing_policy::settlement::tests::durable_sweep_reads_cold_history_without_promoting_or_mutating_the_ask",
    ) {
        return;
    }
    let (store, dir) = temp_store("routing-legacy");
    // Simulate the old transaction by restoring the routing singleton
    // after the ask is already closed. No new closure to reconcile.
    let (id, approval) = store
        .with_state(|s| {
            let id = create(s, "old");
            close(s, &id, CloseOutcome::Completed, ExecutionState::Failed);
            // A failed delegation has a durable terminal delivery. The
            // archiver correctly retains it until its reader acknowledges it.
            assert_eq!(
                crate::asks::delivery::settle_for_ask(s, REQUESTER, &id, None, "read", at()),
                1
            );
            s.notices.clear();
            (id, s.routing.approvals.remove("old").unwrap())
        })
        .unwrap();
    let original = store.snapshot().unwrap().asks[&id].clone();
    assert_eq!(
        store
            .archive_before_incremental(at() + chrono::Duration::days(1))
            .unwrap()
            .asks,
        1
    );
    store
        .with_state(|s| {
            s.routing.approvals.insert("old".into(), approval);
        })
        .unwrap();
    assert!(store.snapshot().unwrap().asks.is_empty());
    store.sweep_closed_reviews().unwrap();
    drop(store);
    let store = AskStore::at(&dir);
    let done = store.snapshot().unwrap();
    assert!(!needs_sweep(&done));
    assert_cancelled_record(&done, "old");
    assert_eq!(done.notices.len(), 1);
    assert_eq!(done.notices[0].method, integration::ROUTING_CHANGED);
    assert_eq!(
        done.notices[0].params,
        serde_json::json!({
            "projectId":"alpha","resourceId":"routing-approval-sweep","revision":done.revision
        })
    );
    assert!(done.asks.is_empty());
    assert_eq!(
        store.readonly_history_snapshot().unwrap().asks[&id],
        original
    );
    store.sweep_closed_reviews().unwrap();
    assert_eq!(store.snapshot().unwrap(), done);
}

#[test]
fn sweep_coalesces_mixed_projects_and_sends_nothing_for_unchanged_pages() {
    let host = integration::local_host_id();
    let mut state = AskState::default();
    for i in 0..800 {
        let key = format!("review-{i:04}");
        // Distribute the 200 open delegations across real-sized queues.
        let mut input = new_ask(&key, "review");
        input.target_cutex_session_id = format!("cutex.00000000-0000-0000-0000-{:012}", i % 8);
        if i % 2 == 1 {
            input.project_id = Some("beta".into());
        }
        let id = state.create_ask(input, at()).unwrap().0.ask_id;
        attach_review(&mut state, &id, &key);
        if i < 600 {
            close(
                &mut state,
                &id,
                CloseOutcome::Completed,
                ExecutionState::Failed,
            );
        }
    }
    state.notices.clear();
    for page in 1..=13 {
        assert!(needs_sweep(&state));
        sweep(&mut state, &host, |_| Ok(vec![])).unwrap();
        state.revision += 1; // AskStore advances once per committed page.
        assert_eq!(state.notices.len(), page.min(10));
        if page <= 10 {
            let notice = state.notices.last().unwrap();
            assert_eq!(notice.method, integration::ROUTING_CHANGED);
            assert_eq!(
                notice.params,
                serde_json::json!({
                    "projectId":null,"resourceId":"routing-approval-sweep","revision":state.revision
                })
            );
        }
    }
    assert!(!needs_sweep(&state));
    assert_eq!(
        state
            .routing
            .approvals
            .values()
            .filter(|a| a.state == ApprovalState::Cancelled)
            .count(),
        600
    );
    assert_eq!(
        state
            .routing
            .approvals
            .values()
            .filter(|a| a.state == ApprovalState::Pending)
            .count(),
        200
    );
    sweep(&mut state, &host, |_| panic!("completed sweep")).unwrap();
    assert_eq!(state.notices.len(), 10);
}

#[test]
fn reopening_before_the_sweep_cannot_revive_the_old_review() {
    let (store, _dir) = temp_store("routing-reopen");
    let (id, approval) = store
        .with_state(|s| {
            let id = create(s, "legacy");
            close(s, &id, CloseOutcome::Completed, ExecutionState::Failed);
            (id, s.routing.approvals.remove("legacy").unwrap())
        })
        .unwrap();
    store
        .with_state(|s| {
            s.routing.approvals.insert("legacy".into(), approval);
        })
        .unwrap();
    let saved = store.snapshot().unwrap();
    assert!(!pending(
        &saved,
        &saved.routing.approvals["legacy"],
        &integration::local_host_id()
    ));
    assert_eq!(
        saved.routing.approvals["legacy"].state,
        ApprovalState::Pending
    );
    store
        .with_state(|s| crate::asks::awaits::reopen(s, &id, None, Some("retry"), at()).unwrap())
        .unwrap();
    let active = store.snapshot().unwrap();
    assert!(active.asks[&id].is_open());
    assert_cancelled(&active, "legacy");
}

#[test]
fn overflow_aborts_close_and_migration_before_any_cancellation() {
    let (store, _dir) = temp_store("routing-overflow");
    let (one, two) = store
        .with_state(|s| {
            let ids = (create(s, "one"), create(s, "two"));
            s.routing.approvals.get_mut("two").unwrap().revision = 9_007_199_254_740_991;
            ids
        })
        .unwrap();
    let mut before = store.snapshot().unwrap();
    let end = |s: &mut AskState| {
        for id in [&one, &two] {
            close(s, id, CloseOutcome::Completed, ExecutionState::Failed);
        }
    };
    assert!(store.with_state(end).is_err());
    assert_eq!(store.snapshot().unwrap(), before);
    end(&mut before);
    let saved = before.clone();
    assert!(sweep(&mut before, &integration::local_host_id(), |_| Ok(vec![])).is_err());
    assert_eq!(before, saved);
}

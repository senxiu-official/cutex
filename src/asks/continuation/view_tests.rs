use super::*;
use crate::asks::{
    lineage::{DelegationRef, NodeAccess, ReadScope, ResumeContinuationBlocker, TreeSnapshot},
    model::{AttemptRecord, AttemptState, DeliveryState},
    routing_policy::{integration::local_host_id, RoutingActor, RoutingContext},
    store::{
        tests::{new_ask, temp_store, REQUESTER, TARGET},
        AskState,
    },
};
use crate::management::v2::schema_export::{assert_valid, validator};
use serde_json::{json, Value};

fn node(state: &AskState, id: &str, mut access: NodeAccess) -> Value {
    access.visible = true;
    access.available = true;
    let host = local_host_id();
    let scope = ReadScope {
        caller: "owner".into(),
        project: Some("alpha".into()),
        permission_revision: 1,
        resources: [(DelegationRef::new(&host, id).unwrap(), access)].into(),
    };
    let mut snapshot = TreeSnapshot::capture(state, &state.lineage, &host, &scope, None).unwrap();
    let page = snapshot.page("owner", 1, None, 100).unwrap();
    let row = &page["nodes"][0];
    assert_valid(
        "continuation-approvals",
        "treeAllowedActions",
        &row["allowedActions"],
    );
    if !row["continuation"].is_null() {
        let c = &row["continuation"];
        assert_valid("continuation-approvals", "treeContinuation", c);
        assert_eq!(c["canResume"], row["allowedActions"]["resumeContinuation"]);
        assert_eq!(
            c["resumeBlockedReason"],
            row["allowedActions"]["resumeContinuationBlockedReason"]
        );
    }
    row.clone()
}

fn setup(state: &mut AskState) -> String {
    let id = state
        .create_ask(new_ask("view", "stage"), time())
        .unwrap()
        .0
        .ask_id;
    state.update_ask(&id, time(), |ask| {
        let mut attempt = AttemptRecord::submitting(1, "native".into(), 1, time().to_rfc3339());
        attempt.state = AttemptState::Yielded;
        ask.attempts.push(attempt);
        ask.bounded_continuation = waiting();
    });
    id
}

#[test]
fn implicit_after_child_visibility_and_legacy_null_times() {
    let mut state = AskState::default();
    let id = setup(&mut state);
    let row = node(&state, &id, NodeAccess::default());
    let c = &row["continuation"];
    assert_eq!(c["waitKind"], "after");
    for field in [
        "pausedAt",
        "pauseReason",
        "deadlineAt",
        "lastProgressAt",
        "notification",
        "approval",
    ] {
        assert_eq!(c.get(field), Some(&Value::Null));
    }
    assert_eq!(c["resumeBlockedReason"], "noApprovalAuthority");
    assert!(c["sourceAttemptId"].is_null());
    state.update_ask(&id, at(10), |ask| {
        let r = ask.bounded_continuation.current.as_mut().unwrap();
        r.declaration.wake = Some(WakeCondition::Children {
            children: vec![ChildRef {
                kind: ChildKind::Delegation,
                id: "hidden-child".into(),
            }],
            until: Until::Any,
        });
    });
    let row = node(&state, &id, NodeAccess::default());
    assert_eq!(row["continuation"]["waitKind"], "children");
    assert!(row["continuation"]["waitingFor"].is_null());
    assert!(!row.to_string().contains("hidden-child"));
    let detail = crate::asks::view::owner_view(&state, &state.asks[&id]);
    assert_eq!(
        detail["boundedContinuation"]["current"]["declaration"]["wake"]["kind"],
        "children"
    );
    assert!(detail["boundedContinuation"].get("actions").is_none());
}

#[test]
fn peer_receipt_is_not_delivery_and_never_discloses_the_peer() {
    let mut state = AskState::default();
    let id = setup(&mut state);
    state.update_ask(&id, at(50), |ask| {
        ask.requester = crate::asks::model::Requester::Peer {
            peer_id: "hidden-peer".into(),
            cutex_session_id: "hidden-session".into(),
            name: Some("hidden-name".into()),
            label: "hidden-label".into(),
        };
        let data = &mut ask.bounded_continuation;
        assert!(data.pause(LimitReason::Stall, None));
        let record = data.current.as_mut().unwrap();
        record.paused_at = Some(at(50));
        record.peer_accepted_at = Some(at(51));
    });
    let row = node(
        &state,
        &id,
        NodeAccess {
            continuation_approval: Some(json!({"digest":"hidden-digest"})),
            ..Default::default()
        },
    );
    let c = &row["continuation"];
    assert_eq!(c["notification"]["state"], "peerAccepted");
    assert!(c["notification"]["recipientLabel"].is_null());
    assert!(c["approval"].is_null());
    assert!(!row.to_string().contains("hidden-"));
}

#[test]
fn settled_receipt_survives_partial_views_without_granting_resume() {
    let (store, dir) = temp_store("continuation-public");
    let ctx = RoutingContext {
        project_id: "alpha".into(),
        current_director: None,
        authority_epoch: 3,
        actor: RoutingActor::Owner,
        operator_may_route: false,
    };
    let id = store
        .with_state(|state| {
            let id = setup(state);
            state.update_ask(&id, at(30), |ask| {
                let data = &mut ask.bounded_continuation;
                let r = data.current.as_mut().unwrap();
                r.empty_wakes = STALL_WAKES;
                r.last_progress_at = Some(at(10));
                assert!(data.pause(LimitReason::Stall, None));
            });
            runtime::changed_and_notice(state, &id, None, at(30));
            approval::sync_one(state, &id, Some(&ctx), at(30));
            let ask = state.asks[&id].clone();
            let notice = stall::current(&ask).unwrap();
            let key = ask
                .bounded_continuation
                .stall_delivery_id
                .clone()
                .unwrap_or_else(|| {
                    crate::asks::delivery::record_state_delivery(state, &ask, "test-stall", at(31))
                        .unwrap()
                });
            let row = state.deliveries.get_mut(&key).unwrap();
            row.ref_id = format!(
                "continuationPaused@stall:{}:{}",
                notice.budget_epoch, notice.revision
            );
            row.state = DeliveryState::Acknowledged;
            row.event_id = Some("delivery-event".into());
            row.passive = false;
            state.presence.entry(REQUESTER.into()).or_default().online = true;
            state.owner_offline.insert(REQUESTER.into());
            row.updated_at = at(32).to_rfc3339();
            state.update_ask(&id, at(33), |ask| {
                ask.bounded_continuation.stall_delivery_id = Some(key)
            });
            id
        })
        .unwrap();
    store.prepare_project_history_indexes().unwrap();
    let state = store
        .readonly_project_history("alpha", &local_host_id(), None)
        .unwrap()
        .unwrap();
    assert!(state.owner_offline.contains(REQUESTER));
    assert!(state.presence[REQUESTER].online);
    let card = approval::action_card(&state.asks[&id], Some(&ctx)).unwrap();
    let mut access = NodeAccess {
        resume_continuation_blocker: Some(ResumeContinuationBlocker::HandlerOffline),
        continuation_approval: Some(card.clone()),
        ..Default::default()
    };
    let blocked = node(&state, &id, access.clone());
    let c = &blocked["continuation"];
    assert_eq!(c["resumeBlockedReason"], "handlerOffline");
    assert_eq!(c["approval"], card);
    assert_eq!(c["notification"]["state"], "delivered");
    assert_eq!(c["lastProgressAt"], json!(at(10)));
    assert_eq!(c["pausedAt"], json!(at(30)));
    assert_eq!(c["pauseReason"], "stall");
    assert!(c["nextWakeAt"].is_null());
    access.resume_continuation = true;
    access.resume_continuation_blocker = None;
    let allowed = node(&state, &id, access);
    assert_eq!(allowed["continuation"]["canResume"], true);
    let detail = store.detail_snapshot(&id).unwrap();
    assert!(detail.owner_offline.contains(REQUESTER));
    let detail = crate::asks::view::owner_view(&detail, &detail.asks[&id]);
    assert_valid(
        "continuation-approvals",
        "askDetail",
        &json!({"ask":detail}),
    );
    assert!(detail.get("continuationApproval").is_none());
    assert!(detail["boundedContinuation"].get("approval").is_none());
    assert!(detail["boundedContinuation"]
        .get("stallDeliveryId")
        .is_none());
    let list = store
        .inspect_overview(|s| approval::list(s, Some(&ctx), true))
        .unwrap();
    assert_eq!(list[0]["continuation"], detail["continuation"]);
    assert_eq!(list[0]["continuation"]["notification"], c["notification"]);
    assert_eq!(list[0]["digest"], card["digest"]);
    assert_valid("continuation-approvals", "approval", &list[0]);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn peer_mirror_is_read_only_and_disappears_on_clear() {
    use crate::peers::model as peer;
    let mut state = AskState::default();
    let id = state
        .create_ask(new_ask("mirror", "work"), time())
        .unwrap()
        .0
        .ask_id;
    state.update_ask(&id, time(), |ask| {
        ask.remote = Some(peer::Remote {
            peer_id: "peer".into(),
            label: "remote".into(),
            target_name: "handler".into(),
            remote_state: None,
            late_answer: None,
            request: peer::Create {
                mention_grant_id: None,
                assistant_member: None,
                requester: peer::Requester {
                    cutex_session_id: REQUESTER.into(),
                    name: None,
                    caps: Default::default(),
                },
                target: TARGET.into(),
                title: "x".into(),
                text: "x".into(),
                options: ask.options.clone(),
                hops: 0,
                request_sha256: String::new(),
            },
            sync: peer::Sync {
                local_terminal: false,
                reconcile_at: None,
                interrupt_reason: None,
                state: "queued".into(),
                last_remote_revision: 0,
                pending_ops: vec![],
                last_error: None,
                next_attempt_at: None,
                last_received_at: time().to_rfc3339(),
                failures: 0,
                accepted: false,
                admitted: false,
                rate_limit: None,
            },
        });
    });
    let notice = stall::StallNotice {
        budget_epoch: 1,
        revision: 9,
        paused_at: at(50),
        last_progress_at: Some(at(10)),
        empty_wakes: 8,
    };
    assert!(stall::receive(&mut state, &id, Some(notice), at(55)));
    let access = NodeAccess {
        resume_continuation: true,
        continuation_approval: Some(json!({"digest":"secret"})),
        ..Default::default()
    };
    let row = node(&state, &id, access);
    let c = &row["continuation"];
    assert_eq!(c["resumeBlockedReason"], "remoteUnsupported");
    assert_eq!(c["canResume"], false);
    assert_eq!(c["revision"], 9);
    assert_eq!(c["pausedAt"], json!(at(50)));
    assert!(c["waitKind"].is_null());
    assert!(!row.to_string().contains("secret"));
    assert!(stall::receive(&mut state, &id, None, at(56)));
    assert!(node(&state, &id, NodeAccess::default())["continuation"].is_null());
}

#[test]
fn notification_contract_rejects_extra_parameters_and_unknown_states() {
    let schema = validator("continuation-approvals", "notification").unwrap();
    for status in [
        "pending",
        "peerAccepted",
        "queued",
        "delivered",
        "blocked",
        "failed",
    ] {
        assert!(schema.is_valid(&json!({"recipientLabel":null,"state":status,"at":null})));
    }
    assert!(!schema.is_valid(&json!({"recipientLabel":null,"state":"accepted","at":null})));
    assert!(!schema
        .is_valid(&json!({"recipientLabel":null,"state":"queued","at":null,"argv":["private"]})));
}

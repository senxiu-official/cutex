use super::*;
use crate::asks::{
    control,
    store::tests::{private_authority, temp_store, TARGET},
};

fn identity(value: &Value) -> ExpectedPause {
    serde_json::from_value(json!({
        "requestedAt":value["requestedAt"],"by":value["by"],
        "byCutexSessionId":value["byCutexSessionId"],"pauseId":value["pauseId"]
    }))
    .unwrap()
}

#[test]
fn maintenance_survives_owner_changes_in_either_order_and_only_exact_release() {
    for kit_first in [false, true] {
        let (store, dir) = temp_store("r355-stack");
        let _instance = private_authority(&dir);
        let now = Utc::now();
        let add_kit = || {
            pause_in_store_with_id(&store, TARGET, "owner", None, now, Some("maintenance:kit"))
                .unwrap()
        };
        let add_owner = || pause_in_store(&store, TARGET, "owner", None, now).unwrap();
        let (owner, kit) = if kit_first {
            let kit = add_kit();
            (add_owner(), kit)
        } else {
            (add_owner(), add_kit())
        };
        assert_eq!(owner["changed"], true);
        assert_eq!(kit["changed"], true);
        assert_eq!(kit["agentPause"]["pauseId"], "maintenance:kit");
        assert_ne!(owner["agentPause"]["pauseId"], kit["agentPause"]["pauseId"]);
        assert_eq!(add_kit()["changed"], false);
        assert_eq!(add_owner()["changed"], false);
        let reopened = AskStore::at(&dir);
        assert_eq!(resume_in_store(&reopened, TARGET).unwrap()["changed"], true);
        assert_eq!(
            resume_in_store(&reopened, TARGET).unwrap()["changed"],
            false
        );
        let state = reopened.snapshot().unwrap();
        assert!(state.commands.is_empty());
        assert!(is_paused(&state, TARGET));
        assert_eq!(
            resume_director_pause_in_store(&store, TARGET)
                .unwrap_err()
                .code,
            "agent_pause_owner_only"
        );
        let owner2 = add_owner();
        assert_ne!(
            owner["agentPause"]["pauseId"],
            owner2["agentPause"]["pauseId"]
        );
        assert_eq!(
            resume_if_current(&store, TARGET, &identity(&owner["agentPause"]))
                .unwrap_err()
                .code,
            "agent_pause_changed"
        );
        let expected = identity(&kit["agentPause"]);
        assert_eq!(
            resume_if_current(&store, TARGET, &expected).unwrap()["changed"],
            true
        );
        assert_eq!(
            resume_if_current(&store, TARGET, &expected)
                .unwrap_err()
                .code,
            "agent_pause_changed"
        );
        let state = store.snapshot().unwrap();
        assert_eq!(
            view(state.presence[TARGET].agent_pause.as_ref()),
            owner2["agentPause"]
        );
        assert!(state.commands.is_empty());
    }
}

#[test]
fn simultaneous_owner_and_kit_replay_leave_asks_and_project_untouched() {
    use crate::asks::project_control::{Mode, RunControl, Scope};
    let (store, dir) = temp_store("r355-concurrent");
    let _instance = private_authority(&dir);
    let now = Utc::now();
    store
        .with_state(|s| {
            control::owner_pause(s, TARGET, now);
            s.project_control.projects.insert(
                "p".into(),
                RunControl {
                    project_id: "p".into(),
                    epoch: 1,
                    pause_id: Some("project-id".into()),
                    requested_by: None,
                    requested_at: Some(now),
                    mode: Mode::AfterTurn,
                    scope: Scope::Members,
                    membership_revision: 1,
                    excluded_session_ids: Default::default(),
                    members: [TARGET.to_owned()].into(),
                    interrupt_unknown: Default::default(),
                    note: None,
                    notice_claimed: Default::default(),
                },
            );
        })
        .unwrap();
    let barrier = std::sync::Barrier::new(4);
    let values = std::thread::scope(|scope| {
        let (barrier, store) = (&barrier, &store);
        let handles = [
            None,
            Some("maintenance:suite"),
            None,
            Some("maintenance:suite"),
        ]
        .map(|id| {
            scope.spawn(move || {
                let _instance = private_authority(store.dir());
                barrier.wait();
                pause_in_store_with_id(&store, TARGET, "owner", None, now, id).unwrap()
            })
        });
        handles.map(|t| t.join().unwrap())
    });
    assert_eq!(values.iter().filter(|v| v["changed"] == true).count(), 2);
    assert_eq!(values[0]["agentPause"], values[2]["agentPause"]);
    assert_eq!(values[1]["agentPause"], values[3]["agentPause"]);
    let barrier = std::sync::Barrier::new(4);
    let replies = std::thread::scope(|scope| {
        let (barrier, store) = (&barrier, &store);
        let handles = values.each_ref().map(|v| {
            scope.spawn(move || {
                let _instance = private_authority(store.dir());
                barrier.wait();
                resume_if_current(&store, TARGET, &identity(&v["agentPause"]))
            })
        });
        handles.map(|t| t.join().unwrap())
    });
    assert_eq!(replies.iter().filter(|v| v.is_ok()).count(), 2);
    assert!(replies.iter().flatten().all(|v| v["changed"] == true));
    assert!(replies
        .iter()
        .filter_map(|v| v.as_ref().err())
        .all(|e| e.code == "agent_pause_changed"));
    let state = store.snapshot().unwrap();
    assert!(state.presence[TARGET].agent_pause.is_none());
    assert!(state.presence[TARGET].paused && state.pauses.contains_key(TARGET));
    assert!(is_paused(&state, TARGET) && state.commands.is_empty());
    assert_eq!(
        state.project_control.projects["p"].pause_id.as_deref(),
        Some("project-id")
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn live_gate_is_shared_without_replaying_a_stale_close_or_losing_held_tools() {
    use crate::asks::automatic_gate::{self, Status};
    let mut s = AskState::default();
    let roster = crate::agent_management::AgentManagementSnapshot::empty();
    let now = Utc::now();
    let p = s.presence.entry(TARGET.into()).or_default();
    p.online = true;
    p.busy = true;
    p.runtime_generation = Some(4);
    let kit = pause_with_id(&mut s, TARGET, "owner", None, now, Some("maintenance:old"));
    assert_eq!(kit["agentPause"]["phase"], "pausing");
    assert_eq!(kit["agentPause"]["automaticTurnGate"], "pending");
    assert!(is_paused(&s, TARGET));
    let intent = automatic_gate::pending(&s, TARGET, &roster).unwrap();
    assert!(automatic_gate::acknowledge(
        &mut s,
        TARGET,
        &intent,
        Status::Confirmed
    ));
    note_held(
        &mut s,
        TARGET,
        vec![serde_json::from_value(json!({
            "callId":"held", "tool":"inspect","turnId":"turn", "since": now_rfc3339(now)
        }))
        .unwrap()],
        now,
    );
    let owner = pause(&mut s, TARGET, "owner", None, now);
    let reasons = reasons(&s, &s.project_control, TARGET, &mut Default::default());
    assert_eq!(reasons.len(), 2);
    assert_eq!(reasons[0]["pauseId"], owner["agentPause"]["pauseId"]);
    assert_eq!(reasons[1]["pauseId"], "maintenance:old");
    for record in &reasons {
        assert_eq!(record["phase"], "paused");
        assert_eq!(record["held"][0]["callId"], "held");
        assert_eq!(record["automaticTurnGate"], "confirmed");
    }
    assert!(!automatic_gate::acknowledge(
        &mut s,
        TARGET,
        &intent,
        Status::Confirmed
    ));
    assert_eq!(
        resume(&mut s, TARGET)["agentPause"]["pauseId"],
        "maintenance:old"
    );
    assert!(automatic_gate::pending(&s, TARGET, &roster).is_none());
    assert!(s.commands.is_empty());
    let p = s.presence.get_mut(TARGET).unwrap();
    p.runtime_generation = Some(5);
    automatic_gate::refresh(p);
    assert_eq!(
        p.agent_pause.as_ref().unwrap().phase,
        AgentPausePhase::Pausing
    );
}

#[test]
fn legacy_maintenance_and_review_are_released_only_by_their_own_guards() {
    let (store, _dir) = temp_store("r355-review");
    let now = Utc::now();
    let old = pause_in_store_with_id(
        &store,
        TARGET,
        "owner",
        None,
        now,
        Some("maintenance:legacy"),
    )
    .unwrap();
    let expected = identity(&old["agentPause"]);
    let legacy = store
        .inspect(|s| serde_json::to_value(&s.presence[TARGET]).unwrap())
        .unwrap();
    assert!(legacy.get("maintenance_pause").is_none());
    store
        .with_state(|s| {
            s.presence
                .insert(TARGET.into(), serde_json::from_value(legacy).unwrap());
        })
        .unwrap();
    assert_eq!(resume_in_store(&store, TARGET).unwrap()["changed"], false);
    let review = pause_intent(&store, TARGET, "owner", None, now, Some("review-id")).unwrap();
    assert_eq!(review["agentPause"]["pauseId"], "review-id");
    assert_eq!(
        resume_in_store(&store, TARGET).unwrap_err().code,
        "revert_review_active"
    );
    assert_eq!(
        resume_if_current(&store, TARGET, &expected).unwrap()["changed"],
        true
    );
    assert_eq!(
        resume_review_pause_in_store(&store, TARGET, "different").unwrap()["changed"],
        false
    );
    assert_eq!(
        resume_review_pause_in_store(&store, TARGET, "review-id").unwrap()["changed"],
        true
    );
    assert!(!is_paused(&store.snapshot().unwrap(), TARGET));
}

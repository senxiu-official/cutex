use super::*;
use crate::owner_notify::store::State;

#[test]
fn compact_grant_keeps_commands_that_fit_the_old_alarm_limit() {
    let mut block = block_from_wire("claude", &wire("long", "granted")).unwrap();
    for at in [None, Some("2026-12-14T12:00:00Z".to_string())] {
        block.hard_expires_at = at;
        block.command.clear();
        block.command = "x".repeat(65536 - legacy_grant_text(&block).len());
        let text = grant_text(&block);
        assert!(text.len() <= 65536 && text.ends_with(&block.command));
        assert!(text.starts_with("[safety_grant_once]"));
    }
}

const AGENT: &str = "cutex.agent-a";

#[test]
fn grant_nests_the_owner_route_lane_but_never_crosses_another_owner() {
    let lane = std::sync::Arc::new(super::super::session_coordination::OperationLane::new());
    let outer = lane.reserve().unwrap();
    let nested = grant_reservation(&lane).expect("owner mutation route already owns this lane");
    assert_eq!(outer.token(), nested.token());
    let other = lane.clone();
    assert!(std::thread::spawn(move || grant_reservation(&other).is_err()).join().unwrap());
    drop(nested);
    drop(outer);
    assert!(grant_reservation(&lane).is_ok());
}

#[test]
fn owner_can_dismiss_without_a_session_and_late_snapshot_cannot_reopen_it() {
    let (store, dir) = temp();
    observe(&store, BLOCKED_NOTIFICATION, wire("gone-block", "blocked"));
    let id = record(&store, "gone-block").notification_id;
    let first = dismiss_notification_with(&store, &id, Utc::now()).unwrap();
    assert_eq!(first["block"]["state"], "dismissed");
    assert_eq!(dismiss_notification_with(&store, &id, Utc::now()).unwrap(), first);
    assert!(!observe(&store, UPDATED_NOTIFICATION, wire("gone-block", "blocked")));
    assert!(!record(&store, "gone-block").pending());
    let denied = dismiss_owner_notification(None, &id).unwrap_err();
    assert_eq!(denied.code, "cutex_method_denied");
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn retired_and_deleted_sessions_are_refused_before_grant_runtime_io() {
    use crate::session::model::{CutexSessionArchiveState, CutexSessionRecord};
    let refusal = grantable(None).unwrap_err();
    assert!(matches!(refusal, RuntimeCallError::Refused {code,..} if code == "runtime_gone"));
    let mut record = CutexSessionRecord::new_at(AGENT.into(), None, "host".into(), ".".into(), None, "2026-11-17T00:00:00Z".into()).unwrap();
    assert!(grantable(Some(&record)).is_ok());
    record.archive_state = CutexSessionArchiveState::Retired;
    assert!(matches!(grantable(Some(&record)), Err(RuntimeCallError::Refused {code,..}) if code == "runtime_gone"));
}

fn temp() -> (OwnerNotifyStore, std::path::PathBuf) {
    let dir = std::env::temp_dir().join(format!("cutex-safety-checks-{}", uuid::Uuid::new_v4().simple()));
    (OwnerNotifyStore::at(dir.join("owner-notify")), dir)
}

fn wire(block_id: &str, state: &str) -> Value {
    json!({
        "blockId": block_id, "threadId": "thread-1", "turnId": "turn-1", "itemId": "call-1",
        "toolName": "Bash", "toolInput": {"command": "rm -rf $S/$v", "description": "clean"},
        "command": "rm -rf $S/$v", "reason": "Dangerous rm operation on possibly-empty variable path: $S/$v",
        "source": {"kind": "agent", "id": "cutex.director", "name": "director"},
        "state": state, "blockedAt": crate::asks::now_rfc3339(Utc::now()), "decidedAt": null,
        "decidedBy": null, "expiresAt": null, "usedAt": null, "grantSeconds": 1800,
    })
}

fn observe(store: &OwnerNotifyStore, method: &str, block: Value) -> bool {
    let settings = OwnerNotifySettings::default();
    let evaluator = Evaluator::with_owner(&settings);
    store
        .with_state(|state| {
            apply_notification(state, AGENT, Some("Builder".into()), None, method, &json!({"threadId": "thread-1", "block": block}),
                &settings, &evaluator, Utc::now())
        })
        .unwrap()
}

fn request(method: &str, params: Value) -> ValidatedCutexRequest {
    ValidatedCutexRequest { request_id: "req-1".into(), method: method.into(), params }
}

fn record(store: &OwnerNotifyStore, block_id: &str) -> OwnerNotification {
    store.snapshot().unwrap().safety_record(AGENT, block_id).cloned().unwrap()
}

type Calls = std::cell::RefCell<Vec<(String, Value)>>;

fn runtime_ok<'a>(calls: &'a Calls, state: &'a str) -> impl FnOnce(&SafetyBlock, &str, Value) -> Result<Value, RuntimeCallError> + 'a {
    move |_, method, params| {
        calls.borrow_mut().push((method.to_string(), params.clone()));
        let mut block = wire(params["blockId"].as_str().unwrap(), state);
        block["decidedAt"] = json!("2026-10-16T01:05:00.000Z");
        block["expiresAt"] = json!("2026-10-16T01:35:00.000Z");
        Ok(json!({ "block": block }))
    }
}

fn never_runtime(_: &SafetyBlock, _: &str, _: Value) -> Result<Value, RuntimeCallError> {
    unreachable!("the runtime must not be called")
}

fn never_submit(_: &SafetyBlock) -> Result<Value, UserInputExecutionError> {
    unreachable!("no owner input expected")
}

#[test]
fn stale_duplicate_is_removed_from_pending_and_cannot_be_granted() {
    let (store, dir) = temp();
    let mut older = wire("older", "blocked");
    older["blockedAt"] = json!(crate::asks::now_rfc3339(Utc::now() - chrono::Duration::minutes(5)));
    older["hookCwd"] = json!("/workspace");
    older["toolInput"]["timeout"] = json!(120000);
    older["toolInput"]["dangerouslyDisableSandbox"] = json!(false);
    older["toolInput"]["run_in_background"] = json!(true);
    assert!(observe(&store, BLOCKED_NOTIFICATION, older.clone()));
    let mut newer = wire("newer", "blocked");
    newer["hookCwd"] = json!("/workspace");
    newer["toolInput"]["description"] = json!("updated description");
    assert!(observe(&store, BLOCKED_NOTIFICATION, newer));
    let old = record(&store, "older");
    assert!(!old.pending() && !old.alerting() && !old.to_phone());
    assert_eq!(old.safety_block.as_ref().unwrap().stale_reason, Some(SafetyStaleReason::Superseded));
    assert!(!observe(&store, UPDATED_NOTIFICATION, older));
    assert_eq!(store.list("pending", None, 10).unwrap(), vec![record(&store, "newer")]);
    let denied = dispatch_with(true, &store, AGENT, &json!({}), &request(GRANT_METHOD, json!({"blockId":"older"})),
        never_runtime, never_submit).unwrap_err();
    assert_eq!(denied.code, "safety_block_stale");
    dismiss_notification_with(&store, &old.notification_id, Utc::now()).unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn shell_safety_blocks_with_different_hook_directories_or_sandbox_are_not_duplicates() {
    let (store, dir) = temp();
    for (id, cwd, disable_sandbox) in [
        ("first", "/workspace/a", false),
        ("other-dir", "/workspace/b", false),
        ("other-sandbox", "/workspace/a", true),
    ] {
        let mut block = wire(id, "blocked");
        block["hookCwd"] = json!(cwd);
        block["toolInput"]["dangerouslyDisableSandbox"] = json!(disable_sandbox);
        assert!(observe(&store, BLOCKED_NOTIFICATION, block));
    }
    for id in ["first", "other-dir", "other-sandbox"] {
        assert!(record(&store, id).pending());
    }
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn aging_and_a_level_change_recalculate_existing_pending_index_and_publish_updates() {
    let (store, dir) = temp();
    let mut block = wire("age", "blocked");
    let blocked_at = Utc::now() - chrono::Duration::hours(2);
    block["blockedAt"] = json!(crate::asks::now_rfc3339(blocked_at));
    observe(&store, BLOCKED_NOTIFICATION, block);
    assert!(record(&store, "age").pending());

    let mut levels = crate::config::notification_levels::NotificationLevelSettings::default();
    levels.event_levels.insert("system.safetyBlock".into(), "record".into());
    let mut settings = OwnerNotifySettings::default();
    let evaluator = Evaluator::new(crate::notification_levels::registry(), &levels, &settings);
    assert!(store.edit_selected("safety_open=1", &[], None, |state| state.refresh_safety_blocks(&evaluator, Utc::now(), false)).unwrap());
    assert!(store.list("pending", None, 10).unwrap().is_empty());
    assert!(record(&store, "age").safety_block.unwrap().stale_reason.is_none());

    settings.safety_block_stale_hours = 1;
    let evaluator = Evaluator::with_owner(&settings);
    assert!(store.edit_selected("safety_open=1", &[], None, |state| state.refresh_safety_blocks(&evaluator, Utc::now(), true)).unwrap());
    assert_eq!(record(&store, "age").safety_block.unwrap().stale_reason, Some(SafetyStaleReason::Aged));
    assert!(store.list("pending", None, 10).unwrap().is_empty());
    assert!(store.snapshot().unwrap().notices.iter().any(|notice| {
        notice.method == crate::owner_notify::UPDATED_EVENT && notice.params["notification"]["safetyBlock"]["staleReason"] == "aged"
    }));
    let calls = Calls::default();
    let granted = dispatch_with(true, &store, AGENT, &json!({}), &request(GRANT_METHOD, json!({"blockId":"age"})),
        runtime_ok(&calls, "granted"), |_| Ok(json!({}))).unwrap();
    assert_eq!(granted["block"]["staleReason"], "aged");
    assert_eq!(granted["block"]["state"], "granted");
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn runtime_can_refuse_a_concurrent_grant_when_an_exact_call_succeeded() {
    let (store, dir) = temp();
    let mut block = wire("race", "blocked");
    observe(&store, BLOCKED_NOTIFICATION, block.clone());
    block["staleReason"] = json!("sameCommandSucceeded");
    block["staleAt"] = json!(crate::asks::now_rfc3339(Utc::now()));
    let refused = dispatch_with(true, &store, AGENT, &json!({}), &request(GRANT_METHOD, json!({"blockId":"race"})),
        |_, _, _| Err(RuntimeCallError::Refused { code: "safety_block_stale".into(), message: "stale".into(), data: json!({"block":block}) }),
        never_submit).unwrap_err();
    assert_eq!(refused.code, "safety_block_stale");
    assert!(!record(&store, "race").pending());
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_blocked_check_becomes_a_needs_you_notice_once() {
    let (store, dir) = temp();
    assert!(observe(&store, BLOCKED_NOTIFICATION, wire("sb-1", "blocked")));
    // Two observing processes may both see it: one record.
    assert!(!observe(&store, BLOCKED_NOTIFICATION, wire("sb-1", "blocked")));
    let state = store.snapshot().unwrap();
    assert_eq!(state.notifications.len(), 1);
    let notice = record(&store, "sb-1");
    assert_eq!(notice.system_kind.as_deref(), Some("safetyBlock"));
    assert_eq!(notice.notification_event.as_deref(), Some("system.safetyBlock"));
    assert_eq!(notice.agent_name.as_deref(), Some("Builder"));
    assert!(notice.pending(), "counts in 需要你 by default: {notice:?}");
    assert!(!notice.needs_reply && !notice.is_final());
    let block = notice.safety_block.as_ref().unwrap();
    assert_eq!((block.tool_name.as_str(), block.command.as_str(), block.state.as_str()), ("Bash", "rm -rf $S/$v", "blocked"));
    assert_eq!(block.tool_input["command"], "rm -rf $S/$v");
    assert!(notice.text.contains("rm -rf $S/$v") && notice.text.contains("possibly-empty"));
    // The live event carries the block.
    let created = state.notices.iter().find(|n| n.method == crate::owner_notify::CREATED_EVENT).unwrap();
    assert_eq!(created.params["notification"]["safetyBlock"]["blockId"], "sb-1");
    assert_eq!(state.notices.iter().filter(|n| n.method == crate::owner_notify::CREATED_EVENT).count(), 1);
    // Reading the agent does not decide for the owner.
    store.with_state(|state| state.mark_agent_read(AGENT, Utc::now())).unwrap();
    assert!(record(&store, "sb-1").pending());
    assert_eq!(list(&store.snapshot().unwrap(), "open", None, 10).len(), 1);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn only_the_root_credential_decides() {
    let (store, dir) = temp();
    observe(&store, BLOCKED_NOTIFICATION, wire("sb-1", "blocked"));
    let session = json!({"runtime": {"activeTurnId": null}});
    for method in METHODS {
        let denied = dispatch_with(false, &store, AGENT, &session, &request(method, json!({"blockId": "sb-1"})),
            never_runtime, never_submit).unwrap_err();
        assert_eq!(denied.code, "cutex_method_denied", "{method}");
    }
    assert!(record(&store, "sb-1").pending());
    // Another agent's session cannot reach it either.
    let other = dispatch_with(true, &store, "cutex.agent-b", &session, &request(GRANT_METHOD, json!({"blockId": "sb-1"})),
        never_runtime, never_submit).unwrap_err();
    assert_eq!(other.code, "safety_block_not_found");
    let extra = dispatch_with(true, &store, AGENT, &session, &request(GRANT_METHOD, json!({"blockId": "sb-1", "x": 1})),
        never_runtime, never_submit).unwrap_err();
    assert_eq!(extra.code, "invalid_request");
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn grant_reaches_the_runtime_closes_the_item_and_tells_the_agent_once() {
    let (store, dir) = temp();
    observe(&store, BLOCKED_NOTIFICATION, wire("sb-1", "blocked"));
    let session = json!({"runtime": {"activeTurnId": "turn-9"}});
    let calls = Calls::default();
    let mut submitted = None;
    let result = dispatch_with(true, &store, AGENT, &session, &request(GRANT_METHOD, json!({"blockId": "sb-1"})),
        runtime_ok(&calls, "granted"),
        |input| {
            submitted = Some(input.clone());
            Ok(json!({"inputId": "alarm-approval-test"}))
        })
        .unwrap();
    let calls = calls.into_inner();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, "thread/safetyCheck/grant");
    assert_eq!(calls[0].1, json!({"threadId": "thread-1", "blockId": "sb-1", "decidedBy": {"kind": "owner"},
        "noticeInputId":crate::agent_bus::alarms::safety_notice_message_id(AGENT,&crate::agent_bus::alarms::safety_notice_key("sb-1"))}));
    assert_eq!(result["block"]["state"], "granted");
    assert_eq!(result["notice"]["inputId"], "alarm-approval-test");
    let input = submitted.unwrap();
    assert_eq!(input.block_id, "sb-1");
    let data = grant_data(&input).unwrap();
    assert_eq!(data["blockId"], "sb-1");
    assert_eq!(data["command"], input.command);
    assert_eq!(data["grantSeconds"], 1800);
    assert_eq!(data["startsOnRead"], false);
    let notice = record(&store, "sb-1");
    assert!(!notice.pending() && notice.is_final());
    assert_eq!(notice.state, State::Acknowledged);
    assert_eq!(notice.safety_block.as_ref().unwrap().expires_at.as_deref(), Some("2026-10-16T01:35:00.000Z"));
    // A second grant never reaches the runtime.
    let again = dispatch_with(true, &store, AGENT, &session, &request(GRANT_METHOD, json!({"blockId": "sb-1"})),
        never_runtime, never_submit).unwrap_err();
    assert_eq!(again.code, "safety_block_closed");
    // The runtime reports the grant used: the record follows.
    let mut used = wire("sb-1", "used");
    used["usedAt"] = json!("2026-10-16T01:10:00.000Z");
    assert!(observe(&store, UPDATED_NOTIFICATION, used));
    assert_eq!(record(&store, "sb-1").safety_block.unwrap().state, "used");
    assert!(list(&store.snapshot().unwrap(), "open", None, 10).is_empty());
    assert_eq!(list(&store.snapshot().unwrap(), "all", Some(AGENT), 10).len(), 1);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn dismiss_closes_without_a_grant_even_when_the_runtime_is_offline() {
    let (store, dir) = temp();
    observe(&store, BLOCKED_NOTIFICATION, wire("sb-1", "blocked"));
    let session = json!({"runtime": {"activeTurnId": null}});
    let result = dispatch_with(true, &store, AGENT, &session, &request(DISMISS_METHOD, json!({"blockId": "sb-1"})),
        |_, method, _| {
            assert_eq!(method, "thread/safetyCheck/dismiss");
            Err(RuntimeCallError::Offline)
        },
        never_submit)
        .unwrap();
    assert_eq!(result["block"]["state"], "dismissed");
    assert!(result.get("submit").is_none());
    assert!(!record(&store, "sb-1").pending());
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn grant_needs_a_running_runtime_that_supports_it() {
    let (store, dir) = temp();
    observe(&store, BLOCKED_NOTIFICATION, wire("sb-1", "blocked"));
    let session = json!({"runtime": {"activeTurnId": null}});
    let offline = dispatch_with(true, &store, AGENT, &session, &request(GRANT_METHOD, json!({"blockId": "sb-1"})),
        |_, _, _| Err(RuntimeCallError::Offline), never_submit).unwrap_err();
    assert_eq!(offline.code, "session_offline");
    let old = dispatch_with(true, &store, AGENT, &session, &request(GRANT_METHOD, json!({"blockId": "sb-1"})),
        |_, _, _| Err(RuntimeCallError::Unsupported), never_submit).unwrap_err();
    assert_eq!(old.code, "safety_grants_unsupported");
    assert!(record(&store, "sb-1").pending(), "still open after failed grants");
    // The attached TUI decided first: take the runtime's state.
    let raced = dispatch_with(true, &store, AGENT, &session, &request(GRANT_METHOD, json!({"blockId": "sb-1"})),
        |_, _, _| Err(RuntimeCallError::Refused {
            code: "safety_block_closed".into(), message: "safety block already dismissed".into(),
            data: json!({"code": "safety_block_closed", "block": wire("sb-1", "dismissed")}),
        }),
        never_submit).unwrap_err();
    assert_eq!(raced.code, "safety_block_closed");
    assert_eq!(record(&store, "sb-1").safety_block.unwrap().state, "dismissed");
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn grant_text_uses_the_grant_window() {
    let block = block_from_wire("claude", &wire("sb-1", "granted")).unwrap();
    assert_eq!(grant_text(&block), "[safety_grant_once] The owner approved this command for one use within 30 minutes.\nrm -rf $S/$v");
    let mut bound = block.clone();
    bound.hook_cwd = Some(r"C:\fixture\workspace".into());
    assert!(grant_text(&bound).contains(r#"recorded working directory: "C:\\fixture\\workspace"."#));
    assert!(grant_text(&bound).ends_with(&format!("\n{}", bound.command)));
    assert_eq!(grant_data(&bound).unwrap()["hookCwd"], r"C:\fixture\workspace");
    assert!(block_from_wire("claude", &json!({"blockId": "x"})).is_none());
    assert!(block_from_wire("claude", &wire("sb-1", "weird")).is_none());
}

#[test]
fn a_reconnecting_observer_catches_up_from_the_runtime_list() {
    let (store, dir) = temp();
    // Fixed block times, sb-3 the newest: with `Utc::now()` per wire, sb-1's
    // listed copy built after sb-3 could be a millisecond newer and supersede it.
    let base = Utc::now() - chrono::Duration::minutes(5);
    let at = |block: Value, seconds: i64| {
        let mut block = block;
        block["blockedAt"] = json!(crate::asks::now_rfc3339(base + chrono::Duration::seconds(seconds)));
        block
    };
    observe(&store, BLOCKED_NOTIFICATION, at(wire("sb-1", "blocked"), 0));
    let settings = OwnerNotifySettings::default();
    let evaluator = Evaluator::with_owner(&settings);
    // Newest first: sb-3 waits (missed while nobody observed), sb-2 was decided
    // before cutex ever saw it (not recorded), sb-1 was granted meanwhile.
    let mut other_thread = at(wire("sb-4", "blocked"), 3);
    other_thread["threadId"] = json!("thread-9");
    let listed = vec![at(wire("sb-3", "blocked"), 2), at(wire("sb-2", "dismissed"), 1), at(wire("sb-1", "granted"), 0), other_thread];
    let changed = store
        .with_state(|state| apply_snapshot(state, AGENT, None, "thread-1", &listed, &settings, &evaluator, Utc::now()))
        .unwrap();
    assert!(changed);
    let state = store.snapshot().unwrap();
    assert!(state.safety_record(AGENT, "sb-3").unwrap().pending());
    assert!(state.safety_record(AGENT, "sb-2").is_none());
    assert!(state.safety_record(AGENT, "sb-4").is_none());
    assert_eq!(state.safety_record(AGENT, "sb-1").unwrap().safety_block.as_ref().unwrap().state, "granted");
    // Applying the same list again changes nothing.
    assert!(!store
        .with_state(|state| apply_snapshot(state, AGENT, None, "thread-1", &listed, &settings, &evaluator, Utc::now()))
        .unwrap());
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn safety_notice_identity_binds_recipient_and_round_trips_read_window() {
    use crate::agent_bus::alarms::*;
    let key = safety_notice_key("sb-window");
    assert_ne!(safety_notice_message_id("recipient-a", &key), safety_notice_message_id("recipient-b", &key));
    let mut value = wire("sb-window", "granted");
    value["noticeInputId"] = json!(safety_notice_message_id(AGENT, &key));
    value["noticeReadAt"] = json!("2026-11-10T06:10:00Z");
    value["hardExpiresAt"] = json!("2026-11-10T08:00:00Z");
    let block = block_from_wire("claude", &value).unwrap();
    let encoded = serde_json::to_value(&block).unwrap();
    assert_eq!(encoded["noticeInputId"], value["noticeInputId"]);
    assert_eq!(encoded["noticeReadAt"], value["noticeReadAt"]);
    let data = grant_data(&block).unwrap();
    assert_eq!(data["startsOnRead"], true);
    assert_eq!(data["hardExpiresAt"], value["hardExpiresAt"]);
    assert_eq!(data["validMinutes"], 30);
    assert!(grant_text(&block).contains("within 30 minutes of reading this notice and no later than 2026-11-10T08:00:00Z"));
}

#[test]
fn long_commands_keep_the_original_in_the_notice_and_fit_the_view() {
    let mut block = block_from_wire("claude", &wire("long", "granted")).unwrap();
    block.command = "示例\n\\\"".repeat(3000);
    assert!(grant_text(&block).ends_with(&block.command));
    let data = grant_data(&block).unwrap();
    assert_eq!(data["commandTruncated"], true);
    assert!(block.command.starts_with(data["command"].as_str().unwrap()));
    StructuredView { schema: alarms::ALARM_VIEW_SCHEMA.into(), data }.canonical_json().unwrap();
}

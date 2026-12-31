//! `cutex/session/history/revert {beforeTurnId, expectedRevision?, rewindFiles?}`: remove a
//! turn and every newer turn from the agent's native thread, keeping the same
//! agent, thread and (when online) the same runtime process.
//!
//! The app layer (`ManagementRequestContext::revert_session_history`) saves a
//! private recovery copy of the rollout under `runtime/history-reverts/` and
//! then sends native `thread/revert` (paginated threads) or `thread/rollback`
//! (legacy threads) over the daemon's own connection to the live runtime.
//! Native reloads the loaded thread in place and keeps subscriptions, so the
//! session's event stream also carries the native `thread/reverted`
//! notification. Without a live runtime it falls back to the isolated path.
//! Raw `thread/revert` is intentionally not exposed through the native
//! request policy; only this method issues it.
//!
//! Emits `cutex/session/historyReverted` after a confirmed revert.

use serde_json::{json, Value};

use crate::management::control_plane::HumanManagementPrincipal;
use crate::management::server::ManagementHistoryRevertHandler;

use super::repository::EventRepository;
use super::server::{
    append_cutex_event, invalid_user_input_error, post_operation_persistence_error,
    require_session_revision, ValidatedCutexRequest,
};
use super::user_input::UserInputExecutionError;

pub const METHOD: &str = "cutex/session/history/revert";
pub const EVENT: &str = "cutex/session/historyReverted";

thread_local! {
    static REVIEW_CORRELATION: std::cell::RefCell<Option<String>> = const { std::cell::RefCell::new(None) };
}

pub fn current_review_id() -> Option<String> {
    REVIEW_CORRELATION.with(|current| current.borrow().clone())
}

pub(super) fn in_review<T>(review_id: &str, run: impl FnOnce() -> T) -> T {
    struct Restore(Option<String>);
    impl Drop for Restore {
        fn drop(&mut self) {
            REVIEW_CORRELATION.with(|current| current.replace(self.0.take()));
        }
    }
    let _restore = Restore(REVIEW_CORRELATION.with(|current| current.replace(Some(review_id.into()))));
    run()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct RevertParams {
    pub(super) before_turn_id: String,
    pub(super) expected_revision: bool,
    /// Claude agents: also restore files from Claude Code's checkpoint
    /// (capability `claude-rewind-files`). Codex refuses it.
    pub(super) rewind_files: bool,
}

pub(super) fn parse_params(params: &Value) -> Result<RevertParams, UserInputExecutionError> {
    let object = params
        .as_object()
        .ok_or_else(|| invalid_user_input_error("params must be an object"))?;
    if let Some(key) = object
        .keys()
        .find(|key| !matches!(key.as_str(), "beforeTurnId" | "expectedRevision" | "rewindFiles"))
    {
        return Err(invalid_user_input_error(&format!("unknown parameter {key}")));
    }
    let before_turn_id = object
        .get("beforeTurnId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|turn| !turn.is_empty())
        .ok_or_else(|| invalid_user_input_error("beforeTurnId must be a non-empty string"))?
        .to_string();
    let rewind_files = match object.get("rewindFiles") {
        None => false,
        Some(Value::Bool(value)) => *value,
        Some(_) => return Err(invalid_user_input_error("rewindFiles must be a boolean")),
    };
    Ok(RevertParams {
        before_turn_id,
        expected_revision: object.contains_key("expectedRevision"),
        rewind_files,
    })
}

pub(super) fn dispatch_with_context(
    event_repository: &EventRepository,
    context: crate::management::server::ManagementRequestContext,
    owner: Option<&HumanManagementPrincipal>,
    cutex_session_id: &str,
    session: &Value,
    request: &ValidatedCutexRequest,
) -> Result<Value, UserInputExecutionError> {
    if owner.is_some() && request.params["rewindFiles"]==true {
        let params=parse_params(&request.params)?;
        if super::incoming_review::preview::direct_rewind_blocked(context,cutex_session_id,session,&params.before_turn_id)
            .unwrap_or(true) {
            return Err(UserInputExecutionError{
                stage:"route".into(),code:"memory_rewind_overlap".into(),
                message:"Cannot exclude project memory changes. Use revert preview without rewinding files.".into(),
                retryable:false,details:json!({}),outcome_unknown:false,
            });
        }
    }
    dispatch(event_repository,context.revert_session_history,owner,cutex_session_id,session,request)
}

fn dispatch(
    event_repository: &EventRepository,
    revert: ManagementHistoryRevertHandler,
    owner: Option<&HumanManagementPrincipal>,
    cutex_session_id: &str,
    session: &Value,
    request: &ValidatedCutexRequest,
) -> Result<Value, UserInputExecutionError> {
    dispatch_with_review_check(event_repository, revert, owner, cutex_session_id, session, request, || {
        super::incoming_review::Store::open_default().and_then(|store| store.read_review(cutex_session_id, None))
            .map(|review| review.is_some())
    })
}

fn dispatch_with_review_check(
    event_repository: &EventRepository,
    revert: ManagementHistoryRevertHandler,
    owner: Option<&HumanManagementPrincipal>,
    cutex_session_id: &str,
    session: &Value,
    request: &ValidatedCutexRequest,
    review_active: impl FnOnce() -> anyhow::Result<bool>,
) -> Result<Value, UserInputExecutionError> {
    if owner.is_none() {
        return Err(UserInputExecutionError {
            stage: "route".into(),
            code: "cutex_method_denied".into(),
            message: "history revert requires the Management root credential".into(),
            retryable: false,
            details: json!({}),
            outcome_unknown: false,
        });
    }
    let params = parse_params(&request.params)?;
    if params.expected_revision {
        require_session_revision(session, request.params.as_object().expect("validated object"))?;
    }
    if review_active().map_err(super::server::persistence_user_input_error)? {
        return Err(UserInputExecutionError {
            stage: "route".into(), code: "revert_review_active".into(),
            message: "use the current revert review to confirm or cancel".into(), retryable: false,
            details: json!({}), outcome_unknown: false,
        });
    }
    execute(event_repository, revert, cutex_session_id, &request.request_id,
        &params.before_turn_id, params.rewind_files)
}

pub(super) fn execute(
    event_repository: &EventRepository,
    revert: ManagementHistoryRevertHandler,
    cutex_session_id: &str,
    request_id: &str,
    before_turn_id: &str,
    rewind_files: bool,
) -> Result<Value, UserInputExecutionError> {
    crate::asks::lifecycle::check_no_obligations_default(cutex_session_id, "revert")
        .map_err(super::asks::operation_error)?;
    // The revert replaces the session's log / timeline: the offline history
    // reader must be gone (and stay gone) before the first file moves.
    let fence = super::history::fence_offline_reader(cutex_session_id);
    let result = revert(cutex_session_id, before_turn_id, rewind_files);
    // Caches built from the previous history; the next read starts afresh.
    super::history::invalidate_session(cutex_session_id);
    drop(fence);
    let result = result?;
    // A reverted turn that answered an ask: flag it and tell the requester.
    let removed: Vec<String> = result
        .get("removedTurnIds")
        .and_then(Value::as_array)
        .map(|turns| turns.iter().filter_map(Value::as_str).map(str::to_string).collect())
        .unwrap_or_default();
    crate::asks::lifecycle::mark_reverted_default(cutex_session_id, &removed);
    if let Some(thread)=result["threadId"].as_str(){
        if let Err(error)=crate::memory::store::history::plan::retire(cutex_session_id,thread,&removed,result["actionId"].as_str()){
            eprintln!("memory turn retirement pending: {error}");
        }
    }
    crate::notes::mark_reverted_default(cutex_session_id, &removed);
    // r274.2 §9.6: the input ledger follows (records bound to a removed turn
    // become `discarded{historyReverted}`). Logged, never failing the
    // committed revert; the startup recovery repairs a missed write.
    super::input_ledger_revert::after_revert(
        cutex_session_id,
        &removed,
        result.get("actionId").and_then(Value::as_str),
        &result["native"],
    );
    append_cutex_event(
        event_repository,
        cutex_session_id,
        super::model::EventCorrelation {
            thread_id: result.get("threadId").and_then(Value::as_str).map(str::to_string),
            management_request_id: Some(request_id.to_string()),
            ..Default::default()
        },
        EVENT,
        event_params(&result),
    )
    .map_err(post_operation_persistence_error)?;
    Ok(result)
}

fn event_params(result: &Value) -> Value {
    json!({
        "threadId": result.get("threadId").cloned().unwrap_or(Value::Null),
        "revertedBeforeTurnId": result.get("revertedBeforeTurnId").cloned().unwrap_or(Value::Null),
        "removedTurns": result.get("removedTurns").cloned().unwrap_or(json!(0)),
        "removedTurnIds": result.get("removedTurnIds").cloned().unwrap_or(json!([])),
        "live": result.get("live").cloned().unwrap_or(json!(false)),
        "actionId": result.get("actionId").cloned().unwrap_or(Value::Null),
        "revertedAt": chrono::Utc::now().to_rfc3339(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_result() -> Value {
        json!({
            "cutexSessionId": "cutex.s1",
            "threadId": "018a0000-0000-7000-8000-000000000001",
            "revertedBeforeTurnId": "turn-2",
            "removedTurns": 2,
            "removedTurnIds": ["turn-3", "turn-2"],
            "live": true,
            "runtimeRestarted": false,
            "runtimePid": 4242,
            "runtimeGeneration": 3,
            "actionId": "revert-1",
            "backupPath": "C:/x/history-reverts/revert-1/before.jsonl",
            "receiptPath": "C:/x/history-reverts/revert-1/receipt.json",
            "native": { "method": "thread/revert", "result": { "thread": { "id": "t" },
                        "turnsBackwardsCursor": null, "itemsBackwardsCursor": null } },
        })
    }

    #[test]
    fn params_accept_optional_revision_and_reject_extras() {
        let parsed = parse_params(&json!({ "beforeTurnId": "turn-2" })).unwrap();
        assert_eq!(parsed.before_turn_id, "turn-2");
        assert!(!parsed.expected_revision);
        assert!(!parsed.rewind_files);
        assert!(parse_params(&json!({ "beforeTurnId": "t", "rewindFiles": true })).unwrap().rewind_files);
        assert!(!parse_params(&json!({ "beforeTurnId": "t", "rewindFiles": false })).unwrap().rewind_files);
        assert!(parse_params(&json!({ "beforeTurnId": "t", "expectedRevision": 4 }))
            .unwrap()
            .expected_revision);
        for bad in [
            json!({}),
            json!({ "beforeTurnId": "" }),
            json!({ "beforeTurnId": 3 }),
            json!({ "beforeTurnId": "t", "numTurns": 1 }),
            json!({ "beforeTurnId": "t", "rewindFiles": "yes" }),
            json!("turn"),
        ] {
            assert!(parse_params(&bad).is_err(), "{bad}");
        }
    }

    fn request(params: Value) -> ValidatedCutexRequest {
        ValidatedCutexRequest {
            request_id: "revert-req-1".into(),
            method: METHOD.into(),
            params,
        }
    }

    fn repository() -> (std::path::PathBuf, EventRepository) {
        let root = std::env::temp_dir().join(format!("cutex-v2-revert-{}", uuid::Uuid::new_v4()));
        let repository = EventRepository::open(&root, crate::platform::host::current_host_name())
            .expect("open event repository");
        (root, repository)
    }

    fn ok_handler(_: &str, before: &str, rewind_files: bool) -> Result<Value, UserInputExecutionError> {
        assert!(!rewind_files);
        assert_eq!(before, "turn-2");
        Ok(sample_result())
    }

    fn refusing_handler(_: &str, _: &str, _: bool) -> Result<Value, UserInputExecutionError> {
        panic!("handler must not run")
    }

    #[test]
    fn dispatch_requires_root_and_checks_revision_before_reverting() {
        let (root, repository) = repository();
        // dispatch also opens the incoming review store through config_dir().
        let _instance = crate::config::instance::scoped_test_selection(
            crate::config::instance::Selection::Custom(root.join("instance")),
        );
        let session = json!({ "revision": 7 });
        let denied = dispatch(&repository, refusing_handler, None, "cutex.s1", &session,
            &request(json!({ "beforeTurnId": "turn-2" }))).unwrap_err();
        assert_eq!(denied.code, "cutex_method_denied");
        let owner = HumanManagementPrincipal::authenticated();
        let conflict = dispatch(&repository, refusing_handler, Some(&owner), "cutex.s1", &session,
            &request(json!({ "beforeTurnId": "turn-2", "expectedRevision": 6 }))).unwrap_err();
        assert_eq!(conflict.code, "revision_conflict");
        let result = dispatch(&repository, ok_handler, Some(&owner), "cutex.s1", &session,
            &request(json!({ "beforeTurnId": "turn-2", "expectedRevision": 7 }))).unwrap();
        assert_eq!(result["revertedBeforeTurnId"], "turn-2");
        let page = repository.page(super::super::repository::ReplayQuery::default()).unwrap();
        assert_eq!(page.events.len(), 1);
        let event = serde_json::to_value(&page.events[0]).unwrap();
        assert_eq!(event["cutex"]["method"], EVENT);
        assert_eq!(event["cutex"]["params"]["removedTurns"], 2);
        std::fs::remove_dir_all(root).ok();
    }

    #[test]
    fn legacy_revert_refuses_open_review_and_keeps_direct_dispatch_after_close() {
        use super::super::incoming_review::{CloseRequest, PrepareRequest, Store};
        let (root, repository) = repository();
        let id = "cutex.s1";
        let store = Store::at(root.join("review.sqlite3"));
        let session = json!({"revision": 7});
        let owner = HumanManagementPrincipal::authenticated();
        let command = request(json!({"beforeTurnId": "turn-2", "expectedRevision": 7}));
        let review = store.start_review(id, &PrepareRequest {
            before_turn_id: "turn-2".into(), expected_revision: 7, action_id: "prepare".into(),
        }, 7).unwrap();
        let active = || store.read_review(id, None).map(|review| review.is_some());
        let denied = dispatch_with_review_check(&repository, refusing_handler, Some(&owner),
            id, &session, &command, active).unwrap_err();
        assert_eq!(denied.code, "revert_review_active");
        assert!(repository.page(super::super::repository::ReplayQuery::default()).unwrap().events.is_empty());
        store.close_review(id, &CloseRequest {
            revert_review_id: review.revert_review_id, expected_revision: review.revision, action_id: "close".into(),
        }).unwrap();
        let direct = dispatch_with_review_check(&repository, ok_handler, Some(&owner),
            id, &session, &command, active).unwrap();
        assert_eq!(direct, sample_result(), "the old response does not acquire any review fields");
        assert!(store.read_review(id, None).unwrap().is_none(), "direct dispatch did not open a review");
        std::fs::remove_dir_all(root).ok();
    }

    /// Offline history, then revert: the warm offline reader (cwd = state
    /// directory, timeline open) is gone before the handler moves files, and
    /// a read during the revert cannot start a new one.
    #[cfg(target_os = "linux")]
    #[test]
    fn offline_reader_is_stopped_before_the_revert_moves_files() {
        use super::super::history::reader_probe;
        fn handler(id: &str, _: &str, _: bool) -> Result<Value, UserInputExecutionError> {
            let dir = reader_probe::dir(id);
            assert_eq!(reader_probe::holders(&dir), Vec::<u32>::new(), "the offline reader still holds the files the revert swaps");
            assert!(reader_probe::read(id).is_err(), "no offline reader starts during the revert");
            Ok(sample_result())
        }
        let (root, repository) = repository();
        let id = format!("cutex.revert-reader-{}", uuid::Uuid::new_v4());
        let dir = reader_probe::session(&id);
        reader_probe::read(&id).unwrap();
        assert!(!reader_probe::holders(&dir).is_empty());
        let owner = HumanManagementPrincipal::authenticated();
        dispatch(&repository, handler, Some(&owner), &id, &json!({ "revision": 7 }),
            &request(json!({ "beforeTurnId": "turn-2" }))).unwrap();
        assert_eq!(reader_probe::spawns(&id), 1);
        reader_probe::read(&id).expect("history reads again after the revert");
        super::super::history::evict_offline_reader(&id);
        let _ = std::fs::remove_dir_all(dir);
        std::fs::remove_dir_all(root).ok();
    }

    #[test]
    fn result_and_event_match_the_registry() {
        super::super::contract_validation::validate_cutex_response(&json!({
            "contractVersion": 2,
            "requestId": "revert-1",
            "cutexSessionId": "cutex.s1",
            "cutex": { "method": METHOD, "result": sample_result() },
        }))
        .expect("revert response matches the registry");
        let mut event = event_params(&sample_result());
        super::super::contract_validation::validate_cutex_event_message(&json!({
            "method": EVENT, "params": event.clone(),
        }))
        .expect("historyReverted matches the registry");
        event["unexpected"] = json!(1);
        assert!(super::super::contract_validation::validate_cutex_event_message(&json!({
            "method": EVENT, "params": event,
        }))
        .is_err());
        super::super::contract_validation::validate_cutex_request(&json!({
            "requestId": "r", "method": METHOD, "params": { "beforeTurnId": "t" },
        }))
        .expect("request without expectedRevision is valid");
    }

    fn validate_result(result: &Value) -> Result<(), String> {
        super::super::contract_validation::validate_cutex_response(&json!({
            "contractVersion": 2, "requestId": "r", "cutexSessionId": "cutex.s1",
            "cutex": { "method": METHOD, "result": result },
        }))
    }

    /// Shape of `claude_structure::revert` (cli_app) around the adapter's
    /// `claude/thread/revert` receipt; the builder itself is checked there.
    fn claude_result() -> Value {
        let mut result = sample_result();
        result["runtimeRestarted"] = json!(true);
        result["runtimeState"] = json!("waiting");
        result["warnings"] = json!([]);
        result["native"] = json!({ "method": "claude/thread/revert", "result": {
            "threadId": "t", "removedTurnIds": ["turn-3", "turn-2"], "actionId": "revert-1",
            "state": "completed", "historyCommitted": true,
            "runtime": { "threadId": "t", "state": "waiting", "connectionId": "c2" } } });
        result
    }

    #[test]
    fn claude_results_carry_runtime_state_and_warnings() {
        validate_result(&claude_result()).expect("restarted Claude revert");
        let mut failed = claude_result();
        failed["runtimeRestarted"] = json!(false);
        failed["runtimeState"] = json!("failed");
        failed["warnings"] = json!([{ "code": "claude_runtime_restart_failed",
            "message": "History changed successfully, but the Claude runtime could not restart.",
            "runtimeState": "failed", "restartError": null }]);
        validate_result(&failed).expect("committed Claude revert whose restart failed");
        let mut no_transcript = claude_result();
        no_transcript["backupPath"] = Value::Null;
        no_transcript["runtimeState"] = Value::Null;
        validate_result(&no_transcript).expect("Claude revert without a native transcript");
        for key in ["runtimeState", "warnings"] {
            let mut missing = claude_result();
            missing.as_object_mut().unwrap().remove(key);
            assert!(validate_result(&missing).is_err(), "Claude revert without {key}");
        }
    }

    /// Shape of `dsh_structure::revert` (cli_app): Claude-like restart facts,
    /// conversation only (`filesRestored: false`).
    #[test]
    fn dsh_results_carry_runtime_state_and_warnings() {
        let mut result = claude_result();
        result["runtimeState"] = json!("online");
        result["native"] = json!({ "method": "dsh/thread/revert", "result": {
            "actionId": "revert-1", "removedTurnIds": ["n:turn:3", "n:turn:2"], "keptTurnIds": ["n:turn:1"],
            "filesRestored": false, "status": "completed" } });
        validate_result(&result).expect("DSH revert");
        let mut offline = result.clone();
        offline["runtimeRestarted"] = json!(false);
        offline["runtimeState"] = json!("offline");
        offline["runtimePid"] = Value::Null;
        validate_result(&offline).expect("DSH revert of a stopped agent");
        let mut missing = result;
        missing.as_object_mut().unwrap().remove("warnings");
        assert!(validate_result(&missing).is_err(), "DSH revert without warnings");
    }

    #[test]
    fn codex_results_keep_the_runtime_and_their_backup() {
        let mut restarted = sample_result();
        restarted["runtimeRestarted"] = json!(true);
        assert!(validate_result(&restarted).is_err());
        for (key, value) in [("runtimeState", json!("waiting")), ("warnings", json!([])),
            ("backupPath", Value::Null)]
        {
            let mut result = sample_result();
            result[key] = value;
            assert!(validate_result(&result).is_err(), "Codex revert with {key}");
        }
        let mut rollback = sample_result();
        rollback["native"]["method"] = json!("thread/rollback");
        validate_result(&rollback).expect("legacy rollback");
        rollback["native"]["method"] = json!("thread/fork");
        assert!(validate_result(&rollback).is_err());
    }
}

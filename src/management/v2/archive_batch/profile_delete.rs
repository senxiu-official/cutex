use super::{Batch, Item, error_result, failure};
use crate::management::v2::{
    archive::require_archive_revision,
    profiles_api::{delete_receipt, lifecycle_failure},
    request_idempotency::{BeginRequest, RequestIdempotencyRepository},
    server::{http_reason_for, human_agent_error_status, write_v2_error},
    session::is_durable_management_session,
    session_delete::{blocking_references, deletion_retry_after_refresh, referenced_error},
    user_input::UserInputExecutionError,
};
use crate::profiles::lifecycle::{self, LifecycleError};
use crate::session::store;
use serde_json::{Value, json};
use std::{collections::HashSet, net::TcpStream};

const SCOPE: &str = "archive-batch-profile-delete";

pub(super) fn handle(
    stream: &mut TcpStream,
    receipts: &RequestIdempotencyRepository,
    batch: &Batch,
    profile_id: &str,
    execute_item: impl FnMut(&Item, &str) -> Value,
) -> anyhow::Result<()> {
    let _admission = match crate::profiles::cleanup_admission::admit([profile_id.to_owned()]) {
        Ok(admission) => admission,
        Err(error) => {
            let error = crate::profiles::cleanup_admission::admission_error(error);
            return super::account_agents::write_error(stream, human_agent_error_status(&error.code), error);
        }
    };
    let intent = json!({"deleteProfileId":profile_id,"items":batch.items.iter().map(|item|
        json!({"sessionId":item.session_id,"expectedRevision":item.expected_revision})).collect::<Vec<_>>()});
    let unavailable = || failure("event_persistence_unavailable", "account deletion receipt unavailable", true);
    let (status, error) = match receipts.begin(SCOPE, &batch.request_id, &intent) {
        Ok(BeginRequest::Forward(claim)) => {
            let response = execute(batch, profile_id, execute_item);
            if receipts.complete(&claim, 200, "OK", response.clone()).is_err() {
                let _ = receipts.mark_outcome_unknown(&claim);
                (409, unknown())
            } else {
                return crate::http::server::write_json_response(stream, 200, "OK", &response);
            }
        }
        Ok(BeginRequest::Completed(response)) => {
            return crate::http::server::write_json_response(stream, response.status, http_reason_for(response.status), &response.body);
        }
        Ok(BeginRequest::InProgress) => (202, failure("request_in_progress", "this account deletion is in progress", true)),
        Ok(BeginRequest::Conflict) => (409, failure("idempotency_conflict", "requestId already used for a different account deletion plan", false)),
        Ok(BeginRequest::OutcomeUnknown) => (409, unknown()),
        Ok(BeginRequest::CapacityExceeded(_)) => (503, failure("idempotency_capacity_exceeded", "account deletion receipt capacity is temporarily unavailable", true)),
        Err(_) => (503, unavailable()),
    };
    write_v2_error(stream, status, http_reason_for(status), &error.code, &error.message, error.retryable, error.details)
}

fn unknown() -> UserInputExecutionError {
    failure("request_outcome_unknown", "the durable outcome is unknown; refresh the account and archived members", false)
}

fn execute(batch: &Batch, profile_id: &str, mut execute_item: impl FnMut(&Item, &str) -> Value) -> Value {
    let response = |items, profile_delete| json!({"contractVersion":2,"requestId":batch.request_id,"items":items,"profileDelete":profile_delete});
    let profile = match reviewed_profile(batch, profile_id) {
        Ok(profile) => profile,
        Err((items, profile_error)) => return response(items, profile_error),
    };
    let items: Vec<_> = batch.items.iter().map(|item| execute_item(item, &profile)).collect();
    if items.iter().any(|item| item["result"]["deleted"] != true) {
        return response(items, json!({"status":409,"error":{
            "code":"archive_profile_cleanup_incomplete", "message":"some approved archived members were not deleted", "retryable":false,
            "details":{"retryAction":"refreshAndRetry"}
        }}));
    }
    let result = match lifecycle::delete_profile_by_id(profile_id) {
        Ok(outcome) => json!({"status":200,"result":delete_receipt(outcome)}),
        Err(error) => profile_error(profile_id, error),
    };
    response(items, result)
}

pub(super) fn profile_error(id: &str, error: LifecycleError) -> Value {
    let error = lifecycle_failure(id, error);
    json!({"status":error.status,"error":{"code":error.code,"message":error.message,"retryable":error.retryable,"details":error.details}})
}

fn reviewed_profile(batch: &Batch, profile_id: &str) -> Result<String, (Vec<Value>, Value)> {
    let unavailable = |error: anyhow::Error| (Vec::new(), profile_error(profile_id, LifecycleError::Store(error)));
    let target = crate::profiles::store::account_by_id(profile_id).map_err(unavailable)?
        .ok_or_else(|| (Vec::new(), profile_error(profile_id, LifecycleError::NotFound)))?;
    let config = crate::config::store::load_codez_config_checked().map_err(unavailable)?;
    if config.default_profile.as_deref() == Some(target.name.as_str()) {
        return Err((Vec::new(), profile_error(profile_id, LifecycleError::IsDefault(target.name.clone()))));
    }
    let sessions = store::shared_cutex_session_store().map_err(unavailable)?;
    let scope = lifecycle::DeleteReferenceScope::new(&target);
    let references = scope.references(&sessions);
    let approved: HashSet<_> = batch.items.iter().map(|item| item.session_id.as_str()).collect();
    if references.iter().any(|item| item.lifecycle != "retired" || !approved.contains(item.cutex_session_id.as_str())) {
        return Err((Vec::new(), profile_error(profile_id, LifecycleError::InUse(references))));
    }
    let mut blocked = Vec::new();
    for item in &batch.items {
        let id = &item.session_id;
        let validation = || {
            let record = sessions.sessions.get(id).ok_or_else(scope_changed)?;
            verify_scope(record, &scope)?;
            require_archive_revision(&json!({"revision":record.durable_revision()}),
                json!({"expectedRevision":item.expected_revision}).as_object().expect("params"))
                .map_err(deletion_retry_after_refresh)?;
            let references = blocking_references(id).map_err(|_| failure(
                "event_persistence_unavailable", "agent deletion references unavailable", true))?;
            if references.is_null() { Ok(()) } else { Err(referenced_error(references)) }
        };
        if let Err(error) = validation() {
            blocked.push(error_result(id, human_agent_error_status(&error.code), error));
        }
    }
    if !blocked.is_empty() {
        return Err((blocked, json!({"status":409,"error":{
            "code":"archive_profile_preflight_failed", "message":"approved archived members must pass preflight before any deletion", "retryable":false,
            "details":{"retryAction":"refreshAndRetry"}
        }})));
    }
    Ok(target.name.clone())
}

fn scope_changed() -> UserInputExecutionError {
    deletion_retry_after_refresh(failure("archive_profile_scope_changed", "the approved session is no longer an archived member of this account", true))
}

fn verify_scope(record: &crate::session::model::CutexSessionRecord, scope: &lifecycle::DeleteReferenceScope<'_>) -> Result<(), UserInputExecutionError> {
    if !record.is_retired() || !is_durable_management_session(record) {
        return Err(scope_changed());
    }
    let reference = scope.reference(record).ok_or_else(scope_changed)?;
    if reference.identity_ambiguous {
        return Err(deletion_retry_after_refresh(failure("profile_identity_ambiguous",
            "the session's historical account name was reused and its account ID cannot be verified", false)));
    }
    Ok(())
}

/// The caller holds the same session lane used by restore and deletion.
pub(super) fn recheck_item(id: &str, profile_id: &str, profile: &str) -> Result<(), UserInputExecutionError> {
    let account = crate::profiles::store::account_by_id(profile_id).map_err(|_| failure(
        "event_persistence_unavailable", "account state unavailable", true))?;
    let account = account.filter(|account| account.name == profile).ok_or_else(scope_changed)?;
    let row = store::shared_session_row(id).map_err(|_| failure(
        "event_persistence_unavailable", "session state unavailable", true))?.ok_or_else(scope_changed)?;
    verify_scope(&row, &lifecycle::DeleteReferenceScope::new(&account))
}

#[cfg(test)]
mod astra_review {
    use super::*;
    use crate::profiles::lifecycle::{*, tests::TestHome};
    use crate::session::model::{CutexSessionRecord,CutexSessionArchiveState};
    #[test]
    fn legacy_name_with_backup() { legacy_reuse(false); }
    #[test]
    fn legacy_name_during_pending_backup() { legacy_reuse(true); }
    fn legacy_reuse(block_backup: bool) {
        let home=TestHome::new();
        let make=||create_profile(&NewProfile {name:"old-name".into(),kind:NewProfileKind::Claude,preset:None,base_url:None,model:None,api_key:None}).unwrap();
        let original=make();
        let id="cutex.retired-before-reuse";
        let mut row=CutexSessionRecord::new(id.into(),None,crate::platform::host::current_host_name(),home.root().display().to_string(),Some(original.name.clone())).unwrap();
        row.registration_class=crate::agent_bus::model::AgentRegistrationClass::Persistent;
        row.archive_state=CutexSessionArchiveState::Retired;
        row.retired_at=Some("2026-11-01T00:00:00Z".into());
        row.app_server_runtime=Some(serde_json::from_value(json!({
            "transport":"loopback_web_socket","endpoint":"ws://127.0.0.1:1","pid":1,"runtime_dir":"/tmp",
            "launched_profile":original.name,"diagnostic_journal_path":"/tmp/j",
            "schema_version":"x","schema_sha256":"y","started_at":"2026-10-07T00:00:00Z"
        })).unwrap());
        let mut rows=store::load_cutex_session_store().unwrap();
        rows.sessions.insert(id.into(),row);
        store::save_cutex_session_store(&rows).unwrap();
        let backup_root = crate::config::paths::config_dir().unwrap().join(DELETED_PROFILES_DIR);
        if block_backup {
            std::fs::write(&backup_root, "private fixture blocking backup").unwrap();
        }
        let outcome = delete_profile_reviewed(&original.id,&original.id,ArchivedReferences::Detach).unwrap();
        assert_eq!(outcome.backup_error.is_some(), block_backup);
        assert!(crate::profiles::store::account_by_id(&original.id).unwrap().is_none());
        let replacement=make();
        let row=store::shared_session_row(id).unwrap().unwrap();
        assert_ne!(original.id,replacement.id);
        assert!(row.profile.is_none());
        assert!(row.app_server_runtime.as_ref().unwrap().launched_profile_id.is_none());
        let batch = super::super::parse(&serde_json::to_vec(&json!({
            "action":"delete", "requestId":"review", "confirmation":"DELETE 1 ARCHIVED AGENTS AND ACCOUNT",
            "deleteProfileId":replacement.id, "items":[{"sessionId":id,"expectedRevision":row.durable_revision()}],
        })).unwrap()).unwrap();
        let (blocked, _) = reviewed_profile(&batch, &replacement.id).expect_err("ambiguous preflight");
        assert_eq!(blocked.len(), 1);
        assert_eq!(blocked[0]["error"]["code"], "profile_identity_ambiguous");
        let checked = recheck_item(id, &replacement.id, &replacement.name).expect_err("ambiguous recheck");
        assert_eq!(checked.code, "profile_identity_ambiguous");

        let before = store::load_cutex_session_store().unwrap();
        let mut after = before.clone();
        let updated = after.sessions.get_mut(id).unwrap();
        updated.app_server_runtime.as_mut().unwrap().launched_profile_id = Some(replacement.id.clone());
        store::save_cutex_session_record(&before, &after, id).unwrap();
        let mut proven_batch = batch;
        proven_batch.items[0].expected_revision = store::shared_session_row(id).unwrap().unwrap().durable_revision();
        assert!(reviewed_profile(&proven_batch, &replacement.id).is_ok());
        assert!(recheck_item(id, &replacement.id, &replacement.name).is_ok());
    }
    #[test]
    fn name_reused_after_archived_detach_must_not_select_old_binding() {
        let home=TestHome::new();
        let make=||create_profile(&NewProfile {name:"old-name".into(),kind:NewProfileKind::Claude,preset:None,base_url:None,model:None,api_key:None}).unwrap();
        let original=make();
        let id="cutex.retired-before-reuse";
        let mut row=CutexSessionRecord::new(id.into(),None,crate::platform::host::current_host_name(),home.root().display().to_string(),Some(original.name.clone())).unwrap();
        row.registration_class=crate::agent_bus::model::AgentRegistrationClass::Persistent;
        row.archive_state=CutexSessionArchiveState::Retired;
        row.retired_at=Some("2026-11-01T00:00:00Z".into());
        row.app_server_runtime=Some(serde_json::from_value(json!({
            "transport":"loopback_web_socket","endpoint":"ws://127.0.0.1:1","pid":1,"runtime_dir":"/tmp",
            "launched_profile":original.name,"launched_profile_id":original.id,"diagnostic_journal_path":"/tmp/j",
            "schema_version":"x","schema_sha256":"y","started_at":"2026-10-07T00:00:00Z"
        })).unwrap());
        let mut rows=store::load_cutex_session_store().unwrap();
        rows.sessions.insert(id.into(),row);
        store::save_cutex_session_store(&rows).unwrap();
        delete_profile_reviewed(&original.id,&original.id,ArchivedReferences::Detach).unwrap();
        let replacement=make();
        let row=store::shared_session_row(id).unwrap().unwrap();
        assert_ne!(original.id,replacement.id);
        assert!(row.profile.is_none());
        assert_eq!(row.app_server_runtime.as_ref().unwrap().launched_profile_id.as_ref(),Some(&original.id));
        let batch=Batch{request_id:"review".into(),action:super::super::Action::Delete,confirmation:Some("DELETE 1 ARCHIVED AGENTS AND ACCOUNT".into()),delete_profile_id:Some(replacement.id.clone()),profile_id:None,archive_request_id:None,delete_plan_token:None,delete_plan_id:None,page:None,items:vec![Item{session_id:id.into(),expected_revision:row.durable_revision()}]};
        let reviewed=reviewed_profile(&batch,&replacement.id);
        let checked=recheck_item(id,&replacement.id,&replacement.name);
        assert!(reviewed.is_err() && checked.is_err(),"wrong account accepted: preflight={:?}, recheck_ok={}",reviewed,checked.is_ok());
    }
}

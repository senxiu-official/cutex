//! Account-scoped archive, undo and permanent cleanup for the Management owner.
use super::*;
use crate::agent_management::{AgentManagementProvider, agent_archive_disposition};
use crate::management::v2::{
    repository::EventRepository, request_idempotency::OwnerRequestLookup, session,
};
use crate::profiles::{lifecycle::DeleteReferenceScope, model::StoredAccount};
use crate::session::{model::CutexSessionRecord, store};

#[path = "account_delete_plan.rs"]
mod delete_plan;

const RECEIPTS: &str = "archive-batch-account-agents";
const RETIRE_IDLE: &str = "cutex/session/retire-account-idle";

pub(super) fn read(
    stream: &mut TcpStream,
    request: &SimpleHttpRequest,
    context: ManagementRequestContext,
) -> anyhow::Result<()> {
    let query = request.path.split_once('?').map_or("", |(_, query)| query);
    if let Some(id) = query
        .strip_prefix("requestId=")
        .filter(|id| valid_id(id, 80))
    {
        return match request_idempotency_repository()?.owner_lookup(RECEIPTS, id)? {
            OwnerRequestLookup::Completed(response) => write_json_response(
                stream,
                response.status,
                http_reason_for(response.status),
                &response.body,
            ),
            OwnerRequestLookup::InProgress => write_error(
                stream,
                202,
                failure("request_in_progress", "account batch is in progress", true),
            ),
            OwnerRequestLookup::OutcomeUnknown | OwnerRequestLookup::FencedMissing => {
                write_error(stream, 409, unknown())
            }
            OwnerRequestLookup::NotFound => write_error(
                stream,
                404,
                failure(
                    "request_not_found",
                    "no retained account batch receipt",
                    false,
                ),
            ),
        };
    }
    if let Some(id) = query
        .strip_prefix("profileId=")
        .filter(|id| valid_id(id, 128))
    {
        return match preview(id, context) {
            Ok(preview) => write_json_response(stream, 200, "OK", &preview.resource()),
            Err(error) => write_error(stream, account_status(&error), error),
        };
    }
    write_error(
        stream,
        400,
        failure(
            "invalid_request",
            "specify one profileId or requestId",
            false,
        ),
    )
}

pub(super) fn handle(
    stream: &mut TcpStream,
    receipts: &RequestIdempotencyRepository,
    batch: &Batch,
    events: &EventRepository,
    context: ManagementRequestContext,
) -> anyhow::Result<()> {
    let profile_id = batch.profile_id.as_deref().expect("account-scoped batch");
    let _admission = match crate::profiles::cleanup_admission::admit([profile_id.to_owned()]) {
        Ok(admission) => admission,
        Err(error) => {
            let error = crate::profiles::cleanup_admission::admission_error(error);
            return write_error(stream, human_agent_error_status(&error.code), error);
        }
    };
    let request = json!({"action":batch.action.method(),"profileId":profile_id,"items":batch.items,
        "archiveRequestId":batch.archive_request_id,"deletePlanToken":batch.delete_plan_token,
        "deletePlanId":batch.delete_plan_id,"page":batch.page});
    let claim = match receipts.begin(RECEIPTS, &batch.request_id, &request)? {
        BeginRequest::Forward(claim) => claim,
        BeginRequest::Completed(response) => {
            return write_json_response(
                stream,
                response.status,
                http_reason_for(response.status),
                &response.body,
            );
        }
        BeginRequest::InProgress => {
            return write_error(
                stream,
                202,
                failure("request_in_progress", "account batch is in progress", true),
            );
        }
        BeginRequest::Conflict => {
            return write_error(
                stream,
                409,
                failure(
                    "idempotency_conflict",
                    "requestId is already bound to a different batch",
                    false,
                ),
            );
        }
        BeginRequest::OutcomeUnknown => return write_error(stream, 409, unknown()),
        BeginRequest::CapacityExceeded(_) => return write_error(stream, 503, unavailable()),
    };
    let result = match batch.action {
        Action::Archive => archive(receipts, batch, profile_id, events, context),
        Action::UndoArchive => undo(receipts, batch, profile_id, events, context),
        Action::Delete => delete_plan::execute(receipts, batch, profile_id, events, context),
        Action::Restore => unreachable!("account restores must reference their archive receipt"),
    };
    let (status, mut response) = match result {
        Ok(body) => (200, body),
        Err(error) if error.outcome_unknown => {
            receipts.mark_outcome_unknown(&claim)?;
            return write_error(stream, 409, unknown());
        }
        Err(error) => (
            account_status(&error),
            json!({"error":{"code":error.code,"message":error.message,
            "retryable":error.retryable,"details":error.details}}),
        ),
    };
    compact_large_receipt(&mut response)?;
    if receipts
        .complete(&claim, status, http_reason_for(status), response.clone())
        .is_err()
    {
        let _ = receipts.mark_outcome_unknown(&claim);
        return write_error(stream, 409, unknown());
    }
    write_json_response(stream, status, http_reason_for(status), &response)
}

fn compact_large_receipt(response: &mut Value) -> serde_json::Result<()> {
    use crate::management::v2::request_idempotency::RetentionPolicy;

    if serde_json::to_vec(response)?.len() <= RetentionPolicy::default().max_retained_body_bytes {
        return Ok(());
    }
    // Keep the item identity, disposition and undo revision even when the
    // full diagnostics would push the batch beyond the receipt body limit.
    if let Some(items) = response["items"].as_array_mut() {
        for item in items {
            if let Some(error) = item.get_mut("error").and_then(Value::as_object_mut) {
                error.remove("details");
                error.remove("message");
            }
            if let Some(result) = item.get_mut("result").and_then(Value::as_object_mut) {
                result.remove("cutexSessionId");
                result.remove("retiredAt");
            }
        }
    }
    if let Some(error) = response
        .pointer_mut("/profileDelete/error")
        .and_then(Value::as_object_mut)
    {
        error.remove("details");
        error.remove("message");
    }
    response["diagnosticsTruncated"] = json!(true);
    Ok(())
}

#[cfg(test)]
#[test]
fn large_archive_receipt_keeps_undo_revision_and_failure_code() {
    let mut receipt = json!({"items":[
        {"sessionId":"cutex.archived","status":200,"result":{"lifecycle":"retired","revision":2,"restorable":true}},
        {"sessionId":"cutex.skipped","status":409,"error":{"code":"session_referenced","details":"x".repeat(70_000)}}
    ]});
    compact_large_receipt(&mut receipt).unwrap();
    assert_eq!(receipt["items"][0]["result"]["revision"], 2);
    assert_eq!(receipt["items"][1]["error"]["code"], "session_referenced");
    assert_eq!(receipt["diagnosticsTruncated"], true);
    assert!(receipt.get("profileDelete").is_none());
    assert!(serde_json::to_vec(&receipt).unwrap().len() < 64 * 1024);
}

fn archive(
    receipts: &RequestIdempotencyRepository,
    batch: &Batch,
    profile_id: &str,
    events: &EventRepository,
    context: ManagementRequestContext,
) -> Result<Value, UserInputExecutionError> {
    account(profile_id)?;
    let items: Vec<_> = batch.items.iter().map(|item| {
        execute_item(receipts, batch, item, |id| resource(id, events, context), |session, request| {
            let row = review_member(profile_id, item)?;
            if row.is_retired() { return Err(failure("already_retired", "agent is already archived", false)); }
            if let Some(code) = busy_reason(&row, context).map_err(|_| unavailable())? {
                return Err(failure(code, "agent is running or its idle state is unavailable", true));
            }
            let mut request = request.clone();
            request.params["expectedRuntimeGeneration"] = json!(row.runtime_generation);
            let retire = |id: &str, _: &str, mut params: Value| {
                params["profileId"] = json!(profile_id);
                (context.mutate_session)(id, RETIRE_IDLE, params)
            };
            let mut result = super::super::dispatch_session_retire_with(
                events, retire, &item.session_id, session, &request,
            )?;
            result["priorState"] = json!({"lifecycle":"active","revision":item.expected_revision,
                "runtimeGeneration":row.runtime_generation,"runtimeStatus":session["runtime"]["status"]});
            Ok(result)
        })
    }).collect();
    Ok(
        json!({"contractVersion":2,"requestId":batch.request_id,"profileId":profile_id,"action":"archive","items":items}),
    )
}

fn undo(
    receipts: &RequestIdempotencyRepository,
    batch: &Batch,
    profile_id: &str,
    events: &EventRepository,
    context: ManagementRequestContext,
) -> Result<Value, UserInputExecutionError> {
    let archive_id = batch
        .archive_request_id
        .as_deref()
        .expect("validated undo receipt");
    let original = receipts
        .owner_lookup(RECEIPTS, archive_id)
        .map_err(|_| unavailable())?;
    let OwnerRequestLookup::Completed(original) = original else {
        return Err(failure(
            "archive_receipt_unavailable",
            "original archive receipt is unavailable",
            false,
        ));
    };
    if original.body["action"] != "archive" || original.body["profileId"] != profile_id {
        return Err(failure(
            "archive_receipt_mismatch",
            "receipt belongs to another action or account",
            false,
        ));
    }
    let original_items = original.body["items"].as_array().ok_or_else(unavailable)?;
    let items: Vec<_> = original_items
        .iter()
        .filter_map(|entry| {
            if entry["status"] != 200
                || entry["result"]["lifecycle"] != "retired"
                || entry["result"]["restorable"] == false
            {
                return None;
            }
            Some(Item {
                session_id: entry["sessionId"].as_str()?.into(),
                expected_revision: entry["result"]["revision"].as_u64()?,
            })
        })
        .map(|item| {
            execute_item(
                receipts,
                batch,
                &item,
                retired_session_resource,
                |session, request| {
                    super::super::dispatch_session_restore(
                        events,
                        context.mutate_session,
                        &item.session_id,
                        session,
                        request,
                    )
                },
            )
        })
        .collect();
    Ok(
        json!({"contractVersion":2,"requestId":batch.request_id,"profileId":profile_id,"action":"undoArchive",
        "archiveRequestId":archive_id,"items":items}),
    )
}

pub(super) fn account(id: &str) -> Result<StoredAccount, UserInputExecutionError> {
    crate::profiles::store::account_by_id(id)
        .map_err(|_| unavailable())?
        .ok_or_else(|| {
            failure(
                "profile_not_found",
                "account does not exist on this host",
                false,
            )
        })
}

pub(super) fn review_member(
    profile: &str,
    item: &Item,
) -> Result<std::sync::Arc<CutexSessionRecord>, UserInputExecutionError> {
    let account = account(profile)?;
    let row = store::shared_session_row(&item.session_id)
        .map_err(|_| unavailable())?
        .ok_or_else(|| failure("session_not_found", "agent no longer exists", false))?;
    if row.durable_revision() != item.expected_revision {
        return Err(session_delete::deletion_retry_after_refresh(failure(
            "revision_conflict",
            "agent changed since review",
            true,
        )));
    }
    let scope = DeleteReferenceScope::new(&account);
    let scope_changed = || {
        failure(
            "archive_profile_scope_changed",
            "agent is no longer in this account's reviewed scope",
            false,
        )
    };
    if !session::is_durable_management_session(&row) {
        return Err(scope_changed());
    }
    if scope.reference(&row).ok_or_else(scope_changed)?.identity_ambiguous {
        return Err(session_delete::deletion_retry_after_refresh(failure(
            "profile_identity_ambiguous",
            "the session's historical account name was reused and its account ID cannot be verified",
            false,
        )));
    }
    Ok(row)
}

pub(super) fn preflight(
    profile: &str,
    item: &Item,
    action: Action,
    session: &Value,
) -> Result<(), UserInputExecutionError> {
    if action == Action::UndoArchive {
        return Ok(());
    }
    let row = review_member(profile, item)?;
    if action == Action::Archive && row.is_retired() {
        return Err(failure(
            "already_retired",
            "agent is already archived",
            false,
        ));
    }
    if row.pending_launch_id.is_some() || row.app_server_launch_claim_id.is_some() {
        return Err(failure("runtime_starting", "agent is starting", true));
    }
    let runtime = &session["runtime"];
    if runtime["appServerConnected"] == true {
        if !runtime["activeTurnId"].is_null() || runtime["threadStatus"]["type"] == "active" {
            return Err(failure("session_busy", "agent has an active turn", true));
        }
        if action == Action::Archive {
            return Err(failure(
                "runtime_not_idle",
                "take the runtime offline before archiving",
                true,
            ));
        }
    }
    Ok(())
}

pub(super) fn resource(
    id: &str,
    events: &EventRepository,
    context: ManagementRequestContext,
) -> anyhow::Result<Option<Value>> {
    let registry = (context.load_registry)()?;
    session::session_resource_including_archive(id, &registry, context.load_runtime_status, events)
}

pub(super) fn busy_reason(
    record: &CutexSessionRecord,
    context: ManagementRequestContext,
) -> anyhow::Result<Option<&'static str>> {
    if record.is_retired() {
        return Ok(None);
    }
    if record.pending_launch_id.is_some() || record.app_server_launch_claim_id.is_some() {
        return Ok(Some("runtime_starting"));
    }
    let observation = (context.load_runtime_status)(&record.cutex_session_id)?;
    if let Some(status) = observation
        .filter(|status| status.connected && status.runtime_generation == record.runtime_generation)
    {
        if status.active_turn_id.is_some()
            || status
                .thread_status
                .as_ref()
                .is_some_and(|status| status["type"] == "active")
        {
            return Ok(Some("session_busy"));
        }
        if status
            .thread_status
            .as_ref()
            .is_some_and(|status| status["type"] == "idle")
        {
            return Ok(None);
        }
    }
    Ok(crate::session::archive::record_has_runtime_claim(record)
        .then_some("runtime_idle_unconfirmed"))
}

pub(super) struct Preview {
    pub(super) profile_id: String,
    pub(super) items: Vec<Item>,
    rows: Vec<Value>,
    pub(super) account_blocker: Option<&'static str>,
}

impl Preview {
    pub(super) fn token(&self, plan_id: &str) -> Result<String, UserInputExecutionError> {
        delete_plan::token_for(&self.profile_id, plan_id, &self.items).map_err(|_| unavailable())
    }

    fn resource(&self) -> Value {
        let plan_id = uuid::Uuid::new_v4().to_string();
        json!({"contractVersion":2,"profileId":self.profile_id,"items":self.rows,
            "deletePlanId":plan_id,"deletePlanToken":self.token(&plan_id).ok(),"deletePageSize":delete_plan::PAGE_SIZE,
            "accountBlocker":self.account_blocker})
    }
}

pub(super) fn preview(
    profile_id: &str,
    context: ManagementRequestContext,
) -> Result<Preview, UserInputExecutionError> {
    let account = account(profile_id)?;
    let config = crate::config::store::load_codez_config_checked().map_err(|_| unavailable())?;
    let default = config.default_profile.as_deref() == Some(account.name.as_str());
    let registry = (context.load_registry)().map_err(|_| unavailable())?;
    let sessions = store::shared_cutex_session_store().map_err(|_| unavailable())?;
    let roster = AgentManagementProvider::open_default()
        .and_then(|provider| Ok(provider.store().directory_snapshot_shared()?))
        .map_err(|_| unavailable())?;
    let scope = DeleteReferenceScope::new(&account);
    let mut preview = Preview {
        profile_id: account.id.clone(),
        items: Vec::new(),
        rows: Vec::new(),
        account_blocker: default.then_some("profile_is_default"),
    };
    for reference in scope.references(&sessions) {
        let id = &reference.cutex_session_id;
        let row = sessions
            .sessions
            .get(id)
            .or_else(|| {
                sessions
                    .sessions
                    .values()
                    .find(|row| &row.cutex_session_id == id)
            })
            .ok_or_else(unavailable)?;
        let revision = row.durable_revision();
        let references = session_delete::blocking_references(id).map_err(|_| unavailable())?;
        let role = if references["directorProjects"]
            .as_array()
            .is_some_and(|items| !items.is_empty())
        {
            "director"
        } else if references["operatorGrantProjects"]
            .as_array()
            .is_some_and(|items| !items.is_empty())
        {
            "operator"
        } else if roster.agents.keys().any(|agent| agent.as_str() == id) {
            "member"
        } else {
            "standalone"
        };
        let busy = busy_reason(row, context).map_err(|_| unavailable())?;
        let unavailable_row = if reference.identity_ambiguous {
            Some("profile_identity_ambiguous")
        } else if !session::is_durable_management_session(row) {
            Some("session_not_manageable")
        } else if crate::personal_assistants::lifecycle::protects_session_for_delete(id, row)
            .map_err(|_| unavailable())?
        {
            Some("personal_assistant_lifecycle_managed")
        } else {
            busy
        };
        let disposition = agent_archive_disposition(&roster, row).ok();
        let archive_runtime_blocked = !row.is_retired()
            && (crate::session::archive::record_has_runtime_claim(row)
                || (context.load_runtime_status)(id)
                    .map_err(|_| unavailable())?
                    .is_some_and(|status| status.connected));
        let archive_blocker = unavailable_row.or_else(|| {
            if row.is_retired() {
                Some("already_retired")
            } else if archive_runtime_blocked {
                Some("runtime_not_idle")
            } else if disposition.is_some_and(|value| {
                value.archive_kind == crate::agent_management::AgentArchiveKind::Permanent
            }) {
                Some("permanently_closed")
            } else if role == "director" {
                Some("archive_requires_explicit_director_rotation")
            } else {
                None
            }
        });
        let delete_blocker =
            unavailable_row.or_else(|| (!references.is_null()).then_some("session_referenced"));
        preview.items.push(Item {
            session_id: id.clone(),
            expected_revision: revision,
        });
        preview.rows.push(json!({"sessionId":id,"revision":revision,"name":reference.display_name,
            "lifecycle":reference.lifecycle,"visible":session::session_is_visible(&registry, row),"role":role,
            "configured":reference.configured,"launched":reference.launched,"restorable":disposition.is_some_and(|value| value.restorable),
            "archiveBlocker":archive_blocker,"deleteBlocker":delete_blocker,"blockingReferences":references["blockingReferences"],
            "allowedActions":{"archive":archive_blocker.is_none(),"delete":delete_blocker.is_none() && !default}}));
    }
    Ok(preview)
}

pub(super) fn unavailable() -> UserInputExecutionError {
    failure(
        "event_persistence_unavailable",
        "account batch state is unavailable",
        true,
    )
}

fn unknown() -> UserInputExecutionError {
    failure(
        "request_outcome_unknown",
        "account batch outcome is unknown; refresh the account before retrying",
        false,
    )
}

fn account_status(error: &UserInputExecutionError) -> u16 {
    match error.code.as_str() {
        "profile_not_found" | "request_not_found" => 404,
        "invalid_request" => 400,
        "event_persistence_unavailable" => 503,
        _ => 409,
    }
}

pub(super) fn write_error(
    stream: &mut TcpStream,
    status: u16,
    error: UserInputExecutionError,
) -> anyhow::Result<()> {
    write_v2_error(
        stream,
        status,
        http_reason_for(status),
        &error.code,
        &error.message,
        error.retryable,
        error.details,
    )
}

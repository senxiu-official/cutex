//! Owner preflight for account deletion that preserves the members as archives.
use super::*;
use crate::{
    agent_management::profile_scope,
    asks::{model::ExecutionState, store::AskStore},
    personal_assistants::Store as AssistantStore,
    profiles::{lifecycle::DeleteReferenceScope, model::StoredAccount},
    session::{archive::record_has_runtime_claim, store},
};
use serde::Serialize;
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{Mutex, OnceLock},
    time::{Duration, Instant},
};

pub const PATH: &str = "/v2/sessions/archive-batch/account-cleanup";
const RECEIPTS: &str = "account-cleanup-archive-and-delete";
const CONFIRMATION: &str = "DELETE ACCOUNT";
const REVIEW_RETENTION: Duration = Duration::from_secs(30 * 60);
const PROGRESS_RETENTION: Duration = Duration::from_secs(7 * 24 * 60 * 60);

#[derive(Deserialize)]
#[serde(
    tag = "action",
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
enum Command {
    Execute {
        profile_id: String,
        request_id: String,
        plan_token: String,
        confirmation: String,
    },
    Cancel {
        request_id: String,
    },
}

pub(in crate::management::v2) fn handle(
    stream: &mut TcpStream,
    request: &SimpleHttpRequest,
    context: ManagementRequestContext,
) -> anyhow::Result<()> {
    let query = request.path.split_once('?').map_or("", |(_, query)| query);
    if request.method == "GET" {
        if let Some(id) = query
            .strip_prefix("profileId=")
            .filter(|id| valid_id(id, 128))
        {
            return match preview(id, context) {
                Ok(plan) => {
                    let token = plan.save_review();
                    let mut response = json!({"contractVersion":1,"confirmation":CONFIRMATION,
                        "ready":plan.ready() && token.is_ok(),"plan":plan});
                    match token {
                        Ok(token) => response["planToken"] = json!(token),
                        Err(error) => {
                            eprintln!("account cleanup: review could not be saved: {error:#}");
                            response["planToken"] = Value::Null;
                            response["previewError"] = json!({"code":"account_cleanup_review_unavailable",
                                "message":"The preview could not be saved. Refresh it before confirming.","retryable":true});
                        }
                    }
                    write_json_response(stream, 200, "OK", &response)
                }
                Err(error) if error.is::<MissingAccount>() => {
                    error_response(stream, 404, "profile_not_found", "account does not exist")
                }
                Err(_) => error_response(
                    stream,
                    503,
                    "event_persistence_unavailable",
                    "account cleanup preview unavailable",
                ),
            };
        }
        if let Some(id) = query
            .strip_prefix("requestId=")
            .filter(|id| valid_id(id, 80))
        {
            return read_receipt(stream, id);
        }
        return error_response(
            stream,
            400,
            "invalid_request",
            "specify one profileId or requestId",
        );
    }
    if request.method != "POST" {
        return error_response(stream, 405, "method_not_allowed", "use GET or POST");
    }
    if request.body.len() > 4096 {
        return error_response(
            stream,
            400,
            "invalid_request",
            "account cleanup request is too large",
        );
    }
    match serde_json::from_slice(&request.body) {
        Ok(Command::Execute {
            profile_id,
            request_id,
            plan_token,
            confirmation,
        }) if valid_id(&profile_id, 128)
            && valid_id(&request_id, 80)
            && confirmation == CONFIRMATION
            && plan_token.len() == 64
            && plan_token.bytes().all(|byte| byte.is_ascii_hexdigit()) =>
        {
            execute(stream, &profile_id, &request_id, &plan_token, context)
        }
        Ok(Command::Cancel { request_id }) if valid_id(&request_id, 80) => {
            cancel(stream, &request_id)
        }
        _ => error_response(
            stream,
            400,
            "invalid_request",
            "invalid account cleanup action or confirmation",
        ),
    }
}

fn error_response(
    stream: &mut TcpStream,
    status: u16,
    code: &str,
    message: &str,
) -> anyhow::Result<()> {
    write_v2_error(
        stream,
        status,
        http_reason_for(status),
        code,
        message,
        status == 503,
        json!({}),
    )
}

fn progress_path(id: &str) -> anyhow::Result<PathBuf> {
    Ok(progress_directory()?.join(format!("{id}.json")))
}

fn progress_directory() -> anyhow::Result<PathBuf> {
    Ok(crate::config::paths::config_dir()?.join("runtime/management-v2/account-cleanup-progress"))
}

fn review_path(token: &str) -> anyhow::Result<PathBuf> {
    Ok(progress_directory()?
        .join("reviews")
        .join(format!("{token}.json")))
}

fn prune_progress() {
    static LAST_SWEEP: Mutex<Option<Instant>> = Mutex::new(None);
    let Ok(mut last) = LAST_SWEEP.try_lock() else {
        return;
    };
    if last.is_some_and(|last| last.elapsed() < Duration::from_secs(60 * 60)) {
        return;
    }
    *last = Some(Instant::now());
    let Ok(directory) = progress_directory() else {
        return;
    };
    let receipts = request_idempotency_repository().ok();
    for (root, ttl, reviews) in [
        (directory.join("reviews"), REVIEW_RETENTION, true),
        (directory, PROGRESS_RETENTION, false),
    ] {
        let Ok(entries) = std::fs::read_dir(root) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let Some(id) = path
                .file_stem()
                .and_then(|value| value.to_str())
                .filter(|id| valid_id(id, 80))
            else {
                continue;
            };
            if path.extension().and_then(|value| value.to_str()) != Some("json")
                || !entry.file_type().is_ok_and(|kind| kind.is_file())
                || !entry
                    .metadata()
                    .and_then(|metadata| metadata.modified())
                    .is_ok_and(|modified| modified.elapsed().is_ok_and(|age| age >= ttl))
            {
                continue;
            }
            if !reviews && (!controls().lock().is_ok_and(|controls| !controls.contains_key(id))
                || !receipts.is_some_and(|receipts| receipts.owner_lookup(RECEIPTS, id).is_ok_and(|state|
                    !matches!(state, crate::management::v2::request_idempotency::OwnerRequestLookup::InProgress)))) { continue; }
            let _ = std::fs::remove_file(&path);
        }
    }
}

fn read_progress(id: &str) -> anyhow::Result<Option<Value>> {
    crate::config::text::read_optional_text(&progress_path(id)?)?
        .map(|text| serde_json::from_str(&text).map_err(Into::into))
        .transpose()
}

fn read_receipt(stream: &mut TcpStream, id: &str) -> anyhow::Result<()> {
    use crate::management::v2::request_idempotency::OwnerRequestLookup;

    let state = request_idempotency_repository()?.owner_lookup(RECEIPTS, id)?;
    let progress = read_progress(id)?;
    match (state, progress) {
        (OwnerRequestLookup::Completed(receipt), progress) => {
            let body = progress
                .filter(|row| row["status"] != "running")
                .unwrap_or(receipt.body);
            write_json_response(
                stream,
                receipt.status,
                http_reason_for(receipt.status),
                &body,
            )
        }
        (OwnerRequestLookup::InProgress, progress) => write_json_response(
            stream,
            202,
            "Accepted",
            &progress.unwrap_or(json!({"requestId": id, "status":"running"})),
        ),
        (_, Some(mut progress)) => {
            if progress["status"] == "running" {
                progress["status"] = json!("interrupted");
                return write_json_response(stream, 409, "Conflict", &progress);
            }
            write_json_response(stream, 200, "OK", &progress)
        }
        (OwnerRequestLookup::NotFound, None) => error_response(
            stream,
            404,
            "request_not_found",
            "account cleanup receipt not found",
        ),
        _ => error_response(
            stream,
            409,
            "request_outcome_unknown",
            "account cleanup state is unknown",
        ),
    }
}

#[derive(Clone, Copy)]
enum Control {
    Executing,
    Cancelled,
    Finalizing,
}

fn controls() -> &'static Mutex<BTreeMap<String, Control>> {
    static CONTROLS: OnceLock<Mutex<BTreeMap<String, Control>>> = OnceLock::new();
    CONTROLS.get_or_init(Mutex::default)
}

struct Operation<'a>(&'a str);

impl Operation<'_> {
    fn start(id: &str) -> anyhow::Result<Operation<'_>> {
        let mut controls = controls()
            .lock()
            .map_err(|_| anyhow::anyhow!("cleanup controls unavailable"))?;
        anyhow::ensure!(!controls.contains_key(id), "request is already running");
        controls.insert(id.into(), Control::Executing);
        Ok(Operation(id))
    }

    fn check(&self, finalizing: bool) -> Result<(), UserInputExecutionError> {
        let mut controls = controls()
            .lock()
            .map_err(|_| account_agents::unavailable())?;
        let state = controls
            .get_mut(self.0)
            .ok_or_else(account_agents::unavailable)?;
        if matches!(*state, Control::Cancelled) {
            return Err(failure(
                "account_cleanup_cancelled",
                "account cleanup was cancelled",
                false,
            ));
        }
        if finalizing {
            *state = Control::Finalizing;
        }
        Ok(())
    }
}

impl Drop for Operation<'_> {
    fn drop(&mut self) {
        if let Ok(mut controls) = controls().lock() {
            controls.remove(self.0);
        }
    }
}

fn cancel(stream: &mut TcpStream, id: &str) -> anyhow::Result<()> {
    let accepted = {
        let mut controls = controls()
            .lock()
            .map_err(|_| anyhow::anyhow!("cleanup controls unavailable"))?;
        match controls.get_mut(id) {
            Some(state @ (Control::Executing | Control::Cancelled)) => {
                *state = Control::Cancelled;
                true
            }
            _ => false,
        }
    };
    if accepted {
        write_json_response(
            stream,
            202,
            "Accepted",
            &json!({"requestId":id,"status":"cancellationRequested"}),
        )
    } else {
        error_response(
            stream,
            409,
            "account_cleanup_not_cancellable",
            "account cleanup is not running or has reached account deletion",
        )
    }
}

fn execute(
    stream: &mut TcpStream,
    profile: &str,
    id: &str,
    token: &str,
    context: ManagementRequestContext,
) -> anyhow::Result<()> {
    prune_progress();
    let receipts = request_idempotency_repository()?;
    if read_progress(id)?.is_some() {
        let state = receipts.owner_lookup(RECEIPTS, id)?;
        if matches!(
            state,
            crate::management::v2::request_idempotency::OwnerRequestLookup::NotFound
        ) {
            return error_response(
                stream,
                409,
                "idempotency_conflict",
                "requestId already has an account cleanup receipt",
            );
        }
    }
    let claim = match receipts.begin(
        RECEIPTS,
        id,
        &json!({"profileId":profile,"planToken":token}),
    )? {
        BeginRequest::Forward(claim) => claim,
        BeginRequest::Completed(_) | BeginRequest::OutcomeUnknown | BeginRequest::InProgress => {
            return read_receipt(stream, id);
        }
        BeginRequest::Conflict => {
            return error_response(
                stream,
                409,
                "idempotency_conflict",
                "requestId belongs to another reviewed plan",
            );
        }
        BeginRequest::CapacityExceeded(_) => {
            return error_response(
                stream,
                503,
                "idempotency_capacity_exceeded",
                "receipt capacity is unavailable",
            );
        }
    };
    let operation = Operation::start(id)?;
    let mut progress = json!({"requestId":id,"profileId":profile,"status":"running","steps":[]});
    let mut holds = Vec::new();
    let mut resumed_inputs = Vec::new();
    let result = (|| {
        let _cleanup = crate::profiles::cleanup_admission::begin(profile)
            .map_err(crate::profiles::cleanup_admission::admission_error)?;
        let plan = preview(profile, context).map_err(|error| {
            if error.is::<MissingAccount>() {
                failure("profile_not_found", "account does not exist", false)
            } else {
                account_agents::unavailable()
            }
        })?;
        let finished = plan
            .matches_review(token)
            .map_err(|_| account_agents::unavailable())?;
        let Some(finished) = finished.filter(|_| plan.ready()) else {
            return Err(failure(
                "account_cleanup_plan_changed",
                "review the current account cleanup plan before confirming",
                false,
            ));
        };
        persist_progress(id, &progress)?;
        for session in finished {
            step(
                &operation,
                &mut progress,
                json!({"sessionId":session,"action":"interruptTurn","outcome":"alreadyFinished"}),
            )?;
        }
        let result = run_plan(&plan, &_cleanup, &operation, &mut progress, context, &mut holds);
        let release = release_holds(&operation, &mut progress, holds, &mut resumed_inputs);
        result.and(release)
    })();
    for session in resumed_inputs {
        if let Err(error) = (context.flush_user_input_queue)(&session, 1, false) {
            eprintln!("account cleanup: queue wake for {session} deferred: {error:#}");
        }
    }
    let status = match result {
        Ok(()) => {
            progress["status"] = json!("completed");
            200
        }
        Err(error) => {
            let cancelled = error.code == "account_cleanup_cancelled";
            progress["status"] = json!(if cancelled { "cancelled" } else { "failed" });
            progress["error"] = json!({"code":error.code,"message":error.message,"retryable":error.retryable,"details":error.details,
                "outcomeUnknown":error.outcome_unknown});
            if cancelled {
                200
            } else if error.code == "profile_not_found" {
                404
            } else if error.code == "event_persistence_unavailable" {
                503
            } else {
                409
            }
        }
    };
    let saved = persist_progress(id, &progress).map_err(|error| anyhow::anyhow!(error.message));
    let settled = receipts.complete(&claim, status, http_reason_for(status), progress.clone());
    if let Err(error) = settled {
        let _ = receipts.mark_outcome_unknown(&claim);
        return Err(error);
    }
    if let Err(error) = saved {
        eprintln!("account cleanup: progress file could not be finalized: {error:#}");
    }
    write_json_response(stream, status, http_reason_for(status), &progress)
}

fn persist_progress(id: &str, progress: &Value) -> Result<(), UserInputExecutionError> {
    let path = progress_path(id).map_err(|_| account_agents::unavailable())?;
    let parent = path.parent().expect("account cleanup progress directory");
    crate::profiles::materialize::create_private_dir_all(parent)
        .map_err(|_| account_agents::unavailable())?;
    crate::config::atomic::write_private_pretty_json_atomic(
        &path,
        progress,
        "account cleanup progress",
    )
    .map_err(|_| account_agents::unavailable())
}

fn step(
    operation: &Operation<'_>,
    progress: &mut Value,
    effect: Value,
) -> Result<(), UserInputExecutionError> {
    progress["steps"]
        .as_array_mut()
        .expect("cleanup progress array")
        .push(effect);
    persist_progress(operation.0, progress)
}

struct PauseSnapshot {
    asks: Option<crate::asks::model::AdmissionPause>,
    queue: Option<crate::management::v2::user_input::UserInputQueuePause>,
}

impl PauseSnapshot {
    fn read(session: &str, queue: &crate::management::v2::user_input::UserInputRepository) -> Result<Self, UserInputExecutionError> {
        let asks = AskStore::open_default().and_then(|store| store.inspect(|state| state.pauses.get(session).cloned()))
            .map_err(|_| account_agents::unavailable())?;
        let queue = queue.pause_state(session).map_err(|_| account_agents::unavailable())?;
        Ok(Self { asks, queue })
    }
}

struct CleanupStopHold {
    session: String,
    prior: PauseSnapshot,
    stopped: PauseSnapshot,
}

fn release_holds(
    operation: &Operation<'_>, progress: &mut Value, holds: Vec<CleanupStopHold>, resumed_inputs: &mut Vec<String>,
) -> Result<(), UserInputExecutionError> {
    if holds.is_empty() { return Ok(()); }
    let events = crate::management::v2::repository::management_v2_repository().map_err(|_| account_agents::unavailable())?;
    let queue = crate::management::v2::user_input::user_input_repository().map_err(|_| account_agents::unavailable())?;
    let request_id = format!("account-cleanup-{}-resume", operation.0);
    let mut first_error = None;
    for hold in holds {
        let id = &hold.session;
        let outcome = (|| -> Result<_, UserInputExecutionError> {
            let lane = cutex_request_lock(id).map_err(|_| account_agents::unavailable())?;
            let _reservation = lane.reserve().map_err(|_| account_agents::unavailable())?;
            let asks = hold.stopped.asks.as_ref().filter(|after| hold.prior.asks.as_ref() != Some(*after))
                .map(|after| crate::asks::control::release_cleanup_stop(id, hold.prior.asks.as_ref(), after))
                .transpose().map_err(|_| account_agents::unavailable());
            let queue = hold.stopped.queue.as_ref().filter(|after| hold.prior.queue.as_ref() != Some(*after))
                .map(|after| crate::management::v2::queue_pause::restore_cleanup_queue_pause(events, queue, id,
                    &request_id, after, hold.prior.queue)).transpose();
            Ok((asks, queue))
        })();
        let (asks, queue) = match outcome {
            Ok(pair) => pair,
            Err(error) => (Err(error), Ok(None)),
        };
        let input_resumed = queue.as_ref().is_ok_and(|value| *value == Some(true));
        if input_resumed { resumed_inputs.push(id.clone()); }
        let error_code = asks.as_ref().err().or_else(|| queue.as_ref().err()).map(|error| &error.code);
        if let Err(error) = step(operation, progress, json!({"sessionId":id,"action":"releaseTemporaryPauses",
            "delegationDeliveryResumed":asks.as_ref().is_ok_and(|value| *value == Some(true)),
            "inputQueueResumed":input_resumed,"errorCode":error_code})) { first_error.get_or_insert(error); }
        if let Err(error) = asks.and(queue) { first_error.get_or_insert(error); }
    }
    first_error.map_or(Ok(()), Err)
}

fn run_plan(
    plan: &Plan,
    cleanup: &crate::profiles::cleanup_admission::CleanupLock,
    operation: &Operation<'_>,
    progress: &mut Value,
    context: ManagementRequestContext,
    holds: &mut Vec<CleanupStopHold>,
) -> Result<(), UserInputExecutionError> {
    use crate::management::v2::repository::management_v2_repository;

    let events = management_v2_repository().map_err(|_| account_agents::unavailable())?;
    for member in plan
        .members
        .iter()
        .filter(|member| !member.actions.is_empty())
    {
        operation.check(false)?;
        progress["currentStep"] = json!({"kind":"member","sessionId":member.session_id});
        persist_progress(operation.0, progress)?;
        run_member(
            &plan.profile_id,
            member,
            operation,
            progress,
            events,
            context,
            holds,
        )?;
    }
    for project in &plan.project_grants {
        operation.check(false)?;
        progress["currentStep"] = json!({"kind":"projectAccess","projectId":project.project_id});
        persist_progress(operation.0, progress)?;
        profile_scope::revoke_for_cleanup(&plan.profile_id, project).map_err(|error| {
            failure(
                "project_profile_revocation_failed",
                &error.to_string(),
                true,
            )
        })?;
        step(
            operation,
            progress,
            json!({"action":"revokeProjectAccess","projectId":project.project_id}),
        )?;
    }
    if !plan.assistant_grants.is_empty() {
        let assistants =
            AssistantStore::open_default().map_err(|_| account_agents::unavailable())?;
        for assistant in &plan.assistant_grants {
            operation.check(false)?;
            progress["currentStep"] =
                json!({"kind":"assistantAccess","assistantId":assistant.assistant_id});
            persist_progress(operation.0, progress)?;
            let action = crate::approvals::request_digest(&json!([
                "account-cleanup",
                operation.0,
                assistant.assistant_id
            ]));
            assistants
                .revoke_profile_for_cleanup(
                    &assistant.assistant_id,
                    assistant.revision,
                    &plan.profile_id,
                    &action,
                )
                .map_err(|error| {
                    failure(
                        "assistant_profile_revocation_failed",
                        &error.to_string(),
                        true,
                    )
                })?;
            step(
                operation,
                progress,
                json!({"action":"revokeAssistantAccess","assistantId":assistant.assistant_id}),
            )?;
        }
    }
    if let Some(schedule) = &plan.reset_credit_schedule {
        operation.check(false)?;
        progress["currentStep"] = json!({"kind":"resetCreditSchedule"});
        persist_progress(operation.0, progress)?;
        crate::management::v2::reset_credit_schedule::revoke_for_cleanup(
            &plan.profile_id,
            schedule,
        )
        .map_err(|error| {
            failure(
                "reset_credit_schedule_revocation_failed",
                &error.to_string(),
                true,
            )
        })?;
        step(
            operation,
            progress,
            json!({"action":"disableResetCreditSchedule"}),
        )?;
    }
    operation.check(false)?;
    progress["currentStep"] = json!({"kind":"settings"});
    persist_progress(operation.0, progress)?;
    let (_, changed) = crate::config::store::update_codez_config(|config| {
        Ok(
            crate::profiles::references::remove_global_profile_references(
                config,
                &plan.profile_name,
            ),
        )
    })
    .map_err(|_| account_agents::unavailable())?;
    if changed {
        step(
            operation,
            progress,
            json!({"action":"clearGlobalProfileReferences"}),
        )?;
    }

    operation.check(true)?;
    progress["currentStep"] = json!({"kind":"accountDeletion"});
    persist_progress(operation.0, progress)?;
    let delete = crate::profiles::lifecycle::delete_after_cleanup(&plan.profile_id, cleanup)
        .map_err(|error| failure("account_cleanup_delete_failed", &error.to_string(), true))?;
    step(
        operation,
        progress,
        json!({"action":"deleteAccount","result":crate::management::v2::profiles_api::delete_receipt(delete)}),
    )?;
    progress["currentStep"] = Value::Null;
    Ok(())
}

fn run_member(
    profile: &str,
    member: &Member,
    operation: &Operation<'_>,
    progress: &mut Value,
    events: &crate::management::v2::repository::EventRepository,
    context: ManagementRequestContext,
    holds: &mut Vec<CleanupStopHold>,
) -> Result<(), UserInputExecutionError> {
    let id = &member.session_id;
    let lane = cutex_request_lock(id).map_err(|_| account_agents::unavailable())?;
    let _reservation = lane.reserve().map_err(|_| account_agents::unavailable())?;
    let row = account_agents::review_member(
        profile,
        &Item {
            session_id: id.clone(),
            expected_revision: member.revision,
        },
    )?;
    let (state, turn) = member_state(&row, context).map_err(|_| account_agents::unavailable())?;
    let finished =
        member.state == MemberState::Running && state == MemberState::Idle && turn.is_none();
    if (!finished && (state != member.state || turn != member.turn_id))
        || row.runtime_generation != member.runtime_generation
    {
        return Err(failure(
            "account_cleanup_member_changed",
            "the reviewed runtime or turn changed",
            true,
        ));
    }
    if state == MemberState::Running {
        operation.check(false)?;
        let session = account_agents::resource(id, events, context)
            .map_err(|_| account_agents::unavailable())?
            .ok_or_else(account_agents::unavailable)?;
        let queue = crate::management::v2::user_input::user_input_repository()
            .map_err(|_| account_agents::unavailable())?;
        let stop = ValidatedCutexRequest {
            request_id: format!("account-cleanup-{}-stop", operation.0),
            method: crate::management::v2::queue_pause::STOP_METHOD.into(),
            params: json!({}),
        };
        let prior = (!member.actions.contains(&"archive"))
            .then(|| PauseSnapshot::read(id, queue)).transpose()?;
        let mut temporary_hold = None;
        let stopped = crate::management::v2::queue_pause::dispatch_reviewed_stop(
            events,
            queue,
            context.interrupt_active_turn,
            id,
            &session,
            &stop,
            turn.as_deref(),
            |pause| {
                // Save the hold before writing the receipt so finalization can
                // release it even if that progress write fails.
                temporary_hold = prior.map(|prior| CleanupStopHold {
                    session: id.clone(), prior, stopped: PauseSnapshot { asks: Some(pause), queue: None },
                });
                step(
                    operation,
                    progress,
                    json!({"sessionId":id,"action":"holdDelegationDelivery","delegationWaitsCancelled":true}),
                )
            },
        );
        if let Some(mut hold) = temporary_hold {
            let pause = queue.pause_state(id).map_err(|_| account_agents::unavailable());
            hold.stopped.queue = pause.as_ref().ok().cloned().flatten();
            holds.push(hold);
            pause?;
        }
        let stopped = stopped?;
        step(
            operation,
            progress,
            json!({"sessionId":id,"action":"interruptTurn","turnId":stopped["interruptedTurnId"],
                "outcome":if stopped["interruptedTurnId"].is_null() { "alreadyFinished" } else { "interrupted" }}),
        )?;
    } else if finished {
        step(
            operation,
            progress,
            json!({"sessionId":id,"action":"interruptTurn","outcome":"alreadyFinished"}),
        )?;
    }
    if matches!(state, MemberState::Running | MemberState::Idle) {
        operation.check(false)?;
        let offline = (context.mutate_session)(
            id,
            "cutex/runtime/offline-cleanup",
            json!({"requireIdle":true,"expectedRuntimeGeneration": member.runtime_generation}),
        )?;
        if offline["status"] != "offline" {
            return Err(failure(
                "runtime_stop_pending",
                "runtime has not completed offline transition",
                true,
            ));
        }
        step(
            operation,
            progress,
            json!({"sessionId":id,"action":"takeOffline"}),
        )?;
    }
    if !member.actions.contains(&"archive") {
        return Ok(());
    }
    operation.check(false)?;
    let session = account_agents::resource(id, events, context)
        .map_err(|_| account_agents::unavailable())?
        .ok_or_else(account_agents::unavailable)?;
    let request = ValidatedCutexRequest {
        request_id: format!("account-cleanup-{}-archive", operation.0),
        method: "cutex/session/retire".into(),
        params: json!({"expectedRevision":session["revision"],"expectedRuntimeGeneration":session["runtime"]["runtimeGeneration"]}),
    };
    let archive = |id: &str, _: &str, params: Value| {
        (context.mutate_session)(id, "cutex/session/retire-cleanup-idle", params)
    };
    let saved =
        super::super::dispatch_session_retire_with(events, archive, id, &session, &request)?;
    step(
        operation,
        progress,
        json!({"sessionId":id,"action":"archive","revision":saved["revision"]}),
    )
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
enum MemberState {
    Archived,
    Offline,
    Idle,
    Running,
    Starting,
    Unverified,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Member {
    session_id: String,
    revision: u64,
    runtime_generation: u64,
    name: String,
    visible: bool,
    configured: bool,
    launched: bool,
    state: MemberState,
    actions: &'static [&'static str],
    turn_id: Option<String>,
    active_side_chats: Vec<String>,
    blocker: Option<&'static str>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Delegation {
    ask_id: String,
    title: String,
    target_session_id: String,
    requester_session_id: Option<String>,
    execution: ExecutionState,
    action: &'static str,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct AssistantGrant {
    assistant_id: String,
    name: String,
    revision: u64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Settings {
    clear_default_profile: bool,
    clear_quick_chat_default: bool,
    remove_new_session_defaults: bool,
    clear_last_quick_run_profile: bool,
    clear_quick_run_directories: Vec<String>,
    active_account_fallback_id: Option<String>,
    clears_active_account: bool,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Plan {
    profile_id: String,
    profile_name: String,
    members: Vec<Member>,
    delegations: Vec<Delegation>,
    project_grants: Vec<profile_scope::CleanupReference>,
    assistant_grants: Vec<AssistantGrant>,
    reset_credit_schedule: Option<crate::management::v2::reset_credit_schedule::CleanupReference>,
    settings: Settings,
}

impl Plan {
    fn token(plan: &Value) -> anyhow::Result<String> {
        use sha2::{Digest, Sha256};
        Ok(format!("{:x}", Sha256::digest(serde_json::to_vec(plan)?)))
    }

    fn save_review(&self) -> anyhow::Result<String> {
        prune_progress();
        let review = serde_json::to_value(self)?;
        let token = Self::token(&review)?;
        let path = review_path(&token)?;
        crate::management::client_tokens::ensure_private_dir(
            path.parent().expect("review directory"),
        )?;
        crate::config::atomic::write_private_pretty_json_atomic(
            &path,
            &review,
            "account cleanup review",
        )?;
        Ok(token)
    }

    fn matches_review(&self, token: &str) -> anyhow::Result<Option<Vec<String>>> {
        let mut current = serde_json::to_value(self)?;
        if Self::token(&current)? == token {
            return Ok(Some(Vec::new()));
        }
        let path = review_path(token)?;
        if !std::fs::metadata(&path)
            .and_then(|metadata| metadata.modified())
            .is_ok_and(|modified| {
                modified
                    .elapsed()
                    .is_ok_and(|elapsed| elapsed < REVIEW_RETENTION)
            })
        {
            return Ok(None);
        }
        let reviewed: Value = serde_json::from_reader(std::fs::File::open(&path)?)?;
        if Self::token(&reviewed)? != token {
            return Ok(None);
        }
        let mut finished = Vec::new();
        let previous = reviewed["members"]
            .as_array()
            .ok_or_else(|| anyhow::anyhow!("invalid account review"))?;
        let now = current["members"].as_array_mut().expect("plan members");
        for (now, old) in now.iter_mut().zip(previous) {
            if now["sessionId"] == old["sessionId"]
                && now["state"] == "idle"
                && old["state"] == "running"
                && now["turnId"].is_null()
                && old["turnId"].is_string()
            {
                finished.push(
                    now["sessionId"]
                        .as_str()
                        .expect("plan session id")
                        .to_owned(),
                );
                for key in ["state", "turnId", "actions"] {
                    now[key] = old[key].clone();
                }
            }
        }
        // A delegation ending or progressing only narrows the reviewed impact.
        // A new delegation or a different disposition still requires a new review.
        let reviewed_asks = reviewed["delegations"]
            .as_array()
            .ok_or_else(|| anyhow::anyhow!("invalid account review"))?;
        for ask in current["delegations"].as_array().expect("plan delegations") {
            if !reviewed_asks.iter().any(|old| {
                let mut comparable = ask.clone();
                comparable["execution"] = old["execution"].clone();
                comparable == *old
            }) {
                return Ok(None);
            }
        }
        current["delegations"] = reviewed["delegations"].clone();
        Ok((current == reviewed).then_some(finished))
    }

    fn ready(&self) -> bool {
        self.members.iter().all(|member| member.blocker.is_none())
    }
}

fn preview(profile_id: &str, context: ManagementRequestContext) -> anyhow::Result<Plan> {
    let account = crate::profiles::store::account_by_id(profile_id)?.ok_or(MissingAccount)?;
    let sessions = store::shared_cutex_session_store()?;
    let registry = (context.load_registry)()?;
    let provider = crate::agent_management::AgentManagementProvider::open_default()?;
    let authority = provider.store().directory_snapshot_shared()?;
    let scope = DeleteReferenceScope::new(&account);
    let mut members = Vec::new();
    for reference in scope.references(&sessions) {
        let id = &reference.cutex_session_id;
        let record = sessions
            .sessions
            .get(id)
            .ok_or_else(|| anyhow::anyhow!("account reference changed"))?;
        let (state, turn_id) = member_state(record, context)?;
        let active_side_chats = if matches!(state, MemberState::Running | MemberState::Idle) {
            active_side_chats(id, context)?
        } else {
            Vec::new()
        };
        let blocker = if reference.identity_ambiguous {
            Some("profile_identity_ambiguous")
        } else if !crate::management::v2::session::is_durable_management_session(record) {
            Some("session_not_manageable")
        } else if state == MemberState::Archived {
            None
        } else if reference.configured
            && crate::agent_management::agent_archive_disposition(&authority, record).is_ok_and(
                |archive| {
                    archive.archive_kind == crate::agent_management::AgentArchiveKind::Permanent
                },
            )
        {
            Some("permanently_closed")
        } else if !active_side_chats.is_empty() {
            Some("side_chat_active")
        } else if reference.configured
            && crate::personal_assistants::lifecycle::protects_session_for_delete(id, record)?
        {
            Some("personal_assistant_lifecycle_managed")
        } else if crate::management::v2::workspace_migrations::blocks_runtime(record) {
            Some("workspace_migration_in_progress")
        } else if reference.configured
            && !provider
                .agent_archive_blockers(
                    &crate::role_revision::CutexSessionId::new(id.clone())
                        .map_err(|_| anyhow::anyhow!("invalid account member ID"))?,
                )?
                .is_empty()
        {
            Some("archive_requires_explicit_director_rotation")
        } else {
            match state {
                MemberState::Starting => Some("runtime_starting"),
                MemberState::Unverified => Some("runtime_idle_unconfirmed"),
                _ => None,
            }
        };
        let actions: &'static [&'static str] = if blocker.is_some() {
            &[]
        } else {
            match (state, reference.configured) {
                (MemberState::Running, true) => &["interruptTurn", "takeOffline", "archive"],
                (MemberState::Running, false) => &["interruptTurn", "takeOffline"],
                (MemberState::Idle, true) => &["takeOffline", "archive"],
                (MemberState::Idle, false) => &["takeOffline"],
                (MemberState::Offline, true) => &["archive"],
                _ => &[],
            }
        };
        members.push(Member {
            session_id: id.clone(),
            revision: record.durable_revision(),
            runtime_generation: record.runtime_generation,
            name: reference.display_name,
            visible: crate::management::v2::session::session_is_visible(&registry, record),
            configured: reference.configured,
            launched: reference.launched,
            state,
            actions,
            turn_id,
            active_side_chats,
            blocker,
        });
    }
    let delegations = delegation_impacts(&members)?;
    Ok(Plan {
        settings: settings(&account)?,
        profile_id: account.id.clone(),
        profile_name: account.name.clone(),
        members,
        delegations,
        project_grants: profile_scope::cleanup_references(profile_id)?,
        assistant_grants: assistant_grants(profile_id)?,
        reset_credit_schedule: crate::management::v2::reset_credit_schedule::cleanup_reference(
            profile_id,
        )?,
    })
}

#[derive(Debug)]
struct MissingAccount;

impl std::fmt::Display for MissingAccount {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("account does not exist")
    }
}

impl std::error::Error for MissingAccount {}

fn member_state(
    record: &crate::session::model::CutexSessionRecord,
    context: ManagementRequestContext,
) -> anyhow::Result<(MemberState, Option<String>)> {
    if record.is_retired() {
        return Ok((MemberState::Archived, None));
    }
    if record.pending_launch_id.is_some() || record.app_server_launch_claim_id.is_some() {
        return Ok((MemberState::Starting, None));
    }
    let observation = (context.load_runtime_status)(&record.cutex_session_id)?;
    if let Some(status) = observation
        .filter(|status| status.connected && status.runtime_generation == record.runtime_generation)
    {
        if let Some(turn) = status.active_turn_id {
            return Ok((MemberState::Running, Some(turn)));
        }
        if status
            .thread_status
            .as_ref()
            .is_some_and(|status| status["type"] == "idle")
        {
            return Ok((MemberState::Idle, None));
        }
        return Ok((MemberState::Unverified, None));
    }
    Ok((
        if record_has_runtime_claim(record) {
            MemberState::Unverified
        } else {
            MemberState::Offline
        },
        None,
    ))
}

fn active_side_chats(id: &str, context: ManagementRequestContext) -> anyhow::Result<Vec<String>> {
    let response = (context.side_chat)(id, "list", json!({}))
        .map_err(|error| anyhow::anyhow!(error.message))?;
    let mut chats: Vec<_> = response["chats"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|chat| {
            chat["status"] == "running"
                || chat["status"] == "opening"
                || chat["activeTurnId"].is_string()
                || chat["pendingRequests"]
                    .as_array()
                    .is_some_and(|requests| !requests.is_empty())
        })
        .filter_map(|chat| chat["id"].as_str().map(str::to_owned))
        .collect();
    chats.sort();
    Ok(chats)
}

fn delegation_impacts(members: &[Member]) -> anyhow::Result<Vec<Delegation>> {
    let affected: HashSet<_> = members
        .iter()
        .filter(|member| member.actions.contains(&"archive"))
        .map(|member| member.session_id.as_str())
        .collect();
    if affected.is_empty() {
        return Ok(Vec::new());
    }
    let state = AskStore::open_default()?.readonly_history_snapshot()?;
    let mut impacts = Vec::new();
    for ask in state
        .asks
        .values()
        .filter(|ask| !ask.execution.is_terminal())
    {
        let action = if affected.contains(ask.target_cutex_session_id.as_str()) {
            "settleTargetOnArchive"
        } else if ask
            .requester_session()
            .is_some_and(|id| affected.contains(id))
        {
            "requesterGoesOffline"
        } else {
            continue;
        };
        impacts.push(Delegation {
            ask_id: ask.ask_id.clone(),
            title: ask.title.clone(),
            target_session_id: ask.target_cutex_session_id.clone(),
            requester_session_id: ask.requester_session().map(str::to_owned),
            execution: ask.execution,
            action,
        });
    }
    impacts.sort_by(|a, b| a.ask_id.cmp(&b.ask_id));
    Ok(impacts)
}

fn assistant_grants(id: &str) -> anyhow::Result<Vec<AssistantGrant>> {
    let store = AssistantStore::open_default()?;
    let mut grants = Vec::new();
    let mut cursor = String::new();
    loop {
        let page = store.list(&cursor, 100)?;
        let Some(last) = page.last() else {
            return Ok(grants);
        };
        cursor = last.id.clone();
        grants.extend(
            page.into_iter()
                .filter(|row| {
                    row.profile_access
                        .as_ref()
                        .is_some_and(|policy| policy.contains(id))
                })
                .map(|row| AssistantGrant {
                    assistant_id: row.id,
                    name: row.config.name,
                    revision: row.revision,
                }),
        );
    }
}

fn settings(account: &StoredAccount) -> anyhow::Result<Settings> {
    let config = crate::config::store::load_codez_config_checked()?;
    let quick = crate::config::store::load_quick_state();
    let selection = crate::profiles::store::read_account_selection()?;
    let clears_active_account = selection.active_id.as_deref() == Some(&account.id);
    let mut paths: Vec<_> = quick
        .per_directory
        .iter()
        .filter(|(_, value)| *value == &account.name)
        .map(|(path, _)| path.clone())
        .collect();
    paths.sort();
    Ok(Settings {
        clear_default_profile: config.default_profile.as_deref() == Some(&account.name),
        clear_quick_chat_default: config.quick_chat_default_profile.as_deref()
            == Some(&account.name),
        remove_new_session_defaults: config.new_session_defaults.contains_key(&account.name),
        clear_last_quick_run_profile: quick.last_global_profile.as_deref() == Some(&account.name),
        clear_quick_run_directories: paths,
        clears_active_account,
        active_account_fallback_id: if clears_active_account {
            selection.ids.into_iter().find(|id| id != &account.id)
        } else {
            None
        },
    })
}

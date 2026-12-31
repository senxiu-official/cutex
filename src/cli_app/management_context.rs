use cutex::platform::lock_accounting::checked_operation;
use cutex::asks::store::MaintenancePauseProbe;
use anyhow::Context as _;
use cutex::management::v2::session_coordination::{OperationLane, OperationReservation};

use cutex::im::registry::ImRegistry;
use cutex::management::server::ManagementNativeForwardError;
use cutex::management::server::ManagementRequestContext;
use cutex::platform::process::process_is_running;
use cutex::session::service::coding_registration_from_cutex_session_record;
use cutex::session::model::CutexSessionRecord;
use cutex::session::store::load_cutex_session_store;

use cutex::session::lifecycle_gate::{MANAGEMENT_V2_SESSION_MUTATION_LOCK, RuntimeAdmission};
use cutex::store::sqlite_contention::runtime_phase;
use std::time::Instant;

/// Deletion requires whole-store exclusion, including unpublished adapter launches.
pub(super) fn lock_session_mutations() -> Result<
    OperationReservation<'static>,
    cutex::management::v2::user_input::UserInputExecutionError,
> {
    use cutex::session::lifecycle_gate::AdapterFence;
    cutex::session::lifecycle_gate::lock().map_err(|error| {
        if let Some(fence) = error.downcast_ref::<AdapterFence>() {
            let retryable = *fence == AdapterFence::Busy;
            let code = if retryable {
                cutex::asks::pause_admission::ADMISSION_BUSY_CODE
            } else {
                fence.code()
            };
            cutex::management::v2::user_input::UserInputExecutionError {
                stage: "route".into(),
                code: code.into(),
                message: error.to_string(),
                retryable,
                details: serde_json::json!({"reason": fence.code()}),
                outcome_unknown: false,
            }
        } else {
            session_mutation_invalid("management v2 session mutation lock poisoned")
        }
    })
}

pub(crate) fn load_management_v2_registry() -> anyhow::Result<ImRegistry> {
    Ok(ImRegistry::default())
}

pub(crate) fn management_request_context() -> ManagementRequestContext {
    cutex::management::v2::owner_ingress::install_turn_hint(|session| {
        super::claude_runtime::turn_running_hint(session)
            .or_else(|| super::app_server_runtime::turn_running_hint(session))
    });
    // r274 cutex/input/interruptSend: the runtime half.
    cutex::management::v2::input_interrupt_send::install(super::app_server_user_input::interrupt_send_v2);
    cutex::management::v2::input_interrupt_send::install_many(super::app_server_user_input::interrupt_send_many_v2);
    cutex::management::v2::input_ledger_settle::install_deadline_forward(forward_deadline_recheck);
    ManagementRequestContext {
        explicit_launch_action,
        adopt_saved_native,
        promote_quick_chat,
        review_agent_archive,
        execute_agent_archive,
        settle_project_helper_archive,
        plan_pa_project_director,
        prepare_pa_project_director: super::agent_management::prepare_pa_project_director,
        execute_pa_self_effect: super::pa_self::execute,
        settle_pa_self_action: super::pa_self::settle,
        owner_archive_action: super::management_archive::api::owner,
        durable_agent_candidates,
        import_durable_agent,
        load_registry: load_management_v2_registry,
        load_runtime_status: load_app_server_runtime_status,
        forward_native_request: forward_management_native_request,
        respond_native_server_request: respond_management_native_server_request,
        handle_user_input: super::app_server_user_input::submit_v2,
        flush_user_input_queue: flush_management_user_input_queue,
        steer_user_input_queue: super::app_server_user_input::steer_queued_v2,
        interrupt_active_turn: super::app_server_user_input::interrupt_reviewed_turn_v2,
        load_bootstrap_state: load_management_bootstrap_state,
        load_latest_plan: super::session_history::latest_plan_for_management,
        // r290 P6
        load_board_plan: super::session_history::latest_plan_for_board,
        load_latest_token_usage: super::session_history::latest_token_usage_for_management,
        revert_session_history: super::session_history::revert_for_management,
        delete_session: delete_management_session,
        fork_session: fork_management_session,
        side_chat: super::side_chats::dispatch,
        open_offline_history: super::session_history::open_offline_history_endpoint,
        mutate_session: mutate_management_v2_session,
        online_session: online_management_v2_session,
        bind_project_authority: super::agent_management::bind_project_authority,
        import_legacy_director_ownership: super::agent_management::import_legacy_director_ownership,
        reconcile_agent_reservation: super::agent_management::reconcile_agent_reservation,
        abandon_agent_create: super::agent_management::abandon_agent_create,
        list_management_projects,
        read_management_project,
        update_management_project_presentation,
        execute_management_operator_action,
        execute_management_project_mutation,
        execute_personal_assistant_project_lifecycle,
        create_human_agent,
        create_human_session,
    }
}

/// Clear a launch claim whose creator and child are proven gone (a crashed
/// launch), or whose launch already failed readiness (its live child is
/// stopped first). A live launch keeps its claim and surfaces
/// `launch_in_progress`.
pub(super) fn auto_clear_dead_launch_claim(key: &str) -> anyhow::Result<()> {
    let result = clear_dead_launch_claim_once(key);
    // r271: a lane holder only tried the host fence. The lane-free sweep
    // clears a dead claim once the fence is free; the caller reports hostBusy.
    // audit3 P2-2 M2: a stop that already failed for this claim is reported
    // with its reason, and the sweep is queued again to retry it.
    if let Err(error) = &result {
        if cutex::asks::pause_admission::is_deferred(error)
            || cutex::agent_management::launch_stop_failed(error).is_some()
        {
            super::owner_admission::sweep_launch_claim(key);
        }
    }
    result
}

/// ReviewRuntime's launch-claim check (r271.1, 051 §2). A claim on the record
/// is checked now: under a request lane that only tries the fence, so a busy
/// host is hostBusy and the sweep follows. Dead start intents that never wrote
/// a record claim (`Prepared`) cannot make the review wrong (it refuses an
/// unresolved claim under its own locks), so the review answers and the
/// lane-free sweep abandons them afterwards (they would hold deliveries back).
pub(super) fn review_runtime_claim_check(key: &str) -> anyhow::Result<()> {
    let Some(record) = cutex::session::store::shared_session_row(key)? else { return Ok(()); };
    if record.app_server_launch_claim_id.is_some() {
        return auto_clear_dead_launch_claim(key);
    }
    let stale_intent =
        cutex::session::store::has_prepared_launch_at(
        & cutex::session::store::cutex_sessions_path()?, key,)?;
    if stale_intent {
        super::owner_admission::sweep_launch_claim(key);
    }
    Ok(())
}

/// Test seam (audit3 P2-2): a simulated launch owner probe and runtime stop
/// for this thread's launch-claim checks, so the entry → sweep → retry flow
/// runs without terminating anything.
#[cfg(test)]
pub(super) type TestWedgedLaunch = (
    Box<dyn FnMut(&cutex::session::model::CutexSessionRecord, Option<&cutex::agent_management::StockRuntimeReceipt>) -> anyhow::Result<bool>>,
    Box<dyn FnMut(&cutex::session::model::CutexSessionRecord) -> anyhow::Result<()>>,
);

#[cfg(test)]
thread_local! {
    pub(super) static TEST_WEDGED_LAUNCH: std::cell::RefCell<Option<TestWedgedLaunch>> = const { std::cell::RefCell::new(None) };
}

/// One check, blocking on the fence only when this thread holds no lane.
pub(super) fn clear_dead_launch_claim_once(key: &str) -> anyhow::Result<()> {
    let id = cutex::role_revision::CutexSessionId::new(key.to_string())
        .map_err(|_| anyhow::anyhow!("invalid durable Agent ID"))?;
    #[cfg(test)]
    {
        if let Some((mut alive, mut stop)) = TEST_WEDGED_LAUNCH.with(|hooks| hooks.borrow_mut().take()) {
        let result = management_agent_provider()?.clear_dead_launch_claim(
            &cutex::session::store::cutex_sessions_path()?,
            &id,
            &mut *alive,
            &mut *stop,
        );
        TEST_WEDGED_LAUNCH.with(|hooks| *hooks.borrow_mut() = Some((alive, stop)));
        return result.map(|_| ());
        }
    }
    // Held from the proof that a Spawned launch's creator exited until its
    // orphaned runtime is stopped and the claim released.
    let mut creator_lease: Option<std::fs::File> = None;
    let cleared = management_agent_provider()?.clear_dead_launch_claim_with_creator(
        &cutex::session::store::cutex_sessions_path()?,
        &id,
        &mut super::stock_lifecycle::launch_claim_owner_alive,
        &mut |record, receipt| {
            let Some(lease) = super::stock_lifecycle::published_creator_gone(receipt)? else {
                return Ok(false);
            };
            eprintln!(
                "launch claim {}: no live creator holds Spawned action {}; stopping its orphaned runtime (PID {:?})",
                record.cutex_session_id,
                receipt.action_id.as_str(),
                receipt.binding.as_ref().map(|binding| binding.pid),
            );
            creator_lease = Some(lease);
            Ok(true)
        },
        // A child whose launch already failed readiness is abandoned: stop
        // that exact occurrence (PID + start time verified) before clearing.
        &mut |record| {
            let outcome = super::native_stop::stop_and_commit(record, true)?;
            anyhow::ensure!(outcome.stopped, "runtime stop incomplete: {}", outcome.detail);
            Ok(())
        },
    )?;
    // The claim is released (or kept): a later creator may take the lease.
    drop(creator_lease);
    if cleared {
        eprintln!("cleared abandoned launch claim for {key}");
    }
    Ok(())
}

fn has_runtime_claim(record: &cutex::session::model::CutexSessionRecord) -> bool {
    cutex::session::archive::record_has_runtime_claim(record) || record.pending_launch_id.is_some()
}

fn runtime_claim_fields(record: &cutex::session::model::CutexSessionRecord) -> String {
    let mut fields = Vec::new();
    if let Some(claim) = &record.app_server_launch_claim_id {
        fields.push(format!("launch claim {claim}"));
    }
    if let Some(binding) = &record.app_server_runtime {
        fields.push(format!("app-server binding (pid {})", binding.pid));
    }
    if let Some(pid) = record.runtime_pid {
        fields.push(format!("runtime pid {pid}"));
    }
    if let Some(pid) = record.alden_pid {
        fields.push(format!("alden pid {pid}"));
    }
    if let Some(agent) = &record.current_runtime_agent_id {
        fields.push(format!("runtime agent {agent}"));
    }
    if let Some(launch) = &record.pending_launch_id {
        fields.push(format!("pending launch {launch}"));
    }
    fields.join(", ")
}

/// Clear the runtime claim an offline explicit-launch agent still carries
/// from a runtime that exited (or a launch that crashed): the reconciliation
/// `cutex/runtime/online` does before a start, without starting anything.
/// Only proven absence clears: a live launch owner, a running (possibly
/// reused) PID or an unverifiable binding keeps the claim and is reported.
/// Nothing is stopped or killed here. Returns what was cleared.
fn reconcile_exited_explicit_runtime(key: &str) -> anyhow::Result<String> {
    let lane = cutex::management::v2::user_input::session_input_lock(key)?;
    let _operation = lane.reserve()?;
    let _guard = MANAGEMENT_V2_SESSION_MUTATION_LOCK
        .get_or_init(OperationLane::new)
        .lock()
        .map_err(|_| anyhow::anyhow!("management v2 session mutation lock poisoned"))?;
    let load = || -> anyhow::Result<cutex::session::model::CutexSessionRecord> {
        cutex::session::store::with_cutex_session_store(|store| store.sessions.get(key).cloned())?
            .ok_or_else(|| anyhow::anyhow!("agent disappeared"))
    };
    let record = load()?;
    anyhow::ensure!(record.explicit_launch.is_some(), "not an explicit-launch agent");
    anyhow::ensure!(!cutex::agent_management::agent_execution_blocked(&record), "restore the archived Agent first");
    anyhow::ensure!(
        cutex::runtime::lifecycle::cutex_session_host_is_local(
            &record.host_id,
            &cutex::platform::host::current_host_name()
        ),
        "manage this runtime on its owning host"
    );
    if !has_runtime_claim(&record) {
        return Ok("no runtime claim".into());
    }
    let mut cleared = Vec::new();
    if record.app_server_launch_claim_id.is_some() {
        // Refuses (launch_in_progress) while the launch owner is alive.
        auto_clear_dead_launch_claim(key)?;
        if load()?.app_server_launch_claim_id.is_none() {
            cleared.push("abandoned launch claim".to_string());
        }
    }
    let record = load()?;
    if let Some(binding) = &record.app_server_runtime {
        anyhow::ensure!(
            super::stock_lifecycle::stock_runtime_has_exited(&record, binding)?,
            "runtime process {} is still running; take the agent offline or stop it first",
            binding.pid
        );
        let stopped = super::native_stop::stop_and_commit(&record, false)?;
        anyhow::ensure!(stopped.stopped, "exited runtime cleanup incomplete: {}", stopped.detail);
        cleared.push(format!("exited runtime (pid {})", binding.pid));
    }
    let record = load()?;
    if record.app_server_runtime.is_none()
        && record.app_server_launch_claim_id.is_none()
        && record.pending_launch_id.is_none()
        && cutex::session::archive::record_has_runtime_claim(&record)
    {
        // Leftover ids without a binding (older runtimes): a PID that is
        // running cannot be told apart from a reused one, so it stays.
        if let Some(pid) = record.runtime_pid.into_iter().chain(record.alden_pid).find(|pid| process_is_running(*pid)) {
            anyhow::bail!(
                "recorded runtime pid {pid} is running (possibly a reused PID); the claim was left in place"
            );
        }
        let fields = runtime_claim_fields(&record);
        cutex::agent_management::commit_stock_runtime_stop(
            &cutex::session::store::cutex_sessions_path()?,
            &record,
        )?;
        cleared.push(format!("leftover runtime ids ({fields})"));
    }
    let record = load()?;
    anyhow::ensure!(
        !has_runtime_claim(&record),
        "runtime claim remains: {}",
        runtime_claim_fields(&record)
    );
    Ok(format!("cleared {}", cleared.join("; ")))
}

fn explicit_launch_action(
    principal: &cutex::management::control_plane::HumanManagementPrincipal,
    request: &cutex::agent_management::ExplicitLaunchRequest,
) -> Result<serde_json::Value, cutex::agent_management::AgentManagementError> {
    explicit_launch_operation(principal, request).map_err(|e| {
        if let Some(id) = cutex::agent_management::creator_paths::changed_session_id(&e) {
            return cutex::agent_management::AgentManagementError::CreatorPathsChanged(id.to_string());
        }
        if e.is::<cutex::app_server::startup::NativeStartupCapacity>() {
            return cutex::agent_management::AgentManagementError::RuntimeStartBusy(format!("{e:#}"));
        }
        if let Some(cutex::agent_management::AgentManagementError::HostBusy(message)) =
            e.downcast_ref::<cutex::agent_management::AgentManagementError>()
        {
            // Fence-first entry: the subject's lane stayed busy for the budget.
            return cutex::agent_management::AgentManagementError::HostBusy(message.clone());
        }
        if cutex::asks::pause_admission::is_deferred(&e) {
            // Before any runtime IO; never a start over an uncleared claim.
            return cutex::agent_management::AgentManagementError::HostBusy(format!("{e:#}"));
        }
        cutex::agent_management::AgentManagementError::OwnerActionRequired(format!("{e:#}"))
    })
}

/// The session owner-online request projects typed refusals to its own wire error.
fn explicit_launch_operation(
    principal: &cutex::management::control_plane::HumanManagementPrincipal,
    request: &cutex::agent_management::ExplicitLaunchRequest,
) -> anyhow::Result<serde_json::Value> {
    // Direct explicit-launch routes do not pass through cutex/requests.
    // Coordinate an existing subject before journal/store/native operations.
    use cutex::agent_management::ExplicitLaunchRequest as Launch;
    #[cfg(target_os = "linux")]
    let maintenance_subject = {
        let action = match request {
            Launch::MaintenanceStart { action_id } => Some(action_id),
            Launch::MaintenanceRecoveryStart { request } => Some(&request.action_id),
            _ => None,
        };
        match action {
            None => None,
            Some(action) => load_cutex_session_store()
                .map_err(|_| cutex::agent_management::AgentManagementError::PersistenceUnavailable)?
                .explicit_launch_receipts.get(action.as_str())
                .and_then(|receipt| match receipt {
                    cutex::agent_management::ExplicitLaunchActionReceipt::Maintenance(receipt) =>
                        Some(receipt.review.subject.cutex_session_id.as_str().to_string()),
                    _ => None,
                }),
        }
    };
    // r271.1 lock order (051 §2): no session lane is held while an entry
    // waits for the host fence. Changing entries go fence-first: the provider
    // takes the execution mutex and the fence holding nothing, then only tries
    // the subject's lane (`cutex::agent_management::with_fence_first`).
    // Reviews and lookups only read and hold no lane; ReconcileExitedRuntime
    // takes its own lane and only tries the fence.
    let fence_first_subject = match request {
        Launch::RecoverRuntime { cutex_session_id, .. }
        | Launch::RevertRuntimePackageUpgrade { cutex_session_id, .. } => Some(Some(cutex_session_id.as_str())),
        Launch::Run { review, .. } => Some(Some(review.subject.cutex_session_id.as_str())),
        Launch::Activate { review, .. } => Some(Some(review.subject.cutex_session_id.as_str())),
        Launch::ApplyRuntimePackageUpgrade { review, .. } => Some(Some(review.subject.cutex_session_id.as_str())),
        #[cfg(target_os = "linux")]
        Launch::MaintenanceApply { review } => Some(Some(review.subject.cutex_session_id.as_str())),
        #[cfg(target_os = "linux")]
        Launch::MaintenanceStart { .. } | Launch::MaintenanceRecoveryStart { .. } => Some(maintenance_subject.as_deref()),
        _ => None, // Reviews, lookups, ReconcileExitedRuntime, new identities.
    };
    let operation = || -> anyhow::Result<_> {
        if let cutex::agent_management::ExplicitLaunchRequest::RuntimeStatus { action_id } = request
        {
            return Ok(serde_json::to_value(
                management_agent_provider()?.runtime_action_status(
                    &cutex::session::store::cutex_sessions_path()?,
                    action_id,
                )?,
            )?);
        }
        if let cutex::agent_management::ExplicitLaunchRequest::RecoverRuntime {
            cutex_session_id,
            action_id,
        } = request
        {
            let mut runtime = super::stock_lifecycle::StockExecutor::default();
            return Ok(serde_json::to_value(
                management_agent_provider()?.recover_failed_runtime(
                    principal,
                    &cutex::session::store::cutex_sessions_path()?,
                    cutex_session_id,
                    action_id,
                    &mut runtime,
                )?,
            )?);
        }
        if let cutex::agent_management::ExplicitLaunchRequest::ReconcileExitedRuntime {
            cutex_session_id,
        } = request
        {
            return Ok(serde_json::json!({
                "detail": reconcile_exited_explicit_runtime(cutex_session_id.as_str())?,
            }));
        }
        if let cutex::agent_management::ExplicitLaunchRequest::ReviewRuntime {
            cutex_session_id,
            ..
        } = request
        {
            review_runtime_claim_check(cutex_session_id.as_str())?;
        }
        #[cfg(target_os = "linux")]
        if let cutex::agent_management::ExplicitLaunchRequest::MaintenanceStart { action_id } =
            request
        {
            let mut runtime = super::stock_lifecycle::StockExecutor::default();
            return Ok(serde_json::to_value(
                management_agent_provider()?.start_maintenance(
                    principal,
                    &cutex::session::store::cutex_sessions_path()?,
                    action_id,
                    &mut runtime,
                )?,
            )?);
        }
        #[cfg(target_os = "linux")]
        if let cutex::agent_management::ExplicitLaunchRequest::MaintenanceRecoveryStart {
            request,
        } = request
        {
            let mut runtime = super::stock_lifecycle::StockExecutor::default();
            return Ok(serde_json::to_value(
                management_agent_provider()?.recover_start_maintenance(
                    principal,
                    &cutex::session::store::cutex_sessions_path()?,
                    request,
                    &mut runtime,
                )?,
            )?);
        }
        if let cutex::agent_management::ExplicitLaunchRequest::Run { action_id, review } = request {
            let mut runtime = super::stock_lifecycle::StockExecutor::default();
            return Ok(serde_json::to_value(
                management_agent_provider()?.execute_stock_runtime(
                    principal,
                    &cutex::session::store::cutex_sessions_path()?,
                    action_id,
                    review,
                    &mut runtime,
                )?,
            )?);
        }
        management_agent_provider()?.explicit_launch_action(
            principal,
            &cutex::session::store::cutex_sessions_path()?,
            request,
        )
    };
    match fence_first_subject {
        // The owner online route already opted in (with its mutation lane).
        Some(subject) if !cutex::agent_management::fence_first_active() =>
            cutex::agent_management::with_fence_first(subject, None, operation),
        _ => operation(),
    }
}

fn fork_management_session(
    principal: &cutex::management::control_plane::HumanManagementPrincipal,
    id: &str,
    request: &cutex::management::v2::session_fork::SessionForkRequest,
) -> Result<serde_json::Value, cutex::management::v2::user_input::UserInputExecutionError> {
    // DSH sources fork through `dsh_structure::fork` (inside fork_for_management).
    use cutex::management::v2::storage_directories as directories;
    let temp = directories::selected_temp_root().map_err(|error| directory_creation_error(error, "fork_failed"))?;
    let fork = || directories::with_temp_root(temp, || super::session_fork::fork_for_management(principal, id, request));
    if request.worktree.is_some() {
        let action = cutex::management::v2::managed_worktrees::creation_action(id, &request.request_id);
        cutex::session::creation_identity::with_action(&action, fork)
    } else {
        fork()
    }
}

fn delete_management_session(
    id: &str,
    request: &cutex::management::v2::session_delete::SessionDeleteRequest,
) -> Result<serde_json::Value, cutex::management::v2::user_input::UserInputExecutionError> {
    // DSH agents are deleted like Claude ones: their private state directory
    // moves into the recovery directory (`dsh_structure::move_state`).
    super::session_delete::delete_for_management(id, request)
}

fn adopt_saved_native(
    principal: &cutex::management::control_plane::HumanManagementPrincipal,
    request: &cutex::agent_management::HumanAdoptRequest,
) -> Result<cutex::agent_management::HumanAdoptResult, cutex::agent_management::AgentManagementError>
{
    adopt_native(principal, request, false, None, None, None, None)
}

/// Adoption of a thread this process just created with
/// `light_new::create_native`, which already read the persisted empty thread
/// (identity, cwd, paginated history) back from the same native home. The
/// source re-read would spawn a second native only to repeat that check.
pub(super) fn adopt_created_native(
    principal: &cutex::management::control_plane::HumanManagementPrincipal,
    request: &cutex::agent_management::HumanAdoptRequest,
) -> Result<cutex::agent_management::HumanAdoptResult, cutex::agent_management::AgentManagementError>
{
    adopt_native(principal, request, true, None, None, None, Some(&cutex::session::model::SessionCreatedBy::Owner))
}

fn adopt_created_native_as(
    principal: &cutex::management::control_plane::HumanManagementPrincipal,
    request: &cutex::agent_management::HumanAdoptRequest,
    creator: &cutex::session::model::SessionCreatedBy,
) -> Result<cutex::agent_management::HumanAdoptResult, cutex::agent_management::AgentManagementError> {
    adopt_native(principal, request, true, None, None, None, Some(creator))
}

/// Adoption of a thread this process just forked (and read back) on the
/// source session's own native home `history_home`, which is not the
/// selected deployment's home when the source has its own runtime home.
/// `source_profile` (the source session's profile) keeps the fork on that
/// profile when the request carries no creation defaults.
pub(super) fn adopt_forked_native(
    principal: &cutex::management::control_plane::HumanManagementPrincipal,
    request: &cutex::agent_management::HumanAdoptRequest,
    history_home: &std::path::Path,
    source_profile: Option<&str>,
    fork_source: &CutexSessionRecord,
) -> Result<cutex::agent_management::HumanAdoptResult, cutex::agent_management::AgentManagementError>
{
    if fork_source.dsh_session.is_some() {
        return Err(cutex::agent_management::AgentManagementError::InvalidRequest("unsupported_dsh_fork"));
    }
    adopt_native(principal, request, true, Some(history_home), source_profile, Some(fork_source), Some(&cutex::session::model::SessionCreatedBy::Owner))
}

fn adopt_native(
    principal: &cutex::management::control_plane::HumanManagementPrincipal,
    request: &cutex::agent_management::HumanAdoptRequest,
    source_verified: bool,
    history_home: Option<&std::path::Path>,
    source_profile: Option<&str>,
    fork_source: Option<&CutexSessionRecord>,
    created_by: Option<&cutex::session::model::SessionCreatedBy>,
) -> Result<cutex::agent_management::HumanAdoptResult, cutex::agent_management::AgentManagementError>
{
    let _runtime_reference = cutex::runtime::reference_guard::acquire_shared().map_err(|_| cutex::agent_management::AgentManagementError::PersistenceUnavailable)?;
    let operation = || -> anyhow::Result<_> {
        let mut timing = super::light_new::CreateTiming::new("adopt_saved_native");
        let path = cutex::session::store::cutex_sessions_path()?;
        let store = cutex::session::store::load_cutex_session_store()?;
        let fresh = !store.human_adoption_receipts.contains_key(request.action_id.as_str());
        use cutex::management::v2::storage_directories;
        let temp = if !source_verified && fresh && request.owner_created_native {
            storage_directories::selected_temp_root()?
        } else {
            storage_directories::creation_temp_root()
        };
        if !source_verified && fresh {
            use cutex::catalog::CatalogEndpoint;
            let launch = super::session_native_workflow::NativeLaunch {
                cwd: request.cwd.clone().into(),
                native_home: cutex::launch::local_deployment::LocalDeployment::source_home()?,
                profile: None,
                model: None,
            };
            let mut endpoint = launch.endpoint()?;
            let native = endpoint.request(
                "thread/read",
                serde_json::json!({"threadId":request.native_id,"includeTurns":false}),
            )?;
            anyhow::ensure!(
                native
                    .pointer("/thread/id")
                    .and_then(serde_json::Value::as_str)
                    == Some(request.native_id.as_str())
                    && native
                        .pointer("/thread/cwd")
                        .and_then(serde_json::Value::as_str)
                        .and_then(|cwd| std::path::Path::new(cwd).canonicalize().ok())
                        == Some(std::path::Path::new(&request.cwd).canonicalize()?),
                "native source/cwd changed; review again"
            );
        }
        timing.phase("verify thread/read");
        let creator = created_by.cloned().or_else(|| request.owner_created_native.then_some(cutex::session::model::SessionCreatedBy::Owner));
        let provider = management_agent_provider()?;
        let result = storage_directories::with_temp_root(temp, || provider.adopt_saved_native_with_creation(
            principal,
            &path,
            request,
            &cutex::platform::host::current_host_name(),
            history_home,
            source_profile,
            fork_source,
            creator.as_ref(),
        ));
        timing.phase("provider adopt");
        result
    };
    operation().map_err(|error| {
        if let Some(name) = error.downcast_ref::<cutex::agent_names::NameError>() {
            return cutex::agent_management::AgentManagementError::Conflict(name.code);
        }
        cutex::agent_management::AgentManagementError::OwnerActionRequired(format!("{error:#}"))
    })
}

fn review_agent_archive(
    principal: &cutex::management::control_plane::HumanManagementPrincipal,
    request: &cutex::agent_management::AgentArchiveReviewRequest,
) -> Result<
    cutex::agent_management::AgentArchiveReview,
    cutex::agent_management::AgentManagementError,
> {
    let path = cutex::session::store::cutex_sessions_path()
        .map_err(|_| cutex::agent_management::AgentManagementError::PersistenceUnavailable)?;
    management_agent_provider()?.review_agent_archive(
        principal,
        &path,
        &request.cutex_session_id,
        request.operation,
    )
}

/// Wire this handler only to an owner/root-authenticated route. The principal
/// must be supplied by the server, never deserialized from params.
pub(super) fn permanently_retire_agent(
    principal: &cutex::management::control_plane::HumanManagementPrincipal,
    request: &cutex::agent_management::PermanentAgentRetirementRequest,
) -> Result<cutex::agent_management::AgentArchiveReceipt, cutex::agent_management::AgentManagementError> {
    let lane = cutex::management::v2::user_input::session_input_lock(request.cutex_session_id.as_str())
        .map_err(|_| cutex::agent_management::AgentManagementError::PersistenceUnavailable)?;
    let _operation = lane.reserve().map_err(|_| cutex::agent_management::AgentManagementError::PersistenceUnavailable)?;
    let path = cutex::session::store::cutex_sessions_path()
        .map_err(|_| cutex::agent_management::AgentManagementError::PersistenceUnavailable)?;
    let receipt = management_agent_provider()?.permanently_retire_agent(
        principal, &path, request, &mut super::management_archive::StoppingArchiveRuntime,
    )?;
    drop(_operation);
    if receipt.stage == cutex::agent_management::AgentArchiveStage::Committed {
        let id = request.cutex_session_id.as_str();
        if let Err(error) = cutex::config::owner_notify::forget_deleted_agent(id) {
            eprintln!("permanent retirement: notification settings cleanup queued for {id}: {error:#}");
            super::owner_admission::sweep_retired_notification_settings(id);
        }
    }
    Ok(receipt)
}

/// Agent Bus-authenticated managed Archive/Restore route. No owner principal
/// is manufactured and the provider checks the caller's current project role.
pub(super) fn execute_managed_agent_archive(
    invocation: &cutex::agent_management::AgentManagementInvocation,
    request: &cutex::agent_management::ManagedAgentArchiveRequest,
) -> Result<cutex::agent_management::AgentArchiveReceipt, cutex::agent_management::AgentManagementError> {
    cutex::personal_assistants::boundaries::individual_session(request.cutex_session_id.as_str())
        .map_err(|_|cutex::agent_management::AgentManagementError::Conflict("personal_assistant_lifecycle_managed"))?;
    let path = cutex::session::store::cutex_sessions_path()
        .map_err(|_| cutex::agent_management::AgentManagementError::PersistenceUnavailable)?;
    let provider = management_agent_provider()?;
    // r271 (051 §2): host fence first, then only try the session lane.
    cutex::agent_management::with_archive_fence_first(None, || provider.execute_managed_archive(
        invocation, request, &path, &mut super::management_archive::StoppingArchiveRuntime,
    ))
}

fn settle_project_helper_archive(
    principal: &cutex::management::control_plane::HumanManagementPrincipal,
    action: &cutex::agent_management::AgentActionId,
) -> Result<cutex::agent_management::AgentArchiveReceipt, cutex::agent_management::AgentManagementError> {
    management_agent_provider()?.settle_project_helper_archive_as_owner(
        principal, action, &mut super::management_archive::StoppingArchiveRuntime,
    ).map_err(|error| match error.downcast::<cutex::agent_management::AgentManagementError>() {
        Ok(error) => error,
        Err(error) => cutex::agent_management::AgentManagementError::External(format!("{error:#}")),
    })
}

fn execute_agent_archive(
    principal: &cutex::management::control_plane::HumanManagementPrincipal,
    request: &cutex::agent_management::AgentArchiveRequest,
) -> Result<
    cutex::agent_management::AgentArchiveReceipt,
    cutex::agent_management::AgentManagementError,
> {
    let path = cutex::session::store::cutex_sessions_path()
        .map_err(|_| cutex::agent_management::AgentManagementError::PersistenceUnavailable)?;
    let provider = management_agent_provider()?;
    if request.review.operation == cutex::agent_management::AgentArchiveOperation::Archive {
        // Only the target session is reserved during the exact runtime stop.
        let lane = cutex::management::v2::user_input::session_input_lock(request.review.cutex_session_id.as_str())
            .map_err(|_| cutex::agent_management::AgentManagementError::PersistenceUnavailable)?;
        let _operation = lane.reserve()
            .map_err(|_| cutex::agent_management::AgentManagementError::PersistenceUnavailable)?;
        let blockers = provider.agent_archive_blockers(&request.review.cutex_session_id)?;
        if !blockers.director_projects.is_empty() {
            return Err(cutex::agent_management::AgentManagementError::Conflict(
                "archive_requires_explicit_director_rotation",
            ));
        }
        stop_runtime_before_archive(request.review.cutex_session_id.as_str()).map_err(|error| {
            // r271: the launch claim check met a busy host fence (typed hostBusy).
            if error.code == cutex::asks::pause_admission::ADMISSION_BUSY_CODE {
                cutex::agent_management::AgentManagementError::HostBusy(error.message)
            } else {
                cutex::agent_management::AgentManagementError::OwnerActionRequired(error.message)
            }
        })?;
    }
    // The archive takes the host fence first and only tries the target lane.
    cutex::agent_management::with_archive_fence_first(None, || provider.execute_agent_archive(
        principal,
        &path,
        request,
        &mut super::management_archive::OfflineArchiveRuntime,
    ))
}

fn durable_agent_candidates(
    principal: &cutex::management::control_plane::HumanManagementPrincipal,
) -> Result<
    Vec<cutex::agent_management::DurableAgentCandidate>,
    cutex::agent_management::AgentManagementError,
> {
    let path = cutex::session::store::cutex_sessions_path()
        .map_err(|_| cutex::agent_management::AgentManagementError::PersistenceUnavailable)?;
    let mut candidates = management_agent_provider()?.durable_agent_candidates(principal, &path)?;
    let observer = ManagementProjectRuntimeObserver::load()?;
    for candidate in &mut candidates {
        let Some(id) = candidate.cutex_session_id.as_ref() else {
            continue;
        };
        candidate.online = observer
            .sessions
            .sessions
            .get(id.as_str())
            .is_some_and(|record| {
                record.cutex_session_id == id.as_str()
                    && observer.live_agents.iter().any(|agent| {
                        agent.cutex_session_id.as_deref() == Some(id.as_str())
                            && record.current_runtime_agent_id.as_deref() == Some(agent.id.as_str())
                            && process_is_running(agent.pid)
                    })
            });
    }
    Ok(candidates)
}

fn promote_quick_chat(
    principal: &cutex::management::control_plane::HumanManagementPrincipal,
    session: &str, request: &cutex::agent_management::QuickChatPromoteRequest,
) -> anyhow::Result<cutex::agent_management::QuickChatPromoteResult> {
    let path = cutex::session::store::cutex_sessions_path()?;
    management_agent_provider()?.promote_quick_chat(principal, &path, session, request)
}

fn import_durable_agent(
    principal: &cutex::management::control_plane::HumanManagementPrincipal,
    request: &cutex::agent_management::DurableImportRequest,
) -> Result<
    cutex::agent_management::DurableImportReceipt,
    cutex::agent_management::AgentManagementError,
> {
    let path = cutex::session::store::cutex_sessions_path()
        .map_err(|_| cutex::agent_management::AgentManagementError::PersistenceUnavailable)?;
    management_agent_provider()?.import_durable_agent(principal, &path, request)
}

fn human_agent_error(
    code: &str,
    message: impl Into<String>,
    details: serde_json::Value,
) -> cutex::management::v2::user_input::UserInputExecutionError {
    cutex::management::v2::user_input::UserInputExecutionError {
        stage: "human_agent".to_string(),
        code: code.to_string(),
        message: message.into(),
        retryable: false,
        details,
        outcome_unknown: false,
    }
}

fn directory_creation_error(
    error: anyhow::Error,
    fallback: &str,
) -> cutex::management::v2::user_input::UserInputExecutionError {
    let Some(directory) = error.downcast_ref::<cutex::management::v2::storage_directories::DirectoryError>() else {
        return human_agent_error(fallback, format!("{error:#}"), serde_json::json!({}));
    };
    let mut response = human_agent_error(directory.code, directory.to_string(), directory.details());
    response.retryable = matches!(directory.code, "directory_unavailable" | "directory_settings_unavailable");
    response
}

fn create_profile_error(error: anyhow::Error) -> cutex::management::v2::user_input::UserInputExecutionError {
    if error.is::<cutex::profiles::ProfileModelUnset>() {
        return human_agent_validation("profile_model_unset", format!("{error:#}"));
    }
    if let Some(refused) = error.downcast_ref::<cutex::management::v2::feature_profiles::AgentRefusal>() {
        let mut error = refused.user_input_error();
        error.stage = "validation".into();
        return error;
    }
    if let Some(refused) = error.downcast_ref::<cutex::launch::stock::UnsupportedStockProfile>() {
        let mut response = human_agent_validation("unsupported_stock_profile", refused.to_string());
        response.details = serde_json::json!({ "profile": refused.profile, "fields": refused.fields });
        return response;
    }
    if let Some(refused) = error.downcast_ref::<cutex::profiles::pinned_selection::Unavailable>() {
        let mut response = human_agent_validation("unsupported_profile", refused.to_string());
        response.details = refused.details();
        return response;
    }
    let mut response = launch_path_error(&error)
        .unwrap_or_else(|| human_agent_validation("unsupported_profile", format!("{error:#}")));
    response.stage = "validation".into();
    response
}

fn launch_path_error(error: &anyhow::Error) -> Option<cutex::management::v2::user_input::UserInputExecutionError> {
    use std::io::ErrorKind::NotFound;

    let location = error.downcast_ref::<cutex::launch::LaunchPath>()?;
    let missing = error.downcast_ref::<std::io::Error>().is_some_and(|io| io.kind() == NotFound);
    #[cfg(windows)]
    let (missing, credential_acl) = {
        use cutex::platform::private_fs::PrivateFsError;
        let private_error = error.downcast_ref::<PrivateFsError>();
        (missing || matches!(private_error, Some(PrivateFsError::Io(io)) if io.kind() == NotFound),
            matches!(private_error, Some(PrivateFsError::DaclNotPrivate | PrivateFsError::OwnerMismatch)))
    };
    #[cfg(not(windows))]
    let credential_acl = false;
    let (code, message, recovery) = if missing {
        ("launch_file_missing", format!("Required launch file or directory is missing: {error:#}"), None)
    } else if credential_acl
        && matches!(location.source, "selected_profile_credential" | "selected_profile_credential_directory")
    {
        ("profile_credential_acl", format!("Restore private access for the daemon account on the reported path, or reconnect the Profile to recreate its credentials. {error:#}"), Some("repairPrivateAclOrReconnectProfile"))
    } else {
        return None;
    };
    let mut details = serde_json::json!({ "path": location.path.to_string_lossy(), "source": location.source });
    if let Some(recovery) = recovery {
        details["recovery"] = recovery.into();
    }
    Some(human_agent_error(code, message, details))
}

fn human_agent_validation(
    code: &str,
    message: impl Into<String>,
) -> cutex::management::v2::user_input::UserInputExecutionError {
    let mut error = human_agent_error(code, message, serde_json::json!({}));
    error.stage = "validation".to_string();
    error
}

fn saved_native_name_conflict(error: &anyhow::Error) -> Option<cutex::management::v2::user_input::UserInputExecutionError> {
    use cutex::agent_management::AgentManagementError;
    let saved = error.downcast_ref::<super::light_new::SavedNativeAdoption>()?;
    let AgentManagementError::Conflict(code @ ("agent_name_conflict" | "agent_name_taken" | "agent_name_reserved")) =
        error.downcast_ref::<AgentManagementError>()? else { return None; };
    Some(human_agent_error(
        code,
        "The requested name is unavailable. Choose a different name and adopt the saved native thread.",
        serde_json::json!({ "nativeThreadId": saved.0.native_id, "recovery": "adoptSavedNative", "adoptRequest": saved.0 }),
    ))
}

fn created_agent_start_failed(
    id: &str,
    error: cutex::management::v2::user_input::UserInputExecutionError,
) -> cutex::management::v2::user_input::UserInputExecutionError {
    human_agent_error(
        "agent_setup_incomplete",
        format!("agent {id} was created but start failed: {}", error.message),
        serde_json::json!({
            "cutexSessionId": id, "step": "start", "startRetryable": !error.outcome_unknown,
            "startError": {"code": error.code, "details": error.details, "outcomeUnknown": error.outcome_unknown},
        }),
    )
}

/// Launch settings of an owner-created Claude agent / quick chat: the
/// profile's Claude defaults (model, effort, write / exec rules), the
/// per-profile new-session model, then the request's model / effort. The
/// Resolve the Claude model, effort and the offered native mode.
fn claude_launch_defaults(
    account: &cutex::profiles::model::StoredAccount,
    config: &cutex::profiles::model::CodezConfig,
    launch: Option<&cutex::config::new_thread::LaunchOverrides>,
) -> Result<cutex::profiles::appearance::ClaudeDefaults, cutex::management::v2::user_input::UserInputExecutionError>
{
    if launch.is_some_and(|launch| launch.approvals_reviewer.is_some()
        || launch.network_access.is_some() || launch.writable_roots.is_some()) {
        return Err(human_agent_validation(
            "unsupported_launch_option",
            CLAUDE_CODEX_ONLY_LAUNCH_OPTIONS,
        ));
    }
    if let Some(mode) = launch.and_then(|launch| launch.claude_permission_mode.as_deref()) {
        if !cutex::runtime::claude::launch_permission_modes().iter().any(|offered| offered == mode) {
            return Err(human_agent_validation(
                "unsupported_launch_option",
                format!("the installed Claude runtime does not offer the permission mode `{mode}`; update the claude-runtime component"),
            ));
        }
    }
    let mut defaults = account.options.claude.clone();
    // The Claude runtime resolves inherited effort using the selected model.
    // This value carries only the session's explicit override.
    defaults.effort = None;
    if let Some(model) = config.new_session_defaults.get(&account.name).and_then(|d| d.model.clone()) {
        defaults.model = model;
    }
    if let Some(launch) = launch {
        if let Some(model) = &launch.model {
            defaults.model = model.clone();
        }
        if let Some(effort) = &launch.reasoning_effort {
            defaults.effort = cutex::profiles::appearance::ClaudeEffort::parse(effort)
                .map_err(|error| human_agent_validation("unsupported_launch_option", format!("{error:#}")))?;
        }
    }
    Ok(defaults)
}

fn claude_create_permissions(
    config: &cutex::profiles::model::CodezConfig,
    kind: cutex::config::new_thread::ThreadKind,
    launch: Option<&cutex::config::new_thread::LaunchOverrides>,
    offered_modes: &[String],
) -> Result<(cutex::runtime::claude::CreatePermissions, Option<&'static str>), cutex::management::v2::user_input::UserInputExecutionError> {
    let (mut sandbox, mut approval) = cutex::config::new_thread::resolve_runtime_permissions(
        &config.new_thread_defaults, kind, launch,
    ).map_err(|error| human_agent_validation("unsupported_launch_option", error.to_string()))?;
    let explicit_mode = launch.and_then(|options| options.claude_permission_mode.as_deref());
    let mut note = None;
    let mode = match explicit_mode {
        Some(mode) => {
            let (mode_sandbox, mode_approval) = match mode {
                "bypassPermissions" => ("danger-full-access", "never"),
                "default" | "plan" => ("read-only", "on-request"),
                _ => ("workspace-write", "on-request"),
            };
            if launch.is_some_and(|options| {
                options.sandbox.as_deref().is_some_and(|requested| requested != mode_sandbox)
                    || options.approval_policy.as_deref().is_some_and(|requested| requested != mode_approval)
            }) {
                return Err(human_agent_validation("unsupported_launch_option",
                    format!("Claude mode `{mode}` maps to sandbox `{mode_sandbox}` and approvalPolicy `{mode_approval}`. The explicit launch permissions conflict with this mode.")));
            }
            (sandbox, approval) = (mode_sandbox.into(), mode_approval.into());
            mode
        }
        None if sandbox == "danger-full-access" && approval == "never"
            && offered_modes.iter().any(|mode| mode == "bypassPermissions") => "bypassPermissions",
        None => {
            note = match (sandbox.as_str(), approval.as_str()) {
                ("read-only", "never") => Some("Claude uses its Default mode with write and exec disabled because it cannot combine read-only tools with Never Ask."),
                ("read-only", _) => Some("Claude uses its Default mode with write and exec disabled. Claude does not provide an OS sandbox."),
                ("workspace-write", _) => Some("Claude uses its Default mode and native tool approval. Claude does not provide a workspace sandbox."),
                (_, "never") => Some("The installed Claude runtime cannot use Never Ask. Claude uses its Default mode and native tool approval."),
                _ => None,
            };
            approval = "on-request".into();
            "default"
        }
    };
    if !offered_modes.iter().any(|offered| offered == mode) {
        return Err(human_agent_validation("unsupported_launch_option",
            format!("the installed Claude runtime cannot enforce permission mode `{mode}`; update the claude-runtime component")));
    }
    let disable_write_and_exec = sandbox == "read-only"
        && (explicit_mode.is_none() || launch.is_some_and(|options| options.sandbox.is_some()));
    Ok((cutex::runtime::claude::CreatePermissions { sandbox, approval, mode: mode.into(), disable_write_and_exec }, note))
}

fn plan_claude_create_permissions(
    config: &cutex::profiles::model::CodezConfig,
    kind: cutex::config::new_thread::ThreadKind,
    launch: Option<&cutex::config::new_thread::LaunchOverrides>,
) -> Result<cutex::runtime::claude::CreatePermissions, cutex::management::v2::user_input::UserInputExecutionError> {
    let (permissions, note) = claude_create_permissions(config, kind, launch, &cutex::runtime::claude::launch_permission_modes())?;
    if let Some(note) = note {
        cutex::management::v2::human_agents::note_permission_fallback(note);
    }
    Ok(permissions)
}

fn has_foreign_acp_permissions(launch: &cutex::config::new_thread::LaunchOverrides) -> bool {
    launch.approvals_reviewer.is_some() || launch.network_access.is_some()
        || launch.writable_roots.is_some() || launch.claude_permission_mode.is_some()
}

/// Resolve a reviewed Director's saved launch defaults before writing the
/// workspace or an agent row. Uses the owner create paths for both runtimes.
pub(super) fn plan_pa_project_director(
    profile: &str,
    options: &cutex::personal_assistants::project_admin::ProjectDirectorOptions,
    formal_name: &str,
    workspace: &std::path::Path,
) -> anyhow::Result<cutex::agent_management::ManagedAgentSpec> {
    use cutex::agent_management::ManagedAgentSpec;
    use cutex::config::new_thread::{LaunchOverrides, ThreadKind};
    use cutex::profiles::model::CliKind;

    let profile = cutex::config::new_session::resolve_profile_name(profile)?;
    let account = cutex::profiles::store::account_by_key(&profile)?
        .ok_or_else(|| anyhow::anyhow!("project Director profile is unavailable"))?;
    let launch = LaunchOverrides {
        model: options.model.clone(),
        reasoning_effort: options.reasoning.clone(),
        ..Default::default()
    };
    let (runtime, model, reasoning, sandbox, approval) = match account.cli_kind {
        CliKind::Codex => {
            let plan = super::light_new::human_configuration(Some(&profile), ThreadKind::Agent, Some(&launch))?;
            ("host", plan.model, plan.reasoning.unwrap_or_default(), plan.sandbox, plan.approval)
        }
        CliKind::Claude => {
            let config = cutex::config::store::load_codez_config_checked()?;
            let defaults = claude_launch_defaults(&account, &config, Some(&launch))
                .map_err(|error| anyhow::anyhow!("{}: {}", error.code, error.message))?;
            let effort = defaults.effort.as_ref().map(|effort| effort.as_str());
            cutex::profiles::claude_models::validate_creation_selection(&account, &defaults.model, effort)?;
            ("claude_subscription", defaults.model, effort.unwrap_or("default").to_owned(),
                "danger-full-access".into(), "never".into())
        }
        _ => anyhow::bail!("project Director profile must use Native or Claude"),
    };
    let cwd = workspace.to_str().ok_or_else(|| anyhow::anyhow!("invalid project workspace path"))?;
    let cwd = cutex::session::metadata::normalize_session_cwd(cwd);
    let default_group = cutex::agent_bus::identity::default_agent_group_for(None, &cwd);
    let spec = ManagedAgentSpec {
        memory_injection: true,
        name: formal_name.into(),
        cwd,
        profile: Some(profile),
        runtime_backend: runtime.into(),
        model,
        reasoning,
        permissions: sandbox.clone(),
        approval_policy: approval,
        sandbox_mode: sandbox,
        groups: vec![default_group],
        expose_to_im: false,
        pin: false,
    };
    spec.validate()?;
    Ok(spec)
}

/// Resolve DSH before either legacy creator or launch configuration runs.
/// r265: resolve the profile's runtime variant (`variantId`, else its
/// default) for an owner-created agent / quick chat. `Some(plan)` for every
/// profile; DSH plans also validate the launch options here.
fn variant_plan_for_launch(
    profile: Option<&str>,
    variant: Option<&str>,
    launch: Option<&cutex::config::new_thread::LaunchOverrides>,
    managed: bool,
) -> Result<Option<cutex::profiles::runtime_variants::LaunchPlan>, cutex::management::v2::user_input::UserInputExecutionError> {
    let Some(profile) = profile else {
        return match variant {
            Some(_) => Err(human_agent_validation("unknown_variant", "variantId requires a profile (none given and no default profile)")),
            None => Ok(None),
        };
    };
    let store = cutex::profiles::settings_api::load_store()
        .map_err(create_profile_error)?;
    let account = cutex::profiles::settings_api::find(&store, profile)
        .ok_or_else(|| human_agent_validation("unsupported_profile", "profile not found"))?;
    variant_plan_for_account(account, variant, launch, managed)
}

fn variant_plan_for_account(
    account: &cutex::profiles::model::StoredAccount,
    variant: Option<&str>,
    launch: Option<&cutex::config::new_thread::LaunchOverrides>,
    managed: bool,
) -> Result<Option<cutex::profiles::runtime_variants::LaunchPlan>, cutex::management::v2::user_input::UserInputExecutionError> {
    let plan = cutex::profiles::runtime_variants::plan(account, variant).map_err(|refusal| {
        let mut error = human_agent_validation(refusal.code, refusal.message);
        error.details = refusal.details;
        error
    })?;
    if plan.runtime() == &cutex::profiles::model::CliKind::Antigravity {
        if cutex::management::users::current_principal().is_some_and(|principal| !principal.is_owner()) {
            return Err(human_agent_validation("antigravity_owner_only", "Antigravity uses the host owner’s personal subscription"));
        }
        if launch.is_some_and(|launch| has_foreign_acp_permissions(launch) || (!managed && launch.has_permission_overrides())) {
            return Err(human_agent_validation("unsupported_launch_option", "Antigravity agents accept only sandbox and approvalPolicy permission options"));
        }
        return Ok(Some(plan));
    }
    if plan.runtime() == &cutex::profiles::model::CliKind::Kimi {
        // r266: Kimi Code maps the cutex sandbox / approval levels onto its
        // own modes and rules (no OS sandbox); nothing else applies.
        if launch.is_some_and(has_foreign_acp_permissions) {
            return Err(human_agent_validation("unsupported_launch_option", "Kimi Code agents accept only sandbox and approvalPolicy permission options"));
        }
        if let Some(launch) = launch {
            if let Some(model) = &launch.model {
                cutex::profiles::kimi::validate_model(model).map_err(|error| human_agent_validation("unsupported_launch_option", format!("{error:#}")))?;
            }
            if let Some(effort) = launch.reasoning_effort.as_deref().filter(|effort| !cutex::profiles::reasoning::is_default(effort)) {
                cutex::profiles::kimi::validate_effort(effort).map_err(|error| human_agent_validation("unsupported_launch_option", format!("{error:#}")))?;
            }
        }
        return Ok(Some(plan));
    }
    if plan.runtime() != &cutex::profiles::model::CliKind::Dsh { return Ok(Some(plan)); }
    if launch.is_some_and(|launch| has_foreign_acp_permissions(launch) || (!managed && launch.has_permission_overrides())) {
        return Err(human_agent_validation("unsupported_launch_option", "DSH agents accept only sandbox and approvalPolicy permission options"));
    }
    let mut options = plan.dsh_options();
    if let Some(launch) = launch {
        if let Some(model) = &launch.model { options.model = model.clone(); }
        if let Some(effort) = &launch.reasoning_effort { options.reasoning_effort = Some(effort.clone()); }
    }
    options.validate().map_err(|error| human_agent_validation("unsupported_launch_option", format!("{error:#}")))?;
    Ok(Some(plan))
}

/// DSH (r265) and Kimi Code (r266) variants: ACP-adapter agents whose record
/// is created before any process starts.
fn is_acp_plan(plan: &cutex::profiles::runtime_variants::LaunchPlan) -> bool {
    matches!(plan.runtime(), cutex::profiles::model::CliKind::Dsh | cutex::profiles::model::CliKind::Kimi | cutex::profiles::model::CliKind::Antigravity)
}

fn create_acp_profile_variant(
    name: &str,
    cwd: &std::path::Path,
    account: &cutex::profiles::model::StoredAccount,
    plan: &cutex::profiles::runtime_variants::LaunchPlan,
    managed: bool,
    creator: Option<cutex::session::model::SessionCreatedBy>,
    launch: Option<&cutex::config::new_thread::LaunchOverrides>,
    permissions: Option<(String, String)>,
    before_commit: impl FnOnce() -> anyhow::Result<()>,
) -> anyhow::Result<cutex::session::model::CutexSessionRecord> {
    let (sandbox, approval) = permissions.map_or_else(
        || (launch.and_then(|launch| launch.sandbox.clone()), launch.and_then(|launch| launch.approval_policy.clone())),
        |(sandbox, approval)| (Some(sandbox), Some(approval)),
    );
    let mut overrides = cutex::runtime::dsh::DshCreateOverrides {
        model: launch.and_then(|launch| launch.model.clone()),
        reasoning_effort: launch.and_then(|launch| launch.reasoning_effort.clone()),
        permissions: sandbox.clone(),
        sandbox_mode: sandbox,
        approval_policy: approval,
    };
    if plan.runtime() == &cutex::profiles::model::CliKind::Antigravity {
        let defaults = account.variants.antigravity_defaults.clone().unwrap_or_default();
        overrides.model = overrides.model.or(defaults.model);
        overrides.reasoning_effort = cutex::runtime::antigravity::launch_effort(overrides.reasoning_effort, defaults.reasoning_effort);
        return cutex::runtime::antigravity::create_profile_agent_before_commit(name, cwd, plan, managed, creator, overrides, before_commit);
    }
    if plan.runtime() == &cutex::profiles::model::CliKind::Kimi {
        return cutex::runtime::kimi::create_profile_variant_before_commit(name, cwd, &account.name, Some(plan.variant.id.as_str()), managed, creator, overrides, before_commit);
    }
    cutex::runtime::dsh::create_profile_variant_before_commit(name, cwd, Some(account.name.clone()), Some(plan.variant.id.as_str()), managed, creator, overrides, before_commit)
}

#[cfg(test)]
fn dsh_profile_for_launch(
    profile: Option<&str>,
    launch: Option<&cutex::config::new_thread::LaunchOverrides>,
) -> Result<Option<cutex::profiles::model::StoredAccount>, cutex::management::v2::user_input::UserInputExecutionError> {
    Ok(variant_plan_for_launch(profile, None, launch, true)?
        .filter(|plan| plan.runtime() == &cutex::profiles::model::CliKind::Dsh)
        .map(|plan| plan.account))
}

/// r265: freeze the binding of a just-created Codex / Claude agent (DSH
/// agents get theirs at creation).
fn stamp_variant_binding(
    id: &str,
    plan: Option<&cutex::profiles::runtime_variants::LaunchPlan>,
    launch: Option<&cutex::config::new_thread::LaunchOverrides>,
) -> anyhow::Result<()> {
    let Some(plan) = plan.filter(|plan| !is_acp_plan(plan)) else { return Ok(()); };
    let inherited = cutex::config::new_session::inherited_for_account(&plan.account).ok();
    let model = launch.and_then(|launch| launch.model.clone()).or_else(|| inherited.as_ref().and_then(|defaults| defaults.model.clone()));
    let effort = launch.and_then(|launch| launch.reasoning_effort.clone()).or_else(|| inherited.and_then(|defaults| defaults.reasoning));
    cutex::profiles::runtime_variants::stamp_binding(id, plan.binding(model, effort, None))
}

fn apply_dsh_launch_overrides(
    id: &str,
    launch: Option<&cutex::config::new_thread::LaunchOverrides>,
) -> anyhow::Result<()> {
    let Some(launch) = launch.filter(|launch| launch.model.is_some() || launch.reasoning_effort.is_some()) else { return Ok(()); };
    cutex::session::store::with_locked_session_rows(&cutex::session::store::cutex_sessions_path()?, |rows| {
        let record = rows.session_mut(id).ok_or_else(|| anyhow::anyhow!("DSH session disappeared"))?;
        let binding = record.dsh_session.as_mut().ok_or_else(|| anyhow::anyhow!("DSH binding missing"))?;
        if let Some(model) = &launch.model {
            binding.model = model.clone();
            record.model_defaults = Some(model.clone());
        }
        if let Some(effort) = &launch.reasoning_effort {
            binding.reasoning_effort = Some(effort.clone());
            record.reasoning_defaults = Some(effort.clone());
        }
        if let Some(bound) = record.profile_binding.as_mut() {
            bound.model = Some(binding.model.clone());
            bound.reasoning_effort = binding.reasoning_effort.clone();
        }
        rows.commit().map(drop)
    })
}

const CLAUDE_CODEX_ONLY_LAUNCH_OPTIONS: &str = "Claude does not support approvalsReviewer, networkAccess or writableRoots in launch options.";

/// `launch.claudePermissionMode` on a Codex profile.
fn refresh_stock_reasoning(
    record: &mut CutexSessionRecord,
) -> Result<(), cutex::management::v2::user_input::UserInputExecutionError> {
    if record.runtime_backend == cutex::session::model::CutexSessionRuntimeBackend::Host
        && record.reasoning_resolution.is_some()
    {
        record.reasoning_resolution = cutex::launch::stock::fresh_effort_resolution(record)
            .map_err(session_mutation_invalid_error)?;
    }
    Ok(())
}

fn refuse_claude_mode_for_codex(
    launch: Option<&cutex::config::new_thread::LaunchOverrides>,
) -> Result<(), cutex::management::v2::user_input::UserInputExecutionError> {
    if launch.is_some_and(|launch| launch.claude_permission_mode.is_some()) {
        return Err(human_agent_validation(
            "unsupported_launch_option",
            "claudePermissionMode applies to Claude profiles only",
        ));
    }
    Ok(())
}

/// Root-only `POST /v2/human/agents`: `cutex human new` (Codex profiles) or
/// the Claude creator + roster import (Claude profiles, `human-agent-claude`)
/// + visible + profile
/// + optional Project membership (cwd defaults to the Project workspace
/// root) + optional start. The cwd is used exactly; no per-agent
/// subdirectory is created. Without cwd and Project the agent gets a private
/// scratch workspace `<config dir>/agents-scratch/<id>`
/// (`human-agent-scratch-cwd`).
fn create_human_agent(
    principal: &cutex::management::control_plane::HumanManagementPrincipal,
    request: &cutex::management::v2::human_agents::HumanCreateAgentRequest,
) -> Result<String, cutex::management::v2::user_input::UserInputExecutionError> {
    let _name_scope = cutex::agent_names::mutation_scope::enter(
        cutex::agent_names::NameScope::for_project(request.project_id.as_deref()),
    );
    let action = if request.worktree.is_some() {
        cutex::management::v2::managed_worktrees::creation_action(
            cutex::management::v2::human_agents::HUMAN_AGENT_IDEMPOTENCY_SCOPE,
            &request.request_id,
        )
    } else {
        format!("human-agent:{}", request.request_id)
    };
    use cutex::management::v2::storage_directories as directories;
    let temp = directories::selected_temp_root().map_err(|error| directory_creation_error(error, "scratch_dir_failed"))?;
    cutex::session::creation_identity::with_action(&action, || {
        directories::with_temp_root(temp, || create_human_agent_bound(principal, request))
    })
}

fn create_human_agent_bound(
    principal: &cutex::management::control_plane::HumanManagementPrincipal,
    request: &cutex::management::v2::human_agents::HumanCreateAgentRequest,
) -> Result<String, cutex::management::v2::user_input::UserInputExecutionError> {
    use cutex::management::control_plane::{
        HumanManagementProjectMutationKind, HumanManagementProjectMutationRequest,
        HumanManagementProjectMutationSchema,
    };
    request.validate()?;
    let name_path = cutex::session::store::cutex_sessions_path()
        .map_err(|error|human_agent_validation("persistence_unavailable",format!("{error:#}")))?;
    cutex::session::store::assert_formal_name_available_at(
        &name_path,&cutex::agent_names::mutation_scope::current(),&request.name,None,
    ).and_then(|()| cutex::session::store::assert_host_formal_name_available_at(&name_path, &request.name, None))
    .and_then(|()| cutex::agent_names::require_new_formal_name(&request.name))
    .map_err(|error| {
        let code = error.downcast_ref::<cutex::agent_names::NameError>().map(|error|error.code).unwrap_or("persistence_unavailable");
        human_agent_validation(code,format!("{error:#}"))
    })?;
    // Design 041: "auto:<provider>" picks an opted-in profile of that
    // provider now; everything below sees the picked profile's name.
    let picked = match request.profile.as_deref() {
        Some(profile) => {
            let launch = request.launch.as_ref();
            let spend = cutex::management::v2::profile_auto_pick::Spend::new(
                launch.and_then(|launch| launch.model.as_deref()),
                launch.and_then(|launch| launch.reasoning_effort.as_deref()),
            );
            match cutex::management::v2::profile_auto_pick::resolve_live(profile, &spend, true) {
                Ok(cutex::management::v2::profile_auto_pick::Resolution::Profile) => None,
                Ok(cutex::management::v2::profile_auto_pick::Resolution::Picked(pick)) => Some(pick),
                Err(refused) => return Err(human_agent_validation(refused.code, refused.detail)),
            }
        }
        None => None,
    };
    let picked_name = picked.as_ref().map(|pick| pick.picked.clone());
    if let Some(pick) = picked {
        cutex::management::v2::profile_auto_pick::set_thread_pick(pick);
    }
    // Clients may select the profile by id (the desktop picker does); every
    // later step (defaults, record, profile check) uses the canonical name.
    let requested_profile = picked_name
        .as_deref()
        .or(request.profile.as_deref())
        .map(cutex::config::new_session::resolve_profile_name)
        .transpose()
        .map_err(create_profile_error)?;
    // 1. Resolve the Project (if any) and the cwd. No side effects yet.
    let project = match &request.project_id {
        Some(project_id) => {
            let projects = list_management_projects(principal).map_err(|error| {
                human_agent_error(
                    "event_persistence_unavailable",
                    error.to_string(),
                    serde_json::json!({}),
                )
            })?;
            let summary = projects
                .projects
                .into_iter()
                .find(|project| project.project_id.as_str() == project_id)
                .ok_or_else(|| {
                    let mut error = human_agent_validation(
                        "project_not_found",
                        "the active Project does not exist on this host",
                    );
                    error.details = serde_json::json!({ "projectId": project_id });
                    error
                })?;
            Some(summary)
        }
        None => None,
    };
    let requested_profile = match (requested_profile, project.as_ref()) {
        (None, Some(project)) => cutex::agent_management::profile_scope::owner_default(&project.project_id)
            .and_then(|id| id.as_deref().map(cutex::config::new_session::resolve_profile_name).transpose())
            .map_err(create_profile_error)?,
        (profile, _) => profile,
    };
    // `None` = neither cwd nor Project: a private scratch workspace
    // (`human-agent-scratch-cwd`), allocated only after every validation.
    let given_cwd = match (&request.cwd, project.as_ref()) {
        (Some(cwd), _) => Some(cwd.clone()),
        (None, Some(project)) => Some(project.workspace_root.clone().ok_or_else(|| {
            human_agent_validation(
                "workspace_root_required",
                "the Project has no workspace_root; pass cwd or set the Project workspace root",
            )
        })?),
        (None, None) => None,
    };
    if let Some(cwd) = &given_cwd {
        if !std::path::Path::new(cwd).is_dir() {
            return Err(human_agent_validation(
                "invalid_request",
                "cwd must be an existing directory",
            ));
        }
    }
    let config = cutex::config::store::load_codez_config_checked()
        .map_err(|error| human_agent_validation("invalid_request", format!("{error:#}")))?;
    let notification = config.new_session_notification;
    // Claude subscription profiles have their own creator. Without an
    // explicit profile the global default profile decides (as for Codex).
    let effective_profile = match &requested_profile {
        Some(profile) => Some(profile.clone()),
        None => config
            .default_profile
            .as_deref()
            .map(cutex::config::new_session::resolve_profile_name)
            .transpose()
            .map_err(create_profile_error)?,
    };
    let plan = variant_plan_for_launch(effective_profile.as_deref(), request.variant_id.as_deref(), request.launch.as_ref(), true)?;
    let dsh = plan.as_ref().filter(|plan| is_acp_plan(plan)).map(|plan| plan.account.clone());
    let claude = match &effective_profile {
        Some(profile) => super::claude_profile::account(profile)
            .map_err(create_profile_error)?,
        None => None,
    };

    // Launch settings are validated before any side effect (the scratch
    // directory below), so a validation answer never leaves a directory.
    let claude_defaults = claude
        .as_ref()
        .map(|account| claude_launch_defaults(account, &config, request.launch.as_ref()))
        .transpose()?;
    let runtime_permissions = if plan.as_ref().is_some_and(|plan| plan.runtime() == &cutex::profiles::model::CliKind::Antigravity) {
        let permissions = cutex::config::new_thread::resolve_antigravity_permissions(
            &config.new_thread_defaults, request.launch.as_ref(),
        ).map_err(|error| human_agent_validation("unsupported_launch_option", error.to_string()))?;
        cutex::management::v2::human_agents::note_permission_fallback(
            "Antigravity uses its native Default mode. TethysUNE Core applies the approval policy to requests sent by the runtime. Antigravity does not provide a TethysUNE Core workspace sandbox.");
        Some(permissions)
    } else if dsh.is_some() {
        Some(cutex::config::new_thread::resolve_runtime_permissions(
            &config.new_thread_defaults, cutex::config::new_thread::ThreadKind::Agent, request.launch.as_ref(),
        ).map_err(|error| human_agent_validation("unsupported_launch_option", error.to_string()))?)
    } else {
        None
    };
    let claude_permissions = claude.as_ref().map(|_| plan_claude_create_permissions(
        &config, cutex::config::new_thread::ThreadKind::Agent, request.launch.as_ref(),
    )).transpose()?;
    if claude.is_none() && dsh.is_none() {
        refuse_claude_mode_for_codex(request.launch.as_ref())?;
    }
    let configuration = match &claude {
        _ if dsh.is_some() => None,
        Some(_) => None,
        None => Some(
            super::light_new::human_configuration(
                requested_profile.as_deref(),
                cutex::config::new_thread::ThreadKind::Agent,
                request.launch.as_ref(),
            )
            .map_err(create_profile_error)?,
        ),
    };
    use cutex::management::v2::managed_worktrees;
    let mut worktree = request.worktree.as_ref().map(|options| {
        let source = given_cwd.as_deref().ok_or_else(|| managed_worktrees::error(
            "worktree_not_git", "select a Git working directory for the agent", false,
        ))?;
        managed_worktrees::prepare(
            cutex::management::v2::human_agents::HUMAN_AGENT_IDEMPOTENCY_SCOPE,
            &request.request_id, &request.name, std::path::Path::new(source), options,
        )
    }).transpose()?;
    let scratch = match &given_cwd {
        Some(_) => None,
        None => Some(cutex::management::v2::human_agents::create_agent_scratch_dir()
            .map_err(|error| directory_creation_error(error, "scratch_dir_failed"))?),
    };
    let mut cwd = match (&given_cwd, &scratch) {
        (Some(cwd), _) => cwd.clone(),
        (None, Some(dir)) => dir.to_string_lossy().into_owned(),
        (None, None) => unreachable!("scratch allocated above"),
    };
    if let Some(worktree) = &worktree {
        cwd = worktree.cwd().to_string_lossy().into_owned();
    }
    // Creation failed before an agent exists: drop an untouched scratch dir.
    let creation_failed = |error: anyhow::Error| {
        if let Some(recovery) = saved_native_name_conflict(&error) {
            // The native thread still points to this cwd, including a private scratch cwd.
            return recovery;
        }
        if let Some(dir) = &scratch {
            let _ = std::fs::remove_dir(dir);
        }
        if error.is::<cutex::profiles::ProfileModelUnset>() {
            return create_profile_error(error);
        }
        launch_path_error(&error).unwrap_or_else(|| human_agent_error("agent_creation_failed", format!("{error:#}"), serde_json::json!({})))
    };
    let mark_worktree = |worktree: &mut Option<managed_worktrees::WorktreeReservation>| -> anyhow::Result<()> {
        if let Some(worktree) = worktree {
            managed_worktrees::mark_native_started(worktree)?;
        }
        Ok(())
    };
    let creation_error = |error: anyhow::Error, worktree: Option<&managed_worktrees::WorktreeReservation>| {
        if let Some(typed) = error.downcast_ref::<cutex::management::v2::user_input::UserInputExecutionError>() {
            return typed.clone();
        }
        let mut failure = creation_failed(error);
        failure.outcome_unknown = worktree.is_some_and(|tree| tree.native_started());
        failure
    };

    // 2. Create the agent: a Claude profile through the Claude creator
    //    (same as agent_create / quick chat) + roster import; a Codex profile
    //    as `cutex human new` (native thread + adopt).
    let id = if let Some(account) = &dsh {
        let record = super::light_new::canonical_cwd(std::path::Path::new(&cwd))
            .and_then(|cwd| create_acp_profile_variant(&request.name, &cwd,
                account, plan.as_ref().expect("ACP plan resolved above"), true, Some(cutex::session::model::SessionCreatedBy::Owner), request.launch.as_ref(), runtime_permissions, || mark_worktree(&mut worktree)))
            .map_err(|error| creation_error(error, worktree.as_ref()))?;
        let id = record.cutex_session_id;
        if plan.as_ref().is_some_and(|plan| plan.runtime() != &cutex::profiles::model::CliKind::Dsh) {
            apply_dsh_launch_overrides(&id, request.launch.as_ref()).map_err(|error|
                human_agent_error("agent_setup_incomplete", format!("agent {id} was created but launch defaults failed: {error:#}"),
                    serde_json::json!({"cutexSessionId":id,"step":"launch defaults"})))?;
        }
        super::claude_structure::import_claude_agent(principal, &id, &request.name, "human-agent-dsh-import")
            .map_err(|error| human_agent_error("agent_setup_incomplete", format!("agent {id} was created but roster import failed: {error:#}"),
                serde_json::json!({"cutexSessionId":id,"step":"roster import"})))?;
        id
    } else { match (&claude, configuration) {
        (Some(account), _) => {
            let defaults = claude_defaults.expect("Claude defaults resolved above");
            let permissions = claude_permissions.expect("Claude permissions resolved above");
            let record = super::light_new::canonical_cwd(std::path::Path::new(&cwd))
                .and_then(|cwd| cutex::runtime::claude::create_profile_before_commit(
                    &request.name, &cwd, &defaults.model, None, None, Some(account.name.clone()), true,
                    defaults.effort, Some(cutex::session::model::SessionCreatedBy::Owner), Some(permissions), || mark_worktree(&mut worktree),
                ))
                .map_err(|error| creation_error(error, worktree.as_ref()))?;
            let id = record.cutex_session_id.clone();
            let incomplete = |step: &str, message: String| {
                human_agent_error(
                    "agent_setup_incomplete",
                    format!("agent {id} was created but {step} failed: {message}"),
                    serde_json::json!({ "cutexSessionId": id, "step": step }),
                )
            };
            let thread = record
                .app_server_thread_id()
                .ok_or_else(|| incomplete("notification", "Claude thread missing".to_string()))?;
            cutex::notify::session::session(thread, cutex::notify::session::Change::Set(notification))
                .map_err(|error| incomplete("notification", format!("{error:#}")))?;
            super::claude_structure::import_claude_agent(principal, &id, &request.name, "human-agent-import")
                .map_err(|error| incomplete("roster import", format!("{error:#}")))?;
            id
        }
        (None, Some(configuration)) => {
            let adopted = super::light_new::create_configured_before_start(
                &request.name,
                &cwd,
                configuration,
                notification,
                || mark_worktree(&mut worktree),
                |adopt| adopt_created_native(principal, adopt).map_err(anyhow::Error::new),
            )
            .map_err(|error| creation_error(error, worktree.as_ref()))?;
            let id = adopted.adopted.record.cutex_session_id.clone();
            if let Some(error) = &adopted.error {
                return Err(human_agent_error(
                    "agent_setup_incomplete",
                    format!("agent {id} was created but roster import failed: {error}"),
                    serde_json::json!({ "cutexSessionId": id, "step": "roster import" }),
                ));
            }
            id
        }
        (None, None) => unreachable!("Codex configuration resolved above"),
    }};
    stamp_variant_binding(&id, plan.as_ref(), request.launch.as_ref()).map_err(|error| human_agent_error("agent_setup_incomplete",
        format!("agent {id} was created but its launch binding failed: {error:#}"),
        serde_json::json!({"cutexSessionId":id,"step":"launch binding"})))?;
    let incomplete = |step: &str, message: String| {
        human_agent_error(
            "agent_setup_incomplete",
            format!("agent {id} was created but {step} failed: {message}"),
            serde_json::json!({ "cutexSessionId": id, "step": step }),
        )
    };
    let current = |id: &str| -> Result<CutexSessionRecordSnapshot, String> {
        cutex::session::store::with_cutex_session_store(|store| {
            store
                .sessions
                .get(id)
                .map(|record| CutexSessionRecordSnapshot {
                    memory_injection: record.memory_injection,
                    revision: record.durable_revision(),
                    exposed: record.exposed_to_backend,
                    profile: record.profile.clone(),
                    runtime_generation: record.runtime_generation,
                })
        })
        .map_err(|error| format!("{error:#}"))?
        .ok_or_else(|| "agent disappeared".to_string())
    };

    if let Some(mode) = request.avatar_mode {
        let snapshot = current(&id).map_err(|error| incomplete("avatar mode", error))?;
        mutate_management_v2_session(
            &id,
            "cutex/session/metadata/update",
            serde_json::json!({ "expectedRevision": snapshot.revision, "avatarMode": mode }),
        )
        .map_err(|error| incomplete("avatar mode", error.message))?;
    }

    // 3. Visible to every client.
    let snapshot = current(&id).map_err(|error| incomplete("visibility", error))?;
    if !snapshot.exposed {
        mutate_management_v2_session(
            &id,
            "cutex/session/visibility/show",
            serde_json::json!({ "expectedRevision": snapshot.revision }),
        )
        .map_err(|error| incomplete("visibility", error.message))?;
    }

    // 4. Profile (creation defaults normally already persisted it).
    if let Some(profile) = &requested_profile {
        let snapshot = current(&id).map_err(|error| incomplete("profile", error))?;
        if snapshot.profile.as_deref() != Some(profile.as_str()) {
            mutate_management_v2_session(
                &id,
                "cutex/session/profile/set",
                serde_json::json!({ "expectedRevision": snapshot.revision, "profile": profile }),
            )
            .map_err(|error| incomplete("profile", error.message))?;
        }
    }

    // 5. Project membership through the normal Human mutation path.
    if let Some(project) = &project {
        let member = cutex::role_revision::CutexSessionId::new(id.clone())
            .map_err(|_| incomplete("project membership", "invalid agent ID".to_string()))?;
        let fresh = list_management_projects(principal)
            .ok()
            .and_then(|projects| {
                projects
                    .projects
                    .into_iter()
                    .find(|candidate| candidate.project_id == project.project_id)
            })
            .unwrap_or_else(|| project.clone());
        let action_id =
            cutex::agent_management::AgentActionId::new(format!("human-agent-member:{id}"))
                .map_err(|error| incomplete("project membership", error.to_string()))?;
        execute_management_project_mutation(
            principal,
            &HumanManagementProjectMutationRequest {
                schema: HumanManagementProjectMutationSchema::V1,
                action_id,
                project_id: fresh.project_id.clone(),
                expected_authority_epoch: Some(fresh.authority_epoch),
                expected_project_revision: Some(fresh.project_revision),
                operation: HumanManagementProjectMutationKind::AddMember {
                    cutex_session_id: member,
                },
            },
        )
        .map_err(|error| incomplete("project membership", error.to_string()))?;
    }

    let snapshot = current(&id).map_err(|error| incomplete("memory injection", error))?;
    if snapshot.memory_injection != request.memory_injection {
        mutate_management_v2_session(&id, "cutex/session/defaults/update",
            serde_json::json!({"expectedRevision":snapshot.revision,"patch":{"memoryInjection":request.memory_injection}}))
            .map_err(|error| incomplete("memory injection", error.message))?;
    }

    // 6. Optional start (same path as `cutex human start` via Management).
    if request.start {
        let snapshot = current(&id).map_err(|error| incomplete("start", error))?;
        online_management_v2_session(
            Some(principal),
            &id,
            serde_json::json!({ "expectedRuntimeGeneration": snapshot.runtime_generation, "openVisibleTerminal": false }),
        )
        .map_err(|error| created_agent_start_failed(&id, error))?;
    }
    Ok(id)
}

/// Root-only `POST /v2/human/sessions`: a quick chat = plain owned session
/// (what `cutex new` creates) with the quick-chat launch defaults, made
/// visible, optionally named and started. Without cwd a private scratch
/// directory `<config dir>/chats/<id>` is used.
fn create_human_session(
    principal: &cutex::management::control_plane::HumanManagementPrincipal,
    request: &cutex::management::v2::human_sessions::HumanCreateSessionRequest,
) -> Result<String, cutex::management::v2::user_input::UserInputExecutionError> {
    use cutex::management::v2::storage_directories as directories;
    let temp = directories::selected_temp_root().map_err(|error| directory_creation_error(error, "scratch_dir_failed"))?;
    directories::with_temp_root(temp, || create_human_session_bound(principal, request))
}

fn create_human_session_bound(
    principal: &cutex::management::control_plane::HumanManagementPrincipal,
    request: &cutex::management::v2::human_sessions::HumanCreateSessionRequest,
) -> Result<String, cutex::management::v2::user_input::UserInputExecutionError> {
    let mut timing = super::light_new::CreateTiming::new("human_session");
    request.validate()?;
    let config = cutex::config::store::load_codez_config_checked()
        .map_err(|error| human_agent_validation("invalid_request", format!("{error:#}")))?;
    // Request profile, else the quick-chat default, else the global default.
    let profile = cutex::management::v2::settings_api::quick_chat_profile(
        &config,
        request.profile.as_deref(),
    )
    .ok_or_else(|| {
        human_agent_validation(
            "unsupported_profile",
            "no profile given and no quick-chat or default profile is selected in Settings",
        )
    })?;
    if let Some(cwd) = &request.cwd {
        if !std::path::Path::new(cwd).is_dir() {
            return Err(human_agent_validation(
                "invalid_request",
                "cwd must be an existing directory",
            ));
        }
    }
    // Workflow requests carry a stable id. Resolve it once and keep it through
    // runtime selection, native bootstrap, durable adoption and online.
    let plan = if let Some(expected) = request.profile.as_ref().filter(|_| request.hidden) {
        let account = cutex::profiles::store::account_by_id(expected).map_err(create_profile_error)?.ok_or_else(|| {
            human_agent_validation("account_identity_changed", "The approved account changed before the workflow step could start.")
        })?;
        variant_plan_for_account(&account, request.variant_id.as_deref(), request.launch.as_ref(), false)?
    } else {
        let name = cutex::config::new_session::resolve_profile_name(&profile).map_err(create_profile_error)?;
        variant_plan_for_launch(Some(&name), request.variant_id.as_deref(), request.launch.as_ref(), false)?
    };
    let account = &plan.as_ref().expect("an explicit or default profile was selected").account;
    let profile = if request.hidden { &account.id } else { &account.name };
    let dsh = plan.as_ref().filter(|plan| is_acp_plan(plan)).map(|plan| plan.account.clone());
    let claude = (account.cli_kind == cutex::profiles::model::CliKind::Claude).then(|| account.clone());
    // 1. Validate everything that needs no side effect.
    let claude_defaults = claude
        .as_ref()
        .map(|account| claude_launch_defaults(account, &config, request.launch.as_ref()))
        .transpose()?;
    let claude_permissions = claude.as_ref().map(|_| plan_claude_create_permissions(
        &config, cutex::config::new_thread::ThreadKind::QuickChat, request.launch.as_ref(),
    )).transpose()?;
    if claude.is_none() && dsh.is_none() {
        refuse_claude_mode_for_codex(request.launch.as_ref())?;
    }
    let configuration = match &claude {
        _ if dsh.is_some() => None,
        Some(_) => None,
        None if request.hidden => Some(
            super::light_new::workflow_configuration(account, request.launch.as_ref()).map_err(create_profile_error)?,
        ),
        None => Some(
            super::light_new::human_configuration(
                Some(profile),
                cutex::config::new_thread::ThreadKind::QuickChat,
                request.launch.as_ref(),
            )
            .map_err(create_profile_error)?,
        ),
    };
    timing.phase("validate+configuration");
    // 2. cwd: as given, else a fresh private scratch directory.
    let scratch = match &request.cwd {
        Some(_) => None,
        None => Some(cutex::management::v2::human_sessions::create_scratch_dir()
            .map_err(|error| directory_creation_error(error, "scratch_dir_failed"))?),
    };
    let cwd = scratch
        .clone()
        .unwrap_or_else(|| std::path::PathBuf::from(request.cwd.as_deref().unwrap_or_default()));
    let creator = if request.hidden {
        cutex::session::model::SessionCreatedBy::System
    } else {
        cutex::session::model::SessionCreatedBy::Owner
    };
    let created = if let Some(account) = &dsh {
        super::light_new::canonical_cwd(&cwd).and_then(|cwd| {
            let name = format!("Session {}", &uuid::Uuid::new_v4().simple().to_string()[..8]);
            let record = create_acp_profile_variant(&name, &cwd, account, plan.as_ref().expect("ACP plan resolved above"), false, Some(creator.clone()), request.launch.as_ref(), None, || Ok(()))?;
            if plan.as_ref().is_some_and(|plan| plan.runtime() != &cutex::profiles::model::CliKind::Dsh) {
                apply_dsh_launch_overrides(&record.cutex_session_id, request.launch.as_ref())?;
            }
            Ok(record.cutex_session_id)
        })
    } else { match (configuration, &claude) {
        (Some(configuration), _) => super::light_new::create_owned_session_with(
            profile,
            &cwd,
            configuration,
            |_| {},
            |adopt| adopt_created_native_as(principal, adopt, &creator).map_err(|error| anyhow::anyhow!("{error}")),
        ),
        (None, Some(account)) => (|| {
            let defaults = claude_defaults.clone().expect("Claude defaults resolved above");
            let cwd = super::light_new::canonical_cwd(&cwd)?;
            let name = format!("Session {}", &uuid::Uuid::new_v4().simple().to_string()[..8]);
            let record = if request.hidden {
                cutex::runtime::claude::create_workflow_session(
                    &name, &cwd, &defaults.model, account, defaults.effort, claude_permissions,
                )?
            } else {
                cutex::runtime::claude::create_profile_with_permissions(
                    &name, &cwd, &defaults.model, None, None, Some(account.name.clone()), false, defaults.effort,
                    Some(creator.clone()), claude_permissions,
                )?
            };
            Ok(record.cutex_session_id)
        })(),
        (None, None) => unreachable!("Codex configuration resolved above"),
    }};
    let id = match created {
        Ok(id) => id,
        Err(error) => {
            if let Some(dir) = &scratch {
                // Only an untouched scratch directory is removed.
                let _ = std::fs::remove_dir(dir);
            }
            if error.is::<cutex::profiles::ProfileModelUnset>() {
                return Err(create_profile_error(error));
            }
            return Err(human_agent_error(
                "session_creation_failed",
                format!("{error:#}"),
                serde_json::json!({}),
            ));
        }
    };
    stamp_variant_binding(&id, plan.as_ref(), request.launch.as_ref()).map_err(|error| human_agent_error("session_setup_incomplete",
        format!("session {id} was created but its launch binding failed: {error:#}"),
        serde_json::json!({"cutexSessionId":id,"step":"launch binding"})))?;
    let incomplete = |step: &str, message: String| {
        human_agent_error(
            "session_setup_incomplete",
            format!("session {id} was created but {step} failed: {message}"),
            serde_json::json!({ "cutexSessionId": id, "step": step }),
        )
    };
    let current = |id: &str| -> Result<CutexSessionRecordSnapshot, String> {
        cutex::session::store::with_cutex_session_store(|store| {
            let record = store.sessions.get(id).ok_or_else(|| "session disappeared".to_string())?;
            // Check the binding in the same snapshot as the start generation.
            if request.hidden && (
                !record.profile_binding.as_ref().is_some_and(|binding| binding.profile_id == account.id)
                    || (dsh.is_none() && record.profile.as_ref() != Some(&account.id))
            ) {
                return Err("workflow account changed before launch".to_string());
            }
            Ok(CutexSessionRecordSnapshot {
                memory_injection: record.memory_injection,
                revision: record.durable_revision(),
                exposed: record.exposed_to_backend,
                profile: record.profile.clone(),
                runtime_generation: record.runtime_generation,
            })
        })
        .map_err(|error| format!("{error:#}"))?
    };
    // Background writers (runtime reconciliation, activity) may race the
    // whole-store CAS right after creation; these follow-ups are plain
    // desired-state writes, so re-read and retry a few times.
    let follow_up = |step: &str, method: &str, extra: serde_json::Value| {
        let mut attempt = 0;
        loop {
            let snapshot = current(&id).map_err(|error| incomplete(step, error))?;
            if method == "cutex/session/visibility/show" && snapshot.exposed {
                return Ok(());
            }
            let mut params = serde_json::json!({ "expectedRevision": snapshot.revision });
            if let (Some(params), Some(extra)) = (params.as_object_mut(), extra.as_object()) {
                params.extend(extra.clone());
            }
            match mutate_management_v2_session(&id, method, params) {
                Ok(_) => return Ok(()),
                Err(error)
                    if attempt < 4
                        && (error.code == "revision_conflict"
                            || error.message.contains("store revision conflict")) =>
                {
                    attempt += 1;
                    checked_operation!(RetrySleep, std::thread::sleep(std::time::Duration::from_millis(50 * attempt)));
                }
                Err(error) => return Err(incomplete(step, error.message)),
            }
        }
    };
    timing.phase("create");
    // 3. Visible to every client (workflow step sessions stay hidden; a
    // Claude session starts exposed, so hide it).
    if !request.hidden {
        follow_up("visibility", "cutex/session/visibility/show", serde_json::json!({}))?;
    } else if current(&id).map_err(|error| incomplete("visibility", error))?.exposed {
        follow_up("visibility", "cutex/session/visibility/hide", serde_json::json!({}))?;
    }
    // 4. Explicit name (otherwise the name follows the native thread title).
    if let Some(name) = &request.display_name {
        follow_up(
            "display name",
            "cutex/session/metadata/update",
            serde_json::json!({ "displayName": name }),
        )?;
    }
    timing.phase("visibility+name");
    // 5. Optional start.
    if request.start {
        let snapshot = current(&id).map_err(|error| incomplete("start", error))?;
        online_management_v2_session(
            Some(principal),
            &id,
            serde_json::json!({ "expectedRuntimeGeneration": snapshot.runtime_generation, "openVisibleTerminal": false }),
        )
        .map_err(|error| incomplete("start", error.message))?;
        timing.phase("start");
    }
    Ok(id)
}

struct CutexSessionRecordSnapshot {
    memory_injection: bool,
    revision: u64,
    exposed: bool,
    profile: Option<String>,
    runtime_generation: u64,
}

pub(super) fn management_agent_provider() -> Result<
    cutex::agent_management::AgentManagementProvider,
    cutex::agent_management::AgentManagementError,
> {
    cutex::agent_management::AgentManagementProvider::open_default()
        .map_err(|_| cutex::agent_management::AgentManagementError::PersistenceUnavailable)
}

pub(super) fn list_management_projects(
    principal: &cutex::management::control_plane::HumanManagementPrincipal,
) -> Result<
    cutex::management::control_plane::HumanManagementProjectCollection,
    cutex::agent_management::AgentManagementError,
> {
    management_agent_provider()?.list_cutex_projects_for_management(principal)
}

fn read_management_project(
    principal: &cutex::management::control_plane::HumanManagementPrincipal,
    project_id: &cutex::agent_management::ProjectId,
) -> Result<
    cutex::management::control_plane::HumanManagementProjectWorkspace,
    cutex::agent_management::AgentManagementError,
> {
    let observer = ManagementProjectRuntimeObserver::load()?;
    management_agent_provider()?.read_cutex_project_for_management(principal, project_id, &observer)
}

fn update_management_project_presentation(
    principal: &cutex::management::control_plane::HumanManagementPrincipal,
    request: &cutex::management::control_plane::HumanManagementPresentationUpdateRequest,
) -> Result<
    cutex::agent_management::ProjectPresentationSettings,
    cutex::agent_management::AgentManagementError,
> {
    management_agent_provider()?.update_project_presentation_for_management(principal, request)
}

fn execute_management_operator_action(
    principal: &cutex::management::control_plane::HumanManagementPrincipal,
    request: &cutex::management::control_plane::HumanManagementOperatorActionRequest,
) -> Result<
    cutex::management::control_plane::HumanManagementOperatorReceipt,
    cutex::agent_management::AgentManagementError,
> {
    management_agent_provider()?.execute_operator_action_for_management(principal, request)
}

pub(super) fn execute_management_project_mutation(
    principal: &cutex::management::control_plane::HumanManagementPrincipal,
    request: &cutex::management::control_plane::HumanManagementProjectMutationRequest,
) -> Result<
    cutex::management::control_plane::HumanManagementProjectMutationReceipt,
    cutex::agent_management::AgentManagementError,
> {
    cutex::personal_assistants::boundaries::project_mutation(request).map_err(|e| {
        if e.is::<cutex::personal_assistants::Fault>() {
            cutex::agent_management::AgentManagementError::Conflict("personal_assistant_lifecycle_managed")
        } else {cutex::agent_management::AgentManagementError::PersistenceUnavailable}
    })?;
    project_member_lifecycle::execute(principal, request)
}

#[path = "project_member_lifecycle.rs"]
mod project_member_lifecycle;

pub(super) fn start_project_member_recovery() -> std::io::Result<()> {
    project_member_lifecycle::start_recovery()
}

fn execute_personal_assistant_project_lifecycle(
    principal:&cutex::management::control_plane::HumanManagementPrincipal,
    request:&cutex::management::control_plane::HumanManagementProjectMutationRequest,
)->Result<cutex::management::control_plane::HumanManagementProjectMutationReceipt,cutex::agent_management::AgentManagementError> {
    management_agent_provider()?.execute_project_mutation_for_management(principal, request)
}

struct ManagementProjectRuntimeObserver {
    sessions: std::sync::Arc<cutex::session::model::CutexSessionStore>,
    live_agents: Vec<cutex::agent_bus::model::AgentBusAgent>,
    native_versions: Option<cutex::launch::version_registry::NativeVersionRegistry>,
}

impl ManagementProjectRuntimeObserver {
    fn load() -> Result<Self, cutex::agent_management::AgentManagementError> {
        Ok(Self {
            sessions: cutex::session::store::load_cutex_session_store_shared().map_err(|_| {
                cutex::agent_management::AgentManagementError::PersistenceUnavailable
            })?,
            live_agents: cutex::agent_bus::client::agent_bus_fetch_agents_if_healthy(
                &cutex::config::store::load_codez_config(),
            ),
            native_versions: cutex::launch::version_registry::load_relaxed(),
        })
    }
}

impl cutex::agent_management::ProjectRuntimeObserver for ManagementProjectRuntimeObserver {
    fn observe(
        &self,
        cutex_session_id: &cutex::role_revision::CutexSessionId,
    ) -> Result<
        cutex::agent_management::AgentRuntimeObservation,
        cutex::agent_management::AgentManagementError,
    > {
        use cutex::agent_management::{AgentManagementError, AgentRuntimeObservation};
        let record = self
            .sessions
            .sessions
            .get(cutex_session_id.as_str())
            .ok_or(AgentManagementError::NotFound("durable_session_not_found"))?;
        let native_session_id = record
            .codex_session_id
            .clone()
            .ok_or(AgentManagementError::NotFound("native_session_not_found"))?;
        let mut runtime_agent_ids = self
            .live_agents
            .iter()
            .filter(|agent| agent.cutex_session_id.as_deref() == Some(cutex_session_id.as_str()))
            .map(|agent| agent.id.clone())
            .collect::<Vec<_>>();
        runtime_agent_ids.sort();
        Ok(AgentRuntimeObservation {
            cutex_session_id: cutex_session_id.clone(),
            native_session_id,
            active: !cutex::agent_management::agent_execution_blocked(&record),
            cwd: cutex::session::service::cutex_session_launch_cwd(record).to_string(),
            profile: record.profile.clone().unwrap_or_default(),
            runtime_backend: serde_json::to_value(record.runtime_backend)
                .ok()
                .and_then(|value| value.as_str().map(str::to_string))
                .unwrap_or_default(),
            model: record.model_defaults.clone().unwrap_or_default(),
            reasoning: record.reasoning_defaults.clone().unwrap_or_default(),
            permissions: record.permission_defaults.clone().unwrap_or_default(),
            approval_policy: record.approval_policy.clone().unwrap_or_default(),
            sandbox_mode: record.sandbox_mode.clone().unwrap_or_default(),
            groups: record.agent_groups.clone(),
            runtime_generation: record.runtime_generation,
            runtime_version: record
                .app_server_runtime
                .as_ref()
                .and_then(|binding| {
                    self.native_versions
                        .as_ref()
                        .and_then(|registry| registry.runtime_version_for_pid(binding.pid))
                })
                .or_else(|| {
                    record
                        .runtime_pid
                        .and_then(|pid| {
                            self.native_versions
                                .as_ref()
                                .and_then(|registry| registry.runtime_version_for_pid(pid))
                        })
                })
                .or_else(|| {
                    record
                        .explicit_launch
                        .as_ref()
                        .and_then(|contract| {
                            self.native_versions.as_ref().and_then(|registry| {
                                registry.runtime_version_for_launch_contract(contract)
                            })
                        })
                }),
            runtime_agent_ids,
            app_server_runtime: record.app_server_runtime.is_some(),
            agent_bus_endpoint_ids: Vec::new(),
        })
    }
}

fn load_management_bootstrap_state(
    cutex_session_id: &str,
    runtime_generation: u64,
    bus_window: Option<&cutex::management::v2::agent_bus_state::history::Window>,
) -> anyhow::Result<serde_json::Value> {
    let bus = cutex::management::v2::agent_bus_state::agent_bus_message_repository()?;
    let bus = if let Some(window) = bus_window {
        bus.bounded_bootstrap(cutex_session_id, window)?
    } else {
        serde_json::json!({"agentBusMessages": bus.snapshot(cutex_session_id)?,
            "agentBusSentMessages": bus.sent_snapshot(cutex_session_id, 200)?})
    };
    let mut state = serde_json::json!({
        "userInputQueue": cutex::management::v2::user_input::user_input_repository()?
            .snapshot(cutex_session_id)?,
        "userInputQueuePause": cutex::management::v2::user_input::user_input_repository()?
            .pause_state(cutex_session_id)?,
        "admission": cutex::management::v2::user_input::user_input_repository()?
            .admission(cutex_session_id)?,
        "asksPaused": cutex::asks::control::pause_state_default(cutex_session_id),
        "pendingServerRequests": cutex::management::v2::server_requests::snapshot(
            cutex_session_id,
            runtime_generation,
        )?,
    });
    state.as_object_mut().expect("bootstrap state object").extend(bus.as_object().expect("bus state object").clone());
    Ok(state)
}

/// Whole-store compare-and-swap attempts for one Management session
/// mutation. The store CAS is store-wide: any other writer (runtime
/// reconciliation, activity, a second Agent) advances the store revision, so
/// a lost CAS is retried here on a fresh read instead of reaching the client
/// as `event_persistence_unavailable` (r252). A client's `expectedRevision`
/// is checked against every fresh read and stays a `revision_conflict`.
const SESSION_MUTATION_STORE_CAS_ATTEMPTS: u32 = 5;

pub(super) fn mutate_management_v2_session(
    cutex_session_id: &str,
    method: &str,
    params: serde_json::Value,
) -> Result<serde_json::Value, cutex::management::v2::user_input::UserInputExecutionError> {
    mutate_management_v2_session_with_commit(
        cutex_session_id,
        method,
        params,
        |store, key, metadata_before| match metadata_before {
            Some(before) => cutex::session::im_bridge::persist_session_metadata(store, key, before),
            None => cutex::session::service::persist_cutex_session_store_and_im_record(store, key),
        },
    )
}

/// [`mutate_management_v2_session`] with the store commit injected (tests
/// put a concurrent writer between the read and the commit).
pub(super) fn mutate_management_v2_session_using(
    cutex_session_id: &str,
    method: &str,
    params: serde_json::Value,
    mut persist: impl FnMut(&cutex::session::model::CutexSessionStore, &str) -> anyhow::Result<()>,
) -> Result<serde_json::Value, cutex::management::v2::user_input::UserInputExecutionError> {
    mutate_management_v2_session_with_commit(cutex_session_id, method, params,
        |store, key, _| persist(store, key))
}

fn mutate_management_v2_session_with_commit(
    cutex_session_id: &str,
    method: &str,
    params: serde_json::Value,
    mut persist: impl FnMut(&cutex::session::model::CutexSessionStore, &str,
        Option<&cutex::session::model::CutexSessionRecord>) -> anyhow::Result<()>,
) -> Result<serde_json::Value, cutex::management::v2::user_input::UserInputExecutionError> {
    let _runtime_reference = cutex::runtime::reference_guard::acquire_shared().map_err(runtime_mutation_error)?;
    // Take the session capability before the whole-store lifecycle barrier.
    // Nested HTTP/profile/offline-start calls retain the same execution token.
    // r290 P9: aliases must reserve the same lane as a conditional kit restore
    // before taking the global barrier, including an already-offline stop.
    let canonical = cutex::session::store::with_cutex_session_store(|store| {
        cutex::session::service::cutex_session_key_for_user_id(store, cutex_session_id)
    }).map_err(session_mutation_persistence_error)?;
    let cutex_session_id = canonical.as_deref().unwrap_or(cutex_session_id);
    let lane = cutex::management::v2::user_input::session_input_lock(cutex_session_id)
        .map_err(session_mutation_invalid_error)?;
    let _operation = lane.reserve().map_err(|error| session_mutation_invalid_error(error.into()))?;
    // Stopping is the safe state: an unconfirmed same-service recovery must
    // never hold the owner's offline. Every other mutation waits for it.
    let owner_stop = matches!(method, "cutex/runtime/offline" | "cutex/runtime/offline-cleanup");
    if owner_stop {
        require_same_service_switch_stop_allowed(cutex_session_id)?;
    } else {
        require_same_service_switch_idle(cutex_session_id)?;
    }
    if cutex::management::v2::workspace_migrations::blocks_admission(cutex_session_id)
        .map_err(session_mutation_persistence_error)?
    {
        return Err(workspace_migration_pending());
    }
    let cleanup_idle = method == "cutex/runtime/offline-cleanup";
    let method = if cleanup_idle { "cutex/runtime/offline" } else { method };
    if matches!(
        method,
        "cutex/runtime/online" | "cutex/runtime/offline" | "cutex/runtime/close"
    ) {
        // Open, warm and eventually drop the reader outside the global
        // mutation lane. Failure cannot turn a conditional stop into a stop
        // without evidence. The locked path first checks the generation.
        let mut pause_probe = if method == "cutex/runtime/offline" && !params["maintenanceStop"].is_null()
            && cutex::management::users::caller_is_owner()
        {
            cutex::asks::store::AskStore::open_default()
                .and_then(|store| store.prepare_maintenance_pause(cutex_session_id)).ok()
        } else { None };
        let mut stopped_claude = None;
        let result = with_probed_runtime_mutation(
            || {
                if method == "cutex/runtime/offline" && params["requireIdle"] == true {
                    prepare_idle_stop(cutex_session_id, &params, cleanup_idle)
                } else {
                    Ok(None)
                }
            },
            |idle_probe, admission| {
                let result = mutate_management_v2_runtime_with_probe(
                    cutex_session_id, method, &params, idle_probe.as_ref(), cleanup_idle, pause_probe.as_mut(),
                    &mut stopped_claude, Some(admission),
                );
                note_runtime_intent(cutex_session_id, method, &result);
                if owner_stop && result.is_ok() {
                    settle_same_service_recovery_after_stop(cutex_session_id);
                }
                result
            },
        );
        // Keep the session reservation for the stop token and any Claude
        // teardown, with the global mutation lane already released.
        let stop_token = if result.is_ok() && matches!(method, "cutex/runtime/offline" | "cutex/runtime/close") {
            cutex::management::v2::record_runtime_stop(cutex_session_id).map_err(|error|
                session_mutation_persistence_uncertain(format!("recording runtime stop intent: {error:#}")))
        } else {
            Ok(())
        };
        let result = finish_claude_stop(stopped_claude, result);
        return result.and_then(|result| stop_token.map(|()| result));
    }
    let _guard = MANAGEMENT_V2_SESSION_MUTATION_LOCK
        .get_or_init(OperationLane::new)
        .lock()
        .map_err(|_| session_mutation_invalid("management v2 session mutation lock poisoned"))?;
    if matches!(method, "cutex/session/retire" | "cutex/session/restore" | "cutex/session/retire-account-idle" | "cutex/session/retire-cleanup-idle") {
        drop(_guard);
        return archive_management_v2_session(cutex_session_id, method, &params, _operation);
    }
    let mut attempt = 1;
    loop {
        match apply_management_v2_session_mutation(cutex_session_id, method, &params, &mut persist)? {
            SessionMutationAttempt::Committed(result) => return Ok(result),
            SessionMutationAttempt::StoreChanged(error) => {
                if attempt >= SESSION_MUTATION_STORE_CAS_ATTEMPTS {
                    return Err(session_mutation_persistence_error(error.context(format!(
                        "session store kept changing over {SESSION_MUTATION_STORE_CAS_ATTEMPTS} attempts"
                    ))));
                }
                checked_operation!(RetrySleep, std::thread::sleep(std::time::Duration::from_millis(5 * u64::from(attempt))));
                attempt += 1;
            }
        }
    }
}

/// One read-apply-commit pass of a session mutation. Nothing is written
/// unless it returns `Committed`; `StoreChanged` means the store-wide CAS was
/// lost and the whole pass can be repeated on a fresh read.
enum SessionMutationAttempt {
    Committed(serde_json::Value),
    StoreChanged(anyhow::Error),
}

fn is_store_revision_conflict(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<cutex::session::store::CutexSessionStoreRevisionConflict>()
        .is_some()
}

pub(crate) fn check_codex_profile_family(
    record: &cutex::session::model::CutexSessionRecord,
    requested: Option<&str>,
) -> Result<Option<String>, cutex::management::v2::user_input::UserInputExecutionError> {
    if record.claude_session.is_some() { return Ok(None); }
    let profiles=cutex::profiles::settings_api::load_store().map_err(session_mutation_invalid_error)?;
    let config=cutex::config::store::load_codez_config_checked().map_err(session_mutation_invalid_error)?;
    let launched=record.app_server_runtime.as_ref().and_then(|binding|binding.current_launched_profile());
    let named=record.profile.is_some()||launched.is_some()
        || record.app_server_runtime.as_ref().is_some_and(|binding|binding.launched_profile.is_some()||binding.launched_profile_id.is_some());
    let current=record.profile.as_deref().into_iter().chain(launched.as_deref())
        .find_map(|name|cutex::profiles::settings_api::find(&profiles,name))
        .or_else(||(!named).then(||config.default_profile.as_deref().and_then(|name|cutex::profiles::settings_api::find(&profiles,name))).flatten());
    let family=record.provider_family.clone()
        .or_else(||current.map(|p|cutex::profiles::providers::provider_family(p).0));
    // An unbound session still retains its conversation family for a later set.
    let Some(next)=requested.or(config.default_profile.as_deref()) else {return Ok(family);};
    let next=cutex::profiles::settings_api::find(&profiles,next)
        .ok_or_else(||session_mutation_invalid(if requested.is_none() {
            "cannot clear profile: the configured global default profile no longer exists; choose a compatible Codex default first"
        } else { "target profile not found" }))?;
    if next.cli_kind!=cutex::profiles::model::CliKind::Codex {
        return Err(session_mutation_invalid(if requested.is_none() {
            "cannot clear profile: the global default is not a Codex profile; choose a compatible Codex default first"
        } else { "Codex sessions require a Codex profile" }));
    }
    if let Some(family)=family.as_deref() {
        cutex::management::v2::profile_switch::conversation_family_gate(record.profile.as_deref().or(launched.as_deref()).unwrap_or("previous profile"),family,next)?;
    } else if let Some(current)=current {
        cutex::management::v2::profile_switch::family_gate(current,next)?;
    } else if named && cutex::management::users::current_principal().is_some_and(|p|!p.is_owner()) {
        return Err(session_mutation_invalid("the source profile was deleted; the owner must repair its profile binding"));
    }
    // A deleted source profile has no trustworthy family to compare. Let the
    // owner repair that broken binding instead of permanently trapping it.
    Ok(Some(cutex::profiles::providers::provider_family(next).0))
}

/// DSH freezes runtime selection at creation. Keep generic Codex mutations
/// from changing only the record while its DSH launch binding remains fixed.
fn guard_dsh_session_mutation(
    record: &CutexSessionRecord,
    method: &str,
    params: &serde_json::Value,
) -> Result<(), cutex::management::v2::user_input::UserInputExecutionError> {
    if record.runtime_backend != cutex::session::model::CutexSessionRuntimeBackend::Dsh
        && record.dsh_session.is_none()
    {
        return Ok(());
    }
    let unsupported = |feature: &str, message: &str| {
        let mut error = session_mutation_invalid(message);
        error.code = "unsupported_runtime_feature".into();
        error.details = serde_json::json!({
            "unsupported":true, "runtime":record.dsh_session.as_ref().map_or("dsh", |session| session.flavor.runtime_name()), "feature":feature, "method":method,
        });
        error
    };
    match method {
        "cutex/session/profile/set" | "cutex/session/profile/clear" | "cutex/session/profile/switch" => {
            Err(unsupported("profileBinding", "DSH profile binding is fixed at creation; create a new session to use another profile"))
        }
        "cutex/session/defaults/update" => {
            let patch = params.get("patch").and_then(serde_json::Value::as_object)
                .ok_or_else(|| session_mutation_invalid("defaults patch must be an object"))?;
            // Groups are independent of the immutable native/runtime selection.
            // Permission settings reach DSH at the next start (session patch
            // + cutex plugin, also for a resumed session), like a stock
            // runtime's stored defaults. Reject unknown fields too, rather
            // than reporting success for a setting the DSH launcher ignores.
            let fields: Vec<&str> = patch.keys().map(String::as_str)
                .filter(|field| !matches!(*field, "groups" | "sandboxMode" | "approvalPolicy" | "permissions" | "memoryInjection")).collect();
            if fields.is_empty() { return Ok(()); }
            let mut error = unsupported("sessionDefaults", "DSH runtime, model and reasoning effort are fixed at creation");
            error.details["fields"] = serde_json::json!(fields);
            Err(error)
        }
        _ => Ok(()),
    }
}

fn session_metadata_result(record: &CutexSessionRecord) -> serde_json::Value {
    serde_json::json!({
        "cutexSessionId": record.cutex_session_id,
        "displayName": cutex::session::metadata::cutex_session_presented_name(record),
        "displayNameOverride": record.display_name_override,
        "note": record.note,
        "avatar": record.avatar,
        "avatarPicture": cutex::session::model::session_avatar_picture(record),
        "avatarMode": record.avatar_mode,
        "badge": record.badge,
    })
}

fn apply_management_v2_session_mutation(
    cutex_session_id: &str,
    method: &str,
    params: &serde_json::Value,
    persist: &mut impl FnMut(&cutex::session::model::CutexSessionStore, &str,
        Option<&cutex::session::model::CutexSessionRecord>) -> anyhow::Result<()>,
) -> Result<SessionMutationAttempt, cutex::management::v2::user_input::UserInputExecutionError> {
    use cutex::management::v2::user_input::UserInputExecutionError;
    use cutex::session::model::parse_cutex_session_runtime_backend;
    use cutex::session::service::cutex_session_key_for_user_id;
    use cutex::session::service::set_cutex_session_profile_by_key_with_expected_revision;

    let mut store = load_cutex_session_store().map_err(session_mutation_persistence_error)?;
    let key = cutex_session_key_for_user_id(&store, cutex_session_id).ok_or_else(|| {
        UserInputExecutionError {
            stage: "route".to_string(),
            code: "session_not_found".to_string(),
            message: "the durable cutex session does not exist".to_string(),
            retryable: false,
            details: serde_json::json!({ "cutexSessionId": cutex_session_id }),
            outcome_unknown: false,
        }
    })?;
    // The client's fence, against this read: a retry after a lost store CAS
    // never applies over a change to this session the client has not seen.
    // Metadata updates check it per field below.
    if let (Some(expected), Some(record), false) = (
        optional_expected_revision(params)?,
        store.sessions.get(&key),
        method == "cutex/session/metadata/update",
    ) {
        if record.durable_revision() != expected {
            return Err(session_revision_conflict(expected, record.durable_revision()));
        }
    }
    guard_dsh_session_mutation(
        store.sessions.get(&key).expect("session resolved above"), method, params,
    )?;
    if matches!(
        method,
        "cutex/session/profile/set" | "cutex/session/profile/clear"
            | "cutex/session/profile/switch"
    ) {
        let target = store.sessions.get(&key).ok_or_else(|| {
            session_mutation_invalid("cutex session disappeared during profile mutation")
        })?;
        // Optional fence: omitted applies to the current revision.
        let expected_revision = optional_expected_revision(&params)?
            .unwrap_or_else(|| target.durable_revision());
        if !cutex::runtime::lifecycle::cutex_session_host_is_local(
            &target.host_id,
            &cutex::platform::host::current_host_name(),
        ) {
            return Err(session_mutation_invalid(
                "profile mutation must be resolved on the target host",
            ));
        }
        // Profile switch resets the per-agent model/effort to the target defaults.
        let switch_defaults = (method == "cutex/session/profile/switch")
            .then(|| -> Result<_, cutex::management::v2::user_input::UserInputExecutionError> {
                let field = |key: &str| match params.get(key) {
                    None | Some(serde_json::Value::Null) => Ok(None),
                    Some(serde_json::Value::String(value)) if !value.trim().is_empty() => {
                        Ok(Some(value.trim().to_string()))
                    }
                    Some(_) => Err(session_mutation_invalid(&format!(
                        "{key} must be a non-empty string or null"
                    ))),
                };
                Ok((field("model")?, field("reasoningEffort")?))
            })
            .transpose()?;
        let mut claude_model = None;
        let provider_family;
        let profile = match method {
            "cutex/session/profile/set" | "cutex/session/profile/switch" => {
                let requested = params
                    .get("profile")
                    .and_then(serde_json::Value::as_str)
                    .ok_or_else(|| {
                        session_mutation_invalid("profile must be a non-empty string")
                    })?;
                provider_family=check_codex_profile_family(target,Some(requested))?;
                // Before the launch checks: an account change is the reason
                // a Claude session cannot take this profile.
                if let Err(mismatch) =
                    cutex::runtime::claude_accounts::check_profile_change(target, Some(requested))
                {
                    return Err(cutex::management::v2::profile_switch::claude_account_mismatch_error(&mismatch));
                }
                if target.claude_session.is_some() {
                    let (name, model) = super::launch::resolve_claude_profile_for_session(target, requested)
                        .map_err(session_mutation_invalid_error)?;
                    claude_model = Some(model);
                    Some(name)
                } else if target.explicit_launch.is_some() {
                    let mut candidate = target.clone();
                    candidate.profile = Some(requested.to_string());
                    if let Some((model, reasoning)) = &switch_defaults {
                        candidate.model_defaults = model.clone();
                        candidate.reasoning_defaults = reasoning.clone();
                    }
                    cutex::launch::stock::current_configuration(&candidate)
                        .map_err(session_mutation_invalid_error)?;
                    Some(requested.to_string())
                } else {
                    Some(
                        super::launch::resolve_launch_profile_override(requested)
                            .map_err(session_mutation_invalid_error)?
                            .account
                            .name,
                    )
                }
            }
            "cutex/session/profile/clear" => {
                provider_family=check_codex_profile_family(target,None)?;
                None
            },
            _ => unreachable!(),
        };
        // A Claude session stays on the Claude account it was created on.
        if let Err(mismatch) =
            cutex::runtime::claude_accounts::check_profile_change(target, profile.as_deref())
        {
            return Err(cutex::management::v2::profile_switch::claude_account_mismatch_error(&mismatch));
        }
        let outcome = set_cutex_session_profile_by_key_with_expected_revision(
            &mut store,
            &key,
            profile.clone(),
            expected_revision,
        )
        .map_err(|error| {
            let current = store
                .sessions
                .get(&key)
                .map(|record| record.durable_revision());
            if current.is_some_and(|current| current != expected_revision) {
                session_revision_conflict(expected_revision, current.expect("current revision"))
            } else {
                session_mutation_invalid_error(error)
            }
        })?;
        store.sessions.get_mut(&key).expect("profile-updated session").provider_family=provider_family;
        if let Some((model, reasoning)) = &switch_defaults {
            let record = store.sessions.get_mut(&key).expect("profile-updated session");
            record.model_defaults = model.clone();
            record.reasoning_defaults = reasoning.clone();
        }
        if let Some(model) = claude_model {
            let record = store.sessions.get_mut(&key).expect("profile-updated session");
            record.claude_session.as_mut().expect("Claude session").model = model.clone();
            record.model_defaults = Some(model);
        }
        let record = store.sessions.get_mut(&key).expect("profile-updated session");
        cutex::personal_assistants::runtime_policy::prepare_profile_change(record)
            .map_err(|error| cutex::management::v2::profile_switch::assistant_profile_error(&error, "route"))?;
        refresh_stock_reasoning(record)?;
        match persist(&store, &key, None) {
            Ok(()) => {}
            Err(error) if is_store_revision_conflict(&error) => {
                return Ok(SessionMutationAttempt::StoreChanged(error));
            }
            Err(error) => {
                return Err(session_mutation_persistence_uncertain(format!("{error:#}")));
            }
        }
        return Ok(SessionMutationAttempt::Committed(serde_json::json!({
            "cutexSessionId": outcome.key,
            "revision": store.sessions.get(&key).expect("persisted session").durable_revision(),
            "configuredProfile": profile,
            "model": store.sessions[&key].claude_session.as_ref().map(|s| s.model.clone())
                .or_else(|| switch_defaults.as_ref().and_then(|(model, _)| model.clone())),
            "reasoningEffort": switch_defaults.as_ref().and_then(|(_, reasoning)| reasoning.clone()),
        })));
    }
    let record = store
        .sessions
        .get_mut(&key)
        .ok_or_else(|| UserInputExecutionError {
            stage: "route".to_string(),
            code: "session_not_found".to_string(),
            message: "the durable cutex session disappeared during mutation".to_string(),
            retryable: false,
            details: serde_json::json!({ "cutexSessionId": cutex_session_id }),
            outcome_unknown: false,
        })?;
    let mut metadata_before = None;
    let result = match method {
        "cutex/session/defaults/update" => {
            let patch = params
                .get("patch")
                .and_then(serde_json::Value::as_object)
                .ok_or_else(|| session_mutation_invalid("defaults patch must be an object"))?;
            if let Some(backend) = patch.get("backend").and_then(serde_json::Value::as_str) {
                record.runtime_backend = parse_cutex_session_runtime_backend(backend)
                    .map_err(session_mutation_invalid_error)?;
            }
            if let Some(value) = patch.get("memoryInjection") {
                record.memory_injection = value.as_bool().ok_or_else(|| session_mutation_invalid("memoryInjection must be a boolean"))?;
            }
            apply_optional_string(patch, "managedCwd", &mut record.managed_cwd)?;
            apply_optional_string(patch, "permissions", &mut record.permission_defaults)?;
            apply_optional_string(patch, "approvalPolicy", &mut record.approval_policy)?;
            apply_optional_string(patch, "sandboxMode", &mut record.sandbox_mode)?;
            cutex::runtime::args::reconcile_patched_permissions(
                record,
                patch.contains_key("permissions"),
                patch.contains_key("sandboxMode"),
            )
            .map_err(session_mutation_invalid_error)?;
            if record.claude_session.is_some() && (patch.contains_key("model") || patch.contains_key("reasoningEffort")) {
                let mut chosen_model = None;
                let mut chosen_effort = None;
                apply_optional_string(patch, "model", &mut chosen_model)?;
                apply_optional_string(patch, "reasoningEffort", &mut chosen_effort)?;
                if patch.contains_key("model") && chosen_model.is_none() {
                    return Err(session_mutation_invalid("choose an explicit Claude model"));
                }
                cutex::runtime::claude::apply_offline_launch_selection(
                    record,
                    chosen_model.as_deref(),
                    patch.contains_key("reasoningEffort").then_some(chosen_effort.as_deref()),
                ).map_err(session_mutation_invalid_error)?;
            } else {
                apply_optional_string(patch, "model", &mut record.model_defaults)?;
                apply_optional_string(patch, "reasoningEffort", &mut record.reasoning_defaults)?;
            }
            if record.explicit_launch.is_some()
                && (patch.contains_key("model") || patch.contains_key("reasoningEffort"))
            {
                // Validate the merged next-launch pair even while offline. A
                // failed edit must not persist an unlaunchable model/effort.
                cutex::launch::stock::current_configuration(record)
                    .map_err(session_mutation_invalid_error)?;
            }
            if patch.contains_key("model") || patch.contains_key("reasoningEffort") {
                refresh_stock_reasoning(record)?;
            }
            // session-fast-mode: stored for the next start / resume; clients
            // change a running thread with native thread/settings/update.
            apply_optional_string(patch, "serviceTier", &mut record.service_tier)?;
            if record.service_tier.as_deref() == Some("fast") {
                record.service_tier = Some("priority".to_string());
            }
            if let Some(args) = patch.get("cliArgs") {
                record.default_cli_args = json_string_array(args, "cliArgs")?;
            }
            if let Some(groups) = patch.get("groups") {
                record.agent_groups = normalized_string_array(groups, "groups")?;
            }
            // Claude tools take effect at the next start (the adapter gets
            // them as launch flags), so an online session keeps its tools.
            for (key, write) in [("claudeAllowWrite", true), ("claudeAllowExec", false)] {
                let Some(value) = patch.get(key) else { continue };
                let value = value
                    .as_bool()
                    .ok_or_else(|| session_mutation_invalid(&format!("{key} must be a boolean")))?;
                let claude = record
                    .claude_session
                    .as_mut()
                    .ok_or_else(|| session_mutation_invalid(&format!("{key} applies to Claude sessions only")))?;
                // Set for this session: no longer follows the profile.
                if write {
                    claude.allow_write = value;
                    claude.write_explicit = true;
                } else {
                    claude.allow_exec = value;
                    claude.exec_explicit = true;
                }
            }
            if ["managedCwd","permissions","approvalPolicy","sandboxMode","claudeAllowWrite","claudeAllowExec"]
                .iter().any(|key|patch.contains_key(*key))
                && cutex::management::users::current_principal().is_some_and(|principal|principal.is_owner()) {
                cutex::agent_management::creator_paths::owner_reapprove(record).map_err(session_mutation_invalid_error)?;
            }
            serde_json::json!({})
        }
        "cutex/session/groups/set" | "cutex/session/groups/add" | "cutex/session/groups/remove" => {
            let groups = normalized_string_array(
                params
                    .get("groups")
                    .ok_or_else(|| session_mutation_invalid("groups are required"))?,
                "groups",
            )?;
            match method {
                "cutex/session/groups/set" => record.agent_groups = groups,
                "cutex/session/groups/add" => {
                    record.agent_groups.extend(groups);
                    record.agent_groups.sort();
                    record.agent_groups.dedup();
                }
                "cutex/session/groups/remove" => {
                    record.agent_groups.retain(|group| !groups.contains(group));
                }
                _ => unreachable!(),
            }
            serde_json::json!({ "groups": record.agent_groups })
        }
        cutex::management::v2::session_avatars::INTERNAL_METHOD => {
            let sha = params["version"].as_str()
                .filter(|tag| cutex::session::model::is_session_avatar_picture_tag(tag))
                .ok_or_else(|| session_mutation_invalid("invalid picture version"))?;
            metadata_before = Some(record.clone());
            record.avatar_picture_sha256 = Some(sha.to_owned());
            record.avatar_mode = Some(cutex::session::model::CutexSessionAvatarMode::Fixed);
            session_metadata_result(record)
        }
        "cutex/session/metadata/update" => {
            let mut effective = std::borrow::Cow::Borrowed(params);
            let echo = params.get("avatar").is_some_and(cutex::session::model::is_session_avatar_picture);
            let echo_fallback = record.avatar_picture_sha256.is_some()
                && params.get("avatar").is_some_and(|avatar| *avatar == serde_json::json!(record.avatar))
                && ["displayName", "note", "badge"].iter().any(|key| params.get(key).is_some());
            if echo || echo_fallback {
                let patch = effective.to_mut().as_object_mut().expect("validated metadata object");
                patch.remove("avatar");
                if patch.get("avatarMode").is_some_and(|mode| {
                    *mode == serde_json::json!(record.avatar_mode)
                        || (echo && (mode.is_null() || mode == "fixed"))
                }) {
                    patch.remove("avatarMode");
                }
                if patch.keys().all(|key| key == "expectedRevision") {
                    let mut result = session_metadata_result(record);
                    result["revision"] = serde_json::json!(record.durable_revision());
                    result["metadataUnchanged"] = serde_json::json!(true);
                    return Ok(SessionMutationAttempt::Committed(result));
                }
            }

            // Fenced per field. Echoed read data cannot modify the picture.
            if let Some(expected) = optional_expected_revision(&effective)? {
                if !cutex::session::metadata::metadata_patch_fence_holds(record, expected, &effective) {
                    return Err(session_revision_conflict(expected, record.durable_revision()));
                }
            }
            metadata_before = Some(record.clone());
            cutex::session::metadata::apply_session_metadata_patch(record, &effective)
                .map_err(session_mutation_invalid_error)?;
            session_metadata_result(record)
        }
        "cutex/session/visibility/show" => {
            record.exposed_to_backend = true;
            serde_json::json!({})
        }
        "cutex/session/visibility/hide" => {
            record.exposed_to_backend = false;
            serde_json::json!({})
        }
        _ => {
            return Err(session_mutation_invalid(
                "unsupported session mutation method",
            ))
        }
    };
    record
        .bump_durable_revision()
        .map_err(session_mutation_persistence_error)?;
    record.updated_at = chrono::Utc::now().to_rfc3339();
    if let Some(before) = &metadata_before {
        cutex::session::metadata::note_session_metadata_changes(before, record);
    }
    match persist(&store, &key, metadata_before.as_ref()) {
        Ok(()) => {}
        Err(error) if is_store_revision_conflict(&error) => {
            return Ok(SessionMutationAttempt::StoreChanged(error));
        }
        Err(error) => return Err(session_mutation_persistence_uncertain(format!("{error:#}"))),
    }
    let revision = store
        .sessions
        .get(&key)
        .map(|record| record.durable_revision())
        .ok_or_else(|| session_mutation_invalid("cutex session disappeared after mutation"))?;
    let mut result = result;
    result
        .as_object_mut()
        .expect("session mutation result object")
        .insert("revision".to_string(), serde_json::json!(revision));
    Ok(SessionMutationAttempt::Committed(result))
}

/// `cutex/session/retire` / `cutex/session/restore` in one call. Fences are
/// optional (checked when supplied). A durable Agent is refused only while it
/// is the Director of an active project, has open task assignments, or has a
/// live launch in progress; a running runtime is stopped as part of Archive.
/// Plain (non-Agent) sessions keep the original lifecycle transaction.
/// The caller reserves only this session through the optional stop.
fn archive_management_v2_session(
    cutex_session_id: &str,
    method: &str,
    params: &serde_json::Value,
    operation_reservation: impl Sized,
) -> Result<serde_json::Value, cutex::management::v2::user_input::UserInputExecutionError> {
    let _runtime_reference = cutex::runtime::reference_guard::acquire_shared().map_err(runtime_mutation_error)?;
    use cutex::agent_management::{AgentArchiveOperation, AgentArchiveStage};
    use cutex::management::v2::user_input::UserInputExecutionError;
    let restoring = method == "cutex/session/restore";
    let account_archive = method == "cutex/session/retire-account-idle";
    let idle_archive = account_archive || method == "cutex/session/retire-cleanup-idle";
    let object = params
        .as_object()
        .ok_or_else(|| session_mutation_invalid("params must be an object"))?;
    let reason = match object.get("reason") {
        None | Some(serde_json::Value::Null) => None,
        Some(serde_json::Value::String(reason)) => Some(reason.clone()),
        Some(_) => return Err(session_mutation_invalid("reason must be a string")),
    };
    let supplied_generation = match object.get("expectedRuntimeGeneration") {
        None | Some(serde_json::Value::Null) => None,
        Some(value) => Some(
            value
                .as_u64()
                .filter(|g| *g <= cutex::management::v2::model::MAX_SAFE_SEQUENCE)
                .ok_or_else(|| {
                    session_mutation_invalid("expectedRuntimeGeneration must be a JSON-safe integer")
                })?,
        ),
    };
    let load = || -> Result<(String, cutex::session::model::CutexSessionRecord), UserInputExecutionError> {
        let store = load_cutex_session_store().map_err(session_mutation_persistence_error)?;
        let key = cutex::session::service::cutex_session_key_for_user_id_including_retired(
            &store,
            cutex_session_id,
        )
        .ok_or_else(|| UserInputExecutionError {
            stage: "route".to_string(),
            code: "session_not_found".to_string(),
            message: "the durable cutex session does not exist".to_string(),
            retryable: false,
            details: serde_json::json!({ "cutexSessionId": cutex_session_id }),
            outcome_unknown: false,
        })?;
        let record = store.sessions[&key].clone();
        Ok((key, record))
    };
    let (key, record) = load()?;
    if cutex::personal_assistants::lifecycle::protects_session(&key,Some(&record))
        .map_err(session_mutation_persistence_error)? {
        return Err(UserInputExecutionError {
            stage:"route".into(),code:"personal_assistant_lifecycle_managed".into(),
            message:"Archive or restore the whole Personal Assistant from its settings.".into(),
            retryable:false,details:serde_json::json!({"cutexSessionId":key}),outcome_unknown:false,
        });
    }
    let expected_revision = optional_expected_revision(params)?;
    if let Some(expected) = expected_revision {
        if expected != record.durable_revision() {
            return Err(session_revision_conflict(expected, record.durable_revision()));
        }
    }
    if let Some(expected) = supplied_generation {
        if expected != record.runtime_generation {
            return Err(UserInputExecutionError {
                stage: "runtime".to_string(),
                code: "revision_conflict".to_string(),
                message: format!(
                    "runtime generation conflict: expected {expected}, current {}",
                    record.runtime_generation
                ),
                retryable: true,
                details: serde_json::json!({
                    "expectedRuntimeGeneration": expected,
                    "currentRuntimeGeneration": record.runtime_generation,
                    "resyncRequired": true,
                }),
                outcome_unknown: false,
            });
        }
    }
    if record.is_retired() != restoring {
        return Err(archive_state_conflict(restoring));
    }
    if account_archive {
        let id = object.get("profileId").and_then(serde_json::Value::as_str)
            .ok_or_else(|| session_mutation_invalid("account archive requires a stable profileId"))?;
        if !cutex::profiles::lifecycle::account_archive_matches(id, &record).map_err(session_mutation_persistence_error)? {
            return Err(UserInputExecutionError {
                stage: "route".into(), code: "archive_profile_scope_changed".into(),
                message: "agent no longer belongs to the reviewed account".into(), retryable: false,
                details: serde_json::json!({}), outcome_unknown: false,
            });
        }
    }
    let durable_agent = record.agent_enabled
        && record.registration_class
            == cutex::agent_bus::model::AgentRegistrationClass::Persistent;
    if !durable_agent {
        let mut legacy = serde_json::json!({ "expectedRevision": record.durable_revision() });
        if !restoring {
            legacy["expectedRuntimeGeneration"] = serde_json::json!(record.runtime_generation);
            if let Some(reason) = &reason {
                legacy["reason"] = serde_json::json!(reason);
            }
        }
        if idle_archive {
            require_account_archive_idle(&record)?;
        }
        let method = if idle_archive { "cutex/session/retire" } else { method };
        return super::management_archive::mutate_management_v2_archive(&key, method, &legacy);
    }
    let id = cutex::role_revision::CutexSessionId::new(key.clone())
        .map_err(|_| session_mutation_invalid("invalid durable Agent ID"))?;
    let provider = management_agent_provider().map_err(archive_provider_error)?;
    let path = cutex::session::store::cutex_sessions_path()
        .map_err(session_mutation_persistence_error)?;
    if !restoring {
        // Refuse before touching the runtime.
        let blockers = provider
            .agent_archive_blockers(&id)
            .map_err(archive_provider_error)?;
        if !blockers.is_empty() {
            return Err(archive_blocked_error(&blockers));
        }
        if idle_archive {
            require_account_archive_idle(&record)?;
        } else {
            stop_runtime_before_archive(&key)?;
        }
    }
    let operation = if restoring {
        AgentArchiveOperation::Restore
    } else {
        AgentArchiveOperation::Archive
    };
    // Release the session lane before fence-first archive admission.
    drop(operation_reservation);
    let receipt = cutex::agent_management::with_archive_fence_first(None, || provider
        .archive_agent_with_fences(
            &path,
            &id,
            operation,
            reason,
            (idle_archive || (restoring && expected_revision.is_some()))
                .then_some((record.durable_revision(), record.runtime_generation)),
            &mut super::management_archive::OfflineArchiveRuntime,
        ))
        .map_err(|error| match error {
            cutex::agent_management::AgentManagementError::Conflict(
                "archive_requires_explicit_director_rotation",
            ) => provider
                .agent_archive_blockers(&id)
                .map(|blockers| archive_blocked_error(&blockers))
                .unwrap_or_else(archive_provider_error),
            error => archive_provider_error(error),
        })?;
    let record = match (receipt.stage, receipt.result) {
        (AgentArchiveStage::Committed, Some(record)) => record,
        (stage, _) => {
            return Err(UserInputExecutionError {
                stage: "runtime".to_string(),
                code: "runtime_stop_failed".to_string(),
                message: receipt
                    .error
                    .unwrap_or_else(|| format!("archive did not complete ({stage:?})")),
                retryable: true,
                details: serde_json::json!({ "lifecycleCommitted": false }),
                outcome_unknown: false,
            })
        }
    };
    let disposition = cutex::agent_management::agent_archive_disposition(
        &provider.store().snapshot().map_err(archive_provider_error)?, &record,
    ).map_err(archive_provider_error)?;
    Ok(serde_json::json!({
        "cutexSessionId": record.cutex_session_id,
        "revision": record.durable_revision(),
        "lifecycle": record.archive_state.label(),
        "runtimeGeneration": record.runtime_generation,
        "status": "offline",
        "retiredAt": record.retired_at,
        "archiveKind": disposition.archive_kind,
        "restorable": disposition.restorable,
    }))
}

fn require_account_archive_idle(record: &cutex::session::model::CutexSessionRecord)
    -> Result<(), cutex::management::v2::user_input::UserInputExecutionError>
{
    if record.pending_launch_id.is_some() || record.app_server_launch_claim_id.is_some() {
        return Err(runtime_not_idle(record));
    }
    super::management_archive::ensure_archive_runtime_offline(record)
        .map_err(|_| runtime_not_idle(record))
}

/// Clears a dead launch claim, then stops a running runtime through the
/// ordinary offline path. A live launch in progress is refused.
pub(super) fn stop_runtime_before_archive(
    key: &str,
) -> Result<(), cutex::management::v2::user_input::UserInputExecutionError> {
    cutex::platform::lock_accounting::check_slow_operation(cutex::platform::lock_accounting::SlowOperation::RuntimeStop);
    if let Err(error) = auto_clear_dead_launch_claim(key) {
        if cutex::asks::pause_admission::is_deferred(&error) {
            return Err(cutex::management::v2::server::admission_busy_user_input_error("runtime", error));
        }
        if let Some(failed) = cutex::management::v2::server::launch_stop_failed_user_input_error("runtime", &error) {
            return Err(failed);
        }
        eprintln!("archive: launch claim check failed for {key}: {error:#}");
    }
    let store = load_cutex_session_store().map_err(session_mutation_persistence_error)?;
    let Some(record) = store.sessions.get(key) else {
        return Ok(());
    };
    if record.app_server_launch_claim_id.is_some() {
        return Err(archive_provider_error(
            cutex::agent_management::AgentManagementError::Conflict(
                "archive_runtime_launch_in_progress",
            ),
        ));
    }
    let online = super::management_archive::archive_runtime_looks_online(record)
        .map_err(session_mutation_persistence_error)?;
    if online {
        let stopped = mutate_management_v2_runtime(
            key,
            "cutex/runtime/offline",
            &serde_json::json!({ "force": true, "expectedRuntimeGeneration": record.runtime_generation }),
        )?;
        if stopped.get("status").and_then(serde_json::Value::as_str) != Some("offline") {
            return Err(cutex::management::v2::user_input::UserInputExecutionError {
                stage: "runtime".to_string(),
                code: "runtime_stop_failed".to_string(),
                message: "the runtime did not stop; the agent was not archived".to_string(),
                retryable: true,
                details: serde_json::json!({ "lifecycleCommitted": false, "stop": stopped }),
                outcome_unknown: false,
            });
        }
    }
    Ok(())
}

fn archive_state_conflict(
    restoring: bool,
) -> cutex::management::v2::user_input::UserInputExecutionError {
    let (code, message) = if restoring {
        ("already_active", "the cutex session is already active")
    } else {
        ("already_retired", "the cutex session is already retired")
    };
    cutex::management::v2::user_input::UserInputExecutionError {
        stage: "route".to_string(),
        code: code.to_string(),
        message: message.to_string(),
        retryable: false,
        details: serde_json::json!({}),
        outcome_unknown: false,
    }
}

fn archive_blocked_error(
    blockers: &cutex::agent_management::AgentArchiveBlockers,
) -> cutex::management::v2::user_input::UserInputExecutionError {
    // r219: the only blocker is the Agent Management Director authority.
    let message = format!(
        "this agent is the Director of active project(s) {}; set another Director or archive the project first",
        blockers
            .director_projects
            .iter()
            .map(|p| p.as_str())
            .collect::<Vec<_>>()
            .join(", ")
    );
    cutex::management::v2::user_input::UserInputExecutionError {
        stage: "authorization".to_string(),
        code: "archive_blocked_by_director".to_string(),
        message,
        retryable: false,
        details: serde_json::to_value(blockers).unwrap_or_default(),
        outcome_unknown: false,
    }
}

fn archive_provider_error(
    error: cutex::agent_management::AgentManagementError,
) -> cutex::management::v2::user_input::UserInputExecutionError {
    use cutex::agent_management::AgentManagementError;
    if let AgentManagementError::NameConflict(error) = &error {
        return cutex::management::v2::user_input::UserInputExecutionError {
            stage: "route".into(), code: error.code.into(), message: error.message.clone(),
            retryable: false, details: error.details.clone(), outcome_unknown: false,
        };
    }
    // r271: busy host fence / busy agent lane: nothing was archived; retry.
    if matches!(error, AgentManagementError::HostBusy(_)) {
        return cutex::management::v2::server::admission_busy_user_input_error("runtime", anyhow::anyhow!("{error}"));
    }
    let (stage, code, retryable) = match &error {
        AgentManagementError::Conflict("archive_runtime_launch_in_progress") => {
            ("runtime", "launch_in_progress", true)
        }
        AgentManagementError::Conflict("permanent_retirement_is_not_restorable") => {
            ("route", "permanently_closed", false)
        }
        AgentManagementError::Conflict("archive_state_conflict") => {
            ("route", "archive_state_conflict", false)
        }
        AgentManagementError::Conflict("archive_confirmation_stale") => {
            ("route", "revision_conflict", true)
        }
        AgentManagementError::Conflict("requires_exact_persistent_durable_agent") => {
            ("route", "not_a_durable_agent", false)
        }
        AgentManagementError::PersistenceUnavailable => {
            ("route", "event_persistence_unavailable", true)
        }
        _ => ("route", "archive_failed", false),
    };
    let message = match code {
        "permanently_closed" => "This agent was permanently retired and cannot be restored. Soft-archived agents can be restored.",
        "launch_in_progress" => "This agent is still starting. Wait for startup to finish, then try archiving again.",
        "archive_state_conflict" => "This agent's archive state changed. Refresh it before trying again.",
        "not_a_durable_agent" => "Only a saved, persistent agent can be archived or restored.",
        "event_persistence_unavailable" => "The host could not save the archive operation. Check host storage before trying again.",
        _ => return cutex::management::v2::user_input::UserInputExecutionError {
            stage: stage.to_string(), code: code.to_string(), message: error.to_string(), retryable,
            details: serde_json::json!({}), outcome_unknown: false,
        },
    };
    cutex::management::v2::user_input::UserInputExecutionError {
        stage: stage.to_string(), code: code.to_string(), message: message.to_string(), retryable,
        details: serde_json::json!({}), outcome_unknown: false,
    }
}

/// Durable online intent for restore after an unclean stop
/// (`session::runtime_intent`): a runtime that came online is intended
/// online; a requested offline / close drops the intent. Process death never
/// reaches here.
fn note_runtime_intent(
    cutex_session_id: &str,
    method: &str,
    result: &Result<serde_json::Value, cutex::management::v2::user_input::UserInputExecutionError>,
) {
    let Ok(result) = result else {
        return;
    };
    let online = method == "cutex/runtime/online";
    if online && result["status"] != "online" {
        return;
    }
    if !online && !matches!(method, "cutex/runtime/offline" | "cutex/runtime/close") {
        return;
    }
    // Requests may name a session by a short id: key by the durable id.
    let key = load_cutex_session_store()
        .ok()
        .and_then(|store| cutex::session::service::cutex_session_key_for_user_id(&store, cutex_session_id))
        .unwrap_or_else(|| cutex_session_id.to_string());
    if online {
        cutex::session::runtime_intent::note_online(&key)
    } else {
        cutex::session::runtime_intent::note_offline(&key)
    }
}

pub(crate) fn online_management_v2_session(
    owner: Option<&cutex::management::control_plane::HumanManagementPrincipal>,
    id: &str,
    params: serde_json::Value,
) -> Result<serde_json::Value, cutex::management::v2::user_input::UserInputExecutionError> {
    require_same_service_switch_idle(id)?;
    let offline_submit = params.get(cutex::management::v2::EXPECTED_RUNTIME_STOP);
    let result = runtime_pa_preflight(id).and_then(|()| {
        let start = || online_management_v2_session_inner(owner, id, params.clone());
        // The outer submit worker owns its retry budget. Each attempt checks
        // the original stop token again and releases the guards before backoff.
        if let Some(expected_stop) = offline_submit {
            return with_runtime_stop_fence(id, expected_stop, start);
        }
        let start = || with_runtime_updated_at_fence(id, params.get("expectedRuntimeUpdatedAt"), start);
        if owner.is_some() {
            cutex::management::v2::server::retry_owner_online_admission(id, start)
        } else {
            start()
        }
    });
    log_runtime_contention("online", &result);
    note_runtime_intent(id, "cutex/runtime/online", &result);
    result
}

pub(super) fn runtime_pa_preflight(id: &str) -> Result<(), cutex::management::v2::user_input::UserInputExecutionError> {
    let started = Instant::now();
    runtime_phase(cutex::personal_assistants::lifecycle::preflight_runtime_start(id), "pa_preflight", started)
        .map_err(runtime_mutation_error)
}

fn log_runtime_contention<T>(
    entry: &str,
    result: &Result<T, cutex::management::v2::user_input::UserInputExecutionError>,
) {
    if let Err(error) = result {
        if let Some(diagnostic) = error.details.get("sqliteContention").and_then(serde_json::Value::as_str) {
            eprintln!("cutex runtime {entry}: {diagnostic}");
        }
    }
}

// Reserve the reentrant session lane across comparison and launch.
fn with_runtime_updated_at_fence<T>(
    id: &str,
    expected: Option<&serde_json::Value>,
    run: impl FnOnce() -> Result<T, cutex::management::v2::user_input::UserInputExecutionError>,
) -> Result<T, cutex::management::v2::user_input::UserInputExecutionError> {
    let Some(expected) = expected else { return run(); };
    let expected = expected.as_str().filter(|value| !value.is_empty() && value.len() <= 128)
        .ok_or_else(|| session_mutation_invalid("expectedRuntimeUpdatedAt must be a non-empty string of at most 128 bytes"))?;
    with_runtime_launch_fence(id, |record| {
        if record.updated_at != expected {
            return Err(cutex::management::v2::user_input::UserInputExecutionError {
                stage:"route".into(), code:"revision_conflict".into(),
                message:"session changed after the kit's confirmed stop".into(),
                retryable:false, outcome_unknown:false,
                details:serde_json::json!({"reason":"runtime_intent_changed","expectedRuntimeUpdatedAt":expected,
                                           "currentRuntimeUpdatedAt":record.updated_at}),
            });
        }
        Ok(())
    }, run)
}

fn with_runtime_stop_fence<T>(
    id: &str,
    expected: &serde_json::Value,
    run: impl FnOnce() -> Result<T, cutex::management::v2::user_input::UserInputExecutionError>,
) -> Result<T, cutex::management::v2::user_input::UserInputExecutionError> {
    let expected: Option<uuid::Uuid> = serde_json::from_value(expected.clone())
        .map_err(|_| session_mutation_invalid("invalid offline submit stop token"))?;
    with_runtime_launch_fence(id, |record| {
        cutex::management::v2::check_offline_submit_stop(id, expected, record.last_runtime_stop)
    }, run)
}

fn with_runtime_launch_fence<T>(
    id: &str,
    check: impl FnOnce(&CutexSessionRecord) -> Result<(), cutex::management::v2::user_input::UserInputExecutionError>,
    run: impl FnOnce() -> Result<T, cutex::management::v2::user_input::UserInputExecutionError>,
) -> Result<T, cutex::management::v2::user_input::UserInputExecutionError> {
    let _reference = cutex::runtime::reference_guard::acquire_shared().map_err(runtime_mutation_error)?;
    let current = cutex::session::store::shared_session_row(id).map_err(session_mutation_persistence_error)?
        .ok_or_else(|| session_mutation_invalid("cutex session not found"))?;
    let key = current.cutex_session_id.clone();
    let lane = cutex::management::v2::user_input::session_input_lock(&key)
        .map_err(session_mutation_invalid_error)?;
    let _reservation = lane.reserve().map_err(|error| session_mutation_invalid_error(error.into()))?;
    let record = cutex::session::store::shared_session_row(&key).map_err(session_mutation_persistence_error)?
        .ok_or_else(|| session_mutation_invalid("agent disappeared"))?;
    check(&record)?;
    run()
}

/// Trusted daemon auto-wake provenance. This is deliberately a separate
/// internal entry, not a field in owner/agent HTTP params. Reconnect and
/// explicit owner maintenance keep using online_management_v2_session.
pub(crate) fn automatic_online_management_v2_session(
    id:&str,
) -> Result<serde_json::Value,cutex::management::v2::user_input::UserInputExecutionError> {
    automatic_online_if_intended(id, || Ok(true))
}

pub(super) fn automatic_online_if_intended(
    id: &str, intended: impl FnOnce() -> anyhow::Result<bool>,
) -> Result<serde_json::Value,cutex::management::v2::user_input::UserInputExecutionError> {
    let result = runtime_pa_preflight(id).and_then(|()| automatic_online_checked(id, intended,
        |key, params, admission| mutate_admitted_runtime(key, "cutex/runtime/online", params, Some(admission))));
    log_runtime_contention("auto_wake", &result);
    note_runtime_intent(id,"cutex/runtime/online",&result);
    result
}

/// Reserve the same session lane as an owner stop or setting change while
/// claiming the boot attempt and invoking the ordinary managed-start fences.
pub(super) fn boot_online_management_v2_session(
    epoch: &str, id: &str, attempt: &mut super::management::restore::Attempt<'_>,
) -> anyhow::Result<super::management::restore::Next> {
    use super::management::restore::Next;
    use cutex::session::runtime_intent;
    let Some(_dispatch) = cutex::maintenance::reserve_background_dispatch()? else {
        return Ok(Next::Busy);
    };
    let maintenance = runtime_intent::reserve_boot_online_admission()?;
    // Keep the runtime-reference fence before the session lane, as on the
    // ordinary online path. Its nested shared acquisition is reentrant.
    let _reference = maintenance.as_ref()
        .map(|_| cutex::runtime::reference_guard::acquire_shared()).transpose()?;
    let lane = cutex::management::v2::user_input::session_input_lock(id)?;
    let _reservation = match lane.try_lock() {
        Ok(reservation) => reservation,
        Err(cutex::management::v2::session_coordination::ReservationError::WouldBlock) => return Ok(Next::Busy),
        Err(error) => return Err(error.into()),
    };
    let record = cutex::session::store::shared_session_row(id)?;
    if cutex::app_server::runtime::acp_daemon_stopping() {
        return Ok(Next::Done);
    }
    let Some(record) = record else {
        runtime_intent::claim_boot_online(epoch, id)?;
        return Ok(Next::Done);
    };
    if let Some(token) = record.workspace_migration_id.filter(|_| {
        maintenance.is_some() && cutex::management::v2::workspace_migrations::blocks_runtime(&record)
    }) {
        if !runtime_intent::pending_boot_online(epoch)?.contains(id) {
            return Ok(Next::Done);
        }
        return attempt.held(token, || {
            if !cutex::agent_management::agent_execution_blocked(&record)
                && record.effective_auto_online_on_boot()
                && super::management::migration_timeout_eligible(&record)?
            {
                runtime_intent::fail_pending_boot_online(epoch, id, super::management::WORKSPACE_RESTORE_TIMEOUT)?;
            }
            Ok(())
        });
    }
    if cutex::agent_management::agent_execution_blocked(&record)
        || !record.effective_auto_online_on_boot()
        || runtime_intent::record_online(&record)
    {
        runtime_intent::claim_boot_online(epoch, id)?;
        return Ok(Next::Done);
    }
    let Some(_maintenance) = maintenance else {
        return Ok(Next::Maintenance);
    };
    start_pending_boot(epoch, id, || {
        if record.explicit_launch.is_some() {
            let result = relaunch_reviewed_management_v2_session_using(id, "owner-boot", true);
            note_runtime_intent(id, "cutex/runtime/online", &result);
            result
        } else {
            automatic_online_management_v2_session(id)
        }
    })
}

fn start_pending_boot(
    epoch: &str, id: &str,
    start: impl FnOnce() -> Result<serde_json::Value, cutex::management::v2::user_input::UserInputExecutionError>,
) -> anyhow::Result<super::management::restore::Next> {
    use super::management::restore::Next;
    use cutex::session::runtime_intent;
    match cutex::asks::store::AskStore::open_default()?.try_boot_owner_offline(id)? {
        None => return Ok(Next::Busy),
        Some(true) => {
            runtime_intent::claim_boot_online(epoch, id)?;
            return Ok(Next::Done);
        }
        Some(false) => (),
    }
    if cutex::app_server::runtime::acp_daemon_stopping() || !runtime_intent::claim_boot_online(epoch, id)? {
        return Ok(Next::Done);
    }
    let result = start();
    let code = match result {
        Ok(value) if value["status"] == "online" => return Ok(Next::Done),
        Ok(_) => "runtime_not_online".to_owned(),
        Err(error) if matches!(error.code.as_str(), "owner_stopped" | "agent_paused")
            || error.message.starts_with("ownerStopped:") || error.message.contains("agent_paused:") => return Ok(Next::Done),
        Err(error) if super::management::restore_admission_busy(&error) => {
            return Ok(if runtime_intent::defer_claimed_boot_online(epoch, id)? { Next::Busy } else { Next::Done });
        }
        Err(error) => error.code,
    };
    runtime_intent::note_boot_online_failure(epoch, id, &code)?;
    eprintln!("boot_auto_online_failed ({id}): {code}");
    Ok(Next::Done)
}

// r290 P5: the owner authorized this schedule; use the existing automatic
// pause-fenced start or exact owner-reviewed relaunch, never a new profile/review.
pub(crate) fn scheduled_online_management_v2_session(id: &str, run_id: &str) -> anyhow::Result<()> {
    use cutex::schedules::runtime::RuntimeOnlineFailure;
    // The scheduler's check may predate an owner stop. Recheck at this entry;
    // both actual start adapters also recheck under their provider start fence.
    if cutex::asks::store::AskStore::open_default()?.inspect(|state| state.owner_offline.contains(id))? {
        return Err(cutex::schedules::runtime::OwnerStopped.into());
    }
    let record = cutex::session::store::shared_session_row(id)?.ok_or_else(|| cutex::schedules::runtime::Unavailable("target agent disappeared".into()))?;
    anyhow::ensure!(!cutex::agent_management::agent_execution_blocked(&record), cutex::schedules::runtime::Unavailable("target agent is archived".into()));
    let result = if record.explicit_launch.is_some() {
        relaunch_reviewed_management_v2_session_using(id, &format!("owner-schedule:{run_id}"), true)
    } else {
        runtime_pa_preflight(id).and_then(|()| automatic_online_management_v2_session_using(id, |key, params, admission|
            mutate_admitted_runtime(key, "cutex/runtime/online", params, Some(admission))))
    };
    log_runtime_contention("scheduled", &result);
    if record.explicit_launch.is_none() {
        note_runtime_intent(id, "cutex/runtime/online", &result);
    }
    match result {
        Ok(value) if value["status"] == "online" => Ok(()),
        Ok(_) => Err(anyhow::Error::new(RuntimeOnlineFailure::StartFailed)
            .context("scheduled target did not become online")),
        Err(error) if error.code == "owner_stopped" || error.message.starts_with("ownerStopped:") => Err(cutex::schedules::runtime::OwnerStopped.into()),
        Err(error) if error.code == "agent_paused" || error.message.contains("agent_paused:") => Err(cutex::schedules::runtime::Paused.into()),
        Err(error) if error.code == "admission_busy" && error.details["reason"] == "pa_lifecycle_busy" =>
            Err(anyhow::Error::new(RuntimeOnlineFailure::RegistrationBusy).context(error.message)),
        Err(error) => {
            if let Some(reason) = RuntimeOnlineFailure::from_code(&error.code) {
                Err(anyhow::Error::new(reason).context(error.message))
            } else {
                Err(anyhow::Error::new(RuntimeOnlineFailure::StartFailed)
                    .context(format!("{}: {}", error.code, error.message)))
            }
        }
    }
}

// Inject only the actual runtime effect in tests; production traverses this
// exact caller/lock boundary. There is no configurable provenance bypass.
fn automatic_online_management_v2_session_using(
    id:&str,
    start:impl FnOnce(&str,&serde_json::Value,&mut RuntimeAdmission)->Result<serde_json::Value,cutex::management::v2::user_input::UserInputExecutionError>,
) -> Result<serde_json::Value,cutex::management::v2::user_input::UserInputExecutionError> {
    automatic_online_checked(id, || Ok(true), start)
}

fn automatic_online_checked(
    id: &str, intended: impl FnOnce() -> anyhow::Result<bool>,
    start: impl FnOnce(&str,&serde_json::Value,&mut RuntimeAdmission)->Result<serde_json::Value,cutex::management::v2::user_input::UserInputExecutionError>,
) -> Result<serde_json::Value,cutex::management::v2::user_input::UserInputExecutionError> {
    let _runtime_reference = cutex::runtime::reference_guard::acquire_shared().map_err(runtime_mutation_error)?;
    let store=load_cutex_session_store().map_err(session_mutation_persistence_error)?;
    let key=cutex::session::service::cutex_session_key_for_user_id(&store,id)
        .ok_or_else(||session_mutation_invalid("cutex session not found"))?;
    cutex::asks::store::AskStore::open_default()
        .and_then(|asks| asks.prepare_runtime_start_controls())
        .map_err(automatic_runtime_start_error)?;
    let lane=cutex::management::v2::user_input::session_input_lock(&key)
        .map_err(session_mutation_invalid_error)?;
    let _operation=lane.reserve().map_err(|error|session_mutation_invalid_error(error.into()))?;
    let mut admission = RuntimeAdmission::acquire()
        .map_err(|_| session_mutation_invalid("management v2 session mutation lock poisoned"))?;
    // The startup probe had to release its lane before acquiring the
    // runtime reference. Never start a replaced intent across that gap.
    if !intended().map_err(session_mutation_persistence_error)? {
        return Ok(serde_json::Value::Null);
    }
    let current=load_cutex_session_store().map_err(session_mutation_persistence_error)?;
    let record=current.sessions.get(&key).ok_or_else(||session_mutation_invalid("cutex session disappeared"))?;
    if record.explicit_launch.is_some() {
        // Auto-wake cannot synthesize an owner review. This existing path
        // only reconnects a verified live occurrence; reviewed relaunch has
        // its own provider entry and must not be wrapped recursively here.
        return reconnect_live_explicit_runtime(&key);
    }
    let session=cutex::role_revision::CutexSessionId::new(key.clone())
        .map_err(|_|session_mutation_invalid("invalid durable Agent ID"))?;
    let provider=management_agent_provider().map_err(|error|runtime_mutation_error(error.into()))?;
    // Required order: session lane -> management lifecycle barrier ->
    // provider execution -> roster mutation -> fresh AskStore pause read.
    // Guard the actual effect AFTER the barrier, never the outer online call.
    provider.with_automatic_runtime_start(&session,||Ok((|| {
        cutex::session::store::repair_cutex_session_permission_alias(&key)
            .map_err(session_mutation_persistence_error)?;
        // A foreground terminal can later fall back to owner-online after the
        // automatic fence is gone. Automatic starts must remain background.
        start(&key,&serde_json::json!({"openVisibleTerminal":false}), &mut admission)
    })())).map_err(automatic_runtime_start_error)?
}

fn automatic_runtime_start_error(error:anyhow::Error)->cutex::management::v2::user_input::UserInputExecutionError {
    let code=if error.is::<cutex::asks::pause_admission::Deferred>() {Some("admission_deferred")}
        else if error.is::<cutex::agent_management::AutomaticRuntimeStartOwnerStopped>() {Some("owner_stopped")}
        else if error.is::<cutex::agent_management::AutomaticRuntimeStartPaused>() {Some("agent_paused")}
        else {None};
    let mut result=runtime_mutation_error(error);
    if let Some(code)=code {result.code=code.into();result.details=serde_json::json!({"automaticRuntimeStart":"held"});}
    result
}

fn online_management_v2_session_inner(
    owner: Option<&cutex::management::control_plane::HumanManagementPrincipal>,
    id: &str,
    params: serde_json::Value,
) -> Result<serde_json::Value, cutex::management::v2::user_input::UserInputExecutionError> {
    if let Some(profile) = params.get("launchProfile").and_then(serde_json::Value::as_str) {
        cutex::management::v2::feature_profiles::require_agent_id(profile).map_err(runtime_mutation_error)?;
    }
    let _runtime_reference = cutex::runtime::reference_guard::acquire_shared().map_err(runtime_mutation_error)?;
    use cutex::agent_management::{ExplicitLaunchRequest, StockRuntimeReview};
    let store = load_cutex_session_store().map_err(session_mutation_persistence_error)?;
    let key = cutex::session::service::cutex_session_key_for_user_id(&store, id)
        .ok_or_else(|| session_mutation_invalid("cutex session not found"))?;
    // Older daemons could store a preset alias that disagrees with the
    // explicit sandbox; launch follows the explicit sandbox, so persist that
    // instead of refusing the session (logged by the store helper).
    cutex::session::store::repair_cutex_session_permission_alias(&key)
        .map_err(session_mutation_persistence_error)?;
    if store.sessions[&key].explicit_launch.is_none() {
        return mutate_management_v2_session(id, "cutex/runtime/online", params);
    }
    let Some(owner) = owner else {
        // No owner principal (asks auto-wake / reconnect): never launch an
        // explicit-launch agent, but reconnect to its live exact binding.
        return reconnect_live_explicit_runtime(&key);
    };
    start_explicit_runtime(&key, &params, false, |key| {
        let review_started = Instant::now();
        let review: StockRuntimeReview = serde_json::from_value(runtime_phase(explicit_launch_operation(
            owner,
            &ExplicitLaunchRequest::ReviewRuntime {
                cutex_session_id: cutex::role_revision::CutexSessionId::new(key.to_string())
                    .map_err(|_| anyhow::anyhow!("invalid durable Agent ID"))?,
                restart: false,
                receiver_canonical_byte_limit: Default::default(),
                job_mcp: None,
            },
        ), "explicit_launch_review", review_started)?)?;
        let action_id = cutex::agent_management::AgentActionId::new(format!(
            "api-runtime-{}",
            uuid::Uuid::new_v4()
        ))?;
        serde_json::from_value(explicit_launch_operation(
            owner,
            &ExplicitLaunchRequest::Run { action_id, review },
        )?)
        .map_err(Into::into)
    })
}

/// Asks reviewed relaunch (owner approval 2026-10-14; policy in
/// `cutex::asks::wake::decide`): start an offline explicit-launch agent for
/// `requester`'s delegation on the owner's latest reviewed launch. The same
/// start the owner's `cutex/runtime/online` runs (claim cleanup, exited
/// binding stop, reconnect of a live one, readiness handling), except that
/// the launch reuses the owner's earlier review instead of a new one
/// (`AgentManagementProvider::execute_reviewed_relaunch`). The action id
/// names the requester.
pub(crate) fn relaunch_reviewed_management_v2_session(
    id: &str,
    requester: &str,
) -> Result<serde_json::Value, cutex::management::v2::user_input::UserInputExecutionError> {
    let result = relaunch_reviewed_management_v2_session_using(id, requester, false);
    log_runtime_contention("relaunch", &result);
    result
}

fn relaunch_reviewed_management_v2_session_using(
    id: &str,
    requester: &str,
    defer_busy: bool,
) -> Result<serde_json::Value, cutex::management::v2::user_input::UserInputExecutionError> {
    let result = (|| {
        runtime_pa_preflight(id)?;
        let store = load_cutex_session_store().map_err(session_mutation_persistence_error)?;
        let key = cutex::session::service::cutex_session_key_for_user_id(&store, id)
            .ok_or_else(|| session_mutation_invalid("cutex session not found"))?;
        if store.sessions[&key].explicit_launch.is_none() {
            return Err(session_mutation_invalid("reviewed relaunch applies only to explicit-launch agents"));
        }
        cutex::asks::store::AskStore::open_default()
            .and_then(|asks| asks.prepare_runtime_start_controls())
            .map_err(automatic_runtime_start_error)?;
        // As the owner's start does (launch follows the explicit sandbox).
        cutex::session::store::repair_cutex_session_permission_alias(&key)
            .map_err(session_mutation_persistence_error)?;
        let mut reviewed_action = None;
        let mut result = start_explicit_runtime(&key, &serde_json::json!({"openVisibleTerminal": false}), defer_busy, |key| {
            use cutex::agent_management::REVIEWED_RELAUNCH_ACTION_PREFIX as PREFIX;
            let action_id = cutex::agent_management::AgentActionId::new(format!(
                "{PREFIX}{requester}:{}",
                uuid::Uuid::new_v4()
            ))
            .or_else(|_| {
                cutex::agent_management::AgentActionId::new(format!("{PREFIX}{}", uuid::Uuid::new_v4()))
            })?;
            let mut runtime = super::stock_lifecycle::StockExecutor::default();
            let (receipt, reviewed) = management_agent_provider()?.execute_reviewed_relaunch(
                &cutex::session::store::cutex_sessions_path()?,
                &cutex::role_revision::CutexSessionId::new(key.to_string())
                    .map_err(|_| anyhow::anyhow!("invalid durable Agent ID"))?,
                requester,
                &action_id,
                &mut runtime,
            )?;
            if receipt.stage == cutex::agent_management::StockRuntimeStage::Abandoned {
                if let (Some(reason), Some(detail)) = (runtime.readiness_failure, receipt.error.as_ref()) {
                    return Err(anyhow::Error::new(reason).context(detail.clone()));
                }
            }
            reviewed_action = Some(reviewed);
            Ok(receipt)
        })?;
        result["startedBy"] = serde_json::json!({
            "requester": requester,
            "reviewedActionId": reviewed_action,
            "basis": "ownerReviewedLaunch",
        });
        Ok(result)
    })();
    note_runtime_intent(id, "cutex/runtime/online", &result);
    result
}

/// The owner's explicit-launch start sequence around `launch` (which returns
/// the launch receipt): mutation lock, generation check, archived / host /
/// profile checks, dead-claim cleanup, exited-binding stop or live-binding
/// reconnect, then readiness handling of the receipt.
fn start_explicit_runtime(
    key: &str,
    params: &serde_json::Value,
    defer_busy: bool,
    launch: impl FnOnce(&str) -> anyhow::Result<cutex::agent_management::StockRuntimeReceipt>,
) -> Result<serde_json::Value, cutex::management::v2::user_input::UserInputExecutionError> {
    with_online_ultrafast_result(key, || start_explicit_runtime_inner(key, params, defer_busy, launch))
}

fn start_explicit_runtime_inner(
    key: &str,
    params: &serde_json::Value,
    defer_busy: bool,
    launch: impl FnOnce(&str) -> anyhow::Result<cutex::agent_management::StockRuntimeReceipt>,
) -> Result<serde_json::Value, cutex::management::v2::user_input::UserInputExecutionError> {
    use cutex::agent_management::{StockRuntimeReceipt, StockRuntimeStage};
    let preflight_started = Instant::now();
    let key = key.to_string();
    let lane = cutex::management::v2::user_input::session_input_lock(&key)
        .map_err(session_mutation_invalid_error)?;
    let mutation_lane: &'static OperationLane = MANAGEMENT_V2_SESSION_MUTATION_LOCK.get_or_init(OperationLane::new);
    fn reserve(lane: &OperationLane, defer_busy: bool) -> Result<
        cutex::management::v2::session_coordination::OperationReservation<'_>,
        cutex::management::v2::user_input::UserInputExecutionError,
    > {
        use cutex::management::v2::session_coordination::ReservationError;
        use cutex::schedules::runtime::RuntimeOnlineFailure;
        let result = if defer_busy { lane.try_lock() } else { lane.reserve() };
        result.map_err(|error| match error {
            ReservationError::WouldBlock => runtime_mutation_error(
                anyhow::Error::new(RuntimeOnlineFailure::RegistrationBusy).context(error),
            ),
            _ => session_mutation_invalid_error(error.into()),
        })
    }
    let operation_reservation = reserve(&lane, defer_busy)?;
    let mutation_guard = reserve(mutation_lane, defer_busy)?;
    let current = runtime_phase(load_cutex_session_store(), "explicit_preflight", preflight_started)
        .map_err(session_mutation_persistence_error)?;
    if current.sessions.get(&key).is_some_and(cutex::management::v2::workspace_migrations::blocks_runtime) {
        return Err(workspace_migration_pending());
    }
    let generation = current
        .sessions
        .get(&key)
        .ok_or_else(|| session_mutation_invalid("agent disappeared"))?
        .runtime_generation;
    let temp_root = current.sessions[&key].runtime_temp_root_id.clone();
    let supplied_generation = params
        .get("expectedRuntimeGeneration")
        .and_then(serde_json::Value::as_u64);
    if supplied_generation.is_some_and(|supplied| supplied != generation) {
        return Err(cutex::management::v2::user_input::UserInputExecutionError {
            stage: "route".into(),
            code: "revision_conflict".into(),
            message: "runtime generation changed; reload the session before retrying".into(),
            retryable: true,
            outcome_unknown: false,
            details: serde_json::json!({"currentRuntimeGeneration": generation, "expectedRuntimeGeneration": params.get("expectedRuntimeGeneration"), "resyncRequired": true}),
        });
    }
    // Under the lanes: claim cleanup (try-only fence), exited binding stop and
    // reconnect of a live one. `None` = a launch is needed.
    let prepare = || -> anyhow::Result<Option<StockRuntimeReceipt>> {
        let store = load_cutex_session_store()?;
        let record = store
            .sessions
            .get(&key)
            .ok_or_else(|| anyhow::anyhow!("agent disappeared"))?;
        anyhow::ensure!(
            supplied_generation.is_none_or(|supplied| supplied == record.runtime_generation),
            "runtime generation changed; reload the session before retrying"
        );
        anyhow::ensure!(
            !cutex::agent_management::agent_execution_blocked(&record),
            "restore the archived Agent before starting it"
        );
        anyhow::ensure!(
            cutex::runtime::lifecycle::cutex_session_host_is_local(
                &record.host_id,
                &cutex::platform::host::current_host_name()
            ),
            "manage this runtime on its owning host"
        );
        anyhow::ensure!(params.get("launchProfile").is_none(), "native runtime uses its saved profile; use tethys-une-core session profile set {key} PROFILE before starting");
        if record.app_server_launch_claim_id.is_some() {
            // A crashed launch leaves its claim behind: clear it when the
            // owner is gone, then continue with the refreshed record.
            let started = Instant::now();
            runtime_phase(auto_clear_dead_launch_claim(&key), "explicit_clear_dead_claim", started)?;
        }
        let store = load_cutex_session_store()?;
        let record = store
            .sessions
            .get(&key)
            .ok_or_else(|| anyhow::anyhow!("agent disappeared"))?;
        if let Some(binding) = &record.app_server_runtime {
            if super::stock_lifecycle::stock_runtime_has_exited(record, binding)? {
                let stopped = super::native_stop::stop_and_commit(record, false)?;
                anyhow::ensure!(stopped.stopped, "exited runtime cleanup incomplete: {}", stopped.detail);
            } else {
                super::stock_lifecycle::verify_stock_process(record, binding)?;
                super::app_server_runtime::verify_exact_live_runtime_claim(record, binding)?;
                return super::stock_lifecycle::reconnect_ready_runtime(record, &store).map(Some);
            }
        }
        Ok(None)
    };
    let prepared = runtime_phase(prepare(), "explicit_prepare", preflight_started);
    // r271.1 (051 §2): the launch waits for the host fence, so it holds no
    // lane: the provider takes the fence first and then only tries this
    // session's lane and the mutation lane. It re-checks the record under
    // its locks (a concurrent start meets "no duplicate launch").
    drop(mutation_guard);
    drop(operation_reservation);
    let launch_started = Instant::now();
    let receipt = runtime_phase(match prepared {
        Ok(Some(receipt)) => Ok(receipt),
        // Under an HTTP request lane (or an asks relaunch) the provider only
        // tries the execution mutex and the fence (`fence_first` module).
        Ok(None) => {
            let available = temp_root.as_deref().map(cutex::management::v2::storage_directories::temp_path).transpose();
            available.and_then(|_| cutex::agent_management::with_fence_first(Some(&key), Some(mutation_lane), || launch(&key)))
        }
        Err(error) => Err(error),
    }, "explicit_launch", launch_started)
    .map_err(runtime_mutation_error)?;
    if receipt.stage != StockRuntimeStage::Ready || receipt.error.is_some() {
        if receipt.stage == StockRuntimeStage::Abandoned {
            // Readiness failed; the spawned runtime was stopped and its claim
            // released, so the next start begins clean.
            return Err(cutex::management::v2::user_input::UserInputExecutionError {
                stage: "runtime".into(),
                code: "runtime_start_failed".into(),
                message: receipt.error.clone().unwrap_or_else(|| "runtime start failed".into()),
                retryable: true,
                outcome_unknown: false,
                details: serde_json::json!({"actionId": receipt.action_id, "receipt": receipt}),
            });
        }
        // Readiness failed with the runtime kept (Spawned, error): queue the
        // background launch-claim sweep now, as the message says, instead of
        // waiting for the next start (lock-slim-da3d review, suggestion 1).
        super::owner_admission::sweep_launch_claim(&key);
        return Err(cutex::management::v2::user_input::UserInputExecutionError {
            stage: "runtime".into(),
            code: "runtime_readiness_incomplete".into(),
            message: format!(
                "{}; inspect tethys-une-core human action {} (the background launch-claim sweep stops its runtime; start again afterwards)",
                receipt.error.as_deref().unwrap_or("runtime readiness incomplete"),
                receipt.action_id.as_str()
            ),
            retryable: false,
            outcome_unknown: false,
            details: serde_json::json!({"actionId": receipt.action_id, "receipt": receipt}),
        });
    }
    let readback_started = Instant::now();
    let store = runtime_phase(load_cutex_session_store(), "explicit_readback", readback_started)
        .map_err(session_mutation_persistence_error)?;
    let record = &store.sessions[&key];
    let mut result = serde_json::json!({"runtimeGeneration": record.runtime_generation, "runtimeAgentId": record.current_runtime_agent_id, "status": "online", "actionId": receipt.action_id, "attachCommand": format!("cutex session takeover {key}")});
    if params
        .get("openVisibleTerminal")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(true)
    {
        result["foregroundRequiredReason"] = serde_json::json!(
            "native runtime is online; attach from a terminal using attachCommand"
        );
    }
    Ok(result)
}

/// What an explicit-launch agent's online request without an owner may do
/// (r208): reconnect to a settled binding whose process is alive; anything
/// else (no binding, a launch claim, an exited process) needs the owner's
/// reviewed launch.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum OwnerlessOnline {
    Reconnect,
    OwnerRequired,
}

pub(crate) fn ownerless_online_decision(
    record: &cutex::session::model::CutexSessionRecord,
    process_alive: impl Fn(&cutex::session::model::CutexSessionRecord) -> bool,
) -> OwnerlessOnline {
    if cutex::agent_management::agent_execution_blocked(&record)
        || record.app_server_runtime.is_none()
        || record.app_server_launch_claim_id.is_some()
        || !process_alive(record)
    {
        return OwnerlessOnline::OwnerRequired;
    }
    OwnerlessOnline::Reconnect
}

fn reconnect_live_explicit_runtime(
    key: &str,
) -> Result<serde_json::Value, cutex::management::v2::user_input::UserInputExecutionError> {
    let lane = cutex::management::v2::user_input::session_input_lock(key)
        .map_err(session_mutation_invalid_error)?;
    let _operation = lane.reserve().map_err(|error| session_mutation_invalid_error(error.into()))?;
    let _guard = MANAGEMENT_V2_SESSION_MUTATION_LOCK
        .get_or_init(OperationLane::new)
        .lock()
        .map_err(|_| session_mutation_invalid("management v2 session mutation lock poisoned"))?;
    let store = load_cutex_session_store().map_err(session_mutation_persistence_error)?;
    let record = store
        .sessions
        .get(key)
        .ok_or_else(|| session_mutation_invalid("agent disappeared"))?;
    if ownerless_online_decision(record, cutex::asks::wake::runtime_binding_live) != OwnerlessOnline::Reconnect {
        return Err(native_online_route_error(key));
    }
    let binding = record.app_server_runtime.as_ref().expect("checked above");
    let operation = || -> anyhow::Result<()> {
        anyhow::ensure!(
            !super::stock_lifecycle::stock_runtime_has_exited(record, binding)?,
            "the runtime exited; the owner has to start it"
        );
        super::stock_lifecycle::verify_stock_process(record, binding)?;
        super::app_server_runtime::verify_exact_live_runtime_claim(record, binding)?;
        super::stock_lifecycle::reconnect_ready_runtime(record, &store)?;
        Ok(())
    };
    operation().map_err(runtime_mutation_error)?;
    let store = load_cutex_session_store().map_err(session_mutation_persistence_error)?;
    let record = &store.sessions[key];
    Ok(serde_json::json!({
        "runtimeGeneration": record.runtime_generation,
        "runtimeAgentId": record.current_runtime_agent_id,
        "status": "online",
        "reconnected": true,
    }))
}

fn native_online_route_error(
    id: &str,
) -> cutex::management::v2::user_input::UserInputExecutionError {
    cutex::management::v2::user_input::UserInputExecutionError {
        stage: "authorization".into(), code: "human_runtime_route_required".into(),
        message: "repeat cutex/runtime/online using the existing Human Management bearer, or use the Human explicit-launch endpoint".into(),
        retryable: false, outcome_unknown: false,
        details: serde_json::json!({"endpoint": "/v2/agent-management/explicit-launch", "operations": ["review_runtime", "run"], "command": format!("cutex human start {id}"), "attachCommand": format!("cutex session takeover {id}")}),
    }
}

fn mutate_management_v2_runtime(
    cutex_session_id: &str,
    method: &str,
    params: &serde_json::Value,
) -> Result<serde_json::Value, cutex::management::v2::user_input::UserInputExecutionError> {
    mutate_admitted_runtime(cutex_session_id, method, params, None)
}

fn mutate_admitted_runtime(
    cutex_session_id: &str,
    method: &str,
    params: &serde_json::Value,
    admission: Option<&mut RuntimeAdmission>,
) -> Result<serde_json::Value, cutex::management::v2::user_input::UserInputExecutionError> {
    let mut stopped_claude = None;
    let result = mutate_management_v2_runtime_with_probe(
        cutex_session_id, method, params, None, false, None, &mut stopped_claude, admission,
    );
    finish_claude_stop(stopped_claude, result)
}

fn finish_claude_stop(
    stopped: Option<Box<CutexSessionRecord>>,
    result: Result<serde_json::Value, cutex::management::v2::user_input::UserInputExecutionError>,
) -> Result<serde_json::Value, cutex::management::v2::user_input::UserInputExecutionError> {
    // A post-close read can fail too. Still clean up the stopped observer.
    if let Some(record) = stopped {
        super::claude_runtime::disconnect_stopped(&record).map_err(runtime_mutation_error)?;
    }
    result
}

fn mutate_management_v2_runtime_with_probe(
    cutex_session_id: &str,
    method: &str,
    params: &serde_json::Value,
    idle_probe: Option<&IdleStopProbe>,
    cleanup_idle: bool,
    pause_probe: Option<&mut MaintenancePauseProbe>,
    stopped_claude: &mut Option<Box<CutexSessionRecord>>,
    admission: Option<&mut RuntimeAdmission>,
) -> Result<serde_json::Value, cutex::management::v2::user_input::UserInputExecutionError> {
    let apply = || mutate_management_v2_runtime_inner(cutex_session_id, method, params, idle_probe, cleanup_idle, pause_probe, stopped_claude, admission);
    if method == "cutex/runtime/online" {
        with_online_ultrafast_result(cutex_session_id, apply)
    } else {
        apply()
    }
}

fn with_online_ultrafast_result(
    session: &str,
    online: impl FnOnce() -> Result<serde_json::Value, cutex::management::v2::user_input::UserInputExecutionError>,
) -> Result<serde_json::Value, cutex::management::v2::user_input::UserInputExecutionError> {
    use cutex::agent_management::profile_scope;
    profile_scope::capture_launch_outcome(|| {
        let mut result = online()?;
        if result["status"] == "online" {
            let record = cutex::session::store::shared_session_row(session).ok().flatten();
            if let Some(record) = record.as_ref().filter(|record| {
                record.claude_session.is_some() || record.dsh_session.is_some()
            }) {
                profile_scope::observe_unsupported_launch(record).map_err(runtime_mutation_error)?;
            }
            if let Some(policy) = result["runtimeGeneration"].as_u64()
                .and_then(|generation| profile_scope::observed_launch(session, generation))
            {
                result["ultrafastPolicy"] = policy;
            }
        }
        Ok(result)
    })
}

// Replace only the backend effect in the calling test thread. Exercise the
// real management admission, generation check and reservation lifetimes.
#[cfg(test)]
thread_local! {
    static SYNTHETIC_ADAPTER_WAIT: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

fn mutate_management_v2_runtime_inner(
    cutex_session_id: &str,
    method: &str,
    params: &serde_json::Value,
    idle_probe: Option<&IdleStopProbe>,
    cleanup_idle: bool,
    pause_probe: Option<&mut MaintenancePauseProbe>,
    stopped_claude: &mut Option<Box<CutexSessionRecord>>,
    admission: Option<&mut RuntimeAdmission>,
) -> Result<serde_json::Value, cutex::management::v2::user_input::UserInputExecutionError> {
    use cutex::management::v2::model::MAX_SAFE_SEQUENCE;
    use cutex::management::v2::user_input::UserInputExecutionError;
    use cutex::session::service::cutex_session_key_for_user_id;

    // Optional fence: when supplied it must match; when omitted the mutation
    // applies to whatever runtime generation is current (last-write-wins).
    let supplied_generation = match params.get("expectedRuntimeGeneration") {
        None | Some(serde_json::Value::Null) => None,
        Some(value) => Some(
            value
                .as_u64()
                .filter(|generation| *generation <= MAX_SAFE_SEQUENCE)
                .ok_or_else(|| {
                    session_mutation_invalid("expectedRuntimeGeneration must be a JSON-safe integer")
                })?,
        ),
    };
    let preflight_started = Instant::now();
    let store = runtime_phase(load_cutex_session_store(), "runtime_preflight", preflight_started)
        .map_err(session_mutation_persistence_error)?;
    let key = cutex_session_key_for_user_id(&store, cutex_session_id).ok_or_else(|| {
        UserInputExecutionError {
            stage: "route".to_string(),
            code: "session_not_found".to_string(),
            message: "the durable cutex session does not exist".to_string(),
            retryable: false,
            details: serde_json::json!({ "cutexSessionId": cutex_session_id }),
            outcome_unknown: false,
        }
    })?;
    let record = store
        .sessions
        .get(&key)
        .cloned()
        .ok_or_else(|| session_mutation_invalid("cutex session disappeared during mutation"))?;
    if cutex::management::v2::workspace_migrations::blocks_runtime(&record) {
        return Err(workspace_migration_pending());
    }
    if record.claude_session.is_none()
        && record.explicit_launch.is_some()
        && method == "cutex/runtime/online"
    {
        // Native-launch agents start through their own launch contract; that
        // route is chosen by `online_management_v2_session` for the Human
        // bearer. Reaching here means the caller had no Human authority.
        return Err(native_online_route_error(&key));
    }
    let expected_generation = supplied_generation.unwrap_or(record.runtime_generation);
    let require_idle = method == "cutex/runtime/offline" && params["requireIdle"] == true;
    if require_idle && (supplied_generation.is_none() || (!cleanup_idle && record.explicit_launch.is_none())) {
        return Err(session_mutation_invalid("idle-only stop requires a reviewed Native runtime and expectedRuntimeGeneration"));
    }
    if record.runtime_generation != expected_generation {

        return Err(UserInputExecutionError {
            stage: "route".to_string(),
            code: "revision_conflict".to_string(),
            message: format!(
                "runtime generation conflict: expected {expected_generation}, current {}",
                record.runtime_generation
            ),
            retryable: true,
            details: serde_json::json!({
                "expectedRuntimeGeneration": expected_generation,
                "currentRuntimeGeneration": record.runtime_generation,
                "resyncRequired": true,
            }),
            outcome_unknown: false,
        });
    }
    if require_idle {
        let status = load_app_server_runtime_status(&key).map_err(|_| runtime_not_idle(&record))?;
        let probe = idle_probe.filter(|probe| probe.still_valid(&record, status.as_ref()))
            .ok_or_else(|| runtime_not_idle(&record))?;
        if probe.state == IdleStop::AlreadyOffline {
            return Ok(idle_offline_receipt(&record));
        }
    }
    let conditional = match maintenance_stop_claim(method, params, supplied_generation, require_idle)? {
        Some(claim) => Some((claim, pause_probe
            .ok_or_else(|| maintenance_stop_refused(&record, "pause-unavailable", None))?)),
        None => None,
    };
    // Recheck after each backend's preparatory work, adjacent to the actual
    // stop. Never retain an AskStore lock through the stop itself.
    let verify_stop = || {
        let Some((claim, probe)) = conditional else { return Ok(()) };
        let status = load_app_server_runtime_status(&key)
            .map_err(|_| maintenance_stop_refused(&record, "runtime-unobserved", None))?;
        use cutex::session::model::CutexSessionRuntimeBackend;
        if (record.runtime_backend == CutexSessionRuntimeBackend::ClaudeSubscription) != record.claude_session.is_some()
            || record.runtime_backend.is_acp() != record.dsh_session.is_some()
        {
            return Err(maintenance_stop_refused(&record, "runtime-backend-mismatch", None));
        }
        let target = cutex::app_server::maintenance_stop::StopTarget {
            cutex_session_id: &record.cutex_session_id,
            runtime_generation: record.runtime_generation,
            thread_id: record.app_server_thread_id(),
            backend: record.runtime_backend,
        };
        verify_maintenance_pause(&record, probe, |presence| claim.verify(&target, status.as_ref(), presence))?
            .map_err(|(reason, observed)| maintenance_stop_refused(&record, reason, Some(observed)))
    };
    // Native and explicit routes keep their original whole-store ordering.
    // ACP and Claude publish through their controller and a fenced row CAS.
    if record.explicit_launch.is_none() && (record.dsh_session.is_some() || record.claude_session.is_some()) {
        if let Some(admission) = admission {
            if key != cutex_session_id || key != record.cutex_session_id {
                return Err(session_mutation_invalid("adapter session identity changed"));
            }
            admission.enter_adapter(&key).map_err(session_mutation_persistence_error)?;
        }
    }
    #[cfg(test)]
    if record.dsh_session.is_some() || record.claude_session.is_some() {
        if let Some(wait) = SYNTHETIC_ADAPTER_WAIT.take() {
            cutex::agent_management::outside_host_fence("synthetic adapter wait", wait)
                .map_err(|error| runtime_mutation_error(error.into()))?;
            return Err(session_mutation_invalid("synthetic adapter returned"));
        }
    }
    if record.dsh_session.is_some() {
        cutex::runtime::reference_guard::convert_held_acp_lifecycle().map_err(runtime_mutation_error)?;
        cutex::runtime::dsh::require_control(&record).map_err(runtime_mutation_error)?;
        if params.get("launchProfile").is_some() || params.get("openVisibleTerminal") == Some(&serde_json::Value::Bool(true)) {
            return Err(session_mutation_invalid("DSH sessions use their saved profile and do not support a visible terminal"));
        }
        match method {
            "cutex/runtime/online" => {
                if let Some(binding) = record.app_server_runtime.as_ref().filter(|binding| {
                    cutex::app_server::runtime::is_acp_daemon_binding(binding)
                        && !cutex::app_server::runtime::owns_acp_daemon_transport(binding)
                }) {
                    // A previous daemon's lease may still be open in an
                    // orphan. Stop only the existing session-owned scope.
                    super::app_server_runtime::retire_orphaned_acp(&record, binding).map_err(runtime_mutation_error)?;
                }
                let current = cutex::session::store::shared_session_row(&key).map_err(runtime_mutation_error)?
                    .ok_or_else(|| session_mutation_invalid("ACP session disappeared"))?;
                if current.app_server_runtime.as_ref().is_some_and(|b| cutex::platform::process::process_is_running(b.pid)) {
                    let config = cutex::config::store::load_codez_config_checked().map_err(runtime_mutation_error)?;
                    super::app_server_runtime::recover_persisted_runtime_for_lifecycle(&config, &current).map_err(runtime_mutation_error)?;
                } else {
                    // A revert swap a crash interrupted is finished before DSH reads the files.
                    if let Some(session) = &record.dsh_session {
                        super::dsh_structure::finish_pending_revert(session).map_err(runtime_mutation_error)?;
                    }
                    let started = Instant::now();
                    let current = runtime_phase(cutex::runtime::dsh::start(&key), "acp_spawn", started)
                        .map_err(runtime_mutation_error)?;
                    let config = cutex::config::store::load_codez_config_checked().map_err(runtime_mutation_error)?;
                    super::app_server_runtime::connect_runtime(&config, &current, current.app_server_runtime.as_ref().unwrap(), current.current_runtime_agent_id.as_deref().unwrap()).map_err(runtime_mutation_error)?;
                }
            }
            "cutex/runtime/offline" | "cutex/runtime/close" => {
                verify_stop()?;
                cutex::runtime::dsh::close(&key, expected_generation).map_err(runtime_mutation_error)?;
                super::app_server_runtime::disconnect_runtime(&key).map_err(runtime_mutation_error)?;
            }
            _ => return Err(session_mutation_invalid("unsupported DSH lifecycle method")),
        }
        let current = load_cutex_session_store().map_err(session_mutation_persistence_error)?;
        let current = &current.sessions[&key];
        return Ok(serde_json::json!({"runtimeGeneration":current.runtime_generation,"runtimeAgentId":current.current_runtime_agent_id,"status":if method == "cutex/runtime/online" {"online"} else {"offline"}}));
    }
    if record.claude_session.is_some() {
        if params.get("launchProfile").is_some() || params.get("openVisibleTerminal") == Some(&serde_json::Value::Bool(true)) {
            return Err(session_mutation_invalid("Claude uses its saved subscription settings; open its TUI with Attach"));
        }
        let outcome = match method {
            "cutex/runtime/online" => {
                let started = Instant::now();
                runtime_phase(cutex::runtime::claude::start_expected(&key, Some(expected_generation)), "claude_spawn", started)
                    .map_err(runtime_mutation_error)?;
                let started = Instant::now();
                runtime_phase(super::claude_runtime::observe(&key), "claude_observe", started)
                    .map_err(runtime_mutation_error)?;
                "online"
            }
            "cutex/runtime/offline" | "cutex/runtime/close" => {
                verify_stop()?;
                cutex::runtime::claude::close_expected(&key, Some(expected_generation)).map_err(runtime_mutation_error)?;
                *stopped_claude = Some(Box::new(record));
                if method == "cutex/runtime/close" { "closed" } else { "offline" }
            }
            _ => return Err(session_mutation_invalid("unsupported Claude runtime method")),
        };
        let current = load_cutex_session_store().map_err(session_mutation_persistence_error)?;
        let current = current.sessions.get(&key).ok_or_else(|| session_mutation_invalid("Claude session disappeared"))?;
        return Ok(serde_json::json!({"runtimeGeneration":current.runtime_generation,"runtimeAgentId":current.current_runtime_agent_id,"status":outcome}));
    }
    let entry = coding_registration_from_cutex_session_record(&record).ok_or_else(|| {
        session_mutation_invalid("cutex session has no bound Codex thread identity")
    })?;
    let config = cutex::config::store::load_codez_config();
    let launch_profile = if method == "cutex/runtime/online" {
        match params.get("launchProfile") {
            Some(serde_json::Value::String(requested)) => {
                let current_host = cutex::platform::host::current_host_name();
                if !cutex::runtime::lifecycle::cutex_session_host_is_local(
                    &record.host_id,
                    &current_host,
                ) {
                    return Err(launch_profile_unavailable(
                        requested,
                        anyhow::anyhow!(
                            "one-launch profile must be resolved on target host {} (current host {})",
                            record.host_id,
                            current_host
                        ),
                    ));
                }
                Some(
                    super::launch::resolve_launch_profile_override(requested)
                        .map_err(|error| launch_profile_unavailable(requested, error))?,
                )
            }
            Some(_) => {
                return Err(session_mutation_invalid(
                    "launchProfile must be a non-empty string",
                ))
            }
            None => None,
        }
    } else {
        None
    };
    let mut profile_application = LaunchProfileApplication::default();

    let status = match method {
        "cutex/runtime/online" => {
            let open_visible_terminal = params
                .get("openVisibleTerminal")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(true);
            let cutover: Option<(&'static str, Option<u32>)> = 'decide: {
            let manager_status = super::app_server_runtime::runtime_manager()
                .status(cutex_session_id)
                .map_err(session_mutation_persistence_error)?;
            if manager_status.as_ref().is_some_and(|status| {
                status.connected && status.runtime_generation != record.runtime_generation
            }) {
                break 'decide Some(("manager_generation_does_not_match_persisted_runtime", None));
            }
            if manager_status
                .as_ref()
                .is_some_and(|status| status.connected && record.app_server_runtime.is_none())
            {
                break 'decide Some(("manager_runtime_binding_missing", None));
            }
            let mut manager_connected = manager_status
                .as_ref()
                .is_some_and(|status| status.connected);
            if manager_connected
                && record
                    .app_server_runtime
                    .as_ref()
                    .is_some_and(|binding| !process_is_running(binding.pid))
            {
                // A manager worker can lag the child exit by one poll tick.
                // Do not let that stale in-memory status suppress persisted
                // ownership recovery or a typed cutover decision.
                let _ = super::app_server_runtime::disconnect_runtime(cutex_session_id);
                manager_connected = false;
            }
            if !manager_connected {
                let recovery_action =
                    super::app_server_runtime::classify_local_persisted_runtime_recovery(
                        &record,
                        process_is_running,
                    );
                let launch_new_runtime = match recovery_action {
                    super::app_server_runtime::PersistedRuntimeRecoveryAction::Reconnect {
                        runtime_agent_id,
                    } => {
                        let binding = record
                            .app_server_runtime
                            .as_ref()
                            .expect("reconnect action requires a persisted binding");
                        if let Err(error) = super::app_server_runtime::connect_runtime(
                            &config,
                            &record,
                            binding,
                            &runtime_agent_id,
                        ) {
                            let rollback =
                                super::app_server_runtime::restore_recovery_snapshot_if_owned(
                                    &record,
                                );
                            eprintln!(
                                "same-binding runtime recovery failed for {}: {error:#}",
                                record.cutex_session_id
                            );
                            if let Err(rollback_error) = rollback {
                                eprintln!(
                                    "same-binding runtime recovery rollback failed for {}: {rollback_error:#}",
                                    record.cutex_session_id
                                );
                                break 'decide Some(("same_binding_reconnect_rollback_failed", Some(binding.pid)));
                            }
                            break 'decide Some(("same_binding_reconnect_failed", Some(binding.pid)));
                        }
                        match super::app_server_runtime::runtime_manager()
                            .status(&record.cutex_session_id)
                        {
                            Ok(Some(status))
                                if status.connected
                                    && status.runtime_generation == record.runtime_generation =>
                            {
                            }
                            Ok(_) | Err(_) => {
                                let _ = super::app_server_runtime::disconnect_runtime(
                                    &record.cutex_session_id,
                                );
                                break 'decide Some(("manager_owner_not_connected_after_recovery", Some(binding.pid)));
                            }
                        }
                        match super::app_server_runtime::persisted_runtime_ownership_matches(
                            &record,
                        ) {
                            Ok(true) => {}
                            Ok(false) => {
                                let _ = super::app_server_runtime::disconnect_runtime(
                                    &record.cutex_session_id,
                                );
                                break 'decide Some(("runtime_changed_during_same_binding_reconnect", Some(binding.pid)));
                            }
                            Err(error) => {
                                let _ = super::app_server_runtime::disconnect_runtime(
                                    &record.cutex_session_id,
                                );
                                eprintln!(
                                    "failed to verify same-binding runtime ownership for {}: {error:#}",
                                    record.cutex_session_id
                                );
                                break 'decide Some(("runtime_ownership_verification_failed", Some(binding.pid)));
                            }
                        }
                        false
                    }
                    super::app_server_runtime::PersistedRuntimeRecoveryAction::ClearStaleAndLaunch => {
                        if let Err(error) =
                            super::app_server_runtime::clear_stale_persisted_runtime(&record)
                        {
                            eprintln!(
                                "stale runtime cleanup failed for {}: {error:#}",
                                record.cutex_session_id
                            );
                            break 'decide Some(("stale_runtime_cleanup_failed", record
                                    .app_server_runtime
                                    .as_ref()
                                    .map(|binding| binding.pid)));
                        }
                        true
                    }
                    super::app_server_runtime::PersistedRuntimeRecoveryAction::Launch => true,
                    super::app_server_runtime::PersistedRuntimeRecoveryAction::CutoverRequired {
                        reason,
                        pid,
                    } => break 'decide Some((reason, pid)),
                };
                if launch_new_runtime {
                    let started = Instant::now();
                    let outcome = runtime_phase(
                        super::management_lifecycle::start_cutex_session_online_with_profile(
                            &config,
                            &entry,
                            launch_profile.as_ref(),
                        ), "native_launch", started)
                        .map_err(runtime_launch_error)?;
                    profile_application.runtime |= outcome.runtime_launched;
                    profile_application.tui |= outcome.tui_launched;
                }
            }
                None
            };
            if let Some((reason, pid)) = cutover {
                // Offline→online cutover is done automatically: stop whatever
                // the stale claim points at, then launch a fresh generation.
                auto_cutover_runtime(&record, &entry, &config, reason, pid)?;
                let started = Instant::now();
                let outcome = runtime_phase(
                    super::management_lifecycle::start_cutex_session_online_with_profile(
                        &config,
                        &entry,
                        launch_profile.as_ref(),
                    ), "native_cutover_launch", started)
                    .map_err(runtime_launch_error)?;
                profile_application.runtime |= outcome.runtime_launched;
                profile_application.tui |= outcome.tui_launched;
            }
            profile_application.tui |=
                super::management_lifecycle::ensure_managed_tui_peer_with_profile(
                    &entry,
                    launch_profile.as_ref(),
                )
                .map_err(runtime_mutation_error)?;
            let foreground_required_reason = if record.runtime_backend
                == cutex::session::model::CutexSessionRuntimeBackend::HostForeground
                && open_visible_terminal
            {
                match cutex::management::host_foreground_actions::try_start_host_foreground_desktop_terminal_with_profile(
                    &record,
                    launch_profile.as_ref().map(|profile| profile.effective_name()),
                ) {
                    Ok(true) => {
                        profile_application.tui = true;
                        None
                    }
                    Ok(false) => {
                        eprintln!(
                            "visible terminal is required for host_foreground session {}",
                            record.cutex_session_id
                        );
                        Some("desktop_launcher_unavailable")
                    }
                    Err(error) => {
                        eprintln!(
                            "failed to launch visible terminal for {}: {error:#}",
                            record.cutex_session_id
                        );
                        Some("desktop_launcher_failed")
                    }
                }
            } else {
                None
            };
            ("online", foreground_required_reason)
        }
        "cutex/runtime/offline" | "cutex/runtime/close" => {
            let force = runtime_stop_force_policy(
                method,
                params
                    .get("force")
                    .and_then(serde_json::Value::as_bool)
                    .unwrap_or(false),
                cfg!(windows),
            );
            let live_agents = if require_idle {
                // The reviewed stop uses the exact durable runtime binding.
                Vec::new()
            } else {
                super::management_lifecycle::live_agents_for_management_entry(&config, &entry)
            };
            verify_stop()?;
            let stop = super::management_lifecycle::stop_cutex_session_runtime_for_entry_fenced(
                &entry,
                &live_agents,
                force,
                Some(expected_generation),
            )
            .map_err(runtime_mutation_error)?;
            if !stop.stopped {
                ("closing", None)
            } else if method == "cutex/runtime/close" {
                ("closed", None)
            } else {
                ("offline", None)
            }
        }
        _ => {
            return Err(session_mutation_invalid(
                "unsupported runtime mutation method",
            ))
        }
    };
    let store = load_cutex_session_store().map_err(session_mutation_persistence_error)?;
    let record = store
        .sessions
        .get(&key)
        .ok_or_else(|| session_mutation_invalid("cutex session disappeared after mutation"))?;
    let mut result = serde_json::json!({
        "runtimeGeneration": record.runtime_generation,
        "runtimeAgentId": record.current_runtime_agent_id,
        "status": status.0,
    });
    if require_idle && status.0 == "offline" {
        return Ok(idle_offline_receipt(record));
    }
    if let Some(reason) = status.1 {
        result
            .as_object_mut()
            .expect("runtime mutation result object")
            .insert(
                "foregroundRequiredReason".to_string(),
                serde_json::Value::String(reason.to_string()),
            );
    }
    let launched_provenance = record.app_server_runtime.as_ref().and_then(|binding| {
        binding.launched_profile.as_deref().map(|selected| {
            let source = binding
                .launch_profile_source
                .as_ref()
                .map(|source| source.as_str())
                .unwrap_or("unknown");
            (selected, source)
        })
    });
    if let Some(profile) = launch_profile.as_ref() {
        let receipt = profile_application
            .receipt(
                &profile.requested,
                profile.effective_name(),
                "one_launch_override",
            )
            .ok_or_else(|| launch_profile_not_applied(profile))?;
        result
            .as_object_mut()
            .expect("runtime mutation result object")
            .insert("launchProfile".to_string(), receipt);
    } else if let Some((selected, source @ ("session_configured" | "global_default" | "unknown"))) =
        launched_provenance
    {
        if let Some(receipt) = profile_application.receipt(selected, selected, source) {
            result
                .as_object_mut()
                .expect("runtime mutation result object")
                .insert("launchProfile".to_string(), receipt);
        }
    }
    Ok(result)
}

fn runtime_stop_force_policy(method: &str, requested_force: bool, windows: bool) -> bool {
    requested_force
        || (windows && matches!(method, "cutex/runtime/offline" | "cutex/runtime/close"))
}

#[derive(Debug, PartialEq, Eq)]
enum IdleStop {
    AlreadyOffline,
    Exited,
    Observed(IdleTurnObservation),
}

#[derive(Debug, PartialEq, Eq)]
struct IdleTurnObservation {
    active_turn_at: Option<String>,
    thread_status_at: Option<String>,
    resume_at: Option<String>,
    started_count: u64,
}

use cutex::app_server::manager::AppServerManagedRuntimeStatus;

impl IdleTurnObservation {
    fn read(record: &CutexSessionRecord, status: &AppServerManagedRuntimeStatus) -> Option<Self> {
        (status.connected
            && status.cutex_session_id == record.cutex_session_id
            && status.runtime_generation == record.runtime_generation
            && record.app_server_thread_id() == Some(status.thread_id.as_str())
            && status.active_turn_id.is_none()
            && status.work_state() == cutex::app_server::work_state::WorkState::Idle
            && !status.background_work.as_ref().is_some_and(|work| work.running))
            .then(|| Self {
                active_turn_at: status.active_turn_observed_at.clone(),
                thread_status_at: status.thread_status_observed_at.clone(),
                resume_at: status.resume_snapshot_observed_at.clone(),
                started_count: status.event_method_counts.get("turn/started").copied().unwrap_or(0),
            })
    }
}

struct IdleStopProbe {
    record: std::sync::Arc<CutexSessionRecord>,
    state: IdleStop,
}

impl IdleStopProbe {
    fn still_valid(&self, record: &CutexSessionRecord, status: Option<&AppServerManagedRuntimeStatus>) -> bool {
        let previous = &self.record;
        if previous.cutex_session_id != record.cutex_session_id
            || previous.runtime_generation != record.runtime_generation
            || previous.app_server_runtime != record.app_server_runtime
            || previous.app_server_thread_id() != record.app_server_thread_id()
            || previous.current_runtime_agent_id != record.current_runtime_agent_id
            || previous.runtime_pid != record.runtime_pid
            || previous.alden_pid != record.alden_pid
            || record.pending_launch_id.is_some()
            || record.app_server_launch_claim_id.is_some()
        {
            return false;
        }
        match &self.state {
            IdleStop::AlreadyOffline | IdleStop::Exited => !status.is_some_and(|status| status.connected),
            IdleStop::Observed(observed) => status.and_then(|status| IdleTurnObservation::read(record, status))
                .as_ref() == Some(observed),
        }
    }
}

fn with_probed_runtime_mutation<T, P>(
    probe: impl FnOnce() -> Result<P, cutex::management::v2::user_input::UserInputExecutionError>,
    mutate: impl FnOnce(P, &mut RuntimeAdmission) -> Result<T, cutex::management::v2::user_input::UserInputExecutionError>,
) -> Result<T, cutex::management::v2::user_input::UserInputExecutionError> {
    let evidence = probe()?;
    let mut admission = RuntimeAdmission::acquire()
        .map_err(|_| session_mutation_invalid("management v2 session mutation lock poisoned"))?;
    mutate(evidence, &mut admission)
}

fn prepare_idle_stop(
    id: &str,
    params: &serde_json::Value,
    cleanup_idle: bool,
) -> Result<Option<IdleStopProbe>, cutex::management::v2::user_input::UserInputExecutionError> {
    let record = cutex::session::store::shared_session_row(id)
        .map_err(session_mutation_persistence_error)?
        .ok_or_else(|| session_mutation_invalid("cutex session not found"))?;
    // Let the locked mutation return its usual generation conflict.
    if params["expectedRuntimeGeneration"].as_u64() != Some(record.runtime_generation)
        || (!cleanup_idle && record.explicit_launch.is_none()) {
        return Ok(None);
    }
    let state = observe_idle_stop_for(&record, cleanup_idle).ok().flatten().ok_or_else(|| runtime_not_idle(&record))?;
    Ok(Some(IdleStopProbe { record, state }))
}

/// Already-reconciled offline runtimes need only an online fence. A dead
/// owner with a retained binding still needs normal stop reconciliation.
fn observe_idle_stop(record: &CutexSessionRecord) -> anyhow::Result<Option<IdleStop>> {
    observe_idle_stop_for(record, false)
}

fn observe_idle_stop_for(record: &CutexSessionRecord, cleanup_idle: bool) -> anyhow::Result<Option<IdleStop>> {
    if record.pending_launch_id.is_some() || record.app_server_launch_claim_id.is_some() {
        return Ok(None);
    }
    if let Some(binding) = &record.app_server_runtime {
        let status = load_app_server_runtime_status(&record.cutex_session_id)?;
        if let Some(status) = status.filter(|status| status.connected) {
            let Some(observed) = IdleTurnObservation::read(record, &status) else { return Ok(None); };
            let idle = if cleanup_idle {
                super::active_turn::migration_idle(&record.cutex_session_id, &status.thread_id, status.runtime_generation)?
            } else {
                workspace_idle(record)? == Some(true)
            };
            return Ok(idle.then_some(IdleStop::Observed(observed)));
        }
        if record.explicit_launch.is_some() && super::stock_lifecycle::stock_runtime_has_exited(record, binding)? {
            return Ok(Some(IdleStop::Exited));
        }
    } else if !super::management_archive::runtime_registration_live(record)? {
        return Ok(Some(IdleStop::AlreadyOffline));
    }
    Ok(None)
}

/// B3held (feature `maintenance-held-stop`): the kit's claim
/// (`params.maintenanceStop`), valid only on the owner's generation-fenced,
/// non-forced maintenance offline. The claim itself is checked by
/// `cutex::app_server::maintenance_stop`.
fn maintenance_stop_claim(
    method: &str,
    params: &serde_json::Value,
    supplied_generation: Option<u64>,
    require_idle: bool,
) -> Result<Option<cutex::app_server::maintenance_stop::MaintenanceStopClaim>, cutex::management::v2::user_input::UserInputExecutionError> {
    let Some(claim) = cutex::app_server::maintenance_stop::MaintenanceStopClaim::parse(params)
        .map_err(|message| session_mutation_invalid(&message))? else {
        return Ok(None);
    };
    let invalid = |message: &str| Err(session_mutation_invalid(&format!("maintenanceStop: {message}")));
    if method != "cutex/runtime/offline" || require_idle
        || params.get("reason").and_then(serde_json::Value::as_str)
            != Some(cutex::agent_bus::operation_notices::UPGRADE_MAINTENANCE_REASON)
    {
        return invalid("only for cutex/runtime/offline with the upgrade-maintenance reason");
    }
    if supplied_generation.is_none() {
        return invalid("requires expectedRuntimeGeneration");
    }
    if params.get("force").is_some_and(|force| force != false) {
        return invalid("a conditional stop is never forced");
    }
    if !cutex::management::users::caller_is_owner() {
        return invalid("owner only");
    }
    Ok(Some(claim))
}

fn verify_maintenance_pause<T>(
    record: &CutexSessionRecord,
    probe: &mut MaintenancePauseProbe,
    verify: impl FnOnce(Option<&cutex::asks::store::Presence>) -> T,
) -> Result<T, cutex::management::v2::user_input::UserInputExecutionError> {
    probe.recheck(&record.cutex_session_id, verify)
        .map_err(|reason| maintenance_stop_refused(record, reason, None))
}

fn maintenance_stop_refused(
    record: &CutexSessionRecord,
    reason: &str,
    observed: Option<cutex::app_server::work_state::WorkState>,
) -> cutex::management::v2::user_input::UserInputExecutionError {
    let mut error = runtime_not_idle(record);
    error.details["maintenanceStop"] = serde_json::json!({
        "refused": reason,
        "workState": observed.unwrap_or_default(),
    });
    error
}

fn runtime_not_idle(record: &CutexSessionRecord) -> cutex::management::v2::user_input::UserInputExecutionError {
    cutex::management::v2::user_input::UserInputExecutionError {
        stage: "route".into(),
        code: "runtime_not_idle".into(),
        message: "the runtime is busy or its idle state could not be confirmed".into(),
        retryable: true,
        details: serde_json::json!({"runtimeGeneration": record.runtime_generation}),
        outcome_unknown: false,
    }
}

fn idle_offline_receipt(record: &CutexSessionRecord) -> serde_json::Value {
    serde_json::json!({
        "status": "offline",
        "runtimeGeneration": record.runtime_generation,
        "runtimeAgentId": record.current_runtime_agent_id,
        "runtimeUpdatedAt": record.updated_at,
    })
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct LaunchProfileApplication {
    runtime: bool,
    tui: bool,
}

impl LaunchProfileApplication {
    fn scope(self) -> Option<&'static str> {
        match (self.runtime, self.tui) {
            (true, true) => Some("runtime_and_tui"),
            (true, false) => Some("runtime"),
            (false, true) => Some("tui"),
            (false, false) => None,
        }
    }

    fn receipt(self, requested: &str, effective: &str, source: &str) -> Option<serde_json::Value> {
        Some(serde_json::json!({
            "requested": requested,
            "selected": effective,
            "effective": effective,
            "source": source,
            "applicationScope": self.scope()?,
            "persisted": false,
        }))
    }
}

fn launch_profile_unavailable(
    requested: &str,
    error: anyhow::Error,
) -> cutex::management::v2::user_input::UserInputExecutionError {
    if let Some(refusal) = error.downcast_ref::<cutex::management::v2::feature_profiles::AgentRefusal>() {
        return refusal.user_input_error();
    }
    cutex::management::v2::user_input::UserInputExecutionError {
        stage: "runtime".to_string(),
        code: "launch_profile_unavailable".to_string(),
        message: format!("one-launch profile '{requested}' is unavailable: {error:#}"),
        retryable: false,
        details: serde_json::json!({
            "requested": requested,
            "persisted": false,
        }),
        outcome_unknown: false,
    }
}

fn launch_profile_not_applied(
    profile: &super::launch::ResolvedLaunchProfile,
) -> cutex::management::v2::user_input::UserInputExecutionError {
    cutex::management::v2::user_input::UserInputExecutionError {
        stage: "runtime".to_string(),
        code: "launch_profile_not_applied".to_string(),
        message:
            "the requested profile was not applied because the action reused existing processes"
                .to_string(),
        retryable: false,
        details: serde_json::json!({
            "requested": profile.requested,
            "effective": profile.effective_name(),
            "applicationScope": "none",
            "persisted": false,
        }),
        outcome_unknown: false,
    }
}

fn runtime_launch_error(error: anyhow::Error) -> cutex::management::v2::user_input::UserInputExecutionError {
    if let Some(refusal) = pinned_selection_error(&error) {
        return refusal;
    }
    use cutex::app_server::client::AppServerClientError;
    if error.chain().any(|cause| matches!(cause.downcast_ref::<AppServerClientError>(),
        Some(AppServerClientError::Connect(_)))) {
        return cutex::management::v2::user_input::UserInputExecutionError {
            stage: "runtime".into(), code: "runtime_unreachable".into(),
            message: "Could not reach the runtime.".into(), retryable: true,
            details: serde_json::json!({"diagnosticCode":"unreachable"}), outcome_unknown: false,
        };
    }
    runtime_mutation_error(error)
}

fn pinned_selection_error(error: &anyhow::Error) -> Option<cutex::management::v2::user_input::UserInputExecutionError> {
    use cutex::profiles::pinned_selection::{CODE, UPGRADE_CODE, Unavailable, UpgradeRequired};
    if let Some(error) = error.downcast_ref::<UpgradeRequired>() {
        return Some(cutex::management::v2::user_input::UserInputExecutionError {
            stage: "runtime".into(),
            code: UPGRADE_CODE.into(),
            message: error.to_string(),
            retryable: false,
            details: serde_json::json!({"requiredCapability":"offlineLaunchSelection"}),
            outcome_unknown: false,
        });
    }
    let unavailable = error.downcast_ref::<Unavailable>()?;
    Some(cutex::management::v2::user_input::UserInputExecutionError {
        stage: "runtime".into(),
        code: CODE.into(),
        message: unavailable.to_string(),
        retryable: false,
        details: unavailable.details(),
        outcome_unknown: false,
    })
}

fn runtime_mutation_error(
    error: anyhow::Error,
) -> cutex::management::v2::user_input::UserInputExecutionError {
    if error.downcast_ref::<cutex::personal_assistants::Fault>().is_some_and(|fault|
        fault.0 == cutex::personal_assistants::runtime_policy::PROFILE_BINDING_MISMATCH
    ) {
        return cutex::management::v2::profile_switch::assistant_profile_error(&error, "runtime");
    }
    if let Some(refusal) = cutex::management::v2::server::pa_runtime_admission_error(&error) {
        return refusal;
    }
    if error.is::<cutex::management::v2::storage_directories::DirectoryError>() {
        let mut result = directory_creation_error(error, "runtime_launch_failed");
        result.stage = "runtime".into();
        return result;
    }
    if let Some(reason) = cutex::schedules::runtime::RuntimeOnlineFailure::from_error(&error) {
        return cutex::management::v2::user_input::UserInputExecutionError {
            stage: "runtime".into(),
            code: reason.code().into(),
            message: format!("{error:#}"),
            retryable: reason.retryable(),
            outcome_unknown: false,
            details: serde_json::json!({}),
        };
    }
    if let Some(refusal) = error.downcast_ref::<cutex::management::v2::feature_profiles::AgentRefusal>() {
        return refusal.user_input_error();
    }
    if let Some(refusal) = pinned_selection_error(&error) {
        return refusal;
    }
    if cutex::runtime::claude::is_schema_start_refusal(&error) {
        return cutex::management::v2::user_input::UserInputExecutionError {
            stage: "runtime".into(), code: cutex::runtime::claude::SCHEMA_START_REFUSAL_CODE.into(),
            message: cutex::runtime::claude::SCHEMA_START_REFUSAL_DETAIL.into(),
            retryable: false, details: serde_json::json!({"needsAction":true}), outcome_unknown: false,
        };
    }
    if let Some(id) = cutex::agent_management::creator_paths::changed_session_id(&error) {
        return cutex::management::v2::user_input::UserInputExecutionError {
            stage: "runtime".into(), code: "creator_paths_changed".into(), message: format!("{error:#}"),
            retryable: false, details: serde_json::json!({"cutexSessionId":id}), outcome_unknown: false,
        };
    }

    if let Some(failed) = cutex::management::v2::server::launch_stop_failed_user_input_error("runtime", &error) {
        return failed;
    }
    // r271: the launch claim check met a busy host fence under the lane;
    // r271.1: a fence-first start/review stayed busy for its budget.
    if cutex::asks::pause_admission::is_deferred(&error)
        || error.chain().any(|cause| matches!(cause.downcast_ref::<cutex::agent_management::AgentManagementError>(),
            Some(cutex::agent_management::AgentManagementError::HostBusy(_))))
    {
        return cutex::management::v2::server::admission_busy_user_input_error("runtime", error);
    }
    // Saved ACP runtimes resolve their current profile address at every
    // start. Preserve these stable configuration refusals through anyhow
    // context, just as the creation path does; unrelated runtime failures
    // remain server errors. Match a code boundary, never a substring.
    let refusal = error.chain().find_map(|cause| {
        let message = cause.to_string();
        [cutex::profiles::interface_urls::BASE_URL_MISSING,
            cutex::profiles::interface_urls::RELAY_RUNTIME_UNAVAILABLE]
            .into_iter().find(|code| message.strip_prefix(*code)
                .is_some_and(|rest| rest.is_empty() || rest.starts_with(':')))
    });
    cutex::management::v2::user_input::UserInputExecutionError {
        stage: "runtime".to_string(),
        code: refusal.unwrap_or("runtime_mutation_failed").to_string(),
        message: format!("{error:#}"),
        retryable: refusal.is_none(),
        details: sqlite_contention_details(&error),
        outcome_unknown: false,
    }
}

/// Perform the offline step of an offline→online cutover on the owner's
/// behalf. The stop is fenced on the inspected generation and forced; only a
/// stop that cannot complete still surfaces `cutover_required`.
fn auto_cutover_runtime(
    record: &cutex::session::model::CutexSessionRecord,
    entry: &cutex::im::registry::CodingSessionRegistration,
    config: &cutex::profiles::model::CodezConfig,
    reason: &'static str,
    pid: Option<u32>,
) -> Result<(), cutex::management::v2::user_input::UserInputExecutionError> {
    eprintln!(
        "automatic runtime cutover for {} ({reason}); stopping the previous runtime",
        record.cutex_session_id
    );
    let _ = super::app_server_runtime::disconnect_runtime(&record.cutex_session_id);
    let live_agents = super::management_lifecycle::live_agents_for_management_entry(config, entry);
    match super::management_lifecycle::stop_cutex_session_runtime_for_entry_fenced(
        entry,
        &live_agents,
        true,
        Some(record.runtime_generation),
    ) {
        Ok(stop) if stop.stopped => Ok(()),
        Ok(stop) => {
            let mut error = runtime_cutover_required(record, reason, pid);
            error.message = format!(
                "automatic cutover could not stop the previous runtime: {}",
                stop.detail
            );
            Err(error)
        }
        Err(stop_error) => {
            let mut error = runtime_cutover_required(record, reason, pid);
            error.message = format!(
                "automatic cutover could not stop the previous runtime: {stop_error:#}"
            );
            Err(error)
        }
    }
}

fn runtime_cutover_required(
    record: &cutex::session::model::CutexSessionRecord,
    reason: &'static str,
    pid: Option<u32>,
) -> cutex::management::v2::user_input::UserInputExecutionError {
    cutex::management::v2::user_input::UserInputExecutionError {
        stage: "runtime".to_string(),
        code: "cutover_required".to_string(),
        message:
            "the existing managed runtime could not be safely recovered; explicit offline/cutover is required before launching a new generation"
                .to_string(),
        retryable: false,
        details: serde_json::json!({
            "runtimeGeneration": record.runtime_generation,
            "runtimePid": pid,
            "reason": reason,
            "recoveryAttempts": 1,
            "requiredAction": "cutex/runtime/offline",
        }),
        outcome_unknown: false,
    }
}

fn apply_optional_string(
    object: &serde_json::Map<String, serde_json::Value>,
    key: &str,
    target: &mut Option<String>,
) -> Result<(), cutex::management::v2::user_input::UserInputExecutionError> {
    let Some(value) = object.get(key) else {
        return Ok(());
    };
    *target = match value {
        serde_json::Value::Null => None,
        serde_json::Value::String(value) => Some(value.clone()),
        _ => {
            return Err(session_mutation_invalid(&format!(
                "{key} must be string or null"
            )))
        }
    };
    Ok(())
}

fn json_string_array(
    value: &serde_json::Value,
    label: &str,
) -> Result<Vec<String>, cutex::management::v2::user_input::UserInputExecutionError> {
    value
        .as_array()
        .ok_or_else(|| session_mutation_invalid(&format!("{label} must be an array")))?
        .iter()
        .map(|value| {
            value
                .as_str()
                .map(str::to_string)
                .ok_or_else(|| session_mutation_invalid(&format!("{label} must contain strings")))
        })
        .collect()
}

fn normalized_string_array(
    value: &serde_json::Value,
    label: &str,
) -> Result<Vec<String>, cutex::management::v2::user_input::UserInputExecutionError> {
    let mut values = json_string_array(value, label)?;
    if values.iter().any(|value| value.is_empty()) {
        return Err(session_mutation_invalid(&format!(
            "{label} must not contain empty strings"
        )));
    }
    values.sort();
    values.dedup();
    Ok(values)
}

/// `expectedRevision` is an optional fence: `None` when omitted or null.
fn optional_expected_revision(
    params: &serde_json::Value,
) -> Result<Option<u64>, cutex::management::v2::user_input::UserInputExecutionError> {
    match params.get("expectedRevision") {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(value) => value
            .as_u64()
            .filter(|revision| *revision <= cutex::management::v2::model::MAX_SAFE_SEQUENCE)
            .map(Some)
            .ok_or_else(|| session_mutation_invalid("expectedRevision must be a JSON-safe integer")),
    }
}

fn session_mutation_invalid(
    message: &str,
) -> cutex::management::v2::user_input::UserInputExecutionError {
    cutex::management::v2::user_input::UserInputExecutionError {
        stage: "route".to_string(),
        code: "invalid_request".to_string(),
        message: message.to_string(),
        retryable: false,
        details: serde_json::json!({}),
        outcome_unknown: false,
    }
}

fn session_mutation_invalid_error(
    error: anyhow::Error,
) -> cutex::management::v2::user_input::UserInputExecutionError {
    if let Some(refusal) = error.downcast_ref::<cutex::management::v2::feature_profiles::AgentRefusal>() {
        return refusal.user_input_error();
    }
    if let Some(refusal) = pinned_selection_error(&error) {
        return refusal;
    }
    if let Some(id) = cutex::agent_management::creator_paths::changed_session_id(&error) {
        return cutex::management::v2::user_input::UserInputExecutionError {
            stage: "runtime".into(), code: "creator_paths_changed".into(), message: format!("{error:#}"),
            retryable: false, details: serde_json::json!({"cutexSessionId":id}), outcome_unknown: false,
        };
    }

    session_mutation_invalid(&format!("{error:#}"))
}

pub(super) fn session_revision_conflict(
    expected_revision: u64,
    current_revision: u64,
) -> cutex::management::v2::user_input::UserInputExecutionError {
    cutex::management::v2::user_input::UserInputExecutionError {
        stage: "route".to_string(),
        code: "revision_conflict".to_string(),
        message: format!(
            "session revision conflict: expected {expected_revision}, current {current_revision}"
        ),
        retryable: true,
        details: serde_json::json!({
            "expectedRevision": expected_revision,
            "currentRevision": current_revision,
            "resyncRequired": true,
        }),
        outcome_unknown: false,
    }
}

fn session_mutation_persistence_error(
    error: anyhow::Error,
) -> cutex::management::v2::user_input::UserInputExecutionError {
    if let Some(refusal) = error.downcast_ref::<cutex::management::v2::feature_profiles::AgentRefusal>() {
        return refusal.user_input_error();
    }
    cutex::management::v2::user_input::UserInputExecutionError {
        stage: "route".to_string(),
        code: "event_persistence_unavailable".to_string(),
        message: format!("{error:#}"),
        retryable: true,
        details: sqlite_contention_details(&error),
        outcome_unknown: false,
    }
}

fn sqlite_contention_details(error: &anyhow::Error) -> serde_json::Value {
    cutex::store::sqlite_contention::describe(error)
        .map_or_else(|| serde_json::json!({}), |diagnostic| serde_json::json!({"sqliteContention": diagnostic}))
}

fn session_mutation_persistence_uncertain(
    detail: impl Into<String>,
) -> cutex::management::v2::user_input::UserInputExecutionError {
    cutex::management::v2::user_input::UserInputExecutionError {
        stage: "persistence".to_string(),
        code: "persistence_uncertain".to_string(),
        message: "the durable session outcome is uncertain; resync before retrying".to_string(),
        retryable: false,
        details: serde_json::json!({
            "diagnostic": detail.into(),
            "resyncRequired": true,
        }),
        outcome_unknown: true,
    }
}

fn flush_management_user_input_queue(
    cutex_session_id: &str,
    max_items: usize,
    ignore_pause: bool,
) -> anyhow::Result<usize> {
    let mut flushed = 0;
    while flushed < max_items
        && super::app_server_user_input::flush_queued(cutex_session_id, ignore_pause)?
    {
        flushed += 1;
    }
    Ok(flushed)
}

fn respond_management_native_server_request(
    cutex_session_id: &str,
    expected_runtime_generation: u64,
    message: serde_json::Value,
) -> Result<(), ManagementNativeForwardError> {
    use cutex::app_server::client::AppServerClientError;
    use cutex::app_server::manager::AppServerExactRuntimeHandleError;

    let handle = selected_native_manager(cutex_session_id)
        .map_err(|error| ManagementNativeForwardError::BeforeForward(format!("{error:#}")))?
        .handle_for_generation(cutex_session_id, expected_runtime_generation)
        .map_err(|error| match error {
            AppServerExactRuntimeHandleError::StaleGeneration { expected, actual } => {
                ManagementNativeForwardError::StaleRuntimeGeneration { expected, actual }
            }
            AppServerExactRuntimeHandleError::Unavailable(message) => {
                ManagementNativeForwardError::BeforeForward(message)
            }
        })?;
    handle.respond_raw(message).map_err(|error| match error {
        AppServerClientError::InvalidEndpoint(message)
        | AppServerClientError::InvalidOptions(message)
        | AppServerClientError::Connect(message)
        | AppServerClientError::Protocol(message)
        | AppServerClientError::RequestIdInUse(message) => {
            ManagementNativeForwardError::BeforeForward(message)
        }
        AppServerClientError::Backpressure(queue) => {
            ManagementNativeForwardError::BeforeForward(format!("app-server {queue} queue is full"))
        }
        AppServerClientError::Shutdown => ManagementNativeForwardError::BeforeForward(
            "app-server client is shut down".to_string(),
        ),
        AppServerClientError::Transport(message) | AppServerClientError::Disconnected(message) => {
            ManagementNativeForwardError::OutcomeUnknown(message)
        }
        AppServerClientError::Timeout { method } => ManagementNativeForwardError::OutcomeUnknown(
            format!("timed out waiting for app-server {method}"),
        ),
        AppServerClientError::Rpc(error) => ManagementNativeForwardError::OutcomeUnknown(format!(
            "unexpected native RPC error {}: {}",
            error.code, error.message
        )),
    })
}

/// Reject known unsupported native operations before selecting a runtime manager.
fn dsh_unsupported_native_request(message: &serde_json::Value) -> Option<serde_json::Value> {
    let method = message.get("method")?.as_str()?;
    let feature = match method {
        "thread/fork" => "fork",
        "thread/rollback" | "thread/revert" | "claude/thread/revert" => "revert",
        "thread/delete" => "delete",
        "turn/steer" => "steer",
        _ => return None,
    };
    Some(serde_json::json!({
        "jsonrpc":"2.0", "id":message.get("id").cloned().unwrap_or(serde_json::Value::Null),
        "error":{"code":-32601,"message":format!("DSH does not support {feature}"),
            "data":{"unsupported":true,"runtime":"dsh","feature":feature,"method":method}}
    }))
}

struct NativeEffortSelection {
    generation: u64,
    thread: String,
    model: Option<String>,
    effort: String,
}

impl NativeEffortSelection {
    fn from_request(record: &CutexSessionRecord, message: &serde_json::Value) -> Option<Self> {
        use cutex::profiles::reasoning::NATIVE_EFFORTS;
        use cutex::session::model::CutexSessionRuntimeBackend;
        let params = &message["params"];
        let thread = record.app_server_thread_id()?;
        let effort = params["effort"].as_str()?;
        record.reasoning_resolution.as_ref()?;
        (record.runtime_backend == CutexSessionRuntimeBackend::Host
            && message["method"] == cutex::app_server::commands::THREAD_SETTINGS_UPDATE_METHOD
            && params["threadId"] == thread && NATIVE_EFFORTS.contains(&effort))
            .then(|| Self {
                generation: record.runtime_generation,
                thread: thread.to_owned(),
                model: params["model"].as_str().map(str::to_owned),
                effort: effort.to_owned(),
            })
    }

    fn apply_ack(&self, record: &mut CutexSessionRecord, response: &serde_json::Value) -> anyhow::Result<()> {
        use cutex::profiles::reasoning::{self, SessionEffort};
        if response.get("result").is_none() || response.get("error").is_some()
            || record.runtime_backend != cutex::session::model::CutexSessionRuntimeBackend::Host
            || record.runtime_generation != self.generation
            || record.app_server_thread_id() != Some(self.thread.as_str())
            || record.is_retired()
        {
            return Ok(());
        }
        let Some(saved) = record.reasoning_resolution.as_ref() else { return Ok(()); };
        let requested_model = self.model.as_ref().map(|requested| {
            response.pointer("/result/threadSettings/model").and_then(serde_json::Value::as_str)
                .unwrap_or(requested).to_owned()
        });
        if record.reasoning_defaults.as_ref() == Some(&self.effort)
            && saved.resolution.configured.as_ref() == Some(&self.effort)
            && requested_model.as_ref().is_none_or(|model| record.model_defaults.as_ref() == Some(model))
        {
            return Ok(());
        }
        let model = requested_model.as_ref().or(record.model_defaults.as_ref())
            .unwrap_or(&saved.requested_model).clone();
        let model_changed = model != saved.requested_model;
        let skipped = if model_changed { Vec::new() } else { saved.resolution.skipped.clone() };
        if let Some(requested_model) = requested_model {
            record.model_defaults = Some(requested_model);
        }
        record.reasoning_defaults = Some(self.effort.clone());
        let refreshed = if model_changed {
            // The runtime already accepted the explicit choice. A profile or
            // catalog read failure must not discard it.
            match cutex::launch::stock::fresh_effort_resolution(record) {
                Ok(resolution) => resolution,
                Err(error) => {
                    eprintln!("Could not refresh reasoning defaults for {}: {error:#}", record.cutex_session_id);
                    None
                }
            }
        } else {
            None
        };
        record.reasoning_resolution = if refreshed.is_some() {
            refreshed
        } else {
            let mut resolution = reasoning::resolve(Some(&self.effort), None, None, None, None)
                .map_err(anyhow::Error::msg)?;
            resolution.skipped = skipped;
            Some(SessionEffort { requested_model: model, resolved_model: None, resolution })
        };
        record.bump_durable_revision()?;
        record.updated_at = chrono::Utc::now().to_rfc3339();
        Ok(())
    }
}

/// Only ledger receipt probes use this bounded internal dispatch. External
/// status may recover and write a receipt, so it reserves the mutation lane
/// just like the ordinary Native route.
fn forward_deadline_recheck(
    session: &str,
    message: serde_json::Value,
    until: std::time::Instant,
) -> Result<serde_json::Value, String> {
    use cutex::management::v2::session_coordination::ReservationError;
    use std::time::{Duration, Instant};

    let started = Instant::now();
    let method = message["method"].as_str().unwrap_or_default();
    let status_probe = matches!(method, "thread/externalInput/status" | "claude/input/status");
    if !status_probe && method != "thread/items/list" {
        return Err("unsupported ledger receipt probe".into());
    }
    let lane = status_probe.then(|| cutex::management::v2::user_input::session_input_lock(session))
        .transpose().map_err(|error| error.to_string())?;
    let _reservation = if let Some(lane) = &lane {
        loop {
            let remaining = until.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                eprintln!("cutex input ledger (settle): receipt lane timeout lane_ms={}", started.elapsed().as_millis());
                return Err("receipt probe lane budget elapsed".into());
            }
            match lane.try_lock() {
                Ok(reservation) => break Some(reservation),
                Err(ReservationError::WouldBlock) => checked_operation!(RetrySleep, std::thread::sleep(remaining.min(Duration::from_millis(25)))),
                Err(error) => return Err(error.to_string()),
            }
        }
    } else {
        None
    };
    let lane_ms = started.elapsed().as_millis();
    if Instant::now() >= until { return Err("receipt probe budget elapsed".into()); }
    if status_probe {
        super::management_archive::api::ensure_input_allowed(session).map_err(|error| error.to_string())?;
    }
    let manager = selected_native_manager(session).map_err(|error| error.to_string())?;
    let handle = match message["params"]["runtimeGeneration"].as_u64() {
        Some(generation) => manager.handle_for_generation(session, generation)
            .map_err(|error| error.to_string())?,
        None => manager.handle(session).map_err(|error| error.to_string())?,
    };
    let rpc = Instant::now();
    let result = handle.request_raw_message_until(message, until).map_err(|error| error.to_string());
    let total = started.elapsed().as_millis();
    if total >= 500 {
        eprintln!("cutex input ledger (settle): receipt lane_ms={lane_ms} rpc_ms={} total_ms={total}", rpc.elapsed().as_millis());
    }
    result
}

fn forward_management_native_request(
    cutex_session_id: &str,
    message: serde_json::Value,
) -> Result<serde_json::Value, ManagementNativeForwardError> {
    use cutex::app_server::client::AppServerClientError;

    if message["method"] == cutex::maintenance::INTERRUPT_FORWARD_METHOD {
        return interrupt_maintenance_turn(cutex_session_id, message);
    }
    if message["method"]==cutex::agent_bus::native_subagent::PROOF_METHOD {
        let principal:cutex::agent_bus::native_subagent::ChildPrincipal=serde_json::from_value(message["params"].clone())
            .map_err(|_|ManagementNativeForwardError::BeforeForward("invalid child principal".into()))?;
        if principal.parent_session_id!=cutex_session_id {return Ok(serde_json::json!(false));}
        return super::app_server_runtime::verify_native_child_principal(&principal)
            .map(serde_json::Value::Bool).map_err(|error|ManagementNativeForwardError::BeforeForward(error.to_string()));
    }
    let mut message = message;
    if message["method"].as_str().is_some_and(|m|m.starts_with("thread/realtime/")) {
        return forward_voice(cutex_session_id, message);
    }
    let expected_generation = message.as_object_mut()
        .and_then(|object| object.remove("_cutexMemberSettingsGeneration"))
        .and_then(|value| value.as_u64());
    with_native_mutation_reservation(cutex_session_id, message, |message| {
        let annotate_model_list = message["method"] == "model/list";

        if message.get("method").and_then(serde_json::Value::as_str)
            .is_none_or(cutex::management::v2::request_idempotency::method_needs_idempotency) {
            if cutex::management::v2::workspace_migrations::blocks_admission(cutex_session_id)
                .map_err(|error| ManagementNativeForwardError::BeforeForward(error.to_string()))?
            {
                return Err(ManagementNativeForwardError::BeforeForward("workspace_migration_in_progress".into()));
            }
            super::management_archive::api::ensure_input_allowed(cutex_session_id)
                .map_err(|error| ManagementNativeForwardError::BeforeForward(error.to_string()))?;
        }
        let is_dsh = cutex::session::store::with_cutex_session_store(|store| {
            store
                .sessions
                .get(cutex_session_id)
                .is_some_and(|record| record.dsh_session.is_some())
        })
        .map_err(|error| ManagementNativeForwardError::BeforeForward(format!("{error:#}")))?;
        if is_dsh {
            if let Some(error) = dsh_unsupported_native_request(&message) {
                return Ok(error);
            }
        }
        let mut passive_notes=cutex::app_server::pre_turn_notes::Report::default();
        let mut effort_selection = None;
        if let Some(record) = super::asks_runtime::record(cutex_session_id) {
            effort_selection = NativeEffortSelection::from_request(&record, &message);
            if let Some(thread) = record.app_server_thread_id() {
                if cutex::app_server::pre_turn_notes::triggers_turn(&message, thread) ||
                    message["method"] == "review/start" && message["params"]["threadId"] == thread {
                    passive_notes=super::turn_notes::synchronize_in_lane(cutex_session_id, thread, Some(record.runtime_generation));
                    if let Some(id)=message["params"]["clientUserMessageId"].as_str() {passive_notes.attach_to_input(cutex_session_id,id);}
                }
            }
        }
        let manager = selected_native_manager(cutex_session_id)
            .map_err(|error| ManagementNativeForwardError::BeforeForward(format!("{error:#}")))?;
        let generation = expected_generation.or_else(|| effort_selection.as_ref().map(|value| value.generation));
        let handle = match generation {
            Some(generation) => manager.handle_for_generation(cutex_session_id, generation)
                .map_err(|error| format!("{error:#}")),
            None => manager.handle(cutex_session_id).map_err(|error| format!("{error:#}")),
        }.map_err(ManagementNativeForwardError::BeforeForward)?;
        let stop_hold = if message["method"] == "turn/interrupt" {
            let status = manager.status(cutex_session_id)
                .map_err(|error| ManagementNativeForwardError::BeforeForward(error.to_string()))?;
            let thread = message["params"]["threadId"].as_str();
            let hold = cutex::asks::control::hold_queue_for_owner_interrupt(
                cutex_session_id, status.as_ref(), thread, message["params"]["turnId"].as_str(),
            ).map_err(|error| ManagementNativeForwardError::BeforeForward(error.to_string()))?;
            if hold.is_none() {
                if let Some(thread) = thread {
                    super::asks_runtime::revoke_internal_interrupt(cutex_session_id, thread)
                        .map_err(|error| ManagementNativeForwardError::BeforeForward(error.to_string()))?;
                }
            }
            hold
        } else {
            None
        };
        let response = if expected_generation.is_some() {
            // Keep a silent runtime from holding the session lane
            // while the Director's request waits for Native.
            handle.request_raw_message_with_timeout(message, std::time::Duration::from_secs(3))
        } else {
            super::native_history_forward::forward(&handle, message)
        };
        let response = response.map_err(|error| match error {
                AppServerClientError::RequestIdInUse(message) => {
                    ManagementNativeForwardError::NativeRequestIdInUse(message)
                }
                AppServerClientError::InvalidEndpoint(message)
                | AppServerClientError::InvalidOptions(message)
                | AppServerClientError::Connect(message)
                | AppServerClientError::Protocol(message) => {
                    ManagementNativeForwardError::BeforeForward(message)
                }
                AppServerClientError::Backpressure(queue) => {
                    ManagementNativeForwardError::BeforeForward(format!(
                        "app-server {queue} queue is full"
                    ))
                }
                AppServerClientError::Shutdown => ManagementNativeForwardError::BeforeForward(
                    "app-server client is shut down".to_string(),
                ),
                AppServerClientError::Transport(message)
                | AppServerClientError::Disconnected(message) => {
                    ManagementNativeForwardError::OutcomeUnknown(message)
                }
                AppServerClientError::Timeout { method } => {
                    ManagementNativeForwardError::OutcomeUnknown(format!(
                        "timed out waiting for app-server {method}"
                    ))
                }
                AppServerClientError::Rpc(error) => {
                    ManagementNativeForwardError::OutcomeUnknown(format!(
                        "unexpected collapsed native RPC error {}: {}",
                        error.code, error.message
                    ))
                }
            });
        if matches!(&response, Err(ManagementNativeForwardError::BeforeForward(_)
            | ManagementNativeForwardError::NativeRequestIdInUse(_)))
        {
            if let Some(hold) = stop_hold {
                if let Err(error) = cutex::asks::control::undo_owner_interrupt_hold(cutex_session_id, hold) {
                    eprintln!("raw interrupt: could not restore the prior queue hold of {cutex_session_id}: {error:#}");
                }
            }
        }
        let mut response = response?;
        if let Some(selection) = effort_selection.filter(|_| response.get("result").is_some()) {
            let save = cutex::session::store::cutex_sessions_path().and_then(|path|
                cutex::session::store::update_session_row(&path, cutex_session_id, |record| {
                    selection.apply_ack(record, &response)
                }));
            save.map_err(|error| ManagementNativeForwardError::OutcomeUnknown(format!(
                "Native accepted effort selection but its session defaults could not be saved: {error:#}"
            )))?;
        }
        if annotate_model_list {
            cutex::profiles::catalog_api::complete_native_model_list(&mut response);
            let status = manager.status(cutex_session_id).ok().flatten();
            cutex::app_server::ultrafast::annotate_catalog(
                &handle, &mut response, status.as_ref().map(|status| status.thread_id.as_str()),
                status.as_ref().is_some_and(|status| status.claude_diagnostics.is_some()),
            );
        }
        if !passive_notes.is_empty() {
            response["passiveNotes"] = serde_json::json!(passive_notes);
        }
        Ok(response)
    })
}

fn interrupt_maintenance_turn(
    session: &str,
    mut message: serde_json::Value,
) -> Result<serde_json::Value, ManagementNativeForwardError> {
    use cutex::app_server::manager::AppServerExactRuntimeHandleError;
    let expected = message["params"]["generation"].as_u64().filter(|value| *value > 0)
        .ok_or_else(|| ManagementNativeForwardError::BeforeForward("maintenance target generation is required".into()))?;
    message["method"] = "turn/interrupt".into();
    with_native_mutation_reservation(session, message, |mut message| {
        let before = |error: anyhow::Error| ManagementNativeForwardError::BeforeForward(error.to_string());
        let manager = selected_native_manager(session).map_err(before)?;
        let handle = manager.handle_for_generation(session, expected).map_err(|error| match error {
            AppServerExactRuntimeHandleError::StaleGeneration { expected, actual } => {
                ManagementNativeForwardError::StaleRuntimeGeneration { expected, actual }
            }
            AppServerExactRuntimeHandleError::Unavailable(message) => ManagementNativeForwardError::BeforeForward(message),
        })?;
        let status = manager.status(session).map_err(before)?.filter(|status| {
            status.connected && status.runtime_generation == expected
                && status.active_turn_id.is_some()
                && status.active_turn_id.as_deref() == message["params"]["turnId"].as_str()
        });
        let Some(status) = status else {
            return Ok(serde_json::json!({"error":{"code":"maintenance_target_changed"}}));
        };
        message["params"] = serde_json::json!({"threadId": status.thread_id, "turnId": status.active_turn_id});
        handle.request_raw_message_with_timeout(message, std::time::Duration::from_secs(5))
            .map_err(|error| ManagementNativeForwardError::OutcomeUnknown(error.to_string()))
    })
}

// Only the private voice route constructs these envelopes. Never use the
// generic history forwarder or surface Native error text for signalling.
fn forward_voice(
    session: &str, mut message: serde_json::Value,
) -> Result<serde_json::Value, ManagementNativeForwardError> {
    use cutex::app_server::manager::AppServerExactRuntimeHandleError as HandleError;
    use cutex::app_server::client::AppServerClientError as ClientError;
    use ManagementNativeForwardError as Failure;
    let generation = message.as_object_mut()
        .and_then(|object| object.remove("_cutexVoiceGeneration"))
        .and_then(|value| value.as_u64())
        .ok_or_else(|| Failure::BeforeForward("missing voice generation".into()))?;
    let dispatch = |message| {
        let handle = super::app_server_runtime::runtime_manager()
            .handle_for_generation(session, generation)
            .map_err(|error| match error {
                HandleError::StaleGeneration { expected, actual } => Failure::StaleRuntimeGeneration { expected, actual },
                HandleError::Unavailable(_) => Failure::BeforeForward("offline".into()),
            })?;
        handle.request_raw_message_with_timeout(message, std::time::Duration::from_secs(3))
            .map_err(|error| match error {
                ClientError::Timeout { .. } | ClientError::Transport(_) | ClientError::Disconnected(_) =>
                    Failure::OutcomeUnknown("voice request outcome unknown".into()),
                _ => Failure::BeforeForward("voice request failed".into()),
            })
    };
    match message["method"].as_str() {
        Some("thread/realtime/start") => with_native_mutation_reservation(session, message, |message| {
            if cutex::management::v2::workspace_migrations::blocks_admission(session)
                .map_err(|_| Failure::BeforeForward("voice_unavailable".into()))? {
                return Err(Failure::BeforeForward("workspace_migration_in_progress".into()));
            }
            super::management_archive::api::ensure_input_allowed(session)
                .map_err(|_| Failure::BeforeForward("archive_unavailable".into()))?;
            dispatch(message)
        }).map_err(|error| match error {
            // The shared pause gate reports a migration as Deferred. Resolve
            // the specific hold after dropping the mutation reservation.
            Failure::BeforeForward(ref reason) if reason == "admission_deferred"
                && matches!(cutex::management::v2::workspace_migrations::blocks_admission(session), Ok(true)) =>
                Failure::BeforeForward("workspace_migration_in_progress".into()),
            other => other,
        }),
        // A lease timeout must be able to close an existing call even after
        // admission closes. The two catalog/history reads never create calls.
        Some("thread/realtime/stop" | "thread/realtime/list" | "thread/realtime/listVoices") => dispatch(message),
        _ => Err(Failure::BeforeForward("unsupported voice operation".into())),
    }
}

pub(super) fn with_native_mutation_reservation<T>(
    cutex_session_id: &str,
    message: serde_json::Value,
    forward: impl FnOnce(serde_json::Value) -> Result<T, ManagementNativeForwardError>,
) -> Result<T, ManagementNativeForwardError> {
    // The raw native route also permits start/steer/interrupt and settings.
    // Reads must remain available while a mutation waits for native IO.
    let mutating = message
        .get("method")
        .and_then(serde_json::Value::as_str)
        .is_none_or(cutex::management::v2::request_idempotency::method_needs_idempotency);
    let lane = if mutating {
        Some(
            cutex::management::v2::user_input::session_input_lock(cutex_session_id)
                .map_err(|error| ManagementNativeForwardError::BeforeForward(error.to_string()))?,
        )
    } else {
        None
    };
    let _operation = lane
        .as_ref()
        .map(|lane| lane.reserve())
        .transpose()
        .map_err(|error| ManagementNativeForwardError::BeforeForward(error.to_string()))?;
    if mutating {
        if let Some(refusal) = same_service_gate(cutex_session_id)
            .map_err(|error| ManagementNativeForwardError::BeforeForward(error.to_string()))?
        {
            return Err(ManagementNativeForwardError::BeforeForward(refusal.code.into()));
        }
    }

    if matches!(message.get("method").and_then(serde_json::Value::as_str),
        Some("turn/start" | "turn/steer" | "review/start" | "thread/realtime/start" | "thread/goal/set" | "thread/compact/start")) {
        let gate = cutex::asks::store::AskStore::open_default()
            .and_then(|store| cutex::asks::pause_admission::gate(&store, cutex_session_id))
            .map_err(|e| ManagementNativeForwardError::BeforeForward(e.to_string()))?;
        match gate {
            cutex::asks::pause_admission::Gate::Open=>{},
            cutex::asks::pause_admission::Gate::Paused=>return Err(ManagementNativeForwardError::BeforeForward("agent_paused".into())),
            cutex::asks::pause_admission::Gate::Deferred=>return Err(ManagementNativeForwardError::BeforeForward("admission_deferred".into())),
        }
    }
    forward(message)
}

pub(super) struct SameServiceRefusal {
    pub(super) code: &'static str,
    pub(super) message: &'static str,
    pub(super) details: serde_json::Value,
}

/// None when the same-service claim allows this owner action. An unconfirmed
/// recovery on an offline agent first lands on the source account, so the
/// owner's action (going online, sending input) proceeds; while the agent
/// is still running the owner is told to take it offline.
pub(super) fn same_service_gate(session: &str) -> anyhow::Result<Option<SameServiceRefusal>> {
    if !cutex::session::same_service_switch_blocks_mutation(session)? {
        return Ok(None);
    }
    if let Some(action) = cutex::session::same_service_switch_recovery_pending(session)? {
        let reason = match cutex::management::v2::settle_same_service_offline_recovery(session) {
            Ok(true) => return Ok(None),
            Ok(false) => "source recovery has not been confirmed".to_owned(),
            Err(error) => format!("{error:#}"),
        };
        return Ok(Some(SameServiceRefusal {
            code: "profile_switch_recovery_unconfirmed",
            message: "Account switch recovery is not confirmed. Take the agent offline to restore its source account.",
            details: serde_json::json!({ "actionId": action, "reason": reason }),
        }));
    }
    Ok(Some(SameServiceRefusal {
        code: "profile_switch_busy",
        message: "A same-service account switch is already pending",
        details: serde_json::json!({}),
    }))
}

fn require_same_service_switch_idle(session: &str) -> Result<(), cutex::management::v2::user_input::UserInputExecutionError> {
    let Some(refusal) = same_service_gate(session).map_err(session_mutation_persistence_error)? else {
        return Ok(());
    };
    let mut error = session_mutation_invalid(refusal.message);
    error.code = refusal.code.into();
    error.retryable = true;
    error.details = refusal.details;
    Err(error)
}

fn require_same_service_switch_stop_allowed(session: &str) -> Result<(), cutex::management::v2::user_input::UserInputExecutionError> {
    if cutex::session::same_service_switch_blocks_stop(session).map_err(session_mutation_persistence_error)? {
        let mut error = session_mutation_invalid("A same-service account switch is already pending");
        error.code = "profile_switch_busy".into();
        error.retryable = true;
        return Err(error);
    }
    Ok(())
}

/// After an owner stop, finish an unconfirmed recovery on the source account.
/// A failure stays in the switch receipt and is retried by the next owner action.
fn settle_same_service_recovery_after_stop(session: &str) {
    // The recovery worker's own stop runs inside its execution and settles
    // itself; only an owner stop finishes the recovery here.
    if !matches!(cutex::session::same_service_switch_blocks_mutation(session), Ok(true))
        || !matches!(cutex::session::same_service_switch_recovery_pending(session), Ok(Some(_)))
    {
        return;
    }
    if let Err(error) = cutex::management::v2::settle_same_service_offline_recovery(session) {
        eprintln!("same-service recovery after offline is still pending for {session}: {error:#}");
    }
}

/// Picks the runtime manager for a native forward. Only the record's kind is
/// needed, so this reads the shared snapshot (no whole-store copy).
fn selected_native_manager(id: &str) -> anyhow::Result<&'static cutex::app_server::manager::AppServerRuntimeManager> {
    let is_claude = cutex::session::store::with_cutex_session_store(|store| {
        store
            .sessions
            .get(id)
            .is_some_and(|record| record.claude_session.is_some())
    })?;
    if is_claude {
        Ok(super::claude_runtime::manager())
    } else {
        Ok(super::app_server_runtime::runtime_manager())
    }
}

pub(crate) fn load_app_server_runtime_status(
    cutex_session_id: &str,
) -> anyhow::Result<Option<cutex::app_server::manager::AppServerManagedRuntimeStatus>> {
    if let Some(status) = super::claude_runtime::manager().status(cutex_session_id)? {
        return Ok(Some(status));
    }
    super::app_server_runtime::runtime_manager().status(cutex_session_id)
}

pub(super) fn workspace_migration_pending() -> cutex::management::v2::user_input::UserInputExecutionError {
    cutex::management::v2::user_input::UserInputExecutionError {
        stage: "runtime".into(), code: "workspace_migration_in_progress".into(),
        message: "The workspace migration holds this session".into(), retryable: true,
        details: serde_json::json!({"reasonCode":"workspace_migration_in_progress"}), outcome_unknown: false,
    }
}

pub(super) fn workspace_migration_runtime() -> cutex::management::v2::workspace_migrations::Runtime {
    cutex::management::v2::workspace_migrations::Runtime {
        idle: workspace_idle,
        stop: workspace_stop,
        owner_allows_restore: |id| {
            cutex::asks::store::AskStore::open_default()?.inspect(|state|!state.owner_offline.contains(id))
        },
        startup_wants_online: |record| {
            use cutex::asks::pause_admission::{gate, Gate};
            Ok(!cutex::agent_management::agent_execution_blocked(record)
                && cutex::session::runtime_intent::startup_wants_online(record)?
                && gate(&cutex::asks::store::AskStore::open_default()?, &record.cutex_session_id)? == Gate::Open)
        },
        restart: workspace_restart,
        release: |id| { let _ = super::app_server_user_input::flush_queued_if_idle(id); },
    }
}

fn workspace_idle(record: &CutexSessionRecord) -> anyhow::Result<Option<bool>> {
    let id = &record.cutex_session_id;
    if cutex::asks::store::AskStore::open_default()?.try_has_session_lease(id)? != Some(false) {
        return Ok(None);
    }
    let status = load_app_server_runtime_status(id)?;
    let Some(status) = status.filter(|status| status.connected) else {
        if record.pending_launch_id.is_some() || super::management_archive::runtime_registration_live(record)? {
            return Ok(None);
        }
        return Ok(Some(false));
    };
    if record.pending_launch_id.is_some() || record.app_server_launch_claim_id.is_some()
        || status.runtime_generation != record.runtime_generation
        || record.app_server_thread_id() != Some(status.thread_id.as_str())
        || status.active_turn_id.is_some()
        || status.background_work.is_some_and(|work| work.running)
    {
        return Ok(None);
    }
    Ok(super::active_turn::migration_idle(id, &status.thread_id, status.runtime_generation)?.then_some(true))
}

fn workspace_stop(record: &CutexSessionRecord) -> anyhow::Result<()> {
    if record.dsh_session.is_none() && record.claude_session.is_none() && record.app_server_runtime.is_some() {
        let current=cutex::session::store::shared_session_row(&record.cutex_session_id)?
            .ok_or_else(||anyhow::anyhow!("workspace owner missing"))?;
        let job=current.workspace_migration_id.ok_or_else(||anyhow::anyhow!("workspace hold lost"))?;
        cutex::asks::automatic_gate::hold_for_quiescence(&record.cutex_session_id,record.runtime_generation,Some(job))?;
    }
    anyhow::ensure!(workspace_idle(record)? == Some(true), "workspace runtime is no longer proven idle");
    let stopped = mutate_management_v2_runtime(
        &record.cutex_session_id, "cutex/runtime/offline",
        &serde_json::json!({"force":false,"expectedRuntimeGeneration":record.runtime_generation}),
    ).map_err(|error|anyhow::anyhow!("{}",error.message))?;
    anyhow::ensure!(stopped["status"] == "offline", "workspace runtime stop pending");
    Ok(())
}

fn workspace_restart(
    record: &CutexSessionRecord,
    _action: &str,
    owner: &cutex::management::control_plane::HumanManagementPrincipal,
) -> anyhow::Result<()> {
    let id = &record.cutex_session_id;
    runtime_pa_preflight(id).map_err(|error|anyhow::anyhow!("{}",error.message))?;
    let result = online_management_v2_session_inner(Some(owner),id,serde_json::json!({"openVisibleTerminal":false}))
        .map_err(|error|anyhow::anyhow!("{}",error.message))?;
    anyhow::ensure!(result["status"] == "online", "workspace runtime has not resumed");
    let (live, receipt) = cutex::session::store::with_cutex_session_store(|sessions| {
        let live = sessions.sessions.get(id)?;
        Some((live.clone(), super::stock_lifecycle::matching_ready_receipt(live,sessions).cloned()))
    })?.context("resumed session disappeared")?;
    let thread = live.app_server_thread_id().context("resumed native thread missing")?;
    anyhow::ensure!(record.app_server_thread_id() == Some(thread), "native thread changed during migration");
    let status = load_app_server_runtime_status(id)?.context("workspace runtime observation missing")?;
    anyhow::ensure!(status.connected && status.runtime_generation == live.runtime_generation
        && status.thread_id == thread, "resumed runtime does not match the exact thread and generation");
    if live.explicit_launch.is_some() {
        let receipt = receipt.context("workspace Ready occurrence missing")?;
        anyhow::ensure!(cutex::session::reviewed_registration::occurrence_launch_cwd(&receipt)?
            == cutex::session::service::cutex_session_launch_cwd(&live), "resumed occurrence cwd did not match");
        cutex::management::v2::stock_temp::verify_workspace_migration_temp(&live)?;
    }
    cutex::session::runtime_intent::note_online(id);
    Ok(())
}

#[cfg(test)]
#[path = "pinned_selection_http_tests.rs"]
mod pinned_selection_http_tests;

#[cfg(test)]
mod tests {
    #[test]
    fn b3held_busy_ask_writer_cannot_block_another_session_mutation() {
        use cutex::asks::store::AskStore;
        use std::sync::mpsc;
        use std::time::Duration;
        let record = cutex::session::model::CutexSessionRecord::from_codex_session_id("busy-pause").unwrap();
        let dir = std::env::temp_dir().join(format!("cutex-b3held-{}", uuid::Uuid::new_v4()));
        let store = AskStore::at(&dir);
        store.with_state(|state| {
            cutex::asks::agent_pause::pause(state, &record.cutex_session_id, "owner", None, chrono::Utc::now());
        }).unwrap();
        let (ready, prepared) = mpsc::channel();
        let (resume, go) = mpsc::channel();
        let (checking, inside) = mpsc::channel();
        let (done, completed) = mpsc::channel();
        std::thread::scope(|scope| {
            let stop = scope.spawn(move || {
                super::with_probed_runtime_mutation(
                    || {
                        let probe = store.prepare_maintenance_pause(&record.cutex_session_id).unwrap();
                        ready.send(()).unwrap();
                        go.recv().unwrap();
                        Ok(probe)
                    },
                    |mut probe, _| {
                        checking.send(()).unwrap();
                        super::verify_maintenance_pause(&record, &mut probe, |_| ())
                    },
                )
            });
            prepared.recv_timeout(Duration::from_secs(10)).unwrap();
            // The writer arrives after preflight and stays active until
            // another session has run through the same global mutation lane.
            let file = std::fs::OpenOptions::new().read(true).write(true)
                .open(dir.join("asks-v1.lock")).unwrap();
            fs2::FileExt::try_lock_exclusive(&file).unwrap();
            resume.send(()).unwrap();
            inside.recv_timeout(Duration::from_secs(10)).unwrap();
            let online = scope.spawn(|| super::with_probed_runtime_mutation(
                || Ok(()), |(), _| Ok(done.send(()).unwrap()),
            ));
            let progressed = completed.recv_timeout(Duration::from_secs(2));
            drop(file);
            let refusal = stop.join().unwrap().unwrap_err();
            online.join().unwrap().unwrap();
            progressed.expect("the maintenance stop waited for the AskStore writer inside the mutation lane");
            assert_eq!(refusal.code, "runtime_not_idle");
            assert_eq!(refusal.details["maintenanceStop"]["refused"], "pause-unavailable");
            assert!(refusal.retryable && !refusal.outcome_unknown);
        });
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn b3held_maintenance_stop_claim_is_only_for_the_fenced_unforced_maintenance_offline() {
        let reason = cutex::agent_bus::operation_notices::UPGRADE_MAINTENANCE_REASON;
        let claim = serde_json::json!({"workState":"held","turnId":"t","callId":"c","pauseId":"maintenance:1",
            "maintenancePauseId":"maintenance:1"});
        let ok = serde_json::json!({"expectedRuntimeGeneration":3,"force":false,"reason":reason,"maintenanceStop":claim});
        assert!(super::maintenance_stop_claim("cutex/runtime/offline", &ok, Some(3), false).unwrap().unwrap().held);
        assert_eq!(super::maintenance_stop_claim("cutex/runtime/offline",
            &serde_json::json!({"expectedRuntimeGeneration":3,"reason":reason}), Some(3), false).unwrap(), None);
        let refused = |method: &str, params: serde_json::Value, generation: Option<u64>, require_idle: bool| {
            let error = super::maintenance_stop_claim(method, &params, generation, require_idle).unwrap_err();
            assert!(!error.retryable && !error.outcome_unknown, "{error:?}");
        };
        refused("cutex/runtime/close", ok.clone(), Some(3), false);
        refused("cutex/runtime/offline", ok.clone(), Some(3), true);
        refused("cutex/runtime/offline", ok.clone(), None, false);
        let mut forced = ok.clone(); forced["force"] = serde_json::json!(true);
        refused("cutex/runtime/offline", forced, Some(3), false);
        let mut other_reason = ok.clone(); other_reason["reason"] = serde_json::json!("owner");
        refused("cutex/runtime/offline", other_reason, Some(3), false);
        let mut incomplete = ok.clone(); incomplete["maintenanceStop"]["pauseId"] = serde_json::Value::Null;
        refused("cutex/runtime/offline", incomplete, Some(3), false);
    }

    #[test]
    fn b3held_maintenance_stop_refusal_is_retryable_and_names_the_reason() {
        let record = cutex::session::model::CutexSessionRecord::from_codex_session_id("b3held-refusal").unwrap();
        let error = super::maintenance_stop_refused(&record, "pause-changed",
            Some(cutex::app_server::work_state::WorkState::Held));
        assert_eq!(error.code, "runtime_not_idle");
        assert!(error.retryable && !error.outcome_unknown);
        assert_eq!(error.details["maintenanceStop"], serde_json::json!({"refused":"pause-changed","workState":"held"}));
    }

    #[test]
    fn idle_stop_rechecks_turn_after_waiting_for_mutation_lock() {
        let lane = super::MANAGEMENT_V2_SESSION_MUTATION_LOCK.get_or_init(super::OperationLane::new);
        let held = lane.lock().unwrap();
        let mut record = cutex::session::model::CutexSessionRecord::from_codex_session_id("idle-fence-test").unwrap();
        record.runtime_generation = 7;
        let matching = super::AppServerManagedRuntimeStatus {
            cutex_session_id: record.cutex_session_id.clone(),
            thread_id: record.app_server_thread_id().unwrap().into(),
            runtime_generation: 7,
            connected: true,
            active_turn_id: None,
            active_turn_observed_at: None,
            thread_status: Some(serde_json::json!({"type": "idle"})),
            thread_status_observed_at: None,
            thread_settings: None,
            thread_settings_source: None,
            thread_settings_complete: false,
            thread_settings_observed_at: None,
            runtime_workspace_roots: None,
            instruction_sources: None,
            resume_snapshot_observed_at: None,
            work: cutex::app_server::work_state::WorkEvidence::bootstrap(
                &serde_json::json!({"thread":{"status":"idle"}})),
            event_method_counts: Default::default(),
            same_service_context_v1: false,
            initialized_user_agent: None,
            last_event_at: None,
            last_error: None,
            claude_diagnostics: None,
            background_work: None,
        };
        let mut unconfirmed = matching.clone();
        unconfirmed.work = Default::default();
        unconfirmed.thread_status = None;
        assert!(super::IdleTurnObservation::read(&record, &unconfirmed).is_none());
        let observed = super::IdleTurnObservation::read(&record, &matching).unwrap();
        let probe = super::IdleStopProbe { record: std::sync::Arc::new(record.clone()), state: super::IdleStop::Observed(observed) };
        assert!(probe.still_valid(&record, Some(&matching)));
        let status = std::sync::Mutex::new(matching);
        let (waiting, entered) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            let request = scope.spawn(|| {
                super::with_probed_runtime_mutation(
                    || {
                        waiting.send(()).unwrap();
                        Ok(probe)
                    },
                    |probe, _| {
                        assert!(lane.held_by_current_thread());
                        probe.still_valid(&record, Some(&*status.lock().unwrap()))
                            .then_some(()).ok_or_else(|| super::runtime_not_idle(&record))
                    },
                )
            });
            let observed_before_lock = entered.recv_timeout(std::time::Duration::from_secs(2));
            if observed_before_lock.is_ok() {
                status.lock().unwrap().active_turn_id = Some("new-native-turn".into());
            }
            drop(held);
            let result = request.join().unwrap();
            observed_before_lock.expect("Native probe waited for the shared mutation lock");
            assert_eq!(result.unwrap_err().code, "runtime_not_idle");
        });
        let receipt = super::idle_offline_receipt(&record);
        assert_eq!(receipt["status"], "offline");
        assert_eq!(receipt["runtimeGeneration"], 7);
        assert_eq!(receipt["runtimeUpdatedAt"], record.updated_at);
    }

    fn assert_adapter_wait_is_local(automatic: bool, close: bool) {
        use std::sync::mpsc;
        let _home = IsolatedTestHome::new_private("l3rt01-adapter-wait").unwrap();
        let other = "cutex.l3rt01-bystander";
        save_cas_fixture("cutex.l3rt01-claude", other);
        let id = if close {
            let mut store = load_cutex_session_store().unwrap();
            let id = "cutex.l3rt01-claude";
            let row = store.sessions.get_mut(id).unwrap();
            let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
            row.runtime_backend = cutex::session::model::CutexSessionRuntimeBackend::ClaudeSubscription;
            row.runtime_generation = 7;
            row.claude_session = Some(serde_json::from_value(json!({
                "deployment":{"python":dir.join("python"),"adapter_source":dir.join("adapter"),
                    "claude_cli":dir.join("cli"),"claude_home":dir.join("account"),"tui_binary":dir.join("tui")},
                "thread_id":"thread", "state_dir":dir, "model":"sonnet"
            })).unwrap());
            save_cutex_session_store(&store).unwrap();
            id.to_owned()
        } else {
            save_dsh_immutable_mutation_fixture()
        };
        let before = load_cutex_session_store().unwrap().sessions[&id].clone();
        let lane = cutex::management::v2::user_input::session_input_lock(&id).unwrap();
        let (ready, entered) = mpsc::channel();
        let (release, resume) = mpsc::channel();
        let (progress, observed) = mpsc::channel();
        let worker_id = id.clone();
        let worker = thread::spawn(move || {
            SYNTHETIC_ADAPTER_WAIT.set(Some(Box::new(move || {
                ready.send(()).unwrap();
                let _ = resume.recv_timeout(Duration::from_secs(15));
            })));
            if automatic {
                automatic_online_management_v2_session(&worker_id)
            } else if close {
                mutate_management_v2_session(&worker_id, "cutex/runtime/offline",
                    json!({"expectedRuntimeGeneration":7}))
            } else {
                mutate_management_v2_session(&worker_id, "cutex/runtime/online", json!({}))
            }
        });
        entered.recv_timeout(Duration::from_secs(5)).expect("did not reach synthetic adapter");
        let same_busy = lane.try_lock().is_err();
        let bystander = thread::spawn(move || {
            let result = mutate_management_v2_session(other, "cutex/session/metadata/update",
                json!({"displayName":"during adapter wait"}));
            let cleanup_blocked = cutex::session::lifecycle_gate::lock().is_err();
            let _ = progress.send((result, cleanup_blocked));
        });
        let early = observed.recv_timeout(Duration::from_secs(3));
        let _ = release.send(());
        let failure = worker.join().unwrap().unwrap_err();
        bystander.join().unwrap();
        assert!(failure.message.contains("synthetic adapter returned"), "{failure:?}");
        assert!(same_busy, "session A lost its operation reservation");
        let (metadata, cleanup_blocked) = early.expect("session B queued behind the adapter wait");
        metadata.unwrap();
        assert!(cleanup_blocked, "cleanup crossed an in-flight adapter effect");
        assert!(cutex::session::lifecycle_gate::lock().is_ok());
        assert_eq!(load_cutex_session_store().unwrap().sessions[&id], before);
    }

    #[test]
    fn l3rt01_cleanup_exclusion_lasts_until_the_last_adapter_finishes() {
        let _home = IsolatedTestHome::new_private("l3rt01-overlap").unwrap();
        let first = cutex::management::v2::user_input::session_input_lock("cutex.l3rt01-first").unwrap();
        let second = cutex::management::v2::user_input::session_input_lock("cutex.l3rt01-second").unwrap();
        let _first = first.reserve().unwrap();
        let mut a = RuntimeAdmission::acquire().unwrap();
        assert!(a.enter_adapter("cutex.l3rt01-second").is_err());
        a.enter_adapter("cutex.l3rt01-first").unwrap();
        let _second = second.reserve().unwrap();
        let mut b = RuntimeAdmission::acquire().unwrap();
        b.enter_adapter("cutex.l3rt01-second").unwrap();
        drop(a);
        let busy = lock_session_mutations().unwrap_err();
        assert!(busy.retryable && !busy.outcome_unknown);
        assert_eq!(busy.details["reason"], "adapter_lifecycle_busy");
        drop(b);
        assert!(lock_session_mutations().is_ok());
    }

    #[test]
    fn l3rt01_stale_generation_never_reaches_adapter() {
        let _home = IsolatedTestHome::new_private("l3rt01-stale").unwrap();
        let id = save_dsh_immutable_mutation_fixture();
        let before = load_cutex_session_store().unwrap().sessions[&id].clone();
        let error = thread::spawn(move || {
            SYNTHETIC_ADAPTER_WAIT.set(Some(Box::new(|| panic!("stale generation reached adapter"))));
            mutate_management_v2_session(&id, "cutex/runtime/offline",
                json!({"expectedRuntimeGeneration":before.runtime_generation + 1})).unwrap_err()
        }).join().unwrap();
        assert_eq!(error.code, "revision_conflict");
    }

    #[test]
    fn rv186_same_session_lifecycle_waits_for_the_adapter_phase() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::{mpsc, Arc};
        let _home = IsolatedTestHome::new_private("rv186-same").unwrap();
        let id = save_dsh_immutable_mutation_fixture();
        let before = load_cutex_session_store().unwrap().sessions[&id].clone();
        let generation = before.runtime_generation;
        let released = Arc::new(AtomicBool::new(false));
        let (ready, entered) = mpsc::channel();
        let (release, resume) = mpsc::channel::<()>();
        let first_id = id.clone();
        let first = thread::spawn(move || {
            SYNTHETIC_ADAPTER_WAIT.set(Some(Box::new(move || {
                ready.send(()).unwrap();
                let _ = resume.recv_timeout(Duration::from_secs(15));
            })));
            mutate_management_v2_session(&first_id, "cutex/runtime/online", json!({}))
        });
        entered.recv_timeout(Duration::from_secs(5)).expect("first start did not reach the adapter phase");
        let (done_tx, done_rx) = mpsc::channel();
        let second_id = id.clone();
        let flag = released.clone();
        let overlapped = Arc::new(AtomicBool::new(false));
        let seen = overlapped.clone();
        let second = thread::spawn(move || {
            SYNTHETIC_ADAPTER_WAIT.set(Some(Box::new(move || {
                if !flag.load(Ordering::SeqCst) { seen.store(true, Ordering::SeqCst); }
            })));
            let result = mutate_management_v2_session(&second_id, "cutex/runtime/offline",
                json!({"expectedRuntimeGeneration": generation}));
            done_tx.send(()).unwrap();
            result
        });
        let early = done_rx.recv_timeout(Duration::from_secs(2));
        released.store(true, Ordering::SeqCst);
        release.send(()).unwrap();
        let first = first.join().unwrap();
        let second = second.join().unwrap();
        eprintln!("RV186 same-session: early_done={} first={:?} second={:?}", early.is_ok(),
            first.as_ref().err().map(|e| &e.message), second.as_ref().map_err(|e| (&e.code, &e.message)));
        assert!(!overlapped.load(Ordering::SeqCst), "two lifecycle effects for one session overlapped");
        if early.is_ok() {
            let error = second.expect_err("same-session stop completed during the start's adapter phase");
            assert!(error.retryable, "early same-session refusal must be retryable: {error:?}");
        }
        assert_eq!(load_cutex_session_store().unwrap().sessions[&id], before);
        assert!(cutex::session::lifecycle_gate::lock().is_ok(), "adapter count leaked after normal return");
    }

    // The panic fence persists for the process lifetime. Isolate it from other tests.
    #[test]
    fn rv186_isolated_panic_in_adapter_phase_keeps_destructive_fence() {
        // Do not inherit a sibling's temporary HOME: its teardown can remove
        // the child's SQLite files while the bystander mutation is running.
        if crate::cli_app::test_home::runs_in_private_process(
            "cli_app::management_context::tests::rv186_isolated_panic_in_adapter_phase_keeps_destructive_fence",
        ) {
            return;
        }
        let _home = IsolatedTestHome::new_private("rv186-panic").unwrap();
        let other = "cutex.rv186-bystander";
        save_cas_fixture("cutex.rv186-claude", other);
        // Inject the panic after admission, independent of provider preflight.
        // A setup failure must not satisfy the panic assertion.
        let worker = thread::spawn(|| {
            let id = "cutex.rv186-claude";
            let lane = cutex::management::v2::user_input::session_input_lock(id).unwrap();
            let _reservation = lane.reserve().unwrap();
            let mut admission = RuntimeAdmission::acquire().unwrap();
            admission.enter_adapter(id).unwrap();
            panic!("rv186 synthetic adapter panic");
        });
        let payload = worker.join().unwrap_err();
        assert_eq!(payload.downcast_ref::<&str>(), Some(&"rv186 synthetic adapter panic"));
        let busy = lock_session_mutations().unwrap_err();
        assert_eq!(busy.code, "adapter_lifecycle_restart_required");
        assert_eq!(busy.details["reason"], busy.code);
        assert!(!busy.retryable);
        assert!(busy.message.contains("restart"));
        assert!(!lock_session_mutations().unwrap_err().retryable);
        mutate_management_v2_session(other, "cutex/session/metadata/update",
            json!({"displayName":"after adapter panic"})).unwrap();
    }

    #[test]
    fn l3rt01_owner_start_leaves_other_sessions_available() {
        assert_adapter_wait_is_local(false, false);
    }

    #[test]
    fn l3rt01_automatic_start_leaves_other_sessions_available() {
        assert_adapter_wait_is_local(true, false);
    }

    #[test]
    fn l3rt01_claude_close_leaves_other_sessions_available() {
        assert_adapter_wait_is_local(false, true);
    }

    #[test]
    fn blocked_idle_probe_leaves_other_session_online_mutation_unblocked() {
        use std::sync::mpsc;
        let (probing, probe_entered) = mpsc::channel();
        let (release, released) = mpsc::channel();
        let (online, online_done) = mpsc::channel();
        std::thread::scope(|scope| {
            let stop = scope.spawn(move || {
                super::with_probed_runtime_mutation(
                    || {
                        probing.send(()).unwrap();
                        released.recv().unwrap();
                        Ok(())
                    },
                    |(), _| Ok(()),
                )
            });
            probe_entered.recv().unwrap();
            let start = scope.spawn(move || {
                super::with_probed_runtime_mutation(
                    || Ok(()),
                    |(), _| {
                        online.send(()).unwrap();
                        Ok(())
                    },
                )
            });
            let started_while_probe_waited = online_done.recv_timeout(std::time::Duration::from_secs(2));
            release.send(()).unwrap();
            stop.join().unwrap().unwrap();
            start.join().unwrap().unwrap();
            started_while_probe_waited.expect("a blocked Native probe held the shared online mutation lock");
        });
    }
    #[test]
    fn create_errors_keep_the_launch_path_and_source() {
        let path = std::path::Path::new("legacy-native/bundle.json");
        let error = anyhow::Error::new(std::io::Error::from(std::io::ErrorKind::NotFound))
            .context(cutex::launch::LaunchPath::new(path, "selected_native_manifest"));
        let response = super::launch_path_error(&error).unwrap();
        assert_eq!(response.code, "launch_file_missing");
        assert_eq!(response.details["path"], path.to_str().unwrap());
        assert_eq!(response.details["source"], "selected_native_manifest");
    }

    #[cfg(windows)]
    #[test]
    fn create_profile_reports_credential_acl_recovery() {
        let path = std::path::Path::new("fixtures/private-profile/auth.json");
        let error = anyhow::Error::new(cutex::platform::private_fs::PrivateFsError::DaclNotPrivate)
            .context(cutex::launch::LaunchPath::new(path, "selected_profile_credential"));
        let response = super::create_profile_error(error);
        assert_eq!(response.code, "profile_credential_acl");
        assert_eq!(response.stage, "validation");
        assert_eq!(response.details["path"], path.to_str().unwrap());
        assert_eq!(response.details["recovery"], "repairPrivateAclOrReconnectProfile");
    }

    #[test]
    fn create_name_conflict_returns_the_same_thread_for_adoption() {
        use cutex::agent_management::{AgentActionId, AgentManagementError, HumanAdoptRequest};
        let native_id = "018e0000-0000-7000-8000-0000c0004901";
        let request = HumanAdoptRequest {
            owner_created_native: true,
            session_only: false,
            creation_defaults: None,
            native_id: native_id.into(),
            cwd: std::env::temp_dir().display().to_string(),
            formal_name: "Busy Name".into(),
            action_id: AgentActionId::new(format!("human-new-{native_id}")).unwrap(),
        };
        let error = anyhow::Error::new(AgentManagementError::Conflict("agent_name_conflict"))
            .context(super::super::light_new::SavedNativeAdoption(request.clone()));
        let response = super::saved_native_name_conflict(&error).unwrap();
        assert_eq!(response.code, "agent_name_conflict");
        assert_eq!(response.details["nativeThreadId"], native_id);
        assert_eq!(response.details["adoptRequest"], serde_json::to_value(request).unwrap());
        assert!(!response.retryable);
    }

    #[test]
    fn create_start_failure_distinguishes_start_retry_from_create_replay() {
        for outcome_unknown in [true, false] {
            let mut cause = super::human_agent_error("native_failure", "failed to read thread", serde_json::json!({}));
            cause.outcome_unknown = outcome_unknown;
            let response = super::created_agent_start_failed("cutex.created", cause);
            assert_eq!(response.code, "agent_setup_incomplete");
            assert_eq!(response.details["cutexSessionId"], "cutex.created");
            assert_eq!(response.details["startRetryable"], !outcome_unknown);
            assert_eq!(response.details["startError"]["code"], "native_failure");
            assert!(!response.retryable);
            assert!(!response.outcome_unknown);
        }
    }

    // r290 P9: exercise the actual already-offline Claude producer as well
    // as the conditional restore consumer, with no adapter process needed.
    #[test]
    fn maintenance_repeated_claude_offline_invalidates_confirmed_restore() {
        let _home = super::super::test_home::IsolatedTestHome::new("p9-repeat-claude-stop").unwrap();
        let id = format!("cutex.p9-repeat-{}", uuid::Uuid::new_v4());
        let state_dir = std::env::temp_dir().join(&id);
        std::fs::create_dir_all(&state_dir).unwrap();
        let mut row = cutex::session::model::CutexSessionRecord::new(
            id.clone(), None, cutex::platform::host::current_host_name(), state_dir.display().to_string(), None,
        ).unwrap();
        row.runtime_generation = 7;
        row.runtime_backend = cutex::session::model::CutexSessionRuntimeBackend::ClaudeSubscription;
        let alias = format!("p9-owner-stop-{}", uuid::Uuid::new_v4());
        row.display_name_hint = Some(alias.clone());
        row.claude_session = Some(serde_json::from_value(serde_json::json!({
            "deployment":{"python":state_dir.join("python"),"adapter_source":state_dir.join("adapter"),
                "claude_cli":state_dir.join("cli"),"claude_home":state_dir.join("account"),"tui_binary":state_dir.join("tui")},
            "thread_id":"thread", "state_dir":state_dir, "model":"sonnet"
        })).unwrap());
        let path = cutex::session::store::cutex_sessions_path().unwrap();
        cutex::session::store::with_locked_session_rows(&path, |rows| {
            rows.insert_session(&id, row.clone()); rows.commit()?; Ok(())
        }).unwrap();
        cutex::runtime::claude::close_expected(&id, Some(7)).unwrap();
        let confirmed = cutex::session::store::shared_session_row(&id).unwrap().unwrap();
        super::mutate_management_v2_session(&alias, "cutex/runtime/offline", serde_json::json!({
            "expectedRuntimeGeneration":7
        })).unwrap();
        let current = cutex::session::store::shared_session_row(&id).unwrap().unwrap();
        assert_ne!(confirmed.updated_at, current.updated_at);
        assert_ne!(confirmed.last_runtime_stop, current.last_runtime_stop);
        assert_eq!(current.runtime_generation, 7);
        assert!(current.runtime_pid.is_none());
        assert_eq!(current.claude_session, confirmed.claude_session);
        let error = super::with_runtime_updated_at_fence::<()>(&id, Some(&serde_json::json!(confirmed.updated_at)), || {
            panic!("older kit confirmation reached launch after a repeated owner stop")
        }).unwrap_err();
        assert_eq!(error.details["reason"], "runtime_intent_changed");
        let error = super::with_runtime_stop_fence::<()>(&id, &serde_json::json!(confirmed.last_runtime_stop), || {
            panic!("queued start reached launch after the owner's newer offline")
        }).unwrap_err();
        assert_eq!(error.details["reason"], "runtime_intent_changed");
        assert!(!error.retryable);
    }

    #[test]
    fn offline_submit_stop_fence_survives_metadata_and_startup_repair() {
        use cutex::session::store::{cutex_sessions_path, repair_cutex_session_permission_alias,
            shared_session_row, with_locked_session_rows};

        let _home = super::super::test_home::IsolatedTestHome::new("submit-stop-fence").unwrap();
        let id = "cutex.submit-stop-fence";
        let mut row = cutex::session::model::CutexSessionRecord::new(
            id.into(), Some("thread".into()), cutex::platform::host::current_host_name(),
            std::env::temp_dir().display().to_string(), None,
        ).unwrap();
        row.last_runtime_stop = Some(uuid::Uuid::new_v4());
        row.permission_defaults = Some("workspace-write".into());
        row.sandbox_mode = Some("read-only".into());
        let expected = serde_json::json!(row.last_runtime_stop);
        with_locked_session_rows(&cutex_sessions_path().unwrap(), |rows| {
            rows.insert_session(id, row.clone());
            rows.commit()?;
            Ok(())
        }).unwrap();
        super::mutate_management_v2_session(id, "cutex/session/metadata/update", serde_json::json!({"displayName":"renamed"})).unwrap();
        super::mutate_management_v2_session(id, "cutex/session/visibility/hide", serde_json::json!({})).unwrap();
        let edited = shared_session_row(id).unwrap().unwrap();
        assert_ne!(row.updated_at, edited.updated_at);
        let busy = super::with_runtime_stop_fence::<()>(&id, &expected, || {
            assert!(repair_cutex_session_permission_alias(id).unwrap().is_some());
            Err(cutex::management::v2::server::admission_busy_user_input_error(
                "route", anyhow::anyhow!("simulated busy after alias repair")))
        }).unwrap_err();
        assert_eq!(busy.code, cutex::asks::pause_admission::ADMISSION_BUSY_CODE);
        let repaired = shared_session_row(id).unwrap().unwrap();
        assert_ne!(edited.updated_at, repaired.updated_at);
        assert_eq!(repaired.last_runtime_stop, row.last_runtime_stop);
        assert_eq!(super::with_runtime_stop_fence(&id, &expected, || Ok("launch")).unwrap(), "launch");
    }

    // r290 P9: an owner can stop an already-offline runtime without changing
    // its generation. The older kit confirmation must not start it again.
    #[test]
    fn maintenance_online_updated_at_fence_keeps_newer_owner_offline() {
        let _home = super::super::test_home::IsolatedTestHome::new("maintenance-online-fence").unwrap();
        let id = format!("cutex.p9-intent-{}", uuid::Uuid::new_v4());
        let mut record = cutex::session::model::CutexSessionRecord::new(
            id.clone(), None, "private".into(), std::env::temp_dir().display().to_string(), None,
        ).unwrap();
        record.runtime_generation = 7;
        record.updated_at = "2026-11-17T00:00:00Z".into();
        let path = cutex::session::store::cutex_sessions_path().unwrap();
        cutex::session::store::with_locked_session_rows(&path, |rows| {
            rows.insert_session(&id, record.clone()); rows.commit()?; Ok(())
        }).unwrap();
        let confirmed = serde_json::json!(record.updated_at);
        cutex::session::store::with_locked_session_rows(&path, |rows| {
            let current = rows.session_mut(&id).unwrap();
            current.updated_at = "2026-11-17T00:00:01Z".into();
            rows.commit()?; Ok(())
        }).unwrap();
        let error = super::with_runtime_updated_at_fence::<()>(&id, Some(&confirmed), || {
            panic!("a stale maintenance request reached launch")
        }).unwrap_err();
        assert_eq!(error.code, "revision_conflict");
        assert_eq!(error.details["reason"], "runtime_intent_changed");
        assert!(!error.outcome_unknown);
        let current = serde_json::json!("2026-11-17T00:00:01Z");
        super::with_runtime_updated_at_fence(&id, Some(&current), || Ok(())).unwrap();
        // Omission keeps explicit normal owner start semantics unchanged.
        super::with_runtime_updated_at_fence(&id, None, || Ok(())).unwrap();
    }
    #[test]
    fn claude_schema_refusal_is_definite_and_sanitized() {
        let error = super::runtime_mutation_error(
            anyhow::Error::new(cutex::runtime::claude::ClaudeStartRefusal)
                .context("private child diagnostic must not reach the client"));
        assert_eq!(error.code, cutex::runtime::claude::SCHEMA_START_REFUSAL_CODE);
        assert!(!error.retryable);
        assert!(!error.outcome_unknown);
        assert_eq!(error.details["needsAction"], true);
        assert!(!error.message.contains("private child"));
        assert!(super::runtime_mutation_error(anyhow::anyhow!("Claude adapter exited 1")).retryable);
    }
    #[test]
    fn creator_path_errors_keep_code_and_session_through_runtime_context() {
        for mapper in [super::runtime_mutation_error, super::session_mutation_invalid_error] {
            let error: anyhow::Error = cutex::agent_management::AgentManagementError::CreatorPathsChanged("cutex.changed".into()).into();
            let error = mapper(error.context("start child runtime"));
            assert_eq!(error.code, "creator_paths_changed");
            assert_eq!(error.details["cutexSessionId"], "cutex.changed");
            assert!(!error.retryable);
        }
    }


    #[test]
    fn memory_injection_defaults_update_persists_without_restarting_all_runtime_families() {
        let _home = super::super::test_home::IsolatedTestHome::new("memory-injection-update").unwrap();
        for backend in [CutexSessionRuntimeBackend::Host, CutexSessionRuntimeBackend::ClaudeSubscription,
            CutexSessionRuntimeBackend::Dsh, CutexSessionRuntimeBackend::Kimi] {
            let id=format!("cutex.{}",uuid::Uuid::new_v4());
            let mut record=CutexSessionRecord::new(id.clone(),None,"test".into(),std::env::temp_dir().to_string_lossy().into_owned(),None).unwrap();
            record.runtime_backend=backend;
            record.runtime_generation=42;
            let mut store=load_cutex_session_store().unwrap();
            store.sessions.insert(id.clone(),record.clone());
            cutex::session::store::save_cutex_session_store(&store).unwrap();
            let revision=record.revision;
            mutate_management_v2_session(&id,"cutex/session/defaults/update",serde_json::json!({"expectedRevision":revision,"patch":{"memoryInjection":false}})).unwrap();
            let saved=cutex::session::store::shared_session_row(&id).unwrap().unwrap();
            assert!(!saved.memory_injection);
            assert_eq!(saved.runtime_generation,42);
            assert_eq!(saved.runtime_backend,backend);
            assert!(mutate_management_v2_session(&id,"cutex/session/defaults/update",serde_json::json!({"expectedRevision":revision,"patch":{"memoryInjection":true}})).is_err());
            assert!(mutate_management_v2_session(&id,"cutex/session/defaults/update",serde_json::json!({"patch":{"memoryInjection":null}})).is_err());
            mutate_management_v2_session(&id,"cutex/session/defaults/update",serde_json::json!({"expectedRevision":saved.revision,"patch":{"memoryInjection":true}})).unwrap();
            assert!(cutex::session::store::shared_session_row(&id).unwrap().unwrap().memory_injection);
        }
    }

    #[test]
    fn native_ack_saves_an_explicit_selection_equal_to_the_inherited_effort() {
        use cutex::profiles::reasoning::{self, EffortSource, SessionEffort};
        use serde_json::json;
        let mut record = CutexSessionRecord::new(
            format!("cutex.{}", uuid::Uuid::new_v4()), Some("thread-fixture".into()),
            "host".into(), "/workspace".into(), None,
        ).unwrap();
        record.runtime_backend = CutexSessionRuntimeBackend::Host;
        record.model_defaults = Some("model-fixture".into());
        record.reasoning_resolution = Some(SessionEffort {
            requested_model: "model-fixture".into(),
            resolved_model: None,
            resolution: reasoning::resolve(None, None, Some("high"), None, None).unwrap(),
        });
        let request = json!({"method":"thread/settings/update",
            "params":{"threadId":"thread-fixture","effort":"high"}});
        let selection = NativeEffortSelection::from_request(&record, &request).unwrap();
        let before = record.durable_revision();
        selection.apply_ack(&mut record, &json!({"error":{"code":-32602}})).unwrap();
        assert_eq!(record.durable_revision(), before);
        assert!(record.reasoning_defaults.is_none());

        let success = json!({"result":{}});
        let mut replaced = record.clone();
        replaced.runtime_generation += 1;
        selection.apply_ack(&mut replaced, &success).unwrap();
        assert!(replaced.reasoning_defaults.is_none());
        selection.apply_ack(&mut record, &success).unwrap();
        assert_eq!(record.reasoning_defaults.as_deref(), Some("high"));
        let saved = &record.reasoning_resolution.as_ref().unwrap().resolution;
        assert_eq!(saved.configured.as_deref(), Some("high"));
        assert_eq!(saved.source, EffortSource::Session);
        assert_eq!(record.durable_revision(), before + 1);
        selection.apply_ack(&mut record, &success).unwrap();
        assert_eq!(record.durable_revision(), before + 1);
    }

    #[test]
    fn offline_native_defaults_validate_merged_model_effort_before_persistence() {
        use cutex::config::global_settings::ConfigValueUpdate::Set;
        use cutex::profiles::{lifecycle, settings_api};
        let home = super::super::test_home::IsolatedTestHome::new("offline-native-model-effort").unwrap();
        let profile = lifecycle::create_profile(&lifecycle::NewProfile {
            name:"offline-model-fixture".into(), kind:lifecycle::NewProfileKind::ApiKey,
            preset:None, base_url:Some("http://127.0.0.1:9/v1".into()),
            model:Some("gemini-4-argon".into()), api_key:Some(settings_api::ApiKey("fixture-key-not-real".into())),
        }).unwrap();
        let catalog = home.root().join("models.json");
        let rows: Vec<_> = [("gemini-4-argon", "high"), ("other-model", "low")].into_iter().map(|(id, effort)| {
            let models = cutex::profiles::model_discovery::ModelCatalog {
                models:vec![id.into()], ..Default::default()
            };
            let mut row = cutex::profiles::model_discovery::preset(&models,None,None)["models"][0].clone();
            row["supported_reasoning_levels"] = serde_json::json!([{"effort":effort,"description":"fixture"}]);
            row["default_reasoning_level"] = serde_json::json!(effort);
            row
        }).collect();
        cutex::config::atomic::write_private_pretty_json_atomic(&catalog, &serde_json::json!({"models":rows}), "offline-model-fixture").unwrap();
        settings_api::update_profile(&profile.id, &settings_api::ProfileApiPatch {
            codex_config:cutex::profiles::codex_profile::CodexProfileConfigPatch {
                model_catalog_json:Set(catalog.to_string_lossy().into_owned()),
                model_reasoning_effort:Set("high".into()), ..Default::default()
            }, ..Default::default()
        }).unwrap();
        let native_id=uuid::Uuid::new_v4().to_string();
        let id=format!("cutex.{native_id}");
        let mut record=CutexSessionRecord::new(id.clone(),Some(native_id.clone()),"test".into(),home.root().to_string_lossy().into_owned(),Some(profile.name.clone())).unwrap();
        record.runtime_backend=CutexSessionRuntimeBackend::Host;
        record.permission_defaults=Some("read-only".into());
        record.sandbox_mode=Some("read-only".into());
        record.approval_policy=Some("never".into());
        record.model_defaults=Some("gemini-4-argon".into());
        record.reasoning_defaults=Some("high".into());
        record.explicit_launch=Some(serde_json::from_value(serde_json::json!({
            "version":4,"native_id":native_id,"native_home":home.root(),
            "bundle_manifest":home.root().join("unused-bundle.json"),"bundle_sha256":"0".repeat(64)
        })).unwrap());
        cutex::launch::stock::current_configuration(&record).unwrap();
        let mut obsolete = record.clone();
        obsolete.model_defaults = Some("retired-fixture-model".into());
        let error = cutex::launch::stock::current_configuration(&obsolete).unwrap_err();
        let refusal = runtime_mutation_error(error);
        assert_eq!(refusal.code, cutex::profiles::pinned_selection::CODE);
        assert_eq!(refusal.details["reason"], "modelUnavailable");
        assert_eq!(refusal.details["model"], "retired-fixture-model");
        assert_eq!(obsolete.model_defaults.as_deref(), Some("retired-fixture-model"));
        let mut store=load_cutex_session_store().unwrap();
        store.sessions.insert(id.clone(),record.clone());
        cutex::session::store::save_cutex_session_store(&store).unwrap();
        let before=serde_json::to_value(cutex::session::store::shared_session_row(&id).unwrap().unwrap().as_ref()).unwrap();
        for patch in [serde_json::json!({"reasoningEffort":"xhigh"}),serde_json::json!({"model":"other-model"})] {
            let error=mutate_management_v2_session(&id,"cutex/session/defaults/update",serde_json::json!({"expectedRevision":record.revision,"patch":patch})).unwrap_err();
            assert!(error.message.contains("not offered by model"),"{}",error.message);
            assert_eq!(error.code, cutex::profiles::pinned_selection::CODE);
            assert_eq!(error.details["reason"], "effortUnavailable");
            assert_eq!(serde_json::to_value(cutex::session::store::shared_session_row(&id).unwrap().unwrap().as_ref()).unwrap(),before);
        }
        let local_before=serde_json::to_value(&store).unwrap();
        let error=cutex::session::service::update_cutex_session_runtime_defaults(&mut store,&id,
            cutex::session::runtime_defaults::CutexSessionRuntimeDefaultsPatch {
                reasoning_defaults:cutex::session::runtime_defaults::CutexSessionValueUpdate::Set("xhigh".into()),
                ..Default::default()
            }).unwrap_err();
        assert!(error.to_string().contains("not offered by model"));
        assert_eq!(serde_json::to_value(&store).unwrap(),local_before);
        // The CLI path validates all merged fields: repairing an old approval
        // in the same model edit succeeds, while introducing one is atomic.
        use cutex::session::runtime_defaults::{CutexSessionRuntimeDefaultsPatch, CutexSessionValueUpdate};
        store.sessions.get_mut(&id).unwrap().approval_policy=Some("invalid-old-approval".into());
        cutex::session::service::update_cutex_session_runtime_defaults(&mut store,&id,
            CutexSessionRuntimeDefaultsPatch {
                model_defaults:CutexSessionValueUpdate::Set("gemini-4-argon".into()),
                approval_policy:CutexSessionValueUpdate::Set("never".into()),
                sandbox_mode:CutexSessionValueUpdate::Set("workspace-write".into()),
                runtime_backend:Some(CutexSessionRuntimeBackend::Host),
                ..Default::default()
            }).unwrap();
        assert_eq!(store.sessions[&id].approval_policy.as_deref(),Some("never"));
        assert_eq!(store.sessions[&id].sandbox_mode.as_deref(),Some("workspace-write"));
        let merged_before=serde_json::to_value(&store).unwrap();
        assert!(cutex::session::service::update_cutex_session_runtime_defaults(&mut store,&id,
            CutexSessionRuntimeDefaultsPatch {
                model_defaults:CutexSessionValueUpdate::Set("gemini-4-argon".into()),
                approval_policy:CutexSessionValueUpdate::Set("invalid-new-approval".into()),
                ..Default::default()
            }).is_err());
        assert_eq!(serde_json::to_value(&store).unwrap(),merged_before);
        mutate_management_v2_session(&id,"cutex/session/defaults/update",serde_json::json!({
            "expectedRevision":record.revision,"patch":{"model":"other-model","reasoningEffort":"low"}
        })).unwrap();
        let saved=cutex::session::store::shared_session_row(&id).unwrap().unwrap();
        assert_eq!(saved.model_defaults.as_deref(),Some("other-model"));
        assert_eq!(saved.reasoning_defaults.as_deref(),Some("low"));
        assert_eq!(saved.runtime_generation,record.runtime_generation,"offline edit never starts the agent");

        let mut tracked = saved.as_ref().clone();
        tracked.reasoning_resolution = Some(cutex::profiles::reasoning::SessionEffort {
            requested_model: "other-model".into(),
            resolved_model: None,
            resolution: cutex::profiles::reasoning::resolve(Some("low"), None, None, None, None).unwrap(),
        });
        tracked.model_defaults = Some("gemini-4-argon".into());
        tracked.reasoning_defaults = None;
        refresh_stock_reasoning(&mut tracked).unwrap();
        let first = cutex::management::v2::session::runtime_defaults_resource(&tracked);
        assert_eq!(first["reasoningResolution"]["value"], "high");
        assert_eq!(first["reasoningResolution"]["source"], "profile");

        tracked.model_defaults = Some("other-model".into());
        refresh_stock_reasoning(&mut tracked).unwrap();
        let second = cutex::management::v2::session::runtime_defaults_resource(&tracked);
        assert_eq!(second["reasoningResolution"]["requestedModel"], "other-model");
        assert_eq!(second["reasoningResolution"]["value"], "low");
        assert_eq!(second["reasoningResolution"]["source"], "catalog");
        assert_eq!(second["reasoningResolution"]["skipped"], serde_json::json!([
            {"source":"profile","value":"high","reason":"unsupportedByModel"}
        ]));
    }


    /// r271.1: a dead start intent the record does not carry as a claim
    /// (`Prepared`, crashed before claiming) never makes ReviewRuntime wait or
    /// fail under fence contention: the claim check answers at once, the
    /// review answers once the fence frees (only trying it under the request
    /// lane), and the lane-free launch-claim sweep abandons the intent.
    #[test]
    fn review_runtime_skips_an_unclaimed_dead_intent_and_the_sweep_abandons_it() {
        let _test = crate::cli_app::test_home::IsolatedTestHome::new("review-unclaimed-intent").unwrap();
        let mut record = cutex::session::model::CutexSessionRecord::new(
            format!("cutex.{}", uuid::Uuid::new_v4()), Some(uuid::Uuid::new_v4().to_string()),
            "private".into(), "/private".into(), None).unwrap();
        let key = record.cutex_session_id.clone();
        let intent: cutex::agent_management::StockRuntimeReceipt = serde_json::from_value(serde_json::json!({
            "action_id":"crashed-prepare", "stage":"prepared", "claim_id":"claim-never-written", "runtime_agent_id":"runtime-never", "expected_generation":1,
            "binding":null,"publication":null,"error":null,"updated_at":"2026-10-31T00:00:00Z",
            "review":{
                "subject":{"cutex_session_id":key,"formal_name":"Review test","durable_sha256":"a".repeat(64),"authority_sha256":"b".repeat(64),"current_project_id":null,"revision":0,"runtime_generation":0},
                "contract":{"version":2,"native_id":record.codex_session_id,"native_home":"/private","bundle_manifest":"/private/manifest","bundle_sha256":"c".repeat(64)},
                "configuration":{"profile_name":"alpha","profile_id":"private-profile","inherited":false,"profile_sha256":"c".repeat(64),"account_sha256":"d".repeat(64),"model":"private-model","reasoning":null,"model_provider":"private","provider":{"name":"private","base_url":"http://127.0.0.1:1/v1","wire_api":"responses","requires_openai_auth":false,"supports_websockets":false},"sandbox":"read-only","approval":"on-request"},"restart":false
            }
        })).unwrap();
        record.explicit_launch = Some(intent.review.contract.clone());
        let mut store = cutex::session::model::CutexSessionStore::default();
        store.sessions.insert(key.clone(), record);
        store.explicit_launch_receipts.insert("crashed-prepare".into(),
            cutex::agent_management::ExplicitLaunchActionReceipt::Runtime(intent));
        cutex::session::store::save_cutex_session_store(&store).unwrap();
        let pending = || {
            let store = cutex::session::store::load_cutex_session_store().unwrap();
            cutex::agent_management::native_runtime_transition_pending(&store, &store.sessions[&key])
        };
        assert!(pending(), "the dead intent holds deliveries back");

        // Fence contention, and this thread holds the session lane (the
        // cutex/requests request guard).
        let (held_tx, held_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let holder = std::thread::spawn(move || {
            cutex::asks::pause_admission::acquire_worker_fence().unwrap();
            held_tx.send(()).unwrap();
            let _ = release_rx.recv();
            cutex::asks::pause_admission::release_worker_fence();
        });
        held_rx.recv().unwrap();
        let lane = cutex::management::v2::user_input::session_input_lock(&key).unwrap();
        let request = lane.reserve().unwrap();
        let started = std::time::Instant::now();
        super::review_runtime_claim_check(&key).unwrap();
        assert!(started.elapsed() < std::time::Duration::from_millis(500), "no fence wait: {:?}", started.elapsed());
        assert!(super::super::owner_admission::launch_claim_sweep_pending(&key), "the sweep follows");
        let releaser = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(300));
            release_tx.send(()).unwrap();
        });
        let id = cutex::role_revision::CutexSessionId::new(key.clone()).unwrap();
        let review = super::management_agent_provider().unwrap()
            .review_stock_runtime(&cutex::session::store::cutex_sessions_path().unwrap(), &id, false);
        // It answered after the fence freed: the fixture has no bundle, so the
        // answer is that refusal, never hostBusy.
        let error = review.unwrap_err();
        assert!(!format!("{error:#}").contains("hostBusy"), "{error:#}");
        assert!(started.elapsed() >= std::time::Duration::from_millis(300));
        drop(request);
        releaser.join().unwrap();
        holder.join().unwrap();
        assert!(pending(), "nothing was cleared under the lane");

        super::super::owner_admission::sweep_launch_claims_once();
        assert!(!super::super::owner_admission::launch_claim_sweep_pending(&key));
        assert!(!pending(), "the sweep abandoned the dead intent");
        let store = cutex::session::store::load_cutex_session_store().unwrap();
        let cutex::agent_management::ExplicitLaunchActionReceipt::Runtime(intent) =
            &store.explicit_launch_receipts["crashed-prepare"] else { panic!("runtime receipt") };
        assert_eq!(intent.stage, cutex::agent_management::StockRuntimeStage::Abandoned);
        assert!(store.sessions[&key].app_server_launch_claim_id.is_none());
    }

    /// audit3 P2-2 M2: a start whose launch-claim check met a stop that
    /// already failed answers runtime_stop_failed with the reason, not hostBusy.
    #[test]
    fn start_reports_a_failed_wedged_stop_with_its_reason() {
        let error = anyhow::Error::new(cutex::agent_management::LaunchStopFailed {
            cutex_session_id: "cutex.start-stop-failed".into(),
            claim_id: "claim-wedged".into(),
            reason: "stopping the runtime of failed launch a: process identity unverifiable".into(),
        })
        .context("starting the runtime");
        let mapped = super::runtime_mutation_error(error);
        assert_eq!((mapped.code.as_str(), mapped.stage.as_str(), mapped.retryable), ("runtime_stop_failed", "runtime", true));
        assert_eq!(mapped.details["reason"], "launchStopFailed");
        assert_eq!(mapped.details["claimId"], "claim-wedged");
        assert!(mapped.message.contains("process identity unverifiable"), "{}", mapped.message);
        assert!(!mapped.message.contains("hostBusy"));
    }

    #[test]
    fn saved_runtime_relay_refusals_preserve_client_error_codes() {
        for code in ["variant_base_url_missing", "relay_runtime_unavailable"] {
            let error = super::runtime_mutation_error(
                anyhow::anyhow!("{code}: configure the saved profile address")
                    .context("starting an existing runtime"),
            );
            assert_eq!(error.code, code);
            assert_eq!(error.stage, "runtime");
            assert!(!error.retryable && !error.outcome_unknown);
            assert!(error.message.contains("configure the saved profile address"));
        }
        for message in ["connection failed", "mention variant_base_url_missing: in unrelated failure",
            "variant_base_url_missing_suffix: not a stable refusal"] {
            let error = super::runtime_mutation_error(anyhow::anyhow!("{message}"));
            assert_eq!(error.code, "runtime_mutation_failed");
            assert!(error.retryable);
        }
    }
    #[test]
    fn automatic_online_runtime_effect_is_always_background() {
        let _home=IsolatedTestHome::new_private("automatic-online-background").unwrap();
        let id="cutex.automatic-online-background";
        save_cas_fixture(id,"cutex.automatic-online-background-bystander");
        let result=super::automatic_online_management_v2_session_using(id,|key,params,_|{
            assert_eq!(key,id);
            assert_eq!(params,&json!({"openVisibleTerminal":false}));
            Ok(json!({"status":"online"}))
        }).unwrap();
        assert_eq!(result["status"],"online");
    }

    #[test]
    fn acp_restart_rechecks_replaced_intent_after_entering_the_start_lane() {
        let _home = IsolatedTestHome::new_private("acp-replaced").unwrap();
        let id = "cutex.acp-replaced";
        save_cas_fixture(id, "cutex.acp-bystander");
        let path = cutex::session::runtime_intent::store_path().unwrap();
        cutex::session::runtime_intent::note_online_at(&path, id, "old").unwrap();
        let before = cutex::session::runtime_intent::load().unwrap().intents[id].clone();
        let current = || Ok(cutex::session::runtime_intent::load()?.intents.get(id) == Some(&before));
        let result = super::super::management::restore_acp_agent(current, || {
            cutex::session::runtime_intent::note_online_at(&path, id, "new").unwrap();
            super::automatic_online_checked(id, current, |_, _, _| {
                panic!("a newer online request replaced this restore")
            })
        });
        assert!(matches!(result, Ok(super::super::management::restore::Next::Done)));
        assert_eq!(cutex::session::runtime_intent::load().unwrap().intents[id].last_online_at, "new");
    }

    #[test]
    fn acp_restart_respects_owner_stop_without_reporting_restore_failure() {
        let _home = IsolatedTestHome::new_private("acp-restart-owner-stopped").unwrap();
        let id = "cutex.acp-restart-owner-stopped";
        save_cas_fixture(id, "cutex.acp-restart-bystander");
        let asks = cutex::asks::store::AskStore::open_default().unwrap();
        asks.with_state(|state| { state.owner_offline.insert(id.into()); }).unwrap();

        let mut attempts = 0;
        let result = super::super::management::restore_acp_agent(|| Ok(true), || {
            attempts += 1;
            super::automatic_online_management_v2_session_using(id, |_, _, _| {
                panic!("an owner-stopped agent must never reach runtime launch")
            })
        });
        assert!(result.is_ok(), "owner stop would be logged as a failure: {result:?}");
        assert_eq!(attempts, 1, "owner stop also ends the retry loop");
    }

    #[test]
    fn scheduled_online_rechecks_owner_stop_for_both_launch_kinds() {
        let _home=IsolatedTestHome::new_private("schedule-late-owner-stop").unwrap();
        let id="cutex.schedule-late-owner-stop";
        save_cas_fixture(id,"cutex.schedule-late-owner-stop-bystander");
        let asks=cutex::asks::store::AskStore::open_default().unwrap();
        for explicit in [false,true] {
            let mut sessions=load_cutex_session_store().unwrap();
            let record=sessions.sessions.get_mut(id).unwrap();
            record.agent_enabled=true;
            if explicit {
                record.explicit_launch=Some(cutex::agent_management::ExplicitLaunchContract {
                    version:4,migration_action_id:None,native_id:uuid::Uuid::new_v4().to_string(),
                    native_home:_home.root().join("native"),bundle_manifest:_home.root().join("bundle.json"),
                    bundle_sha256:cutex::role_revision::Sha256::new("a".repeat(64)).unwrap(),
                });
            }
            save_cutex_session_store(&sessions).unwrap();
            let before=serde_json::to_value(load_cutex_session_store().unwrap()).unwrap();
            assert!(!asks.inspect(|state|state.owner_offline.contains(id)).unwrap());
            cutex::schedules::runtime::validate_target(id).unwrap();
            asks.with_state(|state|{state.owner_offline.insert(id.into());}).unwrap();
            let error=super::scheduled_online_management_v2_session(id,"late-stop").unwrap_err();
            assert!(error.is::<cutex::schedules::runtime::OwnerStopped>(),"{error:#}");
            assert_eq!(serde_json::to_value(load_cutex_session_store().unwrap()).unwrap(),before);
            asks.with_state(|state|{state.owner_offline.remove(id);}).unwrap();
        }
        let error=super::automatic_runtime_start_error(cutex::agent_management::AutomaticRuntimeStartOwnerStopped.into());
        assert_eq!(error.code,"owner_stopped");
    }

    #[test]
    fn automatic_online_acquires_lifecycle_before_provider_and_rechecks_late_pause() {
        use cutex::asks::{project_control as p,routing_policy::{RoutingActor,RoutingContext}};
        let _home=IsolatedTestHome::new_private("automatic-online-order").unwrap();
        let id="cutex.automatic-online-order";
        save_cas_fixture(id,"cutex.automatic-online-bystander");
        let before=serde_json::to_value(load_cutex_session_store().unwrap()).unwrap();
        let asks=cutex::asks::store::AskStore::open_default().unwrap();
        assert_eq!(cutex::asks::pause_admission::gate(&asks,id).unwrap(),cutex::asks::pause_admission::Gate::Open);
        let barrier=super::lock_session_mutations().unwrap();
        let called=Arc::new(AtomicBool::new(false));let invoked=called.clone();
        let (ready_tx,ready_rx)=std::sync::mpsc::channel();
        let worker=thread::spawn(move||{
            ready_tx.send(()).unwrap();
            super::automatic_online_management_v2_session_using(id,|_,_,_|{
                invoked.store(true,Ordering::SeqCst);Ok(json!({"status":"online"}))
            })
        });
        ready_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        let lane=cutex::management::v2::user_input::session_input_lock(id).unwrap();
        let until=std::time::Instant::now()+Duration::from_secs(2);
        while lane.snapshot().unwrap().active.is_none()&&std::time::Instant::now()<until {thread::sleep(Duration::from_millis(5));}
        let owns_session=lane.snapshot().unwrap().active.is_some();
        // The waiting automatic caller must NOT already own provider/roster
        // fences. Otherwise owner ordering would form a barrier wait cycle.
        let provider=super::management_agent_provider().unwrap();
        let session=cutex::role_revision::CutexSessionId::new(id).unwrap();
        let until=std::time::Instant::now()+Duration::from_secs(3);
        let paused=loop {
            let result=provider.with_automatic_runtime_start(&session,||{
                asks.with_state(|s|{
                    let ctx=RoutingContext{project_id:"automatic-project".into(),authority_epoch:0,current_director:None,actor:RoutingActor::Owner,operator_may_route:false};
                    p::pause(s,&ctx,&p::PauseRequest{action_id:"late-pause".into(),expected_epoch:0,mode:p::Mode::AfterTurn,scope:p::Scope::Members, note: None },
                        &p::Membership{revision:0,members:[id.into()].into(),excluded:Default::default()},"test-host",chrono::Utc::now()).unwrap();
                })?;Ok(())
            });
            // Only typed Deferred proves the callback did not run. This also
            // tolerates an unrelated test's short provider lock reservation.
            if result.as_ref().is_err_and(|e|e.is::<cutex::asks::pause_admission::Deferred>())&&std::time::Instant::now()<until {
                thread::sleep(Duration::from_millis(5));continue;
            }
            break result;
        };
        drop(barrier);
        let result=worker.join().unwrap();
        assert!(owns_session,"automatic caller did not reach the lifecycle barrier");
        paused.expect("provider fence was acquired before the management lifecycle barrier");
        let error=result.unwrap_err();
        assert_eq!(error.code,"agent_paused");assert!(error.retryable);assert!(!error.outcome_unknown);
        assert!(!called.load(Ordering::SeqCst));
        assert_eq!(serde_json::to_value(load_cutex_session_store().unwrap()).unwrap(),before);
        // Exercise the real public internal caller too. Its production runtime
        // effect is unreachable behind the pause, so no process/RPC is started.
        let error=super::automatic_online_management_v2_session(id).unwrap_err();
        assert_eq!(error.code,"agent_paused");assert!(error.retryable);
        assert_eq!(serde_json::to_value(load_cutex_session_store().unwrap()).unwrap(),before);
    }

    #[test]
    fn automatic_online_lifecycle_contention_is_retryable_without_runtime_mutation() {
        let _home=IsolatedTestHome::new_private("automatic-online-deferred").unwrap();
        let id="cutex.automatic-online-deferred";
        save_cas_fixture(id,"cutex.automatic-online-bystander");
        let before=serde_json::to_value(load_cutex_session_store().unwrap()).unwrap();
        let held=cutex::asks::pause_admission::try_with_authority(|_|{
            let error=super::automatic_online_management_v2_session(id).unwrap_err();
            assert_eq!(error.code,"admission_deferred");assert!(error.retryable);assert!(!error.outcome_unknown);
            Ok(())
        }).unwrap();
        assert!(matches!(held,cutex::asks::pause_admission::Admission::Ready(())));
        assert_eq!(serde_json::to_value(load_cutex_session_store().unwrap()).unwrap(),before);
    }

    #[test]
    fn boot_and_acp_retry_ask_contention_without_consuming_the_boot_epoch() {
        use super::super::management::{restore::Next, restore_acp_agent};
        use cutex::session::runtime_intent as intent;
        use std::sync::mpsc;
        let _home = IsolatedTestHome::new_private("boot-ask-retry").unwrap();
        let (epoch, id) = ("boot-test", "cutex.boot-retry");
        let path = intent::store_path().unwrap();
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, json!({
            "intents": {}, "bootOnline": {"epoch":epoch, "detectedAt":"t0", "pending":[id], "failures":{}}
        }).to_string()).unwrap();
        let asks = cutex::asks::store::AskStore::open_default().unwrap();
        asks.with_state(|s| s.notice("fixture", vec![], json!(null))).unwrap();
        let (held, ready) = mpsc::channel();
        let (release, wait) = mpsc::channel::<()>();
        let writer = thread::spawn(move || {
            asks.with_state(|_| {
                held.send(()).unwrap();
                let _ = wait.recv_timeout(Duration::from_secs(10));
            }).unwrap();
        });
        ready.recv_timeout(Duration::from_secs(3)).unwrap();
        let result = super::start_pending_boot(epoch, id, || panic!("writer still holds AskStore"));
        drop(release);
        writer.join().unwrap();
        assert!(matches!(result.unwrap(), Next::Busy));
        assert!(intent::set_restore_deferred(epoch, id, None, Some("admission_busy")).unwrap());
        let deferred = || Err(super::automatic_runtime_start_error(cutex::asks::pause_admission::Deferred.into()));
        assert!(matches!(restore_acp_agent(|| Ok(true), deferred).unwrap(), Next::Busy));
        // Simulate a second collision between preflight and publication.
        assert!(matches!(super::start_pending_boot(epoch, id, deferred).unwrap(), Next::Busy));
        assert!(intent::pending_boot_online(epoch).unwrap().contains(id));
        assert!(intent::set_restore_deferred(epoch, id, None, Some("admission_busy")).unwrap());
        let mut starts = 0;
        assert!(matches!(super::start_pending_boot(epoch, id, || {
            starts += 1;
            Ok(json!({"status":"online"}))
        }).unwrap(), Next::Done));
        assert_eq!(starts, 1);
        assert!(!intent::pending_boot_online(epoch).unwrap().contains(id));
        assert!(!intent::defer_claimed_boot_online("old-epoch", id).unwrap());
        assert!(matches!(super::start_pending_boot(epoch, id, || panic!("duplicate start")).unwrap(), Next::Done));
    }

    #[test]
    fn automatic_online_ask_writer_defers_before_runtime_preparation() {
        assert_automatic_online_defers_behind_ask_writer(false);
    }

    #[test]
    fn automatic_online_ask_writer_defers_at_final_recheck() {
        assert_automatic_online_defers_behind_ask_writer(true);
    }

    fn assert_automatic_online_defers_behind_ask_writer(late: bool) {
        use cutex::asks::pause_admission::{try_with_authority, Admission};
        use std::sync::mpsc;

        let _home = IsolatedTestHome::new_private("automatic-online-ask-writer").unwrap();
        let id = "cutex.automatic-online-ask-writer";
        save_cas_fixture(id, "cutex.automatic-online-ask-writer-bystander");
        let before = serde_json::to_value(load_cutex_session_store().unwrap()).unwrap();
        let asks = cutex::asks::store::AskStore::open_default().unwrap();
        // A populated AskStore follows the real reader-lock path.
        asks.with_state(|state| state.notice("fixture", vec![], json!(null))).unwrap();
        assert!(asks.snapshot().unwrap().revision > 0);

        let (begin, begin_rx) = mpsc::channel();
        let (held, held_rx) = mpsc::channel();
        let (held_for_start, held_for_start_rx) = mpsc::channel();
        let (release, release_rx) = mpsc::channel::<()>();
        let writer = thread::spawn(move || {
            if begin_rx.recv().is_err() {
                return;
            }
            // An independent Ask writer does not need either lifecycle gate.
            asks.with_state(|state| {
                held.send(()).unwrap();
                if late {
                    held_for_start.send(()).unwrap();
                }
                let _ = release_rx.recv();
                // This decision did not exist when the attempt started.
                if late {
                    state.owner_offline.insert(id.into());
                } else {
                    cutex::asks::agent_pause::pause(state, id, "owner", None, chrono::Utc::now());
                }
            }).unwrap();
        });
        let held_before_start = if late {
            None
        } else {
            begin.send(()).unwrap();
            Some(held_rx.recv_timeout(Duration::from_secs(3)))
        };
        let (done, done_rx) = mpsc::channel();
        let attempt = thread::spawn(move || {
            let result = super::automatic_online_management_v2_session_using(id, |key, _, _| {
                assert!(late, "initially busy AskStore admitted runtime preparation");
                begin.send(()).unwrap();
                held_for_start_rx.recv_timeout(Duration::from_secs(3)).unwrap();
                cutex::agent_management::recheck_automatic_runtime_start(key)
                    .map_err(super::runtime_mutation_error)?;
                panic!("a busy final recheck admitted publication");
            });
            done.send(result).unwrap();
        });

        let held_result = held_before_start.unwrap_or_else(|| held_rx.recv_timeout(Duration::from_secs(3)));
        let result = done_rx.recv_timeout(Duration::from_secs(3));
        let global_available = super::MANAGEMENT_V2_SESSION_MUTATION_LOCK.get()
            .is_some_and(|lane| lane.try_lock().is_ok());
        let roster_available = try_with_authority(|_| Ok(()));
        drop(release);
        writer.join().unwrap();
        attempt.join().unwrap();

        held_result.expect("fixture did not acquire the Ask writer");
        let error = result.expect("automatic start waited for the Ask writer").unwrap_err();
        assert_eq!(error.code, if late { "admission_busy" } else { "admission_deferred" });
        assert!(error.retryable && !error.outcome_unknown);
        assert!(global_available, "the Ask writer stranded the global lifecycle gate");
        assert_eq!(roster_available.unwrap(), Admission::Ready(()));

        let error = super::automatic_online_management_v2_session_using(id, |_, _, _| {
            panic!("retry must see the committed pause or owner stop")
        }).unwrap_err();
        assert_eq!(error.code, if late { "owner_stopped" } else { "agent_paused" });
        assert_eq!(serde_json::to_value(load_cutex_session_store().unwrap()).unwrap(), before);
    }

    #[test]
    fn native_turn_methods_defer_on_pause_and_lifecycle_but_stop_and_reads_remain_available() {
        use cutex::asks::{project_control as p,routing_policy::{RoutingActor,RoutingContext}};
        let _home = IsolatedTestHome::new_private("native-turn-admission").unwrap();
        let store=cutex::asks::store::AskStore::open_default().unwrap();
        let session=format!("cutex.review-{}",uuid::Uuid::new_v4());
        let project=format!("review-{}",uuid::Uuid::new_v4());
        store.with_state(|s|{
            let ctx=RoutingContext{project_id:project.clone(),authority_epoch:0,current_director:None,actor:RoutingActor::Owner,operator_may_route:false};
            p::pause(s,&ctx,&p::PauseRequest{action_id:"pause".into(),expected_epoch:0,mode:p::Mode::AfterTurn,scope:p::Scope::Members, note: None },
                &p::Membership{revision:0,members:[session.clone()].into(),excluded:Default::default()},"test-host",chrono::Utc::now()).unwrap();
        }).unwrap();
        let methods = ["review/start", "thread/goal/set", "thread/compact/start"];
        for method in methods {
            let message = serde_json::json!({"method": method});
            assert!(matches!(super::with_native_mutation_reservation(&session, message, |_| Ok(())),
                Err(super::ManagementNativeForwardError::BeforeForward(reason)) if reason == "agent_paused"), "{method}");
        }
        let held=cutex::asks::pause_admission::try_with_authority(|_|{
            for method in methods {
                let message = serde_json::json!({"method": method});
                assert!(super::with_native_mutation_reservation(&session, message, |_| Ok(())).is_err(), "{method}");
            }
            for method in ["thread/read", "thread/goal/get", "thread/goal/clear", "turn/interrupt"] {
                super::with_native_mutation_reservation(&session,serde_json::json!({"method":method}),|_|Ok(())).unwrap();
            }
            Ok(())
        }).unwrap();
        assert!(matches!(held,cutex::asks::pause_admission::Admission::Ready(())));
        store.with_state(|s|{s.project_control.projects.remove(&project);s.presence.remove(&session);}).unwrap();
    }
    #[test]
    fn archive_failures_have_readable_messages_and_stable_codes() {
        use cutex::agent_management::AgentManagementError;
        let permanent = super::archive_provider_error(AgentManagementError::Conflict("permanent_retirement_is_not_restorable"));
        assert_eq!(permanent.code, "permanently_closed");
        assert!(permanent.message.contains("cannot be restored"));
        assert!(!permanent.message.contains("permanent_retirement_is_not_restorable"));
        assert!(!permanent.retryable);
        let starting = super::archive_provider_error(AgentManagementError::Conflict("archive_runtime_launch_in_progress"));
        assert_eq!(starting.code, "launch_in_progress");
        assert!(starting.retryable);
        assert!(starting.message.contains("Wait for startup"));
        for code in ["agent_name_taken","agent_name_reserved"] {
            let mut detail=cutex::agent_names::NameError::new(code,"rename this archived agent before restoring it");
            detail.details=serde_json::json!({"holderSessionIds":["cutex.other"],"scope":{"kind":"unassigned"},"renameRequired":true});
            let refusal=super::archive_provider_error(AgentManagementError::NameConflict(detail.clone()));
            assert_eq!(refusal.code,code);assert_eq!(refusal.details,detail.details);
            assert!(!refusal.outcome_unknown);assert!(!refusal.retryable);
        }
    }

    #[test]
    fn dsh_native_unsupported_operations_return_standard_errors() {
        for (method, feature) in [("thread/fork","fork"), ("thread/rollback","revert"), ("thread/delete","delete"), ("turn/steer","steer")] {
            let result = dsh_unsupported_native_request(&serde_json::json!({"jsonrpc":"2.0","id":42,"method":method})).unwrap();
            assert_eq!(result["id"], 42);
            assert_eq!(result["error"]["code"], -32601);
            assert_eq!(result["error"]["data"], serde_json::json!({"unsupported":true,"runtime":"dsh","feature":feature,"method":method}));
        }
        assert!(dsh_unsupported_native_request(&serde_json::json!({"method":"turn/start"})).is_none());
    }

    fn save_dsh_immutable_mutation_fixture() -> String {
        let id = "cutex.dsh-immutable";
        let mut record = CutexSessionRecord::new(
            id.into(), None, cutex::platform::host::current_host_name(),
            std::env::temp_dir().to_string_lossy().into_owned(), Some("DSH original".into()),
        ).unwrap();
        record.runtime_backend = cutex::session::model::CutexSessionRuntimeBackend::Dsh;
        record.model_defaults = Some("deepseek-v4-flash".into());
        record.reasoning_defaults = Some("high".into());
        record.dsh_session = Some(serde_json::from_value(serde_json::json!({
            "thread_id":uuid::Uuid::new_v4().to_string(), "native_session_id":null,
            "state_dir":"/unused/state", "node":"/unused/node", "adapter":"/unused/adapter",
            "dsh_cli":"/unused/dsh", "patch":"/unused/state/profile.patch.yml", "install_root":"/unused/install",
            "deployment_version":"0.2.1-rc.3", "model":"deepseek-v4-flash", "reasoning_effort":"high",
            "api_key_env":"DEEPSEEK_API_KEY", "spike":false
        })).unwrap());
        let mut store = load_cutex_session_store().unwrap();
        store.sessions.insert(id.into(), record);
        cutex::session::store::save_cutex_session_store(&store).unwrap();
        id.into()
    }

    #[test]
    fn dsh_defaults_reject_immutable_fields_without_persisting_or_changing_binding() {
        let _home = super::super::test_home::IsolatedTestHome::new("dsh-immutable-defaults").unwrap();
        let id = save_dsh_immutable_mutation_fixture();
        let before = serde_json::to_value(&load_cutex_session_store().unwrap().sessions[&id]).unwrap();
        for patch in [
            serde_json::json!({"backend":"host"}), serde_json::json!({"backend":"dsh"}),
            serde_json::json!({"model":"other-model"}), serde_json::json!({"model":null}),
            serde_json::json!({"reasoningEffort":"low"}), serde_json::json!({"reasoningEffort":null}),
            serde_json::json!({"networkAccess":false}),
            serde_json::json!({"writableRoots":[]}), serde_json::json!({"managedCwd":"/other"}),
            serde_json::json!({"cliArgs":[]}), serde_json::json!({"serviceTier":"fast"}),
            serde_json::json!({"claudeAllowWrite":false}), serde_json::json!({"claudeAllowExec":false}),
            serde_json::json!({"groups":["changed"],"model":"other-model"}),
        ] {
            let failure = mutate_management_v2_session_using(&id, "cutex/session/defaults/update",
                serde_json::json!({"expectedRevision":before["revision"],"patch":patch}),
                |_, _| panic!("immutable DSH defaults must not reach persistence"),
            ).err().expect("DSH immutable mutation must be refused");
            assert_eq!(failure.code, "unsupported_runtime_feature");
            assert_eq!(failure.details["runtime"], "dsh");
            assert_eq!(failure.details["feature"], "sessionDefaults");
            assert_eq!(failure.details["unsupported"], true);
            assert!(!failure.outcome_unknown);
            assert_eq!(serde_json::to_value(&load_cutex_session_store().unwrap().sessions[&id]).unwrap(), before);
        }
        let record = load_cutex_session_store().unwrap().sessions[&id].clone();
        assert!(guard_dsh_session_mutation(&record, "cutex/session/defaults/update",
            &serde_json::json!({"patch":{"groups":["changed"]}})).is_ok());
        // Permission settings apply at the next DSH start (patch + cutex plugin).
        for patch in [serde_json::json!({"permissions":"read-only"}), serde_json::json!({"approvalPolicy":"never"}),
            serde_json::json!({"sandboxMode":"danger-full-access","approvalPolicy":"on-request"})] {
            assert!(guard_dsh_session_mutation(&record, "cutex/session/defaults/update", &serde_json::json!({"patch":patch})).is_ok());
        }
        assert!(guard_dsh_session_mutation(&record, "cutex/session/metadata/update", &serde_json::json!({})).is_ok());
        let mut codex = record.clone();
        codex.runtime_backend = cutex::session::model::CutexSessionRuntimeBackend::Host;
        codex.dsh_session = None;
        assert!(guard_dsh_session_mutation(&codex, "cutex/session/defaults/update",
            &serde_json::json!({"patch":{"model":"other-model"}})).is_ok());

    }

    #[test]
    fn dsh_profile_binding_rejects_same_profile_other_dsh_codex_switch_and_clear() {
        let _home = super::super::test_home::IsolatedTestHome::new("dsh-fixed-profile").unwrap();
        let id = save_dsh_immutable_mutation_fixture();
        let accounts = serde_json::from_value::<cutex::profiles::model::AccountsStore>(serde_json::json!({
            "version":cutex::profiles::model::STORE_VERSION, "active_account_id":null,
            "accounts":[
                {"id":"original-id","name":"DSH original","cli_kind":"dsh"},
                {"id":"other-dsh-id","name":"Other DSH","cli_kind":"dsh"},
                {"id":"codex-id","name":"Codex DeepSeek","cli_kind":"codex","source":"api-key",
                    "options":{"provider":"deepseek"}}
            ]
        })).unwrap();
        cutex::profiles::store::save_store(&accounts).unwrap();
        let before = serde_json::to_value(&load_cutex_session_store().unwrap().sessions[&id]).unwrap();
        for (method, params) in [
            ("cutex/session/profile/set", serde_json::json!({"profile":"DSH original"})),
            ("cutex/session/profile/set", serde_json::json!({"profile":"original-id"})),
            ("cutex/session/profile/set", serde_json::json!({"profile":"Other DSH"})),
            ("cutex/session/profile/set", serde_json::json!({"profile":"Codex DeepSeek"})),
            ("cutex/session/profile/switch", serde_json::json!({"profile":"Codex DeepSeek","model":"other","reasoningEffort":"low"})),
            ("cutex/session/profile/clear", serde_json::json!({})),
        ] {
            let failure = mutate_management_v2_session_using(&id, method, params,
                |_, _| panic!("fixed DSH profile must not reach persistence"),
            ).err().expect("DSH immutable mutation must be refused");
            assert_eq!(failure.code, "unsupported_runtime_feature");
            assert_eq!(failure.details, serde_json::json!({
                "unsupported":true,"runtime":"dsh","feature":"profileBinding","method":method,
            }));
            assert_eq!(serde_json::to_value(&load_cutex_session_store().unwrap().sessions[&id]).unwrap(), before);
        }
    }

    #[test]
    fn dsh_profile_launch_uses_named_profile_and_refuses_foreign_permissions() {
        let _home = super::super::test_home::IsolatedTestHome::new("dsh-profile-launch").unwrap();
        let account = cutex::profiles::lifecycle::create_profile(&cutex::profiles::lifecycle::NewProfile {
            name:"DSH main".into(), kind:cutex::profiles::lifecycle::NewProfileKind::Dsh,
            preset:None, base_url:None, model:None, api_key:None,
        }).unwrap();
        let selected = super::dsh_profile_for_launch(Some(&account.id), None).unwrap().unwrap();
        assert_eq!(selected.name, "DSH main");
        // Older imported profiles may still carry this generic opt-in.
        // A DSH binding remains immutable despite that stored legacy flag.
        let mut imported = selected.clone();
        imported.options.allow_session_switch = Some(true);
        assert!(!cutex::profiles::settings_api::allow_session_switch(&imported));
        let presented = cutex::profiles::settings_api::profile_item(
            &imported, &cutex::profiles::model::CodezConfig::default(), true,
        );
        assert_eq!(presented["allowSessionSwitch"], false);
        assert_eq!(presented["detail"]["editable"]["allowSessionSwitch"], false);

        for launch in [
            serde_json::json!({"networkAccess":false}),
            serde_json::json!({"writableRoots":[]}),
            serde_json::json!({"claudePermissionMode":"plan"}),
            serde_json::json!({"reasoningEffort":"medium"}),
        ] {
            let launch = serde_json::from_value(launch).unwrap();
            let error = super::dsh_profile_for_launch(Some(&account.name), Some(&launch)).unwrap_err();
            assert_eq!(error.code, "unsupported_launch_option");
        }
        let launch = serde_json::from_value(serde_json::json!({"model":"deepseek-custom","reasoningEffort":"off","sandbox":"workspace-write","approvalPolicy":"never"})).unwrap();
        assert!(super::dsh_profile_for_launch(Some(&account.name), Some(&launch)).unwrap().is_some());
    }

    #[test]
    fn claude_agent_create_permissions_preserve_native_mode_and_safe_fallback() {
        use cutex::config::new_thread::ThreadKind;
        let offered = ["default".into(), "bypassPermissions".into(), "plan".into()];
        let mut config = cutex::profiles::model::CodezConfig::default();
        config.new_thread_defaults.agent.sandbox = Some("danger-full-access".into());
        config.new_thread_defaults.agent.approval = Some("never".into());
        config.new_thread_defaults.quick_chat.sandbox = Some("read-only".into());
        config.new_thread_defaults.quick_chat.approval = Some("never".into());
        let resolve = |kind, launch: serde_json::Value| {
            let launch = serde_json::from_value(launch).unwrap();
            super::claude_create_permissions(&config, kind, Some(&launch), &offered)
        };
        let (inherited, note) = resolve(ThreadKind::Agent, serde_json::json!({})).unwrap();
        assert_eq!(inherited.mode, "bypassPermissions");
        assert_eq!(inherited.approval, "never");
        assert!(note.is_none());
        let (readonly, note) = resolve(ThreadKind::QuickChat, serde_json::json!({})).unwrap();
        assert_eq!(readonly.sandbox, "read-only");
        assert_eq!(readonly.mode, "default");
        assert_eq!(readonly.approval, "on-request");
        assert!(readonly.disable_write_and_exec);
        assert!(note.is_some());
        let (explicit, _) = resolve(ThreadKind::Agent, serde_json::json!({"claudePermissionMode": "plan"})).unwrap();
        assert_eq!(explicit.mode, "plan");
        assert_eq!(explicit.approval, "on-request");
        assert!(super::claude_create_permissions(&config, ThreadKind::Agent, None, &[]).is_err());
        for kind in [ThreadKind::Agent, ThreadKind::QuickChat] {
            for launch in [
                serde_json::json!({"claudePermissionMode": "bypassPermissions", "sandbox": "read-only"}),
                serde_json::json!({"claudePermissionMode": "bypassPermissions", "approvalPolicy": "on-request"}),
            ] {
                let Err(error) = resolve(kind, launch) else { panic!("conflicting launch permissions accepted"); };
                assert_eq!(error.code, "unsupported_launch_option");
            }
            let (agreeing, _) = resolve(kind, serde_json::json!({
                "claudePermissionMode": "bypassPermissions", "sandbox": "danger-full-access", "approvalPolicy": "never"
            })).unwrap();
            assert_eq!(agreeing.mode, "bypassPermissions");
        }
    }

    #[test]
    fn claude_permission_mode_needs_a_claude_profile_and_an_offering_runtime() {
        let _home = super::super::test_home::IsolatedTestHome::new("claude-launch-mode").unwrap();
        let launch: cutex::config::new_thread::LaunchOverrides =
            serde_json::from_value(serde_json::json!({"claudePermissionMode": "plan"})).unwrap();
        let codex = super::refuse_claude_mode_for_codex(Some(&launch)).unwrap_err();
        assert_eq!(codex.code, "unsupported_launch_option");
        assert!(super::refuse_claude_mode_for_codex(None).is_ok());
        // No Claude runtime installed in the test home: no mode is offered.
        let account = cutex::profiles::lifecycle::new_claude_account("Claude main");
        let config = cutex::profiles::model::CodezConfig::default();
        let refused = super::claude_launch_defaults(&account, &config, Some(&launch)).unwrap_err();
        assert_eq!(refused.code, "unsupported_launch_option");
        assert!(refused.message.contains("does not offer"));
        let model_only: cutex::config::new_thread::LaunchOverrides =
            serde_json::from_value(serde_json::json!({"model": "sonnet"})).unwrap();
        assert!(super::claude_launch_defaults(&account, &config, Some(&model_only)).is_ok());
    }

    /// r208 C: an explicit-launch agent's online request without an owner
    /// (asks auto-wake) reconnects to a live exact binding; with no binding,
    /// a launch claim or a dead process it needs the owner.
    #[test]
    fn ownerless_online_reconnects_only_a_live_explicit_binding() {
        let mut record = cutex::session::model::CutexSessionRecord::new_at(
            "cutex-1".into(),
            None,
            cutex::platform::host::current_host_name(),
            "/missing".into(),
            None,
            "2026-08-07T00:00:00Z".into(),
        )
        .unwrap();
        record.explicit_launch = Some(
            serde_json::from_value(serde_json::json!({
                "version":999,"native_id":"invalid","native_home":"/missing",
                "bundle_manifest":"/missing","bundle_sha256":"a".repeat(64)
            }))
            .unwrap(),
        );
        let alive = |_: &cutex::session::model::CutexSessionRecord| true;
        let dead = |_: &cutex::session::model::CutexSessionRecord| false;
        assert_eq!(super::ownerless_online_decision(&record, alive), super::OwnerlessOnline::OwnerRequired, "no binding");
        record.app_server_runtime = Some(serde_json::from_value(serde_json::json!({
            "transport": "loopback_web_socket", "endpoint": "ws://127.0.0.1:1", "pid": 4242,
            "runtime_dir": "/missing", "diagnostic_journal_path": "/missing/j", "schema_version": "v",
            "schema_sha256": "b".repeat(64), "started_at": "2026-08-07T00:00:00Z"
        })).unwrap());
        record.current_runtime_agent_id = Some("runtime-agent".into());
        assert_eq!(super::ownerless_online_decision(&record, alive), super::OwnerlessOnline::Reconnect);
        assert_eq!(super::ownerless_online_decision(&record, dead), super::OwnerlessOnline::OwnerRequired);
        record.app_server_launch_claim_id = Some("claim".into());
        assert_eq!(super::ownerless_online_decision(&record, alive), super::OwnerlessOnline::OwnerRequired, "launch claim");
    }

    #[test]
    fn native_online_without_human_bearer_returns_exact_supported_routes() {
        let error = super::native_online_route_error("cutex.example");
        assert_eq!(error.code, "human_runtime_route_required");
        assert!(!error.retryable);
        assert!(!error.outcome_unknown);
        assert_eq!(
            error.details["endpoint"],
            "/v2/agent-management/explicit-launch"
        );
        assert_eq!(error.details["command"], "cutex human start cutex.example");
        assert_eq!(
            error.details["attachCommand"],
            "cutex session takeover cutex.example"
        );
    }

    /// One request through `handle_v2_request` (bridge token `bridge-test`,
    /// root `root-test`) on a real socket; returns the raw response.
    fn serve_v2_once(method: &str, path: &str, bearer: Option<&str>) -> String {
        serve_v2_body_once(method, path, bearer, b"{}".to_vec())
    }

    fn serve_v2_body_once(method: &str, path: &str, bearer: Option<&str>, body: Vec<u8>) -> String {
        use cutex::http::server::SimpleHttpRequest;
        use std::io::Read;
        let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let address = listener.local_addr().unwrap();
        let client = std::thread::spawn(move || {
            let mut socket = std::net::TcpStream::connect(address).unwrap();
            let mut response = String::new();
            socket.read_to_string(&mut response).unwrap();
            response
        });
        let (mut socket, _) = listener.accept().unwrap();
        let request = SimpleHttpRequest {
            method: method.into(),
            path: path.into(),
            headers: bearer
                .map(|bearer| ("authorization".to_string(), format!("Bearer {bearer}")))
                .into_iter()
                .collect(),
            body,
        };
        cutex::management::v2::server::handle_v2_request(
            &mut socket,
            &request,
            Some("bridge-test"),
            Some("root-test"),
            management_request_context(),
        )
        .unwrap();
        drop(socket);
        client.join().unwrap()
    }

    fn assert_gone(response: &str, label: &str) {
        assert!(response.starts_with("HTTP/1.1 410 Gone"), "{label}: {response}");
        let body: serde_json::Value =
            serde_json::from_str(response.split("\r\n\r\n").nth(1).unwrap()).unwrap();
        assert_eq!(body["error"]["code"], "tool_removed", "{label}");
        assert_eq!(body["error"]["retryable"], false, "{label}");
    }

    /// Only the Management diagnostic error log may have been written.
    fn assert_no_state_written(home: &crate::cli_app::test_home::IsolatedTestHome) {
        let mut pending = vec![home.root().to_path_buf()];
        while let Some(dir) = pending.pop() {
            for entry in std::fs::read_dir(&dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    pending.push(path);
                } else {
                    let name = path.file_name().unwrap().to_string_lossy().into_owned();
                    assert!(
                        name == ".cutex-test-private-home"
                            || path.parent().is_some_and(|p| p.ends_with("service-logs")),
                        "unexpected state write: {}",
                        path.display()
                    );
                }
            }
        }
    }

    /// r219: Release rotation is gone; its Management routes answer 410
    /// `tool_removed` without credentials and before any state access.
    #[test]
    fn removed_release_rotation_routes_answer_gone_without_credentials() {
        let home = crate::cli_app::test_home::IsolatedTestHome::new("r219-gone").unwrap();
        for (method, path) in [
            ("GET", "/v2/release-rotation"),
            ("GET", "/v2/release-rotation/template"),
            ("POST", "/v2/release-rotation/template"),
            ("POST", "/v2/release-rotation/retry"),
            ("POST", "/v2/release-rotation/director-request"),
            ("POST", "/v2/release-rotation?x=1"),
        ] {
            assert_gone(&serve_v2_once(method, path, None), &format!("{method} {path}"));
        }
        assert_no_state_written(&home);
    }

    /// r219: the Task Service (incl. seat administration and the owner task
    /// read) answers 410 `tool_removed` before authentication: without a
    /// credential, with the ordinary bearer, with the root credential and with
    /// a former owner-task read token. Neighbouring session / project routes
    /// keep their own authentication; nothing touches state.
    #[test]
    fn removed_task_service_routes_answer_gone_with_or_without_credentials() {
        let home = crate::cli_app::test_home::IsolatedTestHome::new("r219-tasks-gone").unwrap();
        for (method, path) in [
            ("POST", "/v2/task-service/seats/bind"),
            ("GET", "/v2/task-service/seats"),
            ("POST", "/v2/task-service/management-query"),
            ("POST", "/v2/task-service/human-recovery"),
            ("GET", "/v2/task-service/anything"),
            ("GET", "/v2/tasks/task-1"),
            ("GET", "/v2/tasks/task-1?x=1"),
            ("GET", "/v2/sessions/cutex.worker/tasks"),
            ("GET", "/v2/sessions/cutex.worker/tasks?state=open&limit=5"),
            ("GET", "/v2/projects/project-alpha/tasks"),
            ("GET", "/v2/projects/project-alpha/tasks?limit=1"),
        ] {
            for bearer in [None, Some("bridge-test"), Some("root-test"), Some("owner-reader-token")] {
                assert_gone(
                    &serve_v2_once(method, path, bearer),
                    &format!("{method} {path} {bearer:?}"),
                );
            }
        }
        for (method, path) in [
            ("GET", "/v2/projects/project-alpha/memory"),
            ("GET", "/v2/projects/project-alpha/fs/dir"),
            ("GET", "/v2/projects/project-alpha/mcp"),
            ("GET", "/v2/projects/project-alpha/tasks/task-1"),
            ("GET", "/v2/sessions/cutex.worker/history"),
            ("GET", "/v2/sessions/cutex.worker/tasks/extra"),
        ] {
            let response = serve_v2_once(method, path, None);
            assert!(
                response.starts_with("HTTP/1.1 401 Unauthorized"),
                "{method} {path}: {response}"
            );
        }
        assert_no_state_written(&home);
    }

    #[test]
    fn fork_preview_is_owner_authenticated_and_never_initializes_missing_state() {
        let home=crate::cli_app::test_home::IsolatedTestHome::new("fork-preview-route").unwrap();
        for bearer in [None,Some("bridge-test")] {
            let response=serve_v2_once("GET","/v2/sessions/cutex.missing/fork-preview",bearer);
            assert!(response.starts_with("HTTP/1.1 401 Unauthorized"),"{response}");
        }
        let response=serve_v2_once("GET","/v2/sessions/cutex.missing/fork-preview",Some("root-test"));
        assert!(response.starts_with("HTTP/1.1 404 Not Found"),"{response}");
        let response=serve_v2_once("POST","/v2/sessions/cutex.missing/fork-preview",Some("root-test"));
        assert!(response.starts_with("HTTP/1.1 405 Method Not Allowed"),"{response}");
        let response=serve_v2_once("GET","/v2/sessions/cutex.missing/fork-preview?profile=a&profile=b",Some("root-test"));
        assert!(response.starts_with("HTTP/1.1 400 Bad Request"),"{response}");
        assert_no_state_written(&home);
    }

    #[test]
    fn fork_preview_success_reads_an_existing_session_without_changing_store_or_history() {
        let _home=crate::cli_app::test_home::IsolatedTestHome::new("fork-preview-success").unwrap();
        let id="cutex.preview-success";
        save_local_session(id);
        let path=cutex::session::store::cutex_sessions_path().unwrap();
        let before=cutex::session::store::session_store_json_bytes(&path).unwrap();
        let response=serve_v2_once("GET",&format!("/v2/sessions/{id}/fork-preview?afterTurnId=old"),Some("root-test"));
        assert!(response.starts_with("HTTP/1.1 200 OK"),"{response}");
        let body:serde_json::Value=serde_json::from_str(response.split_once("\r\n\r\n").unwrap().1).unwrap();
        assert_eq!(body["cutexSessionId"],id);
        assert_eq!(body["afterTurnId"],"old");
        assert_eq!(body["historyBytesEstimate"],"unavailable");
        assert!(body["boundaryNote"].as_str().unwrap().contains("SOURCE session"));
        assert_eq!(cutex::session::store::session_store_json_bytes(&path).unwrap(),before);
        assert!(!cutex::config::paths::runtime_dir().unwrap().join("session-forks").exists());
    }

    /// The seat credential is gone; the root-only Agent Management and Job
    /// Service routes still refuse the ordinary bearer and a missing one.
    #[test]
    fn legacy_import_and_job_service_routes_still_require_the_root_credential() {
        let home = crate::cli_app::test_home::IsolatedTestHome::new("r219-root-routes").unwrap();
        for (method, path) in [
            ("POST", "/v2/agent-management/legacy-director-ownership-import"),
            ("POST", "/v2/agent-management/reservation-reconciliation"),
            ("POST", "/v2/agent-management/create-abandon"),
            ("POST", "/v2/job-service/management-query"),
            ("GET", "/v2/job-service/capabilities"),
            ("POST", "/v2/job-service/cancel"),
            ("POST", "/v2/job-service/output"),
        ] {
            for bearer in [None, Some("bridge-test"), Some("wrong")] {
                let response = serve_v2_once(method, path, bearer);
                assert!(
                    response.starts_with("HTTP/1.1 401 Unauthorized"),
                    "{method} {path} {bearer:?}: {response}"
                );
            }
        }
        assert_no_state_written(&home);
    }
    use super::*;
    use crate::cli_app::test_home::IsolatedTestHome;
    use cutex::agent_bus::model::{AgentBusAgent, AgentBusRegisterRequest};
    use cutex::config::paths::config_dir;
    use cutex::config::store::save_codez_config;
    use cutex::im::registry::load_im_registry;
    use cutex::profiles::materialize::materialized_account_files;
    use cutex::profiles::model::{AccountsStore, CliKind, RuntimeConfig, StoredAccount};
    use cutex::profiles::store::save_store;
    use cutex::session::model::{
        CutexSessionRecord, CutexSessionRuntimeBackend, CutexSessionStore,
    };
    use cutex::session::store::save_cutex_session_store;
    use serde_json::json;
    use std::fs;
    use std::io;
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::thread;
    use std::time::Duration;

    fn profile(name: &str) -> StoredAccount {
        StoredAccount {
            options: Default::default(),
            browser_tools: false,
            browser_tool_surface: Default::default(),
            search_tool: false,
            quota_reader: None,
            private_chatgpt_auth_file: false,
            auto_pick: false,
            claude_code: Default::default(),
            variants: Default::default(),
            id: format!("{name}-id"),
            name: name.to_string(),
            email: None,
            plan_type: None,
            plan_label: None,
            quota_preset: Default::default(),
            source: Some("test".to_string()),
            runtime: RuntimeConfig::Host,
            proxy: None,
            session: None,
            cli_kind: CliKind::Codex,
            default_cli_args: Vec::new(),
            agent_name: None,
            last_used_at: None,
            provider_category: None,
            claude_account: None,
            model_display_names: Default::default(),
            interface_base_urls: Default::default(),
        }
    }

    #[cfg(unix)]
    #[test]
    fn owner_hidden_stop_http_preserves_visibility_and_rejects_other_callers() {
        use cutex::http::server::SimpleHttpRequest;
        use std::io::Read;
        let _fixture = ProductionHandlerFixture::new();
        let id = "cutex.hidden-owner-stop";
        let mut child = std::process::Command::new("sleep")
            .arg("60")
            .spawn()
            .unwrap();
        let pid = child.id();
        let reaper = thread::spawn(move || child.wait().unwrap());
        let mut record = CutexSessionRecord::new(
            id.into(),
            Some("018e0000-0000-7000-8000-0000e0009b50".into()),
            cutex::platform::host::current_host_name(),
            _fixture.home.root().to_string_lossy().into(),
            None,
        )
        .unwrap();
        record.registration_class = cutex::agent_bus::model::AgentRegistrationClass::Persistent;
        record.runtime_generation = 1;
        record.runtime_pid = Some(pid);
        record.exposed_to_backend = false;
        let mut store = CutexSessionStore::default();
        store.sessions.insert(id.into(), record);
        save_cutex_session_store(&store).unwrap();
        let route = |method: &str, path: &str, token: &str, body: serde_json::Value| {
            let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
            let address = listener.local_addr().unwrap();
            let client = thread::spawn(move || {
                let mut socket = std::net::TcpStream::connect(address).unwrap();
                let mut response = String::new();
                socket.read_to_string(&mut response).unwrap();
                response
            });
            let (mut socket, _) = listener.accept().unwrap();
            let request = SimpleHttpRequest {
                method: method.into(),
                path: path.into(),
                headers: [("authorization".into(), format!("Bearer {token}"))]
                    .into_iter()
                    .collect(),
                body: serde_json::to_vec(&body).unwrap(),
            };
            cutex::management::v2::server::handle_v2_request(
                &mut socket,
                &request,
                Some("bridge-test"),
                Some("root-test"),
                management_request_context(),
            )
            .unwrap();
            drop(socket);
            client.join().unwrap()
        };
        let path = format!("/v2/sessions/{id}/cutex/requests");
        let stop = |request_id: &str, method: &str| json!({"requestId":request_id,"method":method,"params":{"expectedRuntimeGeneration":1,"force":false}});
        let before = cutex::session::store::session_store_json_bytes(&cutex::session::store::cutex_sessions_path().unwrap()).unwrap();
        for (token, status) in [("wrong", "401")] {
            let response = route(
                "POST",
                &path,
                token,
                stop("denied", "cutex/runtime/offline"),
            );
            assert!(
                response.starts_with(&format!("HTTP/1.1 {status}")),
                "{response}"
            );
            assert_eq!(
                cutex::session::store::session_store_json_bytes(&cutex::session::store::cutex_sessions_path().unwrap()).unwrap(),
                before
            );
        }
        // im-exposure-retired: the legacy IM flag no longer hides a durable
        // agent from the owner's list.
        let visible = route("GET", "/v2/sessions", "bridge-test", json!({}));
        assert!(visible.contains(id), "{visible}");
        let response = route(
            "POST",
            &path,
            "root-test",
            stop("owner-stop", "cutex/runtime/offline"),
        );
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        assert!(response.contains("\"status\":\"offline\""), "{response}");
        reaper.join().unwrap();
        let current = load_cutex_session_store().unwrap();
        assert!(!current.sessions[id].exposed_to_backend);
        assert!(current.sessions[id].runtime_pid.is_none());
        assert!(route("GET", "/v2/sessions", "bridge-test", json!({})).contains(id));
        assert!(route(
            "GET",
            &format!("/v2/sessions/{id}"),
            "bridge-test",
            json!({})
        )
        .starts_with("HTTP/1.1 200"));
        assert!(route(
            "POST",
            &path,
            "root-test",
            stop("owner-close", "cutex/runtime/close")
        )
        .starts_with("HTTP/1.1 200"));
        for foreign in [true, false] {
            let mut current = load_cutex_session_store().unwrap();
            let record = current.sessions.get_mut(id).unwrap();
            if foreign {
                record.host_id = "foreign-host".into();
            } else {
                record.host_id = cutex::platform::host::current_host_name();
                record.retired_at = Some("2026-09-01T00:00:00Z".into());
                record.archive_state = cutex::session::model::CutexSessionArchiveState::Retired;
            }
            save_cutex_session_store(&current).unwrap();
            let before = cutex::session::store::session_store_json_bytes(&cutex::session::store::cutex_sessions_path().unwrap()).unwrap();
            let response = route(
                "POST",
                &path,
                "root-test",
                stop("foreign-retired", "cutex/runtime/offline"),
            );
            assert!(response.starts_with("HTTP/1.1 404"), "{response}");
            assert_eq!(
                cutex::session::store::session_store_json_bytes(&cutex::session::store::cutex_sessions_path().unwrap()).unwrap(),
                before
            );
        }
    }

    fn save_resolvable_profile(account: &StoredAccount) {
        save_store(&AccountsStore {
            version: 3,
            accounts: vec![account.clone()],
            active_account_id: Some(account.id.clone()),
        })
        .expect("save profile store");
        let files = materialized_account_files(account).expect("profile files");
        fs::create_dir_all(files.auth_path.parent().expect("profile parent"))
            .expect("create profile directory");
        fs::write(&files.auth_path, "{}\n").expect("write profile auth");
        fs::write(&files.config_path, "model = \"test\"\n").expect("write profile config");
    }

    fn save_local_session(id: &str) {
        let record = CutexSessionRecord::new_at(
            id.to_string(),
            Some("thread-management-profile".to_string()),
            cutex::platform::host::current_host_name(),
            "/tmp/management-profile".to_string(),
            None,
            "2026-08-15T00:00:00Z".to_string(),
        )
        .expect("session record");
        let mut store = CutexSessionStore::default();
        store.sessions.insert(id.to_string(), record);
        save_cutex_session_store(&store).expect("save session store");
    }

    #[cfg(unix)]
    struct ProductionHandlerFixture {
        // Restore aliases while the test home's environment lock is held.
        _aliases: crate::cli_app::fixture_env::Aliases,
        home: IsolatedTestHome,
        bus_stop: Arc<AtomicBool>,
        bus_thread: Option<thread::JoinHandle<()>>,
        old_cutex_codex_bin: Option<std::ffi::OsString>,
        old_cutex_alden_bin: Option<std::ffi::OsString>,
    }

    #[cfg(unix)]
    impl ProductionHandlerFixture {
        fn new() -> Self {
            use cutex::http::server::{
                read_simple_http_request, write_http_response, write_json_response,
            };
            use std::os::unix::fs::PermissionsExt;

            let home = IsolatedTestHome::new("c20").expect("create isolated fixture HOME");
            let root = home.root().to_path_buf();
            let codex = root.join("fake-codex.py");
            fs::write(
                &codex,
                r##"#!/usr/bin/python3
import base64, hashlib, json, os, socket, struct, sys, time

def recv_exact(conn, count):
    data = b''
    while len(data) < count:
        part = conn.recv(count - len(data))
        if not part: return None
        data += part
    return data

def recv_frame(conn):
    head = recv_exact(conn, 2)
    if not head: return None
    opcode = head[0] & 15
    size = head[1] & 127
    if size == 126: size = struct.unpack('!H', recv_exact(conn, 2))[0]
    elif size == 127: size = struct.unpack('!Q', recv_exact(conn, 8))[0]
    mask = recv_exact(conn, 4) if (head[1] & 128) else None
    data = recv_exact(conn, size) or b''
    if mask: data = bytes(value ^ mask[index % 4] for index, value in enumerate(data))
    return opcode, data

def send_json(conn, value):
    data = json.dumps(value).encode()
    size = len(data)
    if size < 126: header = bytes([129, size])
    elif size < 65536: header = bytes([129, 126]) + struct.pack('!H', size)
    else: header = bytes([129, 127]) + struct.pack('!Q', size)
    conn.sendall(header + data)

if '--listen' not in sys.argv:
    while True: time.sleep(1)
path = sys.argv[sys.argv.index('--listen') + 1].removeprefix('unix://')
try: os.unlink(path)
except FileNotFoundError: pass
server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
server.bind(path)
server.listen(4)
while True:
    conn, _ = server.accept()
    headers = b''
    while b'\r\n\r\n' not in headers: headers += conn.recv(1024)
    key = [line.split(b': ', 1)[1] for line in headers.split(b'\r\n') if line.lower().startswith(b'sec-websocket-key:')][0]
    accept = base64.b64encode(hashlib.sha1(key + b'258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest())
    conn.sendall(b'HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + b'\r\n\r\n')
    while True:
        frame = recv_frame(conn)
        if not frame: break
        opcode, payload = frame
        if opcode == 8: break
        if opcode != 1: continue
        request = json.loads(payload.decode())
        if 'id' not in request: continue
        if request.get('method') == 'initialize': result = {'userAgent': 'fixture'}
        elif request.get('method') == 'thread/resume': result = {'thread': {'id': request['params']['threadId'], 'status': {'type': 'idle'}}}
        else: result = {}
        send_json(conn, {'id': request['id'], 'result': result})
    conn.close()
"##,
            )
            .expect("write fake app-server program");
            // Both --server-only and --list run with product variables
            // filtered. Share the registry via the private script directory.
            let alden = root.join("fake-alden.sh");
            fs::write(
                &alden,
                r##"#!/bin/sh
set -eu
registry="${0%/*}/alden-registry"
if [ "${CUTEX_ALDEN_BIN+x}${CUTEX_CODEX_BIN+x}" != "" ]; then
  echo "fixture program selectors leaked into cute-alden" >&2
  exit 1
fi
if [ "$1" = "--list" ]; then
  if [ -f "$registry" ]; then
    while read -r pid name; do
      if kill -0 "$pid" 2>/dev/null; then printf '%s\t%s\n' "$pid" "$name"; fi
    done < "$registry"
  fi
  exit 0
fi
name=''
while [ "$#" -gt 0 ]; do
  if [ "$1" = "--name" ]; then name="$2"; shift 2; continue; fi
  if [ "$1" = "--" ]; then shift; break; fi
  shift
done
[ -n "$name" ]
printf '%s\t%s\n' "$$" "$name" > "$registry"
exec "$@"
"##,
            )
            .expect("write fake cute-alden program");
            fs::set_permissions(&codex, fs::Permissions::from_mode(0o700))
                .expect("make fake app-server executable");
            fs::set_permissions(&alden, fs::Permissions::from_mode(0o700))
                .expect("make fake cute-alden executable");

            let listener = (24_000..25_000)
                .filter(|port| !cutex::config::instance::RESERVED_DEFAULT_PORTS.contains(port))
                .find_map(|port| TcpListener::bind(("127.0.0.1", port)).ok())
                .expect("bind fixture Agent Bus in the permitted port range");
            listener
                .set_nonblocking(true)
                .expect("make fixture Agent Bus nonblocking");
            let port = listener
                .local_addr()
                .expect("fixture Agent Bus address")
                .port();
            let registered = Arc::new(Mutex::new(None::<AgentBusAgent>));
            let registered_for_thread = Arc::clone(&registered);
            let bus_stop = Arc::new(AtomicBool::new(false));
            let bus_stop_for_thread = Arc::clone(&bus_stop);
            // Since the Agent Bus instance check (e564d85f) the production
            // start requires a root credential and a listener that proves
            // this instance. A test-generated private credential, and the
            // real Agent Bus handler answers the identity proof for this
            // isolated HOME's service root; everything else stays fake.
            let bus_token = format!("c20-private-fixture-{}", uuid::Uuid::new_v4().simple());
            let service_root = cutex::agent_bus::service_identity::service_root()
                .expect("fixture Agent Bus service root");
            cutex::management::client_tokens::ensure_private_dir(&service_root)
                .expect("create private fixture Agent Bus service root");
            let identity = cutex::agent_bus::service_identity::ServiceIdentity::of_directory(&service_root)
                .expect("fixture Agent Bus service identity");
            let bus_token_for_thread = bus_token.clone();
            let bus_thread = thread::spawn(move || {
                let proof_state = Arc::new(Mutex::new(cutex::agent_bus::store::AgentBusState::default()));
                while !bus_stop_for_thread.load(Ordering::Acquire) {
                    match listener.accept() {
                        Ok((mut stream, _)) => {
                            let _ = stream.set_nonblocking(false);
                            let mut head = [0u8; 64];
                            let peeked = stream.peek(&mut head).unwrap_or(0);
                            if head[..peeked].starts_with(b"GET /api/agent-bus/") {
                                cutex::agent_bus::server::handle_agent_bus_request(
                                    &mut stream,
                                    &proof_state,
                                    Some(&bus_token_for_thread),
                                    None,
                                    super::super::agent_bus_server::request_handlers(),
                                    Some(identity),
                                )
                                .expect("answer fixture Agent Bus identity proof");
                                continue;
                            }
                            let request = read_simple_http_request(&mut stream)
                                .expect("read fixture Agent Bus request");
                            let path = request.path.split('?').next().unwrap_or(&request.path);
                            match (request.method.as_str(), path) {
                                ("GET", "/") => {
                                    write_http_response(&mut stream, 200, "OK", "text/plain", b"ok")
                                        .expect("write fixture Agent Bus health")
                                }
                                ("POST", "/api/agents/register") => {
                                    let registration: AgentBusRegisterRequest =
                                        serde_json::from_slice(&request.body)
                                            .expect("parse fixture runtime registration");
                                    *registered_for_thread
                                        .lock()
                                        .expect("fixture registration lock") =
                                        Some(AgentBusAgent {
                                            id: registration.id,
                                            // Keep the response's durable fields equal to the
                                            // fixture record. The handler still consumes the actual
                                            // registration endpoint, while this isolates the launch
                                            // occurrence from unrelated Agent Bus reconciliation.
                                            name: "fixture".to_string(),
                                            base_name: None,
                                            thread_name: None,
                                            path_key: None,
                                            session_id: registration.session_id,
                                            cutex_session_id: None,
                                            profile: registration.profile,
                                            cwd: registration.cwd,
                                            pid: registration.pid,
                                            host_id: registration.host_id,
                                            groups: Vec::new(),
                                            registration_class: registration.registration_class,
                                            last_seen_epoch_secs: 1,
                                        });
                                    write_json_response(
                                        &mut stream,
                                        200,
                                        "OK",
                                        &json!({ "ok": true }),
                                    )
                                    .expect("write fixture runtime registration");
                                }
                                ("GET", "/api/agents") => {
                                    let agents = registered_for_thread
                                        .lock()
                                        .expect("fixture registration lock")
                                        .clone()
                                        .into_iter()
                                        .collect::<Vec<_>>();
                                    write_json_response(
                                        &mut stream,
                                        200,
                                        "OK",
                                        &serde_json::to_value(agents)
                                            .expect("serialize fixture agents"),
                                    )
                                    .expect("write fixture agents");
                                }
                                ("GET", "/api/messages/poll") => write_json_response(
                                    &mut stream,
                                    200,
                                    "OK",
                                    &json!({ "messages": [] }),
                                )
                                .expect("write fixture poll"),
                                ("POST", "/api/agents/unregister") => write_json_response(
                                    &mut stream,
                                    200,
                                    "OK",
                                    &json!({ "ok": true, "removed": true }),
                                )
                                .expect("write fixture unregister"),
                                _ => write_json_response(
                                    &mut stream,
                                    200,
                                    "OK",
                                    &json!({ "ok": true }),
                                )
                                .expect("write fixture Agent Bus response"),
                            }
                        }
                        Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                            thread::sleep(Duration::from_millis(10));
                        }
                        Err(error) => panic!("fixture Agent Bus accept failed: {error}"),
                    }
                }
            });

            let aliases = crate::cli_app::fixture_env::Aliases::legacy_only(&[
                "CUTEX_CODEX_BIN", "CUTEX_ALDEN_BIN",
            ]);
            let old_cutex_codex_bin = std::env::var_os("CUTEX_CODEX_BIN");
            let old_cutex_alden_bin = std::env::var_os("CUTEX_ALDEN_BIN");
            unsafe {
                std::env::set_var("CUTEX_CODEX_BIN", &codex);
                std::env::set_var("CUTEX_ALDEN_BIN", &alden);
            }
            let config = cutex::profiles::model::CodezConfig {
                agent_bus_enabled: true,
                agent_bus_port: Some(port),
                agent_bus_token: Some(bus_token),
                ..Default::default()
            };
            save_codez_config(&config).expect("save fixture config");
            Self {
                _aliases: aliases,
                home,
                bus_stop,
                bus_thread: Some(bus_thread),
                old_cutex_codex_bin,
                old_cutex_alden_bin,
            }
        }
    }

    #[cfg(unix)]
    impl Drop for ProductionHandlerFixture {
        fn drop(&mut self) {
            // The nonblocking accept loop observes this flag on its own.
            self.bus_stop.store(true, Ordering::Release);
            if let Some(thread) = self.bus_thread.take() {
                let _ = thread.join();
            }
            unsafe {
                match self.old_cutex_codex_bin.take() {
                    Some(value) => std::env::set_var("CUTEX_CODEX_BIN", value),
                    None => std::env::remove_var("CUTEX_CODEX_BIN"),
                }
                match self.old_cutex_alden_bin.take() {
                    Some(value) => std::env::set_var("CUTEX_ALDEN_BIN", value),
                    None => std::env::remove_var("CUTEX_ALDEN_BIN"),
                }
            }
            // `user_input_repository` is process-global. Keep this disposable
            // fixture root alive for the rest of the test process after the
            // first production launch initializes that repository.
            self.home.retain_root();
        }
    }

    #[cfg(unix)]
    fn save_runtime_session(
        id: &str,
        profile: Option<&str>,
        backend: CutexSessionRuntimeBackend,
    ) -> CutexSessionRecord {
        let cwd = std::env::var_os("HOME")
            .map(std::path::PathBuf::from)
            .expect("fixture HOME is set")
            .join("work");
        fs::create_dir_all(&cwd).expect("create fixture runtime working directory");
        let mut record = CutexSessionRecord::new_at(
            id.to_string(),
            Some(format!("thread-{id}")),
            cutex::platform::host::current_host_name(),
            cwd.display().to_string(),
            profile.map(str::to_string),
            "2026-08-15T00:00:00Z".to_string(),
        )
        .expect("create runtime session");
        record.runtime_backend = backend;
        record.display_name_hint = Some("fixture".to_string());
        record.agent_enabled = true;
        let codex_home =
            cutex::config::paths::host_codex_home_dir().expect("resolve fixture Codex home");
        fs::create_dir_all(&codex_home).expect("create fixture Codex home");
        fs::write(
            codex_home.join("session_index.jsonl"),
            format!(
                "{{\"id\":\"{}\",\"timestamp\":\"2026-08-15T00:00:00Z\"}}\n",
                record
                    .codex_session_id
                    .as_deref()
                    .expect("fixture Codex session id")
            ),
        )
        .expect("write fixture Codex session index");
        let mut store = load_cutex_session_store().expect("load fixture session store");
        store.sessions.clear();
        store.sessions.insert(id.to_string(), record.clone());
        save_cutex_session_store(&store).expect("save runtime session");
        record
    }

    #[cfg(unix)]
    fn assert_production_receipt(
        result: &serde_json::Value,
        selected: &str,
        source: &str,
        scope: &str,
    ) {
        assert_eq!(result["launchProfile"]["selected"], selected);
        assert_eq!(result["launchProfile"]["effective"], selected);
        assert_eq!(result["launchProfile"]["source"], source);
        assert_eq!(result["launchProfile"]["applicationScope"], scope);
        assert_eq!(result["launchProfile"]["persisted"], false);
    }

    #[cfg(unix)]
    fn stop_production_runtime(id: &str, generation: u64) {
        mutate_management_v2_session(
            id,
            "cutex/runtime/offline",
            json!({ "expectedRuntimeGeneration": generation, "force": true }),
        )
        .expect("stop fixture runtime");
    }

    #[test]
    fn one_launch_profile_application_scope_tracks_only_started_processes() {
        assert_eq!(LaunchProfileApplication::default().scope(), None);
        assert_eq!(
            LaunchProfileApplication {
                runtime: true,
                tui: false,
            }
            .scope(),
            Some("runtime")
        );
        assert_eq!(
            LaunchProfileApplication {
                runtime: false,
                tui: true,
            }
            .scope(),
            Some("tui")
        );
        assert_eq!(
            LaunchProfileApplication {
                runtime: true,
                tui: true,
            }
            .scope(),
            Some("runtime_and_tui")
        );
    }

    #[test]
    fn one_launch_profile_receipt_is_explicitly_non_persistent() {
        assert_eq!(
            LaunchProfileApplication {
                runtime: true,
                tui: false,
            }
            .receipt("profile-id", "beta", "one_launch_override"),
            Some(json!({
                "requested": "profile-id",
                "selected": "beta",
                "effective": "beta",
                "source": "one_launch_override",
                "applicationScope": "runtime",
                "persisted": false,
            }))
        );
        assert!(LaunchProfileApplication::default()
            .receipt("beta", "beta", "one_launch_override")
            .is_none());
    }

    #[test]
    fn legacy_tui_only_receipt_keeps_unknown_provenance() {
        assert_eq!(
            LaunchProfileApplication {
                runtime: false,
                tui: true,
            }
            .receipt("legacy-profile", "legacy-profile", "unknown"),
            Some(json!({
                "requested": "legacy-profile",
                "selected": "legacy-profile",
                "effective": "legacy-profile",
                "source": "unknown",
                "applicationScope": "tui",
                "persisted": false,
            }))
        );
    }

    #[cfg(unix)]
    #[test]
    fn production_runtime_handler_constructs_runtime_tui_and_combined_profile_receipts() {
        let _fixture = ProductionHandlerFixture::new();
        let alpha = profile("alpha");
        let beta = profile("beta");
        save_resolvable_profile(&alpha);
        save_resolvable_profile(&beta);
        save_store(&AccountsStore {
            version: 3,
            accounts: vec![alpha, beta],
            active_account_id: Some("beta-id".to_string()),
        })
        .expect("save fixture profile store");
        let mut config = cutex::config::store::load_codez_config();
        config.default_profile = Some("beta".to_string());
        save_codez_config(&config).expect("set fixture global default");

        save_runtime_session(
            "cutex.runtime.session-profile",
            Some("alpha"),
            CutexSessionRuntimeBackend::Host,
        );
        let session_profile = mutate_management_v2_runtime(
            "cutex.runtime.session-profile",
            "cutex/runtime/online",
            &json!({ "expectedRuntimeGeneration": 0, "openVisibleTerminal": false }),
        )
        .expect("start session-configured runtime through production handler");
        assert_production_receipt(&session_profile, "alpha", "session_configured", "runtime");
        stop_production_runtime("cutex.runtime.session-profile", 1);

        save_runtime_session(
            "cutex.runtime.global-profile",
            None,
            CutexSessionRuntimeBackend::Host,
        );
        let global_profile = mutate_management_v2_runtime(
            "cutex.runtime.global-profile",
            "cutex/runtime/online",
            &json!({ "expectedRuntimeGeneration": 0, "openVisibleTerminal": false }),
        )
        .expect("start global-default runtime through production handler");
        assert_production_receipt(&global_profile, "beta", "global_default", "runtime");
        stop_production_runtime("cutex.runtime.global-profile", 1);

        save_runtime_session(
            "cutex.runtime.combined",
            Some("alpha"),
            CutexSessionRuntimeBackend::CuteAlden,
        );
        let combined = mutate_management_v2_session(
            "cutex.runtime.combined",
            "cutex/runtime/online",
            json!({ "expectedRuntimeGeneration": 0, "openVisibleTerminal": false }),
        )
        .expect("start combined runtime and TUI through production session handler");
        assert_production_receipt(&combined, "alpha", "session_configured", "runtime_and_tui");
        stop_production_runtime("cutex.runtime.combined", 1);

        save_runtime_session(
            "cutex.runtime.legacy-tui",
            Some("alpha"),
            CutexSessionRuntimeBackend::Host,
        );
        let runtime = mutate_management_v2_runtime(
            "cutex.runtime.legacy-tui",
            "cutex/runtime/online",
            &json!({ "expectedRuntimeGeneration": 0, "openVisibleTerminal": false }),
        )
        .expect("start fixture runtime before TUI-only restoration");
        assert_production_receipt(&runtime, "alpha", "session_configured", "runtime");
        let mut store = load_cutex_session_store().expect("load fixture runtime binding");
        let record = store
            .sessions
            .get_mut("cutex.runtime.legacy-tui")
            .expect("fixture session exists");
        record.runtime_backend = CutexSessionRuntimeBackend::CuteAlden;
        record
            .app_server_runtime
            .as_mut()
            .expect("fixture runtime binding exists")
            .launch_profile_source = None;
        save_cutex_session_store(&store).expect("save legacy TUI fixture");
        let legacy_tui = mutate_management_v2_session(
            "cutex.runtime.legacy-tui",
            "cutex/runtime/online",
            json!({ "expectedRuntimeGeneration": 1, "openVisibleTerminal": false }),
        )
        .expect("restore legacy TUI through production session handler");
        assert_production_receipt(&legacy_tui, "alpha", "unknown", "tui");
        stop_production_runtime("cutex.runtime.legacy-tui", 1);
    }

    #[cfg(unix)]
    #[test]
    fn production_one_launch_override_leaves_durable_configured_intent_unchanged() {
        let _fixture = ProductionHandlerFixture::new();
        let alpha = profile("alpha");
        let beta = profile("beta");
        save_resolvable_profile(&alpha);
        save_resolvable_profile(&beta);
        save_store(&AccountsStore {
            version: 3,
            accounts: vec![alpha, beta],
            active_account_id: Some("beta-id".to_string()),
        })
        .expect("save fixture profile store");
        save_runtime_session(
            "cutex.runtime.one-launch",
            Some("beta"),
            CutexSessionRuntimeBackend::Host,
        );
        let before = load_cutex_session_store()
            .expect("load configured intent")
            .sessions["cutex.runtime.one-launch"]
            .clone();
        let one_launch = mutate_management_v2_runtime(
            "cutex.runtime.one-launch",
            "cutex/runtime/online",
            &json!({
                "expectedRuntimeGeneration": 0,
                "openVisibleTerminal": false,
                "launchProfile": "alpha"
            }),
        )
        .expect("apply one-launch override through production handler");
        assert_production_receipt(&one_launch, "alpha", "one_launch_override", "runtime");
        let after = load_cutex_session_store()
            .expect("reload durable configured intent")
            .sessions["cutex.runtime.one-launch"]
            .clone();
        assert_eq!(after.profile, before.profile);
        assert_eq!(after.durable_revision(), before.durable_revision());
        stop_production_runtime("cutex.runtime.one-launch", 1);
    }

    #[test]
    fn direct_codex_profile_set_refuses_other_provider_family_before_mutation() {
        let _home = IsolatedTestHome::new("profile-set-family").unwrap();
        let source = profile("alpha");
        let target = profile("beta");
        save_resolvable_profile(&source);
        save_resolvable_profile(&target);
        for (account, provider) in [(&source, "deepseek"), (&target, "zai")] {
            let files = materialized_account_files(account).unwrap();
            fs::write(
                files.config_path,
                format!("model_provider = \"{provider}\"\nmodel = \"test\"\n"),
            )
            .unwrap();
        }
        save_store(&AccountsStore {
            version: 3,
            accounts: vec![source, target],
            active_account_id: None,
        })
        .unwrap();
        let id = "cutex.profile-set-family";
        save_local_session(id);
        let mut store = load_cutex_session_store().unwrap();
        store.sessions.get_mut(id).unwrap().profile = Some("alpha".into());
        save_cutex_session_store(&store).unwrap();
        let revision = store.sessions[id].durable_revision();
        let error = mutate_management_v2_session(
            id,
            "cutex/session/profile/set",
            json!({"expectedRevision":revision,"profile":"beta"}),
        )
        .unwrap_err();
        assert_eq!(error.code, "provider_family_mismatch");
        assert_eq!(
            load_cutex_session_store().unwrap().sessions[id]
                .profile
                .as_deref(),
            Some("alpha")
        );
    }

    #[test]
    fn deleted_source_and_launched_profiles_can_be_repaired_by_the_owner() {
        let _home=IsolatedTestHome::new("profile-deleted-repair").unwrap();
        let next=profile("alpha");save_resolvable_profile(&next);
        save_store(&AccountsStore{version:3,accounts:vec![next],active_account_id:None}).unwrap();
        let id="cutex.profile-repair";save_local_session(id);
        let mut store=load_cutex_session_store().unwrap();
        let record=store.sessions.get_mut(id).unwrap();record.profile=Some("deleted".into());
        record.app_server_runtime=Some(serde_json::from_value(json!({"transport":"unix_socket","endpoint":"fake","pid":1,"runtime_dir":"fake","launched_profile":"deleted","diagnostic_journal_path":"fake","schema_version":"v2","schema_sha256":"fake","started_at":"2026-10-24T00:00:00Z"})).unwrap());
        save_cutex_session_store(&store).unwrap();
        let revision=store.sessions[id].durable_revision();
        mutate_management_v2_session(id,"cutex/session/profile/set",json!({"profile":"alpha","expectedRevision":revision})).expect("owner repairs deleted source without a dead-end gate");
        assert_eq!(load_cutex_session_store().unwrap().sessions[id].profile.as_deref(),Some("alpha"));
        let beta=profile("beta");save_resolvable_profile(&beta);
        fs::write(materialized_account_files(&beta).unwrap().config_path,"model_provider = \"zai\"\nmodel = \"test\"\n").unwrap();
        save_store(&AccountsStore{version:3,accounts:vec![profile("alpha"),beta],active_account_id:None}).unwrap();
        let mut config=cutex::config::store::load_codez_config_checked().unwrap();config.default_profile=Some("beta".into());cutex::config::store::save_codez_config(&config).unwrap();
        let mut store=load_cutex_session_store().unwrap();let legacy=store.sessions.get_mut(id).unwrap();legacy.profile=None;legacy.provider_family=None;save_cutex_session_store(&store).unwrap();
        mutate_management_v2_session(id,"cutex/session/profile/set",json!({"profile":"alpha","expectedRevision":store.sessions[id].durable_revision()})).expect("a cleared legacy binding with deleted launch evidence is owner-repairable; do not invent its source from today's default");
    }

    #[test]
    fn clear_and_unconfigured_set_cannot_cross_provider_families_or_erase_the_anchor() {
        let _home=IsolatedTestHome::new("profile-clear-family").unwrap();
        let alpha=profile("alpha");let beta=profile("beta");
        for (account,provider) in [(&alpha,"deepseek"),(&beta,"zai")] {
            save_resolvable_profile(account);
            fs::write(materialized_account_files(account).unwrap().config_path,format!("model_provider = \"{provider}\"\nmodel = \"test\"\n")).unwrap();
        }
        save_store(&AccountsStore{version:3,accounts:vec![alpha,beta],active_account_id:None}).unwrap();
        let mut config=cutex::config::store::load_codez_config_checked().unwrap();config.default_profile=Some("beta".into());cutex::config::store::save_codez_config(&config).unwrap();
        let id="cutex.profile-clear-family";save_local_session(id);
        let mut store=load_cutex_session_store().unwrap();store.sessions.get_mut(id).unwrap().profile=Some("alpha".into());save_cutex_session_store(&store).unwrap();
        let revision=store.sessions[id].durable_revision();
        assert_eq!(mutate_management_v2_session(id,"cutex/session/profile/clear",json!({"expectedRevision":revision})).unwrap_err().code,"provider_family_mismatch");
        assert_eq!(load_cutex_session_store().unwrap().sessions[id].profile.as_deref(),Some("alpha"));
        store=load_cutex_session_store().unwrap();store.sessions.get_mut(id).unwrap().profile=None;save_cutex_session_store(&store).unwrap();
        assert_eq!(mutate_management_v2_session(id,"cutex/session/profile/set",json!({"profile":"alpha","expectedRevision":store.sessions[id].durable_revision()})).unwrap_err().code,"provider_family_mismatch");
        config.default_profile=None;cutex::config::store::save_codez_config(&config).unwrap();
        store=load_cutex_session_store().unwrap();store.sessions.get_mut(id).unwrap().profile=Some("alpha".into());save_cutex_session_store(&store).unwrap();
        mutate_management_v2_session(id,"cutex/session/profile/clear",json!({"expectedRevision":store.sessions[id].durable_revision()})).unwrap();
        let cleared=load_cutex_session_store().unwrap();
        assert!(cleared.sessions[id].profile.is_none());
        assert_eq!(cleared.sessions[id].provider_family.as_deref(),Some("deepseek"));
        assert_eq!(mutate_management_v2_session(id,"cutex/session/profile/set",json!({"profile":"beta","expectedRevision":cleared.sessions[id].durable_revision()})).unwrap_err().code,"provider_family_mismatch");
    }

    #[test]
    fn management_profile_handler_uses_durable_store_and_reports_im_write_uncertainty() {
        let _home = IsolatedTestHome::new("cmp").expect("create isolated HOME");
        let id = "cutex.management-profile";
        let account = profile("alpha");
        save_resolvable_profile(&account);
        save_local_session(id);
        let initial_revision =
            load_cutex_session_store().expect("load session").sessions[id].durable_revision();

        let set = mutate_management_v2_session(
            id,
            "cutex/session/profile/set",
            json!({ "expectedRevision": initial_revision, "profile": "alpha" }),
        )
        .expect("set configured profile");
        assert_eq!(set["configuredProfile"], "alpha");
        let configured = load_cutex_session_store()
            .expect("load configured session")
            .sessions[id]
            .clone();
        assert_eq!(configured.profile.as_deref(), Some("alpha"));
        assert_eq!(
            load_im_registry()
                .expect("load mirrored IM record")
                .sessions["thread-management-profile"]
                .profile
                .as_deref(),
            Some("alpha")
        );

        let stale = mutate_management_v2_session(
            id,
            "cutex/session/profile/clear",
            json!({ "expectedRevision": initial_revision }),
        )
        .expect_err("stale revision must be rejected");
        assert_eq!(stale.code, "revision_conflict");
        assert_eq!(stale.details["resyncRequired"], true);
        assert_eq!(
            load_cutex_session_store()
                .expect("reload after stale request")
                .sessions[id]
                .profile,
            Some("alpha".to_string())
        );

        let im_registry_path = config_dir().expect("config dir").join("im-sessions.json");
        fs::remove_file(&im_registry_path).expect("remove IM registry for failure fixture");
        fs::create_dir(&im_registry_path).expect("replace IM registry with failure fixture");
        let uncertain = mutate_management_v2_session(
            id,
            "cutex/session/profile/clear",
            json!({ "expectedRevision": configured.durable_revision() }),
        )
        .expect_err("IM persistence failure must surface as outcome unknown");
        assert_eq!(uncertain.code, "persistence_uncertain");
        assert!(!uncertain.retryable);
        assert!(uncertain.outcome_unknown);
        assert_eq!(uncertain.details["resyncRequired"], true);
        assert_eq!(
            load_cutex_session_store()
                .expect("durable store persists before IM failure")
                .sessions[id]
                .profile,
            None
        );
        fs::remove_dir(im_registry_path).expect("remove IM failure fixture");
    }

    /// Two local sessions: the target and a bystander another writer touches.
    fn save_cas_fixture(target: &str, bystander: &str) {
        let mut store = CutexSessionStore::default();
        for (index, id) in [target, bystander].into_iter().enumerate() {
            let record = CutexSessionRecord::new_at(
                id.to_string(),
                Some(format!("018f0000-0000-7000-8000-00000000ca5{index}")),
                cutex::platform::host::current_host_name(),
                "/tmp/management-cas".to_string(),
                None,
                "2026-10-23T00:00:00Z".to_string(),
            )
            .expect("session record");
            store.sessions.insert(id.to_string(), record);
        }
        save_cutex_session_store(&store).expect("save session store");
    }

    /// A commit that first lets another writer advance the store (the
    /// background writer of r252 A3), then commits like production.
    fn commit_after_concurrent_write(
        concurrent: impl Fn(&mut CutexSessionStore),
        racing_commits: usize,
    ) -> (
        impl FnMut(&CutexSessionStore, &str) -> anyhow::Result<()>,
        Arc<Mutex<(usize, usize)>>,
    ) {
        // (commits attempted, store CAS lost)
        let counts = Arc::new(Mutex::new((0, 0)));
        let seen = counts.clone();
        let persist = move |store: &CutexSessionStore, key: &str| {
            let mut counts = seen.lock().unwrap();
            counts.0 += 1;
            if counts.0 <= racing_commits {
                let mut other = load_cutex_session_store().expect("concurrent read");
                concurrent(&mut other);
                save_cutex_session_store(&other).expect("concurrent write");
            }
            let result =
                cutex::session::service::persist_cutex_session_store_and_im_record(store, key);
            if result.as_ref().is_err_and(|error| {
                error
                    .downcast_ref::<cutex::session::store::CutexSessionStoreRevisionConflict>()
                    .is_some()
            }) {
                counts.1 += 1;
            }
            result
        };
        (persist, counts)
    }

    #[test]
    fn avatar_mode_requires_cas_and_legacy_assignment_cannot_pin_inheritance() {
        let _home = IsolatedTestHome::new("avatar-mode").expect("create isolated HOME");
        let id = "cutex.avatar-mode";
        save_cas_fixture(id, "cutex.avatar-bystander");
        let revision = load_cutex_session_store().unwrap().sessions[id].durable_revision();
        assert!(mutate_management_v2_session(id, "cutex/session/metadata/update",
            json!({"avatarMode":"inherit"})).is_err());
        assert_eq!(load_cutex_session_store().unwrap().sessions[id].durable_revision(), revision);
        let inherited = mutate_management_v2_session(id, "cutex/session/metadata/update",
            json!({"expectedRevision":revision,"avatarMode":"inherit"})).unwrap();
        assert_eq!(inherited["avatarMode"], "inherit");
        assert!(inherited["avatar"].is_null());
        let current = inherited["revision"].as_u64().unwrap();
        let automatic = mutate_management_v2_session(id, "cutex/session/metadata/update",
            json!({"expectedRevision":current,"avatar":{"kind":"emoji","value":"F"}})).unwrap_err();
        assert!(automatic.message.contains("avatar_mode_explicit_required"));
        assert_eq!(load_cutex_session_store().unwrap().sessions[id].durable_revision(), current);
        let stale = mutate_management_v2_session(id, "cutex/session/metadata/update",
            json!({"expectedRevision":revision,"avatarMode":"fixed","avatar":{"kind":"emoji","value":"F"}})).unwrap_err();
        assert_eq!(stale.code, "revision_conflict");
        let fixed = mutate_management_v2_session(id, "cutex/session/metadata/update",
            json!({"expectedRevision":current,"avatarMode":"fixed","avatar":{"kind":"emoji","value":"F"}})).unwrap();
        assert_eq!(fixed["avatarMode"], "fixed");
        assert_eq!(fixed["avatar"]["value"], "F");
    }

    #[test]
    fn session_avatar_picture_put_persists_and_emits_metadata() {
        use base64::Engine;
        use std::io::Cursor;
        use cutex::management::v2::contract_validation::validate_cutex_event_message;
        use cutex::management::v2::repository::{management_v2_repository, ReplayQuery};

        let _home = IsolatedTestHome::new("picture-avatar-http").unwrap();
        let id = "cutex.00000000-0000-0000-0000-0000000000b7";
        save_cas_fixture(id, "cutex.picture-bystander");
        let legacy = mutate_management_v2_session(id, "cutex/session/metadata/update",
            json!({"avatar":{"kind":"emoji","value":"F"}})).unwrap();
        let initial = legacy["revision"].as_u64().unwrap();
        assert!(cutex::management::v2::contract_validation::validate_cutex_request(&json!({
            "requestId":"internal","method":cutex::management::v2::session_avatars::INTERNAL_METHOD,
            "params":{"expectedRevision":initial,"version":"0".repeat(64)},
        })).is_err());
        let image = |color: [u8; 4]| {
            let rgba = image::RgbaImage::from_pixel(32, 32, image::Rgba(color));
            let mut buffer = Cursor::new(Vec::new());
            image::DynamicImage::ImageRgba8(rgba).write_to(&mut buffer, image::ImageFormat::Png).unwrap();
            base64::engine::general_purpose::STANDARD.encode(buffer.into_inner())
        };
        let request = |revision, data| {
            let raw = serve_v2_body_once("PUT", &format!("/v2/sessions/{id}/avatar"),
                Some("root-test"), serde_json::to_vec(&json!({
                    "expectedRevision":revision,"contentType":"image/png","data":data,
                })).unwrap());
            let (headers, body) = raw.split_once("\r\n\r\n").unwrap();
            (headers.split_whitespace().nth(1).unwrap().parse::<u16>().unwrap(),
                serde_json::from_str::<serde_json::Value>(body).unwrap())
        };
        let first_image = image([32, 100, 120, 255]);
        let (status, first) = request(initial, &first_image);
        assert_eq!(status, 200, "{first}");
        cutex::management::v2::schema_export::validator("sessions", "sessionAvatarPictureResult")
            .unwrap().validate(&first).unwrap();
        assert_eq!(first["avatarMode"], "fixed");
        assert_eq!(first["avatar"]["kind"], "picture");
        assert_eq!(first["avatar"]["version"], first["avatar"]["value"]);
        assert_eq!(first["revision"], initial + 1);
        assert_eq!(request(initial + 1, &first_image), (200, first.clone()));
        let second_image = image([16, 62, 113, 255]);
        let (status, conflict) = request(initial, &second_image);
        assert_eq!(status, 409);
        assert_eq!(conflict["error"]["code"], "revision_conflict");
        assert_eq!(conflict["error"]["details"], json!({
            "revision": initial + 1, "expectedRevision": initial,
            "currentRevision": initial + 1, "resyncRequired": true,
        }));
        cutex::management::v2::schema_export::validator("sessions", "sessionAvatarPictureConflictDetails")
            .unwrap().validate(&conflict["error"]["details"]).unwrap();
        let (status, second) = request(initial + 1, &second_image);
        assert_eq!(status, 200, "{second}");
        assert_ne!(second["avatar"]["version"], first["avatar"]["version"]);
        let record = load_cutex_session_store().unwrap().sessions[id].clone();
        assert_eq!(record.avatar.as_ref().unwrap().value, "F");
        assert_eq!(cutex::session::model::session_avatar_picture(&record).as_ref(), Some(&second["avatar"]));
        let directory = cutex::asks::directory::Directory::load().unwrap();
        assert_eq!(directory.agents[id].avatar_picture.as_ref(), Some(&second["avatar"]));
        let ignored = mutate_management_v2_session(id, "cutex/session/metadata/update", json!({
            "expectedRevision":initial,"avatar":first["avatar"],"avatarMode":"fixed",
        })).unwrap();
        assert_eq!(ignored["revision"], initial + 2);
        assert_eq!(ignored["metadataUnchanged"], true);
        assert_eq!(ignored["avatar"], json!({"kind":"emoji","value":"F"}));
        assert_eq!(ignored["avatarPicture"], second["avatar"]);
        let replay = management_v2_repository().unwrap().page(ReplayQuery {
            cutex_session_id: Some(id.into()), ..Default::default()
        }).unwrap();
        assert_eq!(replay.events.len(), 2);
        for event in replay.events {
            let message = event.cutex.unwrap();
            assert_eq!(message.params["avatar"], json!({"kind":"emoji","value":"F"}));
            assert_eq!(message.params["avatarPicture"]["kind"], "picture");
            validate_cutex_event_message(&json!({
                "method":message.method, "params":message.params,
            })).unwrap();
        }
        let cleared = mutate_management_v2_session(id, "cutex/session/metadata/update",
            json!({"expectedRevision":initial+2,"avatarMode":"inherit"})).unwrap();
        assert!(cleared["avatar"].is_null());
        assert!(load_cutex_session_store().unwrap().sessions[id].avatar_picture_sha256.is_none());
    }

    /// Public HTTP handler -> production context/mutation -> private SQLite
    /// store -> HTTP result and replayed durable event. No mutation test double.
    #[test]
    fn badge_metadata_http_persists_and_emits_set_preserve_clear_and_refusals() {
        // Production repositories stay pinned to one process home. Other CLI
        // tests can leave background readers alive after changing that home;
        // exercise this complete HTTP/event contract in its own process.
        if std::env::var_os("CUTEX_BADGE_METADATA_HTTP_CHILD").is_none() {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "cli_app::management_context::tests::badge_metadata_http_persists_and_emits_set_preserve_clear_and_refusals", "--nocapture", "--test-threads=1"])
                .env("CUTEX_BADGE_METADATA_HTTP_CHILD", "1")
                .output().expect("run isolated metadata HTTP contract");
            assert!(output.status.success(), "isolated metadata HTTP contract failed:\n{}\n{}",
                String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
            return;
        }
        use cutex::management::v2::contract_validation::{
            validate_cutex_event_message, validate_cutex_response,
        };
        use cutex::management::v2::repository::{management_v2_repository, ReplayQuery};

        let _home = IsolatedTestHome::new("badge-http").expect("create isolated HOME");
        let id = "cutex.badge-http";
        save_cas_fixture(id, "cutex.badge-bystander");
        let initial = load_cutex_session_store().unwrap().sessions[id].durable_revision();
        let repository = management_v2_repository().unwrap();
        let events = || {
            repository.page(ReplayQuery {
                cutex_session_id: Some(id.into()),
                ..Default::default()
            }).unwrap().events.into_iter().filter(|event| {
                event.cutex.as_ref().is_some_and(|message| {
                    message.method == "cutex/session/metadataUpdated"
                })
            }).collect::<Vec<_>>()
        };
        assert!(events().is_empty());
        let request = |request_id: &str, params: serde_json::Value| {
            let raw = serve_v2_body_once(
                "POST", &format!("/v2/sessions/{id}/cutex/requests"), Some("root-test"),
                serde_json::to_vec(&json!({
                    "requestId": request_id,
                    "method": "cutex/session/metadata/update",
                    "params": params,
                })).unwrap(),
            );
            let (headers, body) = raw.split_once("\r\n\r\n").expect("HTTP response");
            let status = headers.split_whitespace().nth(1).unwrap().parse::<u16>().unwrap();
            (status, serde_json::from_str::<serde_json::Value>(body).unwrap())
        };
        let badge = json!({"text": "A", "tint": "#12abef"});
        let mut revision = initial;
        for (index, (request_id, patch, expected_badge, expected_note)) in [
            ("badge-set", json!({"badge": badge}), badge.clone(), serde_json::Value::Null),
            ("badge-note", json!({"note": "keep badge"}), badge.clone(), json!("keep badge")),
            ("badge-clear", json!({"badge": null}), serde_json::Value::Null, json!("keep badge")),
        ].into_iter().enumerate() {
            let mut params = patch;
            params["expectedRevision"] = json!(revision);
            let (status, response) = request(request_id, params);
            assert_eq!(status, 200, "{response}");
            validate_cutex_response(&response).expect("response matches contract");
            assert_eq!(response["requestId"], request_id);
            assert_eq!(response["cutexSessionId"], id);
            assert_eq!(response["cutex"]["method"], "cutex/session/metadata/update");
            let result = &response["cutex"]["result"];
            assert_eq!(result.get("badge"), Some(&expected_badge), "key must exist even when cleared");
            assert_eq!(result["note"], expected_note);
            let record = load_cutex_session_store().unwrap().sessions[id].clone();
            assert_eq!(serde_json::to_value(&record.badge).unwrap(), expected_badge);
            assert_eq!(serde_json::to_value(&record.note).unwrap(), expected_note);
            assert_eq!(record.durable_revision(), revision + 1);
            revision = record.durable_revision();
            assert_eq!(result["revision"], revision);
            let replay = events();
            assert_eq!(replay.len(), index + 1, "exactly one metadata event per successful write");
            let event = replay.last().unwrap();
            assert_eq!(event.cutex_session_id, id);
            assert_eq!(event.correlation.management_request_id.as_deref(), Some(request_id));
            let message = event.cutex.as_ref().unwrap();
            assert_eq!(message.params.get("badge"), Some(&expected_badge));
            assert_eq!(message.params["note"], expected_note);
            assert_eq!(message.params["sessionRevision"], revision);
            validate_cutex_event_message(&json!({
                "method": message.method, "params": message.params,
            })).expect("durable event matches contract");
        }

        // Fence at the successful set (within recorded field history), not
        // before metadata history existed: the later clear changed this field.
        let before_record = serde_json::to_value(&load_cutex_session_store().unwrap().sessions[id]).unwrap();
        let before_events = events();
        for (request_id, params, expected_status, expected_code) in [
            ("badge-stale", json!({"expectedRevision": initial + 1, "badge": badge}), 409, "revision_conflict"),
            ("badge-invalid", json!({"expectedRevision": revision, "badge": {"text": "", "tint": "blue"}}), 400, "invalid_request"),
        ] {
            let (status, response) = request(request_id, params);
            assert_eq!(status, expected_status, "{response}");
            assert_eq!(response["error"]["code"], expected_code, "{response}");
            assert_eq!(serde_json::to_value(&load_cutex_session_store().unwrap().sessions[id]).unwrap(), before_record);
            assert_eq!(events(), before_events, "refusal must not append a metadata success event");
        }
    }

    #[test]
    fn metadata_update_retries_a_store_cas_lost_to_another_writer() {
        let _home = IsolatedTestHome::new("cas-meta").expect("create isolated HOME");
        let (id, other) = ("cutex.cas-target", "cutex.cas-bystander");
        save_cas_fixture(id, other);
        let revision = load_cutex_session_store().unwrap().sessions[id].durable_revision();
        // Another writer changes a different session between our read and
        // our commit: the store revision moves, this session does not.
        let (persist, counts) = commit_after_concurrent_write(
            |store| store.sessions.get_mut("cutex.cas-bystander").unwrap().note = Some("bg".into()),
            1,
        );
        let result = mutate_management_v2_session_using(
            id,
            "cutex/session/metadata/update",
            json!({ "expectedRevision": revision, "displayName": "Fox", "note": "avatar saved" }),
            persist,
        )
        .expect("a lost store CAS is retried inside the daemon");
        assert_eq!(*counts.lock().unwrap(), (2, 1), "first commit lost the CAS, second won");
        assert_eq!(result["displayName"], "Fox");
        assert_eq!(result["revision"], revision + 1);
        let store = load_cutex_session_store().unwrap();
        assert_eq!(store.sessions[id].display_name_override.as_deref(), Some("Fox"));
        assert_eq!(store.sessions[id].note.as_deref(), Some("avatar saved"));
        assert_eq!(store.sessions[id].durable_revision(), revision + 1);
        assert_eq!(store.sessions[other].note.as_deref(), Some("bg"), "other write kept");

        // Same for a mutation fenced only by the dispatcher (groups).
        let (persist, counts) = commit_after_concurrent_write(
            |store| store.sessions.get_mut("cutex.cas-bystander").unwrap().note = None,
            2,
        );
        let groups = mutate_management_v2_session_using(
            id,
            "cutex/session/groups/set",
            json!({ "groups": ["blue"] }),
            persist,
        )
        .expect("groups retried");
        assert_eq!(*counts.lock().unwrap(), (3, 2));
        assert_eq!(groups["groups"], json!(["blue"]));
        assert_eq!(
            load_cutex_session_store().unwrap().sessions[id].agent_groups,
            vec!["blue".to_string()]
        );
    }

    #[test]
    fn session_mutation_keeps_the_client_fence_across_store_cas_retries() {
        let _home = IsolatedTestHome::new("cas-fence").expect("create isolated HOME");
        let (id, other) = ("cutex.cas-target", "cutex.cas-bystander");
        save_cas_fixture(id, other);
        let revision = load_cutex_session_store().unwrap().sessions[id].durable_revision();
        // Another client renames this very session: a client that named the
        // revision it saw and writes the same field gets a real conflict,
        // nothing of its own written.
        let rename = |store: &mut CutexSessionStore| {
            let record = store.sessions.get_mut("cutex.cas-target").unwrap();
            let before = record.clone();
            cutex::session::metadata::apply_session_metadata_patch(
                record,
                &json!({ "displayName": "Wolf" }),
            )
            .unwrap();
            record.bump_durable_revision().unwrap();
            cutex::session::metadata::note_session_metadata_changes(&before, record);
        };
        let (persist, _) = commit_after_concurrent_write(rename, 1);
        let conflict = mutate_management_v2_session_using(
            id,
            "cutex/session/metadata/update",
            json!({ "expectedRevision": revision, "displayName": "Fox" }),
            persist,
        )
        .expect_err("the client's fence still holds for its own field");
        assert_eq!(conflict.code, "revision_conflict");
        assert_eq!(conflict.details["expectedRevision"], revision);
        assert_eq!(conflict.details["currentRevision"], revision + 1);
        let store = load_cutex_session_store().unwrap();
        assert_eq!(store.sessions[id].display_name_override.as_deref(), Some("Wolf"));
        assert_eq!(store.sessions[id].durable_revision(), revision + 1);

        // Without a fence the update is last-write-wins on the fresh read.
        let (persist, _) = commit_after_concurrent_write(rename, 1);
        mutate_management_v2_session_using(
            id,
            "cutex/session/metadata/update",
            json!({ "displayName": "Fox" }),
            persist,
        )
        .expect("unfenced update applies on the fresh read");
        let store = load_cutex_session_store().unwrap();
        assert_eq!(store.sessions[id].display_name_override.as_deref(), Some("Fox"));
        assert_eq!(store.sessions[id].durable_revision(), revision + 3);

        // A store that never settles still ends, bounded, as before.
        let (persist, counts) = commit_after_concurrent_write(
            |store| store.sessions.get_mut("cutex.cas-bystander").unwrap().note = Some("x".into()),
            usize::MAX,
        );
        let busy = mutate_management_v2_session_using(
            id,
            "cutex/session/metadata/update",
            json!({ "note": "never" }),
            persist,
        )
        .expect_err("bounded retries");
        assert_eq!(busy.code, "event_persistence_unavailable");
        assert!(busy.retryable);
        assert!(busy.message.contains("store revision conflict"), "{}", busy.message);
        assert_eq!(
            counts.lock().unwrap().1,
            SESSION_MUTATION_STORE_CAS_ATTEMPTS as usize
        );
        assert_eq!(load_cutex_session_store().unwrap().sessions[id].note, None);
    }

    /// The owner's case (2026-10-23): a just-created Agent's startup writes
    /// (runtime binding, Agent Bus registration) move its session revision
    /// between the client's read and its avatar write.
    #[test]
    fn fenced_metadata_update_survives_internal_writes_to_other_fields() {
        let _home = IsolatedTestHome::new("cas-internal").expect("create isolated HOME");
        let (id, other) = ("cutex.cas-target", "cutex.cas-bystander");
        save_cas_fixture(id, other);
        let revision = load_cutex_session_store().unwrap().sessions[id].durable_revision();
        // Startup records: internal writes bumping the revision, one before
        // the client's read is used and one racing its commit (store CAS
        // lost as well).
        let startup = |store: &mut CutexSessionStore| {
            let record = store.sessions.get_mut("cutex.cas-target").unwrap();
            record.agent_enabled = true;
            record.agent_groups.push("startup".into());
            record.bump_durable_revision().unwrap();
        };
        {
            let mut store = load_cutex_session_store().unwrap();
            startup(&mut store);
            save_cutex_session_store(&store).unwrap();
        }
        let (persist, counts) = commit_after_concurrent_write(startup, 1);
        let result = mutate_management_v2_session_using(
            id,
            "cutex/session/metadata/update",
            json!({ "expectedRevision": revision, "avatar": { "kind": "emoji", "value": "F" } }),
            persist,
        )
        .expect("internal writes to other fields do not conflict");
        assert_eq!(*counts.lock().unwrap(), (2, 1));
        assert_eq!(result["revision"], revision + 3);
        let store = load_cutex_session_store().unwrap();
        let record = &store.sessions[id];
        assert_eq!(record.avatar.as_ref().unwrap().value, "F");
        assert!(record.agent_enabled, "the internal write is kept");
        assert_eq!(record.agent_groups, vec!["startup".to_string(); 2]);
        assert_eq!(record.metadata_changes.as_ref().unwrap().avatar, Some(revision + 3));

        // A second client still fenced at the creation revision: its avatar
        // now conflicts (that field changed after what it saw), its note
        // does not.
        let persist = cutex::session::service::persist_cutex_session_store_and_im_record;
        let conflict = mutate_management_v2_session_using(
            id,
            "cutex/session/metadata/update",
            json!({ "expectedRevision": revision, "avatar": { "kind": "emoji", "value": "W" } }),
            persist,
        )
        .expect_err("same field changed after the client's revision");
        assert_eq!(conflict.code, "revision_conflict");
        assert_eq!(conflict.details["currentRevision"], revision + 3);
        mutate_management_v2_session_using(
            id,
            "cutex/session/metadata/update",
            json!({ "expectedRevision": revision, "note": "hello" }),
            persist,
        )
        .expect("an untouched field still applies");
        let store = load_cutex_session_store().unwrap();
        assert_eq!(store.sessions[id].avatar.as_ref().unwrap().value, "F");
        assert_eq!(store.sessions[id].note.as_deref(), Some("hello"));

        // A revision from the future, or a record from an older cutex
        // without the change history, needs the exact revision.
        let future = mutate_management_v2_session_using(
            id,
            "cutex/session/metadata/update",
            json!({ "expectedRevision": revision + 99, "note": "x" }),
            persist,
        )
        .expect_err("future revision");
        assert_eq!(future.code, "revision_conflict");
        let current = {
            let mut store = load_cutex_session_store().unwrap();
            let record = store.sessions.get_mut(id).unwrap();
            record.metadata_changes = None;
            record.bump_durable_revision().unwrap();
            let current = record.durable_revision();
            save_cutex_session_store(&store).unwrap();
            current
        };
        let legacy = mutate_management_v2_session_using(
            id,
            "cutex/session/metadata/update",
            json!({ "expectedRevision": current - 1, "note": "x" }),
            persist,
        )
        .expect_err("no history: exact revision only");
        assert_eq!(legacy.code, "revision_conflict");
        mutate_management_v2_session_using(
            id,
            "cutex/session/metadata/update",
            json!({ "expectedRevision": current, "note": "x" }),
            persist,
        )
        .expect("exact revision applies and starts the history");
        let changes = load_cutex_session_store().unwrap().sessions[id]
            .metadata_changes
            .clone()
            .expect("history started");
        assert_eq!(changes.since, current + 1);
        assert_eq!(changes.note, Some(current + 1));
        assert_eq!(changes.avatar, None);
    }

    #[test]
    fn failed_same_binding_recovery_returns_typed_bounded_cutover() {
        let mut record = CutexSessionRecord::new_at(
            "cutex-1".to_string(),
            Some("018f0000-0000-7000-8000-000000000001".to_string()),
            "devbox".to_string(),
            "/tmp/project".to_string(),
            None,
            "2026-08-07T00:00:00Z".to_string(),
        )
        .expect("session record");
        record.runtime_generation = 7;

        let error = runtime_cutover_required(&record, "same_binding_reconnect_failed", Some(4242));

        assert_eq!(error.stage, "runtime");
        assert_eq!(error.code, "cutover_required");
        assert!(!error.retryable);
        assert!(!error.outcome_unknown);
        assert_eq!(error.details["runtimeGeneration"], 7);
        assert_eq!(error.details["runtimePid"], 4242);
        assert_eq!(error.details["recoveryAttempts"], 1);
        assert_eq!(error.details["requiredAction"], "cutex/runtime/offline");
    }

    #[test]
    fn windows_terminal_runtime_actions_use_force_termination() {
        assert!(runtime_stop_force_policy(
            "cutex/runtime/offline",
            false,
            true
        ));
        assert!(runtime_stop_force_policy(
            "cutex/runtime/close",
            false,
            true
        ));
        assert!(!runtime_stop_force_policy(
            "cutex/runtime/close",
            false,
            false
        ));
        assert!(runtime_stop_force_policy(
            "cutex/runtime/close",
            true,
            false
        ));
    }
}

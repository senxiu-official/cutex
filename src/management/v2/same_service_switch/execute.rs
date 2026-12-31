use std::collections::HashSet;
use std::sync::{LazyLock, Mutex};
use std::time::Duration;

use anyhow::{ensure, Context};

use super::*;
use crate::management::control_plane::HumanManagementPrincipal;
use actions::{LaunchBoundary, Receipt, Recovery, Selection, Status};

static WORKERS: LazyLock<Mutex<HashSet<(String, String)>>> =
    LazyLock::new(|| Mutex::new(HashSet::new()));
/// Workers asked to retry now instead of finishing their backoff sleep.
static NUDGED: LazyLock<Mutex<HashSet<(String, String)>>> =
    LazyLock::new(|| Mutex::new(HashSet::new()));

pub(super) fn schedule(
    context: ManagementRequestContext,
    session: &str,
    action: &str,
) -> anyhow::Result<()> {
    let mut workers = WORKERS
        .lock()
        .map_err(|_| anyhow::anyhow!("same-service worker registry unavailable"))?;
    let session_id = session.to_owned();
    let action_id = action.to_owned();
    let worker_key = (session_id.clone(), action_id.clone());
    if !workers.insert(worker_key.clone()) {
        if let Ok(mut nudged) = NUDGED.lock() {
            nudged.insert(worker_key);
        }
        return Ok(());
    }
    let started = std::thread::Builder::new().name("same-service-switch".into()).spawn(move || {
        struct Remove((String, String));
        impl Drop for Remove {
            fn drop(&mut self) {
                // Same order as schedule (WORKERS, then NUDGED). A nudge left
                // behind would skip the first backoff of a later worker.
                if let Ok(mut workers) = WORKERS.lock() {
                    workers.remove(&self.0);
                    if let Ok(mut nudged) = NUDGED.lock() { nudged.remove(&self.0); }
                }
            }
        }
        let _remove = Remove((session_id.clone(), action_id.clone()));
        let _authority = crate::management::users::authenticated_owner_request(true);
        actions::in_execution(&session_id, &action_id, || {
            // An unconfirmed recovery retries on its own. Owner offline, a
            // later owner action, a receipt read or daemon start also resume it.
            let mut delays = RECOVERY_RETRY_SECONDS.iter();
            loop {
                if let Err(error) = run(context, &session_id, &action_id) {
                    eprintln!("same-service action execution could not settle for {session_id}: {error:#}");
                }
                if !recovery_pending(&session_id, &action_id) {
                    break;
                }
                let Some(delay) = delays.next() else { break };
                backoff(&session_id, &action_id, Duration::from_secs(*delay));
            }
        });
    });
    if let Err(error) = started {
        workers.remove(&worker_key);
        return Err(error.into());
    }
    Ok(())
}

pub(crate) fn resume_pending(context: ManagementRequestContext) -> anyhow::Result<()> {
    for (session, action) in actions::active_sessions()? {
        schedule(context, &session, &action)?;
    }
    Ok(())
}

/// Backoff between automatic retries of an unconfirmed source recovery.
const RECOVERY_RETRY_SECONDS: [u64; 8] = [5, 15, 30, 60, 120, 300, 600, 900];
const RECOVERY_DETAIL_LIMIT: usize = 1000;

/// Sleep until the delay passes or a receipt read asks for a retry now.
fn backoff(session: &str, action: &str, delay: Duration) {
    let key = (session.to_owned(), action.to_owned());
    let until = std::time::Instant::now() + delay;
    while std::time::Instant::now() < until {
        if NUDGED.lock().is_ok_and(|mut nudged| nudged.remove(&key)) {
            return;
        }
        std::thread::sleep(Duration::from_millis(500).min(until.saturating_duration_since(std::time::Instant::now())));
    }
}

fn recovery_pending(session: &str, action: &str) -> bool {
    actions::active(session).ok().flatten().as_deref() == Some(action)
        && actions::read_receipt(session, action)
            .ok()
            .flatten()
            .is_some_and(|receipt| receipt.recovery_unconfirmed())
}

#[cfg(test)]
pub(crate) fn settle_test_action(context: ManagementRequestContext, session: &str, action: &str) -> anyhow::Result<()> {
    actions::in_execution(session, action, || run(context, session, action))
}

#[cfg(test)]
pub(crate) fn settle_test_offline_recovery(context: ManagementRequestContext, session: &str) -> anyhow::Result<bool> {
    settle_offline_recovery_with(context, session)
}

/// Finish an unconfirmed recovery for a session that is now offline, after an
/// owner offline or before any later owner action. It lands on the source
/// account without starting a runtime. Returns whether the claim is released.
pub fn settle_offline_recovery(session: &str) -> anyhow::Result<bool> {
    let context = super::super::super::server::shared_request_context()
        .context("the management server context is unavailable")?;
    settle_offline_recovery_with(context, session)
}

fn settle_offline_recovery_with(
    context: ManagementRequestContext,
    session: &str,
) -> anyhow::Result<bool> {
    let Some(action) = actions::same_service_switch_recovery_pending(session)? else {
        return Ok(actions::active(session)?.is_none());
    };
    // The recovery worker's own stop runs inside its execution and settles
    // its receipt itself; settling here as well would race its update.
    if !actions::same_service_switch_blocks_mutation(session)? {
        return Ok(false);
    }
    ensure!(
        is_offline(&session_record(session)?),
        "the runtime is still online; take it offline to finish account recovery"
    );
    actions::in_execution(session, &action, || run(context, session, &action))?;
    Ok(actions::active(session)?.is_none())
}

fn run(context: ManagementRequestContext, session: &str, action: &str) -> anyhow::Result<()> {
    let mut receipt =
        actions::read_receipt(session, action)?.context("same-service receipt not found")?;
    if receipt.status == Status::Failed {
        if let Some(failure) = receipt
            .failure
            .as_ref()
            .filter(|failure| failure.recovery == Recovery::Unconfirmed)
        {
            let cause = refusal(failure.cause.as_deref().unwrap_or(&failure.code));
            return settle_recovery(context, session, &receipt, cause, true);
        }
        return Ok(());
    }
    if receipt.status == Status::Switched {
        return Ok(());
    }
    if receipt.launch.is_none() {
        match wait_and_stage(context, session, &receipt) {
            Ok(staged) => receipt = staged,
            Err(reason) => return settle_recovery(context, session, &receipt, reason, false),
        }
    }
    let outcome = switch_prepared(context, session, &receipt);
    match outcome {
        Ok(()) => {
            let mut switched = receipt.clone();
            switched.status = Status::Switched;
            switched.effective_profile_id = Some(receipt.preview.target_profile_id.clone());
            actions::update(session, &receipt, switched.clone())?;
            emit_receipt(session, &switched);
            let _ = (context.flush_user_input_queue)(session, 1, false);
            Ok(())
        }
        Err(reason) => settle_recovery(context, session, &receipt, reason, false),
    }
}

fn wait_and_stage(
    context: ManagementRequestContext,
    session: &str,
    receipt: &Receipt,
) -> Result<Receipt, Refusal> {
    let preview = &receipt.preview;
    let deadline = preview.expires_at + chrono::Duration::hours(6);
    let lane = super::super::server::cutex_request_lock(session).map_err(|_| BUSY)?;
    loop {
        let operation = lane
            .lock_with_timeout(Duration::from_secs(2))
            .map_err(|_| BUSY)?;
        let record = session_record(session).map_err(|_| STALE)?;
        if record.durable_revision() != preview.session_revision
            || record.runtime_generation != preview.runtime_generation
            || is_offline(&record) == preview.was_online
        {
            return Err(STALE);
        }
        let runtime = (context.load_runtime_status)(session).map_err(|_| UNSUPPORTED)?;
        if let Some(active) = runtime
            .as_ref()
            .filter(|runtime| runtime.connected)
            .and_then(|runtime| runtime.active_turn_id.as_ref())
        {
            if Some(active) != preview.boundary.waiting_for_turn_id.as_ref() {
                return Err(STALE);
            }
            if chrono::Utc::now() >= deadline {
                return Err(BUSY);
            }
            drop(operation);
            std::thread::sleep(Duration::from_secs(1));
            continue;
        }

        let (source, target) = profiles(preview)?;
        if source_account(&record)
            .map_err(|_| UNVERIFIED)?
            .is_none_or(|account| account.id != source.id)
        {
            return Err(UNVERIFIED);
        }
        if let Some(reason) = eligibility(
            &record,
            &source,
            &target,
            runtime.as_ref(),
            offline_native_supported(&record),
            &project_scope(session).map_err(|_| UNAVAILABLE)?,
        ) {
            return Err(reason);
        }
        verify_groups(preview)?;
        let origin = current_configuration(&record).map_err(|_| UNVERIFIED)?;
        if route_identity(&origin).map_err(|_| UNVERIFIED)? != preview.source_route {
            return Err(STALE);
        }
        let target_config = target_configuration(&record, &target).map_err(|_| UNAVAILABLE)?;
        if route_identity(&target_config).map_err(|_| UNAVAILABLE)? != preview.target_route {
            return Err(STALE);
        }
        if !input_settled(session, record.runtime_generation).map_err(|_| BUSY)? {
            return Err(BUSY);
        }
        let boundary = native_boundary(context, &record).ok_or(CONTEXT_UNAVAILABLE)?;
        let expected_turn = preview
            .boundary
            .waiting_for_turn_id
            .as_ref()
            .or(preview.boundary.through_turn_id.as_ref());
        if boundary.through_turn_id.as_ref() != expected_turn
            || preview
                .source_rollout_items
                .is_some_and(|count| count != boundary.source_rollout_items)
        {
            return Err(STALE);
        }
        let pin = record.explicit_launch.as_ref().ok_or(UNSUPPORTED)?;
        let bundle =
            crate::launch::stock::StockBundle::load_running(pin).map_err(|_| UNSUPPORTED)?;
        let mut staged = receipt.clone();
        staged.status = Status::Running;
        staged.through_turn_id.clone_from(&boundary.through_turn_id);
        let mut source_selection = Selection::read(&record);
        if source_selection.provider_family.is_none() && record.app_server_runtime.is_some() {
            source_selection.provider_family = Some(origin.conversation_family());
        }
        staged.rollback = Some(source_selection);
        staged.launch = Some(LaunchBoundary {
            boundary_id: Uuid::new_v4(),
            profile_id: target.id.clone(),
            selection: Selection::read(&target_record(&record, &target).map_err(|_| UNAVAILABLE)?),
            provider_family: target_config.conversation_family(),
            native_thread_id: boundary.thread_id,
            native_binary_sha256: bundle.executable.sha256,
            target_provider: target_config.model_provider,
            target_model: target_config.model,
            through_turn_id: boundary.through_turn_id,
            source_rollout_items: boundary.source_rollout_items,
            max_bytes: CONTEXT_BUDGET,
            target_route: preview.target_route.clone(),
            group_revision: preview.group_revision,
            source_profile_id: preview.source_profile_id.clone(),
        });
        actions::update(session, receipt, staged.clone()).map_err(|_| FAILED)?;
        return Ok(staged);
    }
}

const FAILED: Refusal = (
    "profile_switch_failed",
    "The runtime could not complete the confirmed switch",
);

fn switch_prepared(
    context: ManagementRequestContext,
    session: &str,
    receipt: &Receipt,
) -> Result<(), Refusal> {
    let preview = &receipt.preview;
    let launch = receipt.launch.as_ref().ok_or(FAILED)?;
    let previous = receipt.rollback.as_ref().ok_or(FAILED)?;
    let (_, target) = profiles(preview)?;
    verify_groups(preview)?;
    if !project_scope(session)
        .map_err(|_| UNAVAILABLE)?
        .allows_id(&target.id)
    {
        return Err(UNAVAILABLE);
    }

    let current = session_record(session).map_err(|_| FAILED)?;
    let target_config = target_configuration(&current, &target).map_err(|_| UNAVAILABLE)?;
    if route_identity(&target_config).map_err(|_| UNAVAILABLE)? != preview.target_route {
        return Err(STALE);
    }
    if target_confirmed(context, &current, launch).map_err(|_| FAILED)? {
        return if Selection::read(&current) == launch.selection { Ok(()) } else { Err(STALE) };
    }

    if source_selection_matches(&current, previous) {
        if current.durable_revision() != preview.session_revision {
            return Err(STALE);
        }
        if !is_offline(&current) {
            if current.runtime_generation != preview.runtime_generation {
                return Err(STALE);
            }
            stop(context, &current).map_err(|_| FAILED)?;
        }
        let lane = super::super::server::cutex_request_lock(session).map_err(|_| BUSY)?;
        let _operation = lane
            .lock_with_timeout(Duration::from_secs(2))
            .map_err(|_| BUSY)?;
        let stopped = session_record(session).map_err(|_| FAILED)?;
        if !is_offline(&stopped)
            || Selection::read(&stopped) != *previous
            || stopped.durable_revision() != preview.session_revision
            || stopped.app_server_thread_id() != Some(preview.native_thread_id.as_str())
            || (preview.was_online
                && !confirmed_source_stop(&stopped, preview).map_err(|_| FAILED)?)
        {
            return Err(STALE);
        }
        // Reuse the prepared binding, including its original bind time. A
        // newly computed variant binding would invent a new bind time here.
        let mut next = stopped.clone();
        launch.selection.apply(&mut next);
        let chosen = current_configuration(&next).map_err(|_| UNAVAILABLE)?;
        if chosen.profile_id != launch.profile_id
            || route_identity(&chosen).map_err(|_| UNAVAILABLE)? != preview.target_route
        {
            return Err(STALE);
        }
        replace(&stopped, next).map_err(|_| FAILED)?;
    }

    let selected = session_record(session).map_err(|_| FAILED)?;
    if Selection::read(&selected) != launch.selection {
        return Err(STALE);
    }
    let chosen = current_configuration(&selected).map_err(|_| UNAVAILABLE)?;
    if chosen.profile_id != launch.profile_id
        || route_identity(&chosen).map_err(|_| UNAVAILABLE)? != preview.target_route
    {
        return Err(STALE);
    }
    if !preview.was_online {
        return if is_offline(&selected) {
            Ok(())
        } else {
            Err(STALE)
        };
    }
    if is_offline(&selected) {
        let _ = profiles(preview)?;
        verify_groups(preview)?;
        if !project_scope(session)
            .map_err(|_| UNAVAILABLE)?
            .allows_id(&launch.profile_id)
        {
            return Err(UNAVAILABLE);
        }
        start(context, &selected).map_err(|_| FAILED)?;
    }
    let live = session_record(session).map_err(|_| FAILED)?;
    if !target_confirmed(context, &live, launch).map_err(|_| FAILED)? {
        return Err(FAILED);
    }
    Ok(())
}

fn settle_recovery(
    context: ManagementRequestContext,
    session: &str,
    receipt: &Receipt,
    reason: Refusal,
    retry: bool,
) -> anyhow::Result<()> {
    let (recovery, detail) = if receipt.launch.is_none() {
        (Recovery::SourceRetained, None)
    } else {
        match restore_source(context, session, receipt, retry) {
            Ok(recovery) => (recovery, None),
            Err(error) => {
                let detail = bounded(&format!("{error:#}"));
                eprintln!("same-service source recovery pending for {session}: {detail}");
                (Recovery::Unconfirmed, Some(detail))
            }
        }
    };
    let mut failed = receipt.clone();
    failed.status = Status::Failed;
    failed.effective_profile_id =
        (recovery != Recovery::Unconfirmed).then(|| receipt.preview.source_profile_id.clone());
    failed.failure = Some(match detail {
        Some(detail) => actions::Failure {
            code: "profile_switch_recovery_unconfirmed".to_owned(),
            message: bounded(&format!("Source recovery has not been confirmed: {detail}")),
            recovery,
            cause: Some(reason.0.to_owned()),
            detail: Some(detail),
        },
        None => actions::Failure {
            code: reason.0.to_owned(),
            message: reason.1.to_owned(),
            recovery,
            cause: None,
            detail: None,
        },
    });
    // A retry that failed the same way again keeps one receipt and one event.
    let repeated = retry && receipt.failure == failed.failure;
    if !repeated {
        if let Err(error) = actions::update(session, receipt, failed.clone()) {
            // An owner stop settles on its own thread while a worker retry is
            // in flight; whichever lands second finds the claim released.
            if retry && actions::active(session)?.as_deref() != Some(receipt.action_id.as_str()) {
                return Ok(());
            }
            return Err(error);
        }
        emit_receipt(session, &failed);
    }
    if recovery != Recovery::Unconfirmed {
        let _ = (context.flush_user_input_queue)(session, 1, false);
    }
    Ok(())
}

fn bounded(text: &str) -> String {
    match text.char_indices().nth(RECOVERY_DETAIL_LIMIT) {
        Some((end, _)) => format!("{}…", &text[..end]),
        None => text.to_owned(),
    }
}

/// Bring the session back to its source account. A first attempt (the switch
/// still holds exclusive control) restores the runtime state from before the
/// switch. A retry of an unconfirmed recovery only ever stops: it lands offline
/// on the source account, because the owner may stop the agent at any time
/// during a retry and stopped is the safe state. The owner starts it again
/// through the ordinary path, which revalidates the source account.
fn restore_source(
    context: ManagementRequestContext,
    session: &str,
    receipt: &Receipt,
    retry: bool,
) -> anyhow::Result<Recovery> {
    let launch = receipt
        .launch
        .as_ref()
        .context("missing same-service stage")?;
    let previous = receipt
        .rollback
        .as_ref()
        .context("missing same-service rollback selection")?;
    let current = session_record(session)?;
    let binding = current.app_server_runtime.as_ref();
    if binding.and_then(|binding| binding.launched_profile_id.as_deref())
        == Some(receipt.preview.source_profile_id.as_str())
        && source_selection_matches(&current, previous)
        && runtime_matches(context, &current, &receipt.preview.native_thread_id)?.is_some()
    {
        return Ok(
            if current.runtime_generation == receipt.preview.runtime_generation {
                Recovery::SourceRetained
            } else {
                Recovery::SourceRestored
            },
        );
    }
    let restart = receipt.preview.was_online && !retry;
    if !is_offline(&current) {
        ensure!(
            binding.and_then(|binding| binding.launched_profile_id.as_deref())
                == Some(launch.profile_id.as_str())
                && current.app_server_thread_id() == Some(launch.native_thread_id.as_str()),
            "cannot prove the running occurrence is the switch target"
        );
        stop(context, &current).context("could not stop the target runtime")?;
    }
    let lane = super::super::server::cutex_request_lock(session)?;
    let operation = lane.lock_with_timeout(Duration::from_secs(2))?;
    let stopped = session_record(session)?;
    ensure!(
        is_offline(&stopped)
            && stopped.app_server_thread_id() == Some(launch.native_thread_id.as_str())
            && (Selection::read(&stopped) == *previous
                || Selection::read(&stopped) == launch.selection),
        "cannot prove the stopped session still belongs to the same-service action"
    );
    let pin = stopped
        .explicit_launch
        .as_ref()
        .context("same-service launch pin disappeared")?;
    let mut next = stopped.clone();
    previous.apply(&mut next);
    // A first attempt must restore exactly the reviewed source route. A retry
    // starts nothing, so it lands on the source account as it is now: a later
    // owner edit, or an account that no longer launches, cannot wedge it. The
    // next start reports such an account through the ordinary path.
    let source_id = match current_configuration(&next) {
        Ok(source) => {
            ensure!(
                retry || route_identity(&source)? == receipt.preview.source_route,
                "source launch route changed while the switch was in progress"
            );
            source.profile_id
        }
        Err(error) if retry => previous
            .binding
            .as_ref()
            .map(|binding| binding.profile_id.clone())
            .ok_or_else(|| error.context("could not read the source account launch"))?,
        Err(error) => return Err(error.context("could not read the source account launch")),
    };
    ensure!(
        source_id == receipt.preview.source_profile_id,
        "the source account changed while the switch was in progress"
    );
    actions::discard_failed_native_boundary(pin, launch)
        .context("could not discard the target context boundary")?;
    if Selection::read(&stopped) != *previous {
        replace(&stopped, next)?;
    }
    drop(operation);
    if !restart {
        return Ok(if retry || Selection::read(&stopped) != *previous {
            Recovery::SourceRestored
        } else {
            Recovery::SourceRetained
        });
    }
    start(context, &session_record(session)?).context("could not start the source runtime")?;
    let restored = session_record(session)?;
    ensure!(
        runtime_matches(context, &restored, &receipt.preview.native_thread_id)?.is_some()
            && restored
                .app_server_runtime
                .as_ref()
                .and_then(|binding| binding.launched_profile_id.as_deref())
                == Some(receipt.preview.source_profile_id.as_str()),
        "source runtime has not confirmed recovery"
    );
    Ok(Recovery::SourceRestored)
}

fn source_selection_matches(record: &CutexSessionRecord, expected: &Selection) -> bool {
    let mut actual = Selection::read(record);
    // A legacy row may save its verified family only when the stock runtime stops.
    if actual.provider_family.is_none() && record.app_server_runtime.is_some() {
        actual.provider_family.clone_from(&expected.provider_family);
    }
    actual == *expected
}

fn confirmed_source_stop(
    record: &CutexSessionRecord,
    preview: &actions::Preview,
) -> anyhow::Result<bool> {
    let evidence = store::stock_temp_stop_at(
        &store::cutex_sessions_path()?,
        &record.cutex_session_id,
    )?;
    Ok(evidence.is_some_and(|(saved, proof)| {
        saved == *record
            && proof.is_some_and(|proof| {
                proof.generation == preview.runtime_generation
                    && proof.native_id.as_deref() == Some(preview.native_thread_id.as_str())
                    && proof.binding.as_ref().and_then(|binding| binding.launched_profile_id.as_deref())
                        == Some(preview.source_profile_id.as_str())
            })
    }))
}

fn runtime_matches(
    context: ManagementRequestContext,
    record: &CutexSessionRecord,
    thread: &str,
) -> anyhow::Result<Option<AppServerManagedRuntimeStatus>> {
    Ok(
        (context.load_runtime_status)(&record.cutex_session_id)?.filter(|status| {
            status.connected
                && status.same_service_context_v1
                && status.runtime_generation == record.runtime_generation
                && status.thread_id == thread
        }),
    )
}

fn target_confirmed(
    context: ManagementRequestContext,
    record: &CutexSessionRecord,
    launch: &LaunchBoundary,
) -> anyhow::Result<bool> {
    if record
        .app_server_runtime
        .as_ref()
        .and_then(|binding| binding.launched_profile_id.as_deref())
        != Some(launch.profile_id.as_str())
    {
        return Ok(false);
    }
    let Some(status) = runtime_matches(context, record, &launch.native_thread_id)? else {
        return Ok(false);
    };
    Ok(status.thread_settings.as_ref().is_some_and(|settings| {
        settings["model"] == launch.target_model
            && settings["modelProvider"] == launch.target_provider
    }))
}

fn session_record(id: &str) -> anyhow::Result<CutexSessionRecord> {
    let record = store::shared_session_row(id)?
        .filter(|record| record.cutex_session_id == id)
        .context("session disappeared")?;
    ensure!(
        crate::runtime::lifecycle::cutex_session_host_is_local(
            &record.host_id,
            &crate::platform::host::current_host_name()
        ) && !record.is_retired(),
        "session is no longer available on this host"
    );
    Ok((*record).clone())
}

fn replace(before: &CutexSessionRecord, mut after: CutexSessionRecord) -> anyhow::Result<()> {
    after.bump_durable_revision()?;
    store::compare_and_swap_session_row(
        &store::cutex_sessions_path()?,
        &before.cutex_session_id,
        Some(before),
        Some(after),
    )?;
    Ok(())
}

fn stop(context: ManagementRequestContext, record: &CutexSessionRecord) -> anyhow::Result<()> {
    let result = (context.mutate_session)(&record.cutex_session_id, "cutex/runtime/offline", json!({
        "expectedRuntimeGeneration": record.runtime_generation, "requireIdle": true, "force": false,
        "reason": "same-service profile switch",
    })).map_err(|error| anyhow::anyhow!("runtime offline: {}", error.code))?;
    ensure!(
        result["status"] == "offline" && is_offline(&session_record(&record.cutex_session_id)?),
        "runtime stop has not completed"
    );
    Ok(())
}

fn start(context: ManagementRequestContext, record: &CutexSessionRecord) -> anyhow::Result<()> {
    let owner = HumanManagementPrincipal::authenticated();
    let result = (context.online_session)(
        Some(&owner),
        &record.cutex_session_id,
        json!({
            "expectedRuntimeGeneration": record.runtime_generation, "openVisibleTerminal": false,
            "reason": "same-service profile switch",
        }),
    )
    .map_err(|error| anyhow::anyhow!("runtime online: {}", error.code))?;
    ensure!(
        result["status"] == "online",
        "runtime startup has not completed"
    );
    Ok(())
}

fn profiles(preview: &actions::Preview) -> Result<(StoredAccount, StoredAccount), Refusal> {
    let source = accounts::account_by_id(&preview.source_profile_id)
        .map_err(|_| UNVERIFIED)?
        .ok_or(UNVERIFIED)?;
    let target = accounts::account_by_id(&preview.target_profile_id)
        .map_err(|_| UNAVAILABLE)?
        .ok_or(UNAVAILABLE)?;
    if source.cli_kind != CliKind::Codex
        || target.cli_kind != CliKind::Codex
        || !settings_api::allow_session_switch(&source)
        || !settings_api::allow_session_switch(&target)
    {
        return Err(STALE);
    }
    Ok((source, target))
}

fn verify_groups(preview: &actions::Preview) -> Result<(), Refusal> {
    let groups = switch_groups::read().map_err(|_| STALE)?;
    if groups.revision != preview.group_revision
        || !groups.groups.iter().any(|group| {
            group.profile_ids.contains(&preview.source_profile_id)
                && group.profile_ids.contains(&preview.target_profile_id)
        })
    {
        return Err(STALE);
    }
    Ok(())
}

fn input_settled(session: &str, generation: u64) -> anyhow::Result<bool> {
    let pending_approvals = super::super::server_requests::snapshot(session, generation)?;
    let admission = super::super::user_input::user_input_repository()?.admission(session)?;
    Ok(pending_approvals.is_empty()
        && !admission
            .next_step
            .iter()
            .any(|item| item.wait_reason.as_deref() == Some("nativeReceipt")))
}

fn refusal(code: &str) -> Refusal {
    match code {
        "profile_switch_preview_stale" => STALE,
        "profile_switch_busy" => BUSY,
        "profile_switch_source_unverified" => UNVERIFIED,
        "profile_switch_runtime_unsupported" => UNSUPPORTED,
        "profile_switch_target_unavailable" => UNAVAILABLE,
        "profile_switch_context_unavailable" => CONTEXT_UNAVAILABLE,
        _ => FAILED,
    }
}

fn emit_receipt(session: &str, receipt: &Receipt) {
    let emit = || -> anyhow::Result<()> {
        let repository = super::super::repository::management_v2_repository()?;
        let correlation = super::super::model::EventCorrelation {
            thread_id: Some(receipt.preview.native_thread_id.clone()),
            management_request_id: Some(receipt.action_id.clone()),
            ..Default::default()
        };
        let from = receipt.rollback.as_ref().and_then(|selection| selection.profile.as_deref())
            .unwrap_or(&receipt.preview.source_profile_id);
        let to = receipt.launch.as_ref().and_then(|launch| launch.selection.profile.as_deref())
            .unwrap_or(&receipt.preview.target_profile_id);
        let at = chrono::Utc::now().to_rfc3339();
        let (method, params) = if receipt.status == Status::Switched {
            let record = session_record(session)?;
            super::super::server::append_cutex_event(
                repository,
                session,
                correlation.clone(),
                "cutex/session/profileUpdated",
                json!({
                    "sessionRevision": record.durable_revision(), "configuredProfile": record.profile,
                    "updatedAt": at,
                }),
            )?;
            ("cutex/session/profileSwitched", json!({
                "from": from, "to": to, "sessionRevision": record.durable_revision(),
                "runtimeRestarted": receipt.preview.was_online, "threadId": receipt.preview.native_thread_id,
                "model": receipt.preview.target_model, "reasoningEffort": record.reasoning_defaults,
                "switchedAt": at,
            }))
        } else {
            let failure = receipt.failure.as_ref().context("expected failed switch receipt")?;
            ("cutex/session/profileSwitchFailed", json!({
                "from": from, "to": to,
                "error": { "code": failure.code, "message": failure.message },
                "failedAt": at,
            }))
        };
        super::super::server::append_cutex_event(
            repository,
            session,
            correlation,
            method,
            params,
        )?;
        Ok(())
    };
    if let Err(error) = emit() {
        eprintln!("same-service receipt event unavailable for {session}: {error:#}");
    }
}

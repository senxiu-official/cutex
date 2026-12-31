//! Journal-first worker. Holding the session lane also serializes the final
//! idle observation with input admission and runtime mutations.
use super::*;
use crate::management::v2::session_coordination::{
    session_lane, OperationLane, OperationReservation, ReservationError,
};

pub(super) const WAIT_LIMIT: chrono::TimeDelta = chrono::TimeDelta::minutes(15);
const ROLLBACK_ATTEMPTS: u8 = 6;
#[derive(Debug)]
enum CopyInterrupted {
    Cancelled,
    Deadline,
    SnapshotDeadline,
}
impl CopyInterrupted {
    fn code(&self) -> &'static str {
        match self {
            Self::Cancelled => "workspace_migration_cancelled",
            Self::Deadline => "workspace_copy_timeout",
            Self::SnapshotDeadline => "workspace_snapshot_timeout",
        }
    }
}
impl std::fmt::Display for CopyInterrupted {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.write_str(self.code())
    }
}
impl std::error::Error for CopyInterrupted {}

pub(super) fn spawn(home: PathBuf) -> anyhow::Result<()> {
    let mut worker = WORKER
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if *worker || RUNTIME.get().is_none() {
        return Ok(());
    }
    std::thread::Builder::new()
        .name("workspace-migrations".into())
        .spawn(move || loop {
            let pending = drain(&home, RUNTIME.get().expect("installed workspace runtime"))
                .unwrap_or_else(|error| {
                    eprintln!("workspace migration worker: {error:#}");
                    true
                });
            if !pending {
                let mut worker = WORKER
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                // Recheck after taking the spawn lock. POST publishes its job before
                // trying to wake us, so a racing POST cannot lose its wake.
                if !jobs(&home).is_ok_and(|jobs| {
                    jobs.iter()
                        .any(|job| job.items.iter().any(|item| !item.stage.terminal()))
                }) {
                    *worker = false;
                    return;
                }
            }
            std::thread::sleep(Duration::from_secs(2));
        })?;
    *worker = true;
    Ok(())
}

fn jobs(home: &Path) -> anyhow::Result<Vec<Job>> {
    let entries = match std::fs::read_dir(home.join(JOBS)) {
        Ok(entries) => entries.collect::<Result<Vec<_>, _>>()?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    };
    let mut jobs = Vec::new();
    for entry in entries {
        let path = entry.path();
        if !entry.file_type()?.is_file() || path.extension().is_none_or(|ext| ext != "json") {
            continue;
        }
        let Some(id) = path
            .file_stem()
            .and_then(|name| name.to_str())
            .and_then(|name| Uuid::parse_str(name).ok())
        else {
            continue;
        };
        match records::read::<Job>(&path) {
            Ok(Some(job)) if job.input.request_id == id => jobs.push(job),
            Ok(Some(_)) => eprintln!("workspace migration receipt {id} does not match its file"),
            Ok(None) => {}
            Err(error) => eprintln!("workspace migration receipt {}: {error:#}", path.display()),
        }
    }
    jobs.sort_unstable_by_key(|job| (job.queued_at, job.input.request_id));
    Ok(jobs)
}

pub(super) fn has_pending_job(home: &Path) -> anyhow::Result<bool> {
    Ok(jobs(home)?.iter().any(|job| job.items.iter().any(|item| !item.stage.terminal())))
}

pub(super) fn drain(home: &Path, runtime: &Runtime) -> anyhow::Result<bool> {
    let (jobs, mut active, mut waiting, released) = {
        let _lock = records::lock_wait(&home.join(JOBS).join("jobs.lock"))?;
        let jobs = jobs(home)?;
        let items = || jobs.iter().flat_map(|job| job.items.iter().enumerate()
            .map(move |(index, item)| ((job.input.request_id, index), item)));
        let active = items().find(|(_, item)| item.stage != Stage::WaitingForIdle && !item.stage.terminal());
        let waiting = active.is_none().then(|| items().find(|(_, item)| item.stage == Stage::WaitingForIdle)).flatten();
        let preferred = waiting.or(active.filter(|(_, item)| {
            item.stage == Stage::Stopping && item.stop_started == Some(false)
        }));
        let released = replace_queue_preference(preferred.map(|(_, item)| item));
        let active_key = active.map(|(key, _)| key);
        let waiting_key = waiting.map(|(key, _)| key);
        (jobs, active_key, waiting_key, released)
    };
    let mut pending = clear_orphaned_holds(&jobs, runtime)?;
    if let Some(id) = released {
        (runtime.release)(&id);
    }
    for mut job in jobs {
        for index in 0..job.items.len() {
            if job.items[index].stage.terminal() {
                continue;
            }
            let key = (job.input.request_id, index);
            let id = job.items[index].session_id.clone();
            if job.items[index].stage == Stage::WaitingForIdle {
                let cancelled = records::read::<bool>(&cancel_path(home, job.input.request_id))?
                    .unwrap_or(false);
                if cancelled || idle_expired(&job.items[index]) {
                    let reason = if cancelled {
                        "workspace_migration_cancelled"
                    } else {
                        "workspace_idle_timeout"
                    };
                    note(home, &mut job, index, Stage::Failed, Some(reason))?;
                    if waiting == Some(key) {
                        let _ = replace_queue_preference(None);
                        waiting = None;
                    }
                    (runtime.release)(&id);
                    continue;
                }
            }
            if active.is_some_and(|active| active != key) {
                pending = true;
                continue;
            }
            if active.is_none() && waiting.is_none() {
                waiting = Some(key);
                let _ = replace_queue_preference(Some(&job.items[index]));
            }
            if waiting == Some(key) && job.items[index].idle_since.is_none() {
                job.items[index].idle_since = Some(chrono::Utc::now());
                save(home, &job)?;
                let _ = replace_queue_preference(Some(&job.items[index]));
            }
            let lane = session_lane(&id)?;
            let reservation = match lane.try_lock() {
                Ok(lane) => lane,
                Err(ReservationError::WouldBlock) => {
                    pending = true;
                    continue;
                }
                Err(error) => return Err(error.into()),
            };
            let result = with_runtime_effect(&id, || {
                step(home, runtime, &mut job, index, &lane, reservation)
            });
            if let Err(error) = &result {
                eprintln!(
                    "workspace migration {} session {id}: {error:#}",
                    job.input.request_id
                );
            }
            if result.is_ok() && job.items[index].stage.terminal() {
                if active == Some(key) || waiting == Some(key) {
                    let _ = replace_queue_preference(None);
                    active = None;
                    waiting = None;
                }
                (runtime.release)(&id);
            } else if job.items[index].stage != Stage::WaitingForIdle {
                active = Some(key);
                waiting = None;
                if let Some(previous) = replace_queue_preference(
                    (job.items[index].stage == Stage::Stopping && job.items[index].stop_started == Some(false))
                        .then_some(&job.items[index]),
                ) {
                    (runtime.release)(&previous);
                }
            } else if active == Some(key) {
                active = None;
                waiting = Some(key);
            }
            pending |= result.is_err() || !job.items[index].stage.terminal();
        }
    }
    Ok(pending)
}

fn clear_orphaned_holds(jobs: &[Job], runtime: &Runtime) -> anyhow::Result<bool> {
    let active: HashSet<_> = jobs
        .iter()
        .flat_map(|job| {
            job.items.iter().filter_map(|item| {
                (!item.stage.terminal()).then_some((item.session_id.as_str(), job.input.request_id))
            })
        })
        .collect();
    let orphaned = store::with_cutex_session_store(|sessions| {
        sessions
            .sessions
            .values()
            .filter_map(|row| {
                let job = row.workspace_migration_id?;
                let id = row.cutex_session_id.as_str();
                (!active.contains(&(id, job))).then(|| (id.to_owned(), job))
            })
            .collect::<Vec<_>>()
    })?;
    let mut pending = false;
    for (id, job) in orphaned {
        let lane = session_lane(&id)?;
        let _reservation = match lane.try_lock() {
            Ok(reservation) => reservation,
            Err(ReservationError::WouldBlock) => {
                pending = true;
                continue;
            }
            Err(error) => return Err(error.into()),
        };
        clear_hold(&id, job)?;
        drop(_reservation);
        (runtime.release)(&id);
    }
    Ok(pending)
}

fn mutate<T>(
    id: &str,
    operation: impl FnOnce(&mut store::SessionRows<'_>) -> anyhow::Result<T>,
) -> anyhow::Result<T> {
    store::with_locked_session_rows(&store::cutex_sessions_path()?, operation)
        .with_context(|| format!("persist workspace migration for {id}"))
}

fn current(id: &str) -> anyhow::Result<CutexSessionRecord> {
    store::shared_session_row(id)?
        .map(|row| (*row).clone())
        .context("session disappeared")
}

fn note(
    home: &Path,
    job: &mut Job,
    index: usize,
    stage: Stage,
    reason: Option<&str>,
) -> anyhow::Result<()> {
    if job.items[index].stage != stage {
        job.items[index].entered_at = Some(chrono::Utc::now());
    }
    job.items[index].stage = stage;
    job.items[index].reason_code = reason.map(str::to_owned);
    save(home, job)
}

fn elapsed(job: &Job, index: usize, limit: chrono::TimeDelta) -> bool {
    let entered = job.items[index].entered_at.unwrap_or(job.queued_at);
    chrono::Utc::now().signed_duration_since(entered) >= limit
}

fn idle_expired(item: &Item) -> bool {
    item.idle_since.is_some_and(|since| chrono::Utc::now() - since >= WAIT_LIMIT)
}

fn wait_reason(home: &Path, job: &mut Job, index: usize, code: &str) -> anyhow::Result<()> {
    if job.items[index].reason_code.as_deref() != Some(code) {
        job.items[index].reason_code = Some(code.to_owned());
        save(home, job)?;
    }
    Ok(())
}

fn set_hold(plan: &Plan, job: Uuid) -> anyhow::Result<bool> {
    use crate::asks::pause_admission::{try_with_authority, Admission};
    // The lane serializes input. The try-only authority fence also excludes
    // lease admission and archive actions that do not take a session lane.
    match try_with_authority(|authority| {
        if crate::asks::store::AskStore::open_default()?.try_has_session_lease(&plan.session_id)?
            != Some(false)
        {
            return Ok(false);
        }
        mutate(&plan.session_id, |rows| {
            let row = rows
                .session_mut(&plan.session_id)
                .context("session disappeared")?;
            if row.workspace_migration_id == Some(job) {
                return Ok(true);
            }
            crate::agent_management::ensure_agent_not_permanently_retired_in(authority, row)?;
            ensure!(
                row.workspace_migration_id.is_none()
                    && plan.matches(row)
                    && row.durable_revision() == plan.revision
                    && Binding::of(row) == plan.old,
                "workspace plan changed before the admission hold"
            );
            row.workspace_migration_id = Some(job);
            rows.commit()?;
            Ok(true)
        })
    })? {
        Admission::Ready(held) => {
            if held {
                crate::management::v2::voice::end_for_policy(&plan.session_id, "migrating");
            }
            Ok(held)
        }
        Admission::Deferred => Ok(false),
    }
}

fn set_binding(plan: &Plan, job: Uuid, before: &Binding, after: &Binding) -> anyhow::Result<()> {
    mutate(&plan.session_id, |rows| {
        ensure!(
            exclusive(rows.committed(), &plan.session_id, &plan.source),
            "workspace is now shared"
        );
        let row = rows
            .session_mut(&plan.session_id)
            .context("session disappeared")?;
        ensure!(
            row.workspace_migration_id == Some(job) && plan.matches(row),
            "workspace migration no longer owns the session"
        );
        ensure!(
            !crate::session::archive::record_has_runtime_claim(row),
            "runtime still holds the session"
        );
        let actual = Binding::of(row);
        if actual == *after {
            return Ok(());
        }
        ensure!(
            actual == *before,
            "workspace binding was edited concurrently"
        );
        after.apply(row)?;
        rows.commit()?;
        Ok(())
    })
}

fn clear_hold(id: &str, job_id: Uuid) -> anyhow::Result<()> {
    mutate(id, |rows| {
        if let Some(row) = rows
            .session_mut(id)
            .filter(|row| row.workspace_migration_id == Some(job_id))
        {
            row.workspace_migration_id = None;
            rows.commit()?;
        }
        Ok(())
    })
}

fn finish(home: &Path, job: &mut Job, index: usize, stage: Stage) -> anyhow::Result<()> {
    clear_hold(&job.items[index].session_id, job.input.request_id)?;
    job.items[index].stage = stage;
    if stage == Stage::Complete {
        job.items[index].reason_code = None;
    }
    save(home, job)
}

fn fail(home: &Path, job: &mut Job, index: usize, reason: &str) -> anyhow::Result<()> {
    job.items[index].reason_code = Some(reason.into());
    finish(home, job, index, Stage::Failed)
}

fn restart(runtime: &Runtime, row: &CutexSessionRecord, action: &str) -> anyhow::Result<()> {
    let principal = crate::management::control_plane::HumanManagementPrincipal::authenticated();
    (runtime.restart)(row, action, &principal)
}

fn recoverable(runtime: &Runtime, row: &CutexSessionRecord) -> Option<bool> {
    (runtime.idle)(row).ok().flatten()
}

fn restore_if_intended(
    runtime: &Runtime,
    row: &CutexSessionRecord,
    was_online: bool,
    restore: impl FnOnce() -> anyhow::Result<()>,
) -> anyhow::Result<bool> {
    if !(runtime.owner_allows_restore)(&row.cutex_session_id)? {
        return Ok(false);
    }
    // An offline observation does not override startup intent. Evaluate it
    // at the actual restart so a stale observation or opt-in cannot win.
    let _maintenance = if was_online {
        None
    } else {
        if !(runtime.startup_wants_online)(row)? {
            return Ok(false);
        }
        let Some(permit) = crate::session::runtime_intent::reserve_boot_online_admission()? else {
            return Ok(false);
        };
        Some(permit)
    };
    restore()?;
    Ok(true)
}

fn step(
    home: &Path,
    runtime: &Runtime,
    job: &mut Job,
    index: usize,
    lane: &OperationLane,
    reservation: OperationReservation<'_>,
) -> anyhow::Result<()> {
    let item = &job.items[index];
    let plan = item
        .plan
        .clone()
        .context("migration has no confirmed plan")?;
    let id = &plan.session_id;
    let job_id = job.input.request_id;
    let row = match store::shared_session_row(id)? {
        Some(row) if plan.matches(&row) => row,
        _ => {
            let reason = if item.stage == Stage::WaitingForIdle {
                "workspace_preview_changed"
            } else {
                "workspace_session_changed"
            };
            return fail(home, job, index, reason);
        }
    };
    if !runtime_supported(&row) {
        return fail(home, job, index, "runtime_not_supported");
    }
    let cancelled = records::read::<bool>(&cancel_path(home, job_id))?.unwrap_or(false);
    match item.stage {
        Stage::WaitingForIdle => {
            if cancelled {
                return fail(home, job, index, "workspace_migration_cancelled");
            }
            let valid = store::with_cutex_session_store(|sessions| {
                super::plan(home, id, sessions)
                    .is_ok_and(|new| new.confirmation().ok() == plan.confirmation().ok())
            })?;
            if !valid {
                return note(
                    home,
                    job,
                    index,
                    Stage::Failed,
                    Some("workspace_preview_changed"),
                );
            }
            let Some(online) = recoverable(runtime, &row) else {
                return wait_reason(home, job, index, "workspace_waiting_for_idle");
            };
            job.items[index].restore_online = online;
            job.items[index].stop_started = Some(false);
            job.items[index].idle_since.get_or_insert_with(chrono::Utc::now);
            note(home, job, index, Stage::Stopping, None)?;
            // Keep the already admitted idle observation and the hold on the
            // same lane. A new turn may start before this worker's next tick
            // only if the hold was never committed.
            if !set_hold(&plan, job_id)? {
                return wait_reason(home, job, index, "workspace_waiting_for_idle");
            }
        }
        Stage::Stopping => {
            if cancelled || elapsed(job, index, WAIT_LIMIT)
                || (item.stop_started == Some(false) && idle_expired(item))
            {
                if row.workspace_migration_id != Some(job_id) {
                    return fail(
                        home,
                        job,
                        index,
                        if cancelled {
                            "workspace_migration_cancelled"
                        } else {
                            "workspace_idle_timeout"
                        },
                    );
                }
                return note(
                    home,
                    job,
                    index,
                    Stage::RollingBack,
                    Some(if cancelled {
                        "workspace_migration_cancelled"
                    } else {
                        "workspace_idle_timeout"
                    }),
                );
            }
            if row.workspace_migration_id != Some(job_id) {
                if row.workspace_migration_id.is_some()
                    || row.durable_revision() != plan.revision
                    || Binding::of(&row) != plan.old
                {
                    return note(
                        home,
                        job,
                        index,
                        Stage::Failed,
                        Some("workspace_preview_changed"),
                    );
                }
                let Some(online) = recoverable(runtime, &row) else {
                    return wait_reason(home, job, index, "workspace_waiting_for_idle");
                };
                job.items[index].restore_online = online;
                save(home, job)?;
                if !set_hold(&plan, job_id)? {
                    return wait_reason(home, job, index, "workspace_waiting_for_idle");
                }
            }
            match recoverable(runtime, &row) {
                Some(false) => note(home, job, index, Stage::Copying, None)?,
                Some(true) => {
                    if job.items[index].stop_started != Some(true) {
                        job.items[index].stop_started = Some(true);
                        save(home, job)?;
                    }
                    if (runtime.stop)(&row).is_err() {
                        return wait_reason(home, job, index, "workspace_stop_pending");
                    }
                    note(home, job, index, Stage::Copying, None)?;
                }
                None if job.items[index].stop_started == Some(false) => {
                    clear_hold(id, job_id)?;
                    job.items[index].entered_at = None;
                    job.items[index].stage = Stage::WaitingForIdle;
                    job.items[index].reason_code = Some("workspace_waiting_for_idle".into());
                    save(home, job)?;
                    drop(reservation);
                    (runtime.release)(id);
                }
                None => return wait_reason(home, job, index, "workspace_waiting_for_idle"),
            }
        }
        Stage::Copying => {
            if row.workspace_migration_id != Some(job_id) {
                return fail(home, job, index, "workspace_session_changed");
            }
            if cancelled || elapsed(job, index, WAIT_LIMIT) {
                return note(
                    home,
                    job,
                    index,
                    Stage::RollingBack,
                    Some(if cancelled {
                        "workspace_migration_cancelled"
                    } else {
                        "workspace_copy_timeout"
                    }),
                );
            }
            if recoverable(runtime, &row) != Some(false) {
                return wait_reason(home, job, index, "workspace_recovery_pending");
            }
            // The persisted hold covers admission while the source is copied and
            // checked. Reacquire the lane for the binding CAS only.
            drop(reservation);
            if let Err(error) = prepare_or_switch(home, runtime, job, index, &plan, lane) {
                eprintln!("workspace migration {}: {error:#}", plan.session_id);
                let reason = error.downcast_ref::<CopyInterrupted>()
                    .map_or("workspace_copy_or_commit_failed", CopyInterrupted::code);
                note(
                    home,
                    job,
                    index,
                    Stage::RollingBack,
                    Some(reason),
                )?;
            }
        }
        Stage::Restarting => {
            let next = item
                .next
                .as_ref()
                .context("new workspace binding missing")?;
            if Binding::of(&row) != *next {
                return fail(home, job, index, "workspace_binding_changed");
            }
            // Receipt persistence may have failed after releasing the hold.
            if row.workspace_migration_id.is_none() {
                return finish(home, job, index, Stage::Complete);
            }
            if row.workspace_migration_id != Some(job_id) {
                return fail(home, job, index, "workspace_session_changed");
            }
            if cancelled {
                return note(
                    home,
                    job,
                    index,
                    Stage::RollingBack,
                    Some("workspace_migration_cancelled"),
                );
            }
            let restore = restore_if_intended(runtime, &row, item.restore_online, || {
                restart(runtime, &row, &format!("workspace-migration:{job_id}"))
            });
            if let Ok(online) = restore {
                job.items[index].restore_online = online;
                return finish(home, job, index, Stage::Complete);
            }
            note(
                home,
                job,
                index,
                Stage::RollingBack,
                Some("workspace_restart_failed"),
            )?;
        }
        Stage::RollingBack => {
            let actual = Binding::of(&row);
            if row.workspace_migration_id.is_none() && actual == plan.old {
                return finish(home, job, index, Stage::Failed);
            }
            if row.workspace_migration_id != Some(job_id) {
                return fail(home, job, index, "workspace_session_changed");
            }
            if actual != plan.old {
                if item.next.as_ref() != Some(&actual) {
                    job.items[index].reason_code = Some("workspace_binding_changed".into());
                    return finish(home, job, index, Stage::Failed);
                }
                if elapsed(job, index, WAIT_LIMIT) {
                    return fail(home, job, index, "workspace_rollback_stop_unproven");
                }
                match recoverable(runtime, &row) {
                    Some(false) => {
                        let next = item
                            .next
                            .as_ref()
                            .context("new workspace binding missing")?;
                        if let Err(error) = set_binding(&plan, job_id, next, &plan.old) {
                            eprintln!("workspace rollback binding for {id}: {error:#}");
                            return fail(home, job, index, "workspace_rollback_binding_failed");
                        }
                    }
                    Some(true) => {
                        let _ = (runtime.stop)(&row);
                        return Ok(());
                    }
                    None => return Ok(()),
                }
            }
            if cancelled && item.rollback_attempts > 0 {
                return fail(home, job, index, "workspace_migration_cancelled");
            }
            if item
                .retry_at
                .is_some_and(|retry| retry > chrono::Utc::now())
            {
                return Ok(());
            }
            let restored = current(id)?;
            let restore = restore_if_intended(runtime, &restored, item.restore_online, || {
                match recoverable(runtime, &restored) {
                    Some(false) => restart(runtime, &restored, &format!("workspace-rollback:{job_id}")),
                    Some(true) => Ok(()),
                    None => anyhow::bail!("original runtime state is uncertain"),
                }
            });
            if restore.is_ok() {
                return finish(home, job, index, Stage::Failed);
            }
            let attempts = item.rollback_attempts.saturating_add(1);
            if attempts >= ROLLBACK_ATTEMPTS {
                return fail(home, job, index, "workspace_rollback_restart_failed");
            }
            let item = &mut job.items[index];
            item.rollback_attempts = attempts;
            item.retry_at = Some(chrono::Utc::now() + chrono::TimeDelta::seconds(1 << attempts));
            save(home, job)?;
        }
        Stage::Complete | Stage::Failed => {}
    }
    Ok(())
}

fn prepare_or_switch(
    home: &Path,
    runtime: &Runtime,
    job: &mut Job,
    index: usize,
    plan: &Plan,
    lane: &OperationLane,
) -> anyhow::Result<()> {
    let cancel = cancel_path(home, job.input.request_id);
    let deadline = job.items[index].entered_at.unwrap_or(job.queued_at) + WAIT_LIMIT;
    let mut next_cancel_check = std::time::Instant::now();
    let mut check = || -> anyhow::Result<()> {
        if chrono::Utc::now() >= deadline {
            return Err(CopyInterrupted::Deadline.into());
        }
        let now = std::time::Instant::now();
        if now >= next_cancel_check {
            next_cancel_check = now + Duration::from_millis(200);
            if records::read::<bool>(&cancel)?.unwrap_or(false) {
                return Err(CopyInterrupted::Cancelled.into());
            }
        }
        Ok(())
    };
    directories::target_still_available(home, &plan.temp_target)?;
    ensure!(
        !project_workspace(&plan.source)?,
        "workspace is now a project workspace"
    );
    let replaying = job.items[index].next.is_some();
    if !replaying {
        let path = if plan.copy {
            let name = format!(
                "{}-{}",
                chrono::Utc::now().format("%Y%m%d"),
                &Uuid::new_v4().simple().to_string()[..8]
            );
            let (path, identity) =
                directories::create_migration_target(home, &plan.workspace_target, &name)?;
            job.items[index].target = Some((path.clone(), identity));
            save(home, job)?;
            ensure!(
                directories::workspace_source(home, &plan.source).is_ok(),
                "source workspace allocation changed"
            );
            workspace_copy::copy_verified(&plan.source, plan.identity, &path, identity, &mut check)?;
            path
        } else {
            plan.source.clone()
        };
        job.items[index].next = Some(plan.old.relocate(
            &plan.source,
            &path,
            plan.temp_target.id.clone(),
        )?);
        save(home, job)?;
    }
    let source_snapshot = if let Some((path, identity)) = &job.items[index].target {
        #[cfg(test)]
        BEFORE_VERIFY.with(|hook| {
            if let Some(hook) = hook.borrow_mut().take() {
                hook(&plan.source);
            }
        });
        let before = workspace_copy::verify_copy(&plan.source, plan.identity, path, *identity, &mut check)?;
        #[cfg(test)]
        AFTER_VERIFY.with(|hook| {
            if let Some(hook) = hook.borrow_mut().take() {
                hook(&plan.source);
            }
        });
        directories::publish_migration_target(home, &plan.workspace_target, path, *identity)?;
        Some(before)
    } else {
        None
    };
    let _reservation = match lane.try_lock() {
        Ok(reservation) => reservation,
        Err(ReservationError::WouldBlock) => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    if records::read::<bool>(&cancel)?.unwrap_or(false) {
        return Err(CopyInterrupted::Cancelled.into());
    }
    ensure!(
        !project_workspace(&plan.source)?,
        "workspace became a project workspace during copying"
    );
    let next = job.items[index]
        .next
        .as_ref()
        .context("new workspace binding missing")?;
    ensure!(recoverable(runtime, &current(&plan.session_id)?) == Some(false),
        "offline runtime proof changed before the workspace switch");
    if let Some(before) = source_snapshot {
        // Handle queries dominate the metadata pass, especially for small
        // files on Windows. Give each verified entry time without extending
        // the copy stage's overall deadline.
        let budget = Duration::from_millis(2000u64.saturating_add(before.entries.saturating_mul(2)));
        let remaining = (deadline - chrono::Utc::now()).to_std().map_err(|_| CopyInterrupted::SnapshotDeadline)?;
        let snapshot_deadline = std::time::Instant::now() + remaining.min(budget);
        let mut check_snapshot = || {
            ensure!(std::time::Instant::now() < snapshot_deadline, CopyInterrupted::SnapshotDeadline);
            check()
        };
        ensure!(
            before == workspace_copy::source_snapshot(&plan.source, plan.identity, &mut check_snapshot)?,
            "workspace source changed after verification"
        );
    }
    check()?;
    if records::read::<bool>(&cancel)?.unwrap_or(false) {
        return Err(CopyInterrupted::Cancelled.into());
    }
    set_binding(plan, job.input.request_id, &plan.old, next)?;
    note(home, job, index, Stage::Restarting, None)
}

#[cfg(test)]
thread_local! {
    pub(super) static BEFORE_VERIFY: std::cell::RefCell<Option<Box<dyn FnOnce(&Path)>>> = const { std::cell::RefCell::new(None) };
    pub(super) static AFTER_VERIFY: std::cell::RefCell<Option<Box<dyn FnOnce(&Path)>>> = const { std::cell::RefCell::new(None) };
}

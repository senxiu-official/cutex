//! Foreground admission under the session operation lane. An Ask WAL
//! transaction is the observation point. The session migration job, and
//! (only for an active project pause) roster revision and deletion marker,
//! must straddle that point unchanged. No snapshot authorizes a later send.
use super::{Admission, AgentManagementStore, AskState, AskStore, Gate, OwnerMigration, Phase, Reason};
use crate::agent_management::pending_forget;
use crate::asks::{agent_pause, project_control};
use crate::management::v2::hot_store::ask_changes::PauseReader;
use crate::session::store::{cutex_sessions_path, owner_migration_view};
use std::sync::Arc;

#[cfg(test)]
thread_local! {
    pub(super) static ROSTER_WINDOW: std::cell::RefCell<Option<Box<dyn FnMut()>>> = const { std::cell::RefCell::new(None) };
}

/// The first route check distinguishes migrations from a pause. Unready
/// snapshots have the same disposition as a migration in progress.
pub fn owner_migration_blocked(session: &str) -> anyhow::Result<bool> {
    Ok(owner_migration(session)? != OwnerMigration::Clear)
}

pub fn owner_migration(session: &str) -> anyhow::Result<OwnerMigration> {
    use OwnerMigration::{Clear, Migrating, Unverified};
    match owner_migration_view(&cutex_sessions_path()?, session) {
        Ok(Some(view)) if view.blocked => Ok(Migrating),
        Ok(Some(_)) => Ok(Clear),
        Ok(None) => Ok(Unverified),
        Err(error) if PauseReader::busy(&error) => {
            Reason::SessionProbeBusy.count();
            Ok(Unverified)
        }
        Err(error) => Err(error),
    }
}

/// Re-read committed rows immediately before the C-010 compare-and-set.
/// No foreign database read or host lock inside the owner writer. A
/// reservation records intent only. Every actual send must recheck.
pub fn reserve_owner<T>(
    store: &AskStore,
    session: &str,
    reserve: impl FnOnce() -> T,
) -> anyhow::Result<Admission<Option<T>>> {
    let _admission = Phase::FinalAdmission.start();
    Ok(match owner_gate(store, session)? {
        Gate::Open => Admission::Ready(Some(reserve())),
        Gate::Paused => {
            Reason::FinalPaused.count();
            Admission::Ready(None)
        }
        Gate::Deferred => Admission::Deferred,
    })
}

pub fn owner_gate(store: &AskStore, session: &str) -> anyhow::Result<Gate> {
    let _input = crate::management::v2::control_timing::http::input::Step::OwnerGate.enter();
    let _timing = Phase::Gate.start();
    let result = match snapshot(store, session, false)? {
        None => Gate::Deferred,
        Some(state) if agent_pause::is_paused(&state, session) => Gate::Paused,
        Some(_) => Gate::Open,
    };
    match result {
        Gate::Open => Reason::GateOpen,
        Gate::Paused => Reason::GatePaused,
        Gate::Deferred => Reason::GateDeferred,
    }
    .count();
    Ok(result)
}

/// Includes the leases, stops, queued asks and continuations that the
/// unmodified owner_may_flush predicate needs. Never publish derived rows
/// or mutate durable project membership from this projection.
pub(crate) fn owner_start_view(
    store: &AskStore,
    session: &str,
) -> anyhow::Result<Option<Arc<AskState>>> {
    let _input = crate::management::v2::control_timing::http::input::Step::OwnerStartView.enter();
    snapshot(store, session, true)
}

/// Recheck the inputs of an already projected queue. With no numbered Ask
/// item, a continuation cannot match its head. Only the live controls are
/// needed in that case; a real Ask item still needs the full ordering view.
pub(crate) fn owner_start_recheck(
    store: &AskStore,
    session: &str,
    admission: &crate::management::v2::admission::AdmissionSnapshot,
) -> anyhow::Result<Option<Arc<AskState>>> {
    let with_order = admission.items.iter().any(|item| item.kind == "ask");
    let _input = crate::management::v2::control_timing::http::input::Step::OwnerStartView.enter();
    snapshot(store, session, with_order)
}

fn snapshot(
    store: &AskStore,
    session: &str,
    with_order: bool,
) -> anyhow::Result<Option<Arc<AskState>>> {
    // Only a changed read window merits another observation. No sleeps,
    // lock retries, or reuse of a position that failed validation.
    for _ in 0..3 {
        let mut source = Reason::SessionProbeBusy;
        match collect(store, session, with_order, &mut source) {
            Ok(Observation::Changed) => Reason::PositionChanged.count(),
            Ok(Observation::Unavailable) => return Ok(None),
            Ok(Observation::Current(state)) => return Ok(Some(state)),
            Err(error) if error.is::<super::Deferred>() => return Ok(None),
            Err(error) if PauseReader::busy(&error) => {
                Reason::ProbeBusy.count();
                source.count();
                return Ok(None);
            }
            Err(error) => return Err(error),
        }
    }
    Ok(None)
}

enum Observation {
    Current(Arc<AskState>),
    Changed,
    Unavailable,
}

fn collect(store: &AskStore, session: &str, with_order: bool, source: &mut Reason) -> anyhow::Result<Observation> {
    let sessions = cutex_sessions_path()?;
    let Some(before) = owner_migration_view(&sessions, session)? else {
        return Ok(Observation::Unavailable);
    };
    if before.blocked {
        Reason::Migration.count();
        return Ok(Observation::Unavailable);
    }
    *source = Reason::AskProbeBusy;
    let Some(mut state) = store.owner_pause_rows(session, with_order)? else {
        return Ok(Observation::Unavailable);
    };
    if state
        .project_control
        .projects
        .values()
        .any(|p| p.pause_id.is_some())
    {
        // Read the Ask material again inside the roster version checks.
        // This includes new members and current controller exclusions while
        // retaining the durable sticky member history of every active pause.
        *source = Reason::RosterProbeBusy;
        let joined = AgentManagementStore::with_owner_pause_directory(|roster| {
            let Some(deleted) = pending_forget::admission_view()? else {
                return Ok(Observation::Changed);
            };
            *source = Reason::AskProbeBusy;
            let Some(mut fresh) = store.owner_pause_rows(session, with_order)? else {
                return Ok(Observation::Unavailable);
            };
            *source = Reason::RosterProbeBusy;
            #[cfg(test)]
            ROSTER_WINDOW.with(|hook| {
                if let Some(run) = hook.borrow_mut().as_mut() {
                    run();
                }
            });
            if pending_forget::admission_view()?.as_ref() != Some(&deleted) {
                return Ok(Observation::Changed);
            }
            let controls = &mut Arc::make_mut(&mut fresh).project_control;
            for control in controls.projects.values_mut() {
                if control.pause_id.is_some() {
                    let membership = crate::management::v2::delegations::membership_with_deleted(
                        roster,
                        &control.project_id,
                        &deleted.1,
                    );
                    *control = project_control::project(control, &membership);
                }
            }
            Ok(Observation::Current(fresh))
        })?;
        state = match joined {
            Some(Observation::Current(fresh)) => fresh,
            Some(other) => return Ok(other),
            None => return Ok(Observation::Changed),
        };
    }
    *source = Reason::SessionProbeBusy;
    if owner_migration_view(&sessions, session)?.as_ref() != Some(&before) {
        return Ok(Observation::Changed);
    }
    Ok(Observation::Current(state))
}

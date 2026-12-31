//! Committed, session-scoped reads for the pause gate and ordinary steering.
//! The preflight snapshot can only veto. It is always closed before authority.
//! Keep the read-only connection warm across the fence, never the transaction.
use super::{
    admission_metrics::{Phase, Reason},
    diagnostics, AskStore, Presence,
};
use crate::asks::project_control::ProjectControlState;
use crate::management::v2::hot_store::ask_changes::PauseReader;
use std::fs::File;
use std::sync::{Arc, Mutex};

// Only the whole-agent gate may omit resumed projects. The ordering and
// inspection paths still see the complete project control singleton.
struct ActiveProjects {
    bytes: Vec<u8>,
    controls: ProjectControlState,
}

// One bounded decode memo, never a decision or a database position. Compare
// the exact bytes read in THIS verified transaction, including after a
// migration or a re-pause. A concurrent replacement can only cost a miss.
// No mutex spans SQLite, decoding, cloning or destruction of a large value.
fn active_projects(bytes: Vec<u8>) -> anyhow::Result<ProjectControlState> {
    static LAST: Mutex<Option<Arc<ActiveProjects>>> = Mutex::new(None);
    let previous = LAST.try_lock().ok().and_then(|slot| slot.clone());
    if let Some(hit) = previous.filter(|item| item.bytes == bytes) {
        return Ok(hit.controls.clone());
    }
    let mut controls: ProjectControlState = serde_json::from_slice(&bytes)?;
    controls.projects.retain(|_, project| project.pause_id.is_some());
    if bytes.len() <= 1024 * 1024 {
        let next = Arc::new(ActiveProjects { bytes, controls: controls.clone() });
        let old = LAST.try_lock().ok().and_then(|mut slot| slot.replace(next));
        drop(old);
    }
    Ok(controls)
}

enum Check {
    DirectPause,
    Simple,
    Full,
}

pub(in crate::asks) struct Probe {
    db: PauseReader,
    file: Option<File>,
}

pub(in crate::asks) enum Prepared {
    Veto,
    Probe(Probe),
    Full,
    Busy,
}

// Direct pauses do not depend on roster membership. Only a verified
// store can supply a projection. As in store::singleton, a row that has
// never changed from its default may be absent from the sparse table.
fn check(db: &mut PauseReader, session: &str, reserve: bool) -> anyhow::Result<Check> {
    let Some(rows) = db.read(session, reserve)? else {
        return Ok(Check::Full);
    };
    if let Some(row) = rows.presence {
        if serde_json::from_slice::<Presence>(&row)?
            .agent_pause
            .is_some()
        {
            return Ok(Check::DirectPause);
        }
    }
    // The general writer may promote a next-step lease even if the caller
    // itself would not edit AskState. Preserve that path and legacy stores.
    if rows.needs_writer {
        return Ok(Check::Full);
    }
    if let Some(row) = rows.projects {
        let projects: ProjectControlState = serde_json::from_slice(&row)?;
        if projects.projects.values().any(|p| p.pause_id.is_some()) {
            return Ok(Check::Full);
        }
    }
    Ok(Check::Simple)
}

impl AskStore {
    /// An owner preview has no writer or derived queue side effects. Its
    /// linearization point is the verified WAL snapshot. Legacy and partial
    /// stores must be prepared by their normal writers outside this path.
    pub(in crate::asks) fn owner_pause_rows(
        &self, session: &str, with_order: bool,
    ) -> anyhow::Result<Option<std::sync::Arc<super::AskState>>> {
        if with_order {
            let read = crate::asks::overview::OwnerAdmissionRead::begin();
            return self.owner_snapshot(|db| {
                let _step = crate::management::v2::control_timing::http::input::Step::PauseOrderView.enter();
                read.view(db, self.database_path())
            });
        }
        self.owner_rows(session, None, true)
    }

    /// Use the same committed lease and attempt for a join decision. No
    /// archive lookup is needed: a joined attempt must still be running.
    pub fn inspect_owner_controls<T>(
        &self, session: &str, ask: Option<&str>, read: impl FnOnce(&super::AskState) -> T,
    ) -> anyhow::Result<T> {
        let state = self.owner_rows(session, ask, false)?
            .ok_or(crate::asks::pause_admission::Deferred)?;
        Ok(read(&state))
    }

    fn owner_rows(
        &self, session: &str, ask: Option<&str>, gate_only: bool,
    ) -> anyhow::Result<Option<Arc<super::AskState>>> {
        use crate::asks::collection_window::read;
        use crate::management::v2::hot_store::Rows;
        self.owner_snapshot(|db| {
            let _step = crate::management::v2::control_timing::http::input::Step::PauseControlRows.enter();
            // owner_snapshot already verified Ask metadata and archive authority
            // in this transaction. Reuse the same prepared primary-key lookup.
            let mut rows = Rows::new();
            let mut attach = |kind: &str, key: &str| -> anyhow::Result<()> {
                if let Some(value) = read(db, false, kind, key)? {
                    rows.insert((kind.to_owned(), key.to_owned()), value);
                }
                Ok(())
            };
            for kind in ["presence", "leases", "pauses"] {
                attach(kind, session)?;
            }
            if let Some(ask) = ask {
                attach("asks", ask)?;
            }
            attach("state", "revision")?;
            let mut state = super::ask_state_from_owned_rows(rows)?;
            if let Some(bytes) = read(db, false, "state", "project_control")? {
                state.project_control = if gate_only {
                    active_projects(bytes)?
                } else {
                    serde_json::from_slice(&bytes)?
                };
            }
            Ok(Arc::new(state))
        })
    }

    pub(in crate::asks) fn prepare_pause(
        &self,
        session: &str,
        reserve: bool,
    ) -> anyhow::Result<Prepared> {
        let _prepare = Phase::ProbePrepare.start();
        let path = self.database_path();
        if !path.try_exists()? {
            return Ok(Prepared::Full);
        }
        let mut db = PauseReader::open(&path)?;
        match check(&mut db, session, reserve) {
            Ok(Check::DirectPause) => {
                Reason::DirectPauseVeto.count();
                return Ok(Prepared::Veto);
            }
            Ok(Check::Full) => return Ok(Prepared::Full),
            Err(e) if PauseReader::busy(&e) => {
                Reason::ProbeBusy.count();
                return Ok(Prepared::Busy);
            }
            Err(e) => return Err(e),
            Ok(Check::Simple) => {}
        }
        if !self.dir.try_exists()? {
            return Ok(Prepared::Full);
        }
        Ok(Prepared::Probe(Probe {
            db,
            file: Some(self.lock_file()?),
        }))
    }
}

pub(in crate::asks) enum Outcome<T> {
    Ready(T),
    Paused,
    Busy,
    Full,
}

impl Probe {
    // Caller has just acquired authority. No roster-dependent fact is
    // needed unless a current project pause exists. Re-read ALL predicate
    // inputs in a new WAL snapshot under the shared AskStore lock. Keep
    // both guards through the subordinate repository's identity check.
    pub(in crate::asks) fn finish<T>(
        &mut self,
        session: &str,
        reserve: bool,
        run: impl FnOnce() -> T,
    ) -> anyhow::Result<Outcome<T>> {
        let file = self.file.take().expect("one pause check per probe");
        let wait = Phase::AskReadWait.start();
        let Some(_shared) = diagnostics::LockGuard::try_acquire(
            file,
            diagnostics::Operation::Inspect,
            diagnostics::Mode::Shared,
        )?
        else {
            Reason::AskReadBusy.count();
            return Ok(Outcome::Busy);
        };
        drop(wait);
        let recheck = Phase::ProbeRecheck.start();
        let current = check(&mut self.db, session, reserve);
        drop(recheck);
        match current {
            Ok(Check::Simple) => {
                if reserve {
                    Reason::SteerReadOnly.count();
                } else {
                    Reason::ControlReadOnly.count();
                }
                Ok(Outcome::Ready(run()))
            }
            Ok(Check::DirectPause) => Ok(Outcome::Paused),
            Ok(Check::Full) => Ok(Outcome::Full),
            Err(e) if PauseReader::busy(&e) => {
                Reason::ProbeBusy.count();
                Ok(Outcome::Busy)
            }
            Err(e) => Err(e),
        }
    }
}

#[cfg(test)]
thread_local! {
    static REFRESH_HOOK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
pub(super) fn before_refresh() {
    if let Some(hook) = REFRESH_HOOK.with(|slot| slot.take()) {
        hook();
    }
}

#[cfg(test)]
mod tests;

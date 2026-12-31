//! Session-scoped evidence for a conditional maintenance stop. The caller
//! owns the reader outside its mutation lane. Neither a read transaction
//! nor the shared AskStore lock survives the wait for that lane.
use super::{diagnostics, AskStore, Presence};
use crate::management::v2::hot_store::{self, ask_changes::PauseReader};
use std::fs::File;

pub struct MaintenancePauseProbe {
    session: String,
    reader: PauseReader,
    lock: Option<File>,
    prepared: Option<Presence>,
}

// A missing presence is valid in a verified store. An unavailable or
// unverified store is never evidence that a pause has been removed.
fn read(reader: &mut PauseReader, session: &str) -> anyhow::Result<Option<Presence>> {
    let row = reader
        .snapshot(|db, _| hot_store::verified_row(db, "asks", "presence", session))?
        .ok_or(crate::asks::pause_admission::Deferred)?;
    Ok(row
        .map(|bytes| serde_json::from_slice(&bytes))
        .transpose()?)
}

impl AskStore {
    pub fn prepare_maintenance_pause(
        &self,
        session: &str,
    ) -> anyhow::Result<MaintenancePauseProbe> {
        let mut reader = PauseReader::open(&self.database_path())?;
        let lock = self.lock_file()?;
        let _shared = diagnostics::LockGuard::try_acquire(
            self.lock_file()?,
            diagnostics::Operation::Inspect,
            diagnostics::Mode::Shared,
        )?
        .ok_or(crate::asks::pause_admission::Deferred)?;
        let prepared = read(&mut reader, session)?;
        Ok(MaintenancePauseProbe {
            session: session.into(),
            reader,
            lock: Some(lock),
            prepared,
        })
    }
}

impl MaintenancePauseProbe {
    /// Single-use. All resources are already open. Try the shared file lock
    /// and take a fresh WAL snapshot with a zero busy timeout. Retain the
    /// shared lock through the pure verification, never through process IO.
    pub fn recheck<T>(
        &mut self,
        session: &str,
        verify: impl FnOnce(Option<&Presence>) -> T,
    ) -> Result<T, &'static str> {
        const BUSY: &str = "pause-unavailable";
        if self.session != session {
            return Err(BUSY);
        }
        let _shared = diagnostics::LockGuard::try_acquire(
            self.lock.take().ok_or(BUSY)?,
            diagnostics::Operation::Inspect,
            diagnostics::Mode::Shared,
        )
        .map_err(|_| BUSY)?
        .ok_or(BUSY)?;
        let current = read(&mut self.reader, session).map_err(|_| BUSY)?;
        let before = self.prepared.as_ref();
        let now = current.as_ref();
        if before.and_then(|p| p.agent_pause.as_ref()) != now.and_then(|p| p.agent_pause.as_ref()) {
            return Err("pause-changed");
        }
        if before.and_then(|p| p.maintenance_pause.as_ref())
            != now.and_then(|p| p.maintenance_pause.as_ref())
        {
            return Err("maintenance-pause-changed");
        }
        Ok(verify(now))
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::temp_store;
    use crate::asks::agent_pause;

    #[test]
    fn b3held_pause_probe_rechecks_both_layers_and_ignores_unrelated_writes() {
        let (store, dir) = temp_store("maintenance-pause-probe");
        let id = "cutex.stop";
        let maintenance = agent_pause::maintenance_pause_id();
        store
            .with_state(|state| {
                for layer in ["owner-1", &maintenance] {
                    agent_pause::pause_with_id(
                        state,
                        id,
                        "owner",
                        None,
                        chrono::Utc::now(),
                        Some(layer),
                    );
                }
            })
            .unwrap();
        {
            let mut probe = store.prepare_maintenance_pause(id).unwrap();
            store
                .with_state(|state| {
                    agent_pause::pause(state, "cutex.other", "owner", None, chrono::Utc::now());
                })
                .unwrap();
            probe
                .recheck(id, |row| {
                    let row = row.unwrap();
                    assert_eq!(
                        row.agent_pause.as_ref().unwrap().pause_id.as_deref(),
                        Some("owner-1")
                    );
                    assert_eq!(
                        agent_pause::maintenance_layer_id(row).as_ref(),
                        Some(&maintenance)
                    );
                })
                .unwrap();
        }
        {
            let mut probe = store.prepare_maintenance_pause(id).unwrap();
            store
                .with_state(|state| {
                    state.presence.get_mut(id).unwrap().maintenance_pause = None;
                })
                .unwrap();
            assert_eq!(
                probe.recheck::<()>(id, |_| panic!("stale maintenance layer")),
                Err("maintenance-pause-changed")
            );
        }
        {
            let mut probe = store.prepare_maintenance_pause(id).unwrap();
            store
                .with_state(|state| {
                    agent_pause::resume(state, id);
                })
                .unwrap();
            assert_eq!(
                probe.recheck::<()>(id, |_| panic!("owner resumed")),
                Err("pause-changed")
            );
        }
        std::fs::remove_dir_all(dir).unwrap();
    }
}

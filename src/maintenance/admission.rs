use std::fs::File;
use std::sync::Mutex;

use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{Store, SupervisorLease};

static ACTIVE_TAKEOVER_RESTORE: Mutex<Option<Uuid>> = Mutex::new(None);

struct TakeoverRestoreMarker;

impl Drop for TakeoverRestoreMarker {
    fn drop(&mut self) {
        *ACTIVE_TAKEOVER_RESTORE.lock().unwrap_or_else(|error| error.into_inner()) = None;
    }
}

impl SupervisorLease<'_> {
    pub(crate) fn with_takeover_restore<T>(
        &self, operation: Uuid, restore: impl FnOnce() -> T,
    ) -> anyhow::Result<T> {
        let mut active = ACTIVE_TAKEOVER_RESTORE.lock().unwrap_or_else(|error| error.into_inner());
        anyhow::ensure!(active.is_none(), "a maintenance takeover restore is already active");
        *active = Some(operation);
        let _marker = TakeoverRestoreMarker;
        drop(active);
        Ok(restore())
    }
}

#[derive(Debug)]
pub struct Hold {
    pub operation_id: Option<Uuid>,
}

impl std::fmt::Display for Hold {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("maintenance_in_progress")
    }
}

impl std::error::Error for Hold {}

/// Keep this lease until the runtime has answered or the existing source has
/// persisted its uncertain-delivery receipt. It closes the gap between an
/// admission read and the native send without holding a state or roster lock.
#[must_use]
pub struct DispatchPermit {
    _lease: Option<File>,
    _account_admission: Option<crate::profiles::cleanup_admission::Admission>,
}

pub fn reserve_dispatch() -> anyhow::Result<DispatchPermit> {
    match Store::configured()? {
        Some(store) => store.reserve_dispatch(),
        None => Ok(DispatchPermit { _lease: None, _account_admission: None }),
    }
}

pub fn reserve_recipient_dispatch(recipient: &str) -> anyhow::Result<DispatchPermit> {
    match Store::configured()? {
        Some(store) => store.reserve_dispatch_for(Some(recipient), None),
        None => Ok(DispatchPermit { _lease: None, _account_admission: None }),
    }
}

/// A single maintenance snapshot for a tool-gate reconciliation pass. A
/// worker must still obtain a fresh recipient permit before sending an open.
pub fn automatic_turn_holds<'a>(
    sessions: impl Iterator<Item = &'a str>,
) -> anyhow::Result<std::collections::HashSet<String>> {
    let Some(store) = Store::configured()? else { return Ok(Default::default()) };
    automatic_turn_holds_in(&store, sessions)
}

pub(super) fn automatic_turn_holds_in<'a>(
    store: &Store, sessions: impl Iterator<Item = &'a str>,
) -> anyhow::Result<std::collections::HashSet<String>> {
    let mut held = std::collections::HashSet::new();
    let Some(op) = store.read()?.operation.filter(|op| !op.phase.terminal()) else {
        return Ok(held);
    };
    for id in sessions {
        if op.phase != super::Phase::Releasing || store.recipient_has_pending(op.operation_id, id)? {
            held.insert(id.to_owned());
        }
    }
    Ok(held)
}

pub fn reserve_background_for_recipient(recipient: &str) -> anyhow::Result<Option<DispatchPermit>> {
    let admission = match crate::profiles::cleanup_admission::admit_session(recipient) {
        Ok(admission) => admission,
        Err(error) if error.is::<crate::profiles::cleanup_admission::Busy>() => return Ok(None),
        Err(error) => return Err(error),
    };
    match reserve_recipient_dispatch(recipient) {
        Ok(mut permit) => {
            permit._account_admission = Some(admission);
            Ok(Some(permit))
        }
        Err(error) if error.is::<Hold>() => Ok(None),
        Err(error) => Err(error),
    }
}

pub(crate) fn reserve_owner_restore(session: &str) -> anyhow::Result<DispatchPermit> {
    match Store::configured()? {
        Some(store) => store.reserve_dispatch_for_restore(Some(session)),
        None => Ok(DispatchPermit { _lease: None, _account_admission: None }),
    }
}

pub(crate) const TAKEOVER_RESTORE_REQUEST_PREFIX: &str = "maintenance-restore-";

pub(crate) fn takeover_restore_request_id(operation: Uuid, session: &str, generation: u64) -> String {
    let escaped = url::form_urlencoded::byte_serialize(session.as_bytes()).collect::<String>();
    let identity = format!("{operation}/{escaped}/{generation}");
    format!("{TAKEOVER_RESTORE_REQUEST_PREFIX}{:x}", Sha256::digest(identity))
}

pub(crate) fn reserve_takeover_restore(
    session: &str, request_id: &str, generation: Option<u64>, updated_at: Option<&str>,
) -> anyhow::Result<DispatchPermit> {
    Store::configured()?.ok_or(Hold { operation_id: None })?
        .reserve_takeover_restore(session, request_id, generation, updated_at)
}

pub(crate) fn reserve_completion_write() -> anyhow::Result<DispatchPermit> {
    match Store::configured()? {
        Some(store) => store.reserve_completion_write(),
        None => Ok(DispatchPermit { _lease: None, _account_admission: None }),
    }
}

/// A background worker can leave its source record untouched and retry on
/// its ordinary tick. Configuration/I/O failures remain visible to callers.
pub fn reserve_background_dispatch() -> anyhow::Result<Option<DispatchPermit>> {
    match reserve_dispatch() {
        Ok(permit) => Ok(Some(permit)),
        Err(error) if error.is::<Hold>() => Ok(None),
        Err(error) => Err(error),
    }
}

impl Store {
    pub(super) fn reserve_takeover_restore(
        &self, session: &str, request_id: &str, generation: Option<u64>, updated_at: Option<&str>,
    ) -> anyhow::Result<DispatchPermit> {
        let lease = self.try_dispatch_lock(false)?;
        let state = self.read()?;
        let operation = state.operation.as_ref().ok_or(Hold { operation_id: None })?;
        let hold = || Hold { operation_id: Some(operation.operation_id) };
        // The worker activates the marker while it holds the supervisor lease.
        // The request must also carry this operation's exact stopped binding.
        let active = *ACTIVE_TAKEOVER_RESTORE.lock().unwrap_or_else(|error| error.into_inner());
        if active != Some(operation.operation_id)
            || !operation.can_recover_runtimes_after_takeover()
            || !operation.restoration_cohort.contains(session)
            || !operation.confirmed_stops.get(session).is_some_and(|stop| {
                generation == Some(stop.generation) && updated_at == Some(stop.updated_at.as_str())
                    && request_id == takeover_restore_request_id(operation.operation_id, session, stop.generation)
            })
        {
            return Err(hold().into());
        }
        Ok(DispatchPermit { _lease: Some(lease.ok_or_else(hold)?), _account_admission: None })
    }

    pub(crate) fn reserve_completion_write(&self) -> anyhow::Result<DispatchPermit> {
        use super::Phase;
        let lease = self.try_dispatch_lock(false)?;
        let state = self.read()?;
        if let Some(op) = state.operation.filter(|op| {
            matches!(op.phase, Phase::Snapshotting | Phase::Applying | Phase::Verifying | Phase::Recovering)
        }) {
            return Err(Hold { operation_id: Some(op.operation_id) }.into());
        }
        let lease = lease.ok_or(Hold { operation_id: None })?;
        Ok(DispatchPermit { _lease: Some(lease), _account_admission: None })
    }

    pub(crate) fn reserve_claimed_bus_message(
        &self,
        source: super::inbox::Source,
        recipient: &str,
        generation: u64,
        event_id: &str,
        canonical_request: Option<&serde_json::Value>,
    ) -> anyhow::Result<Option<DispatchPermit>> {
        let Some(lease) = self.try_dispatch_lock(false)? else {
            return Ok(None);
        };
        let state = self.read()?;
        let Some(op) = state
            .operation
            .filter(|op| op.phase == super::Phase::Releasing)
        else {
            return Ok(None);
        };
        if !op.sessions.iter().any(|session| {
            session.session_id == recipient
                && session.generation == Some(generation)
                && session.status == super::SessionStatus::Ready
        }) {
            return Ok(None);
        }
        Ok(self
            .claimed_input(op.operation_id, source, recipient, generation, event_id)?
            .is_some_and(|input| {
                !input.expired_quota(chrono::Utc::now())
                    && canonical_request.is_none_or(|request| {
                        if source == super::inbox::Source::Quota {
                            request == &input.payload["text"]
                        } else if source == super::inbox::Source::TemplateSchedule {
                            request == &input.payload["requestId"]
                        } else {
                            request == &input.payload
                        }
                    })
            })
            .then_some(DispatchPermit {
                _lease: Some(lease),
                _account_admission: None,
            }))
    }

    pub(crate) fn reserve_dispatch(&self) -> anyhow::Result<DispatchPermit> {
        self.reserve_dispatch_for_restore(None)
    }

    pub(crate) fn reserve_dispatch_for_restore(
        &self,
        restoring: Option<&str>,
    ) -> anyhow::Result<DispatchPermit> {
        self.reserve_dispatch_for(None, restoring)
    }

    pub(super) fn reserve_dispatch_for(
        &self,
        recipient: Option<&str>,
        restoring: Option<&str>,
    ) -> anyhow::Result<DispatchPermit> {
        let lease = self.try_dispatch_lock(false)?;
        // Observe the durable phase after taking the shared lease. Work
        // admitted before the epoch is visible to the supervisor's exclusive
        // lock until it finishes. New work cannot pass the durable phase.
        let state = self.read()?;
        if let Some(op) = state.operation.filter(|op| !op.phase.terminal()) {
            let selected = restoring.is_some_and(|session| op.restoration_cohort.contains(session));
            let restoring_allowed = selected && matches!(op.phase,
                super::Phase::Restoring | super::Phase::Releasing | super::Phase::Recovering);
            let recipient_released = match recipient {
                Some(id) if op.phase == super::Phase::Releasing => {
                    !self.recipient_has_pending(op.operation_id, id)?
                }
                _ => false,
            };
            if !restoring_allowed && !recipient_released {
                return Err(Hold { operation_id: Some(op.operation_id) }.into());
            }
        }
        let lease = lease.ok_or(Hold { operation_id: None })?;
        Ok(DispatchPermit {
            _lease: Some(lease),
            _account_admission: None,
        })
    }
}

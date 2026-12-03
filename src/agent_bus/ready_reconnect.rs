//! In-process permission for a synchronous Ready reconnect callback.
use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

use crate::management::v2::session_coordination::session_lane;
use crate::session::model::{CutexAppServerRuntimeBinding, CutexSessionRecord};
use uuid::Uuid;

use super::model::{AgentBusAgent, AgentBusRegisterRequest};

thread_local! {
    static SENDING: RefCell<Option<ReadyReconnect>> = const { RefCell::new(None) };
}

type Entry = Arc<Mutex<Option<ReadyReconnect>>>;

fn active() -> &'static Mutex<HashMap<Uuid, Entry>> {
    static ACTIVE: OnceLock<Mutex<HashMap<Uuid, Entry>>> = OnceLock::new();
    ACTIVE.get_or_init(Mutex::default)
}

pub(crate) fn consume<T>(
    ticket: Option<Uuid>,
    effect: impl FnOnce(Option<&ReadyReconnect>) -> anyhow::Result<T>,
) -> anyhow::Result<T> {
    let Some(ticket) = ticket else {
        return effect(None);
    };
    let entry = active()
        .lock()
        .map_err(|_| anyhow::anyhow!("Ready reconnect registry poisoned"))?
        .get(&ticket)
        .cloned();
    let Some(entry) = entry else {
        return effect(None);
    };
    let mut guard = entry
        .lock()
        .map_err(|_| anyhow::anyhow!("Ready reconnect permit poisoned"))?;
    let permit = guard.take();
    // Hold the guard until publication finishes. If the client has timed
    // out, it still owns the session lane while it waits for this commit.
    effect(permit.as_ref())
}

pub(crate) fn sending_ticket(request: &AgentBusRegisterRequest) -> anyhow::Result<Option<Ticket>> {
    let permit = SENDING.with_borrow(|permit| {
        permit
            .as_ref()
            .filter(|permit| request.id == permit.runtime_id && request.pid == permit.binding.pid)
            .cloned()
    });
    let Some(permit) = permit else {
        return Ok(None);
    };
    anyhow::ensure!(
        session_lane(&permit.session)?.held_by_current_thread(),
        "Ready reconnect no longer owns the session lane"
    );
    let id = Uuid::new_v4();
    let entry = Arc::new(Mutex::new(Some(permit)));
    active()
        .lock()
        .map_err(|_| anyhow::anyhow!("Ready reconnect registry poisoned"))?
        .insert(id, entry.clone());
    Ok(Some(Ticket {
        id,
        entry,
        _sender_thread: std::marker::PhantomData,
    }))
}

#[derive(Clone)]
pub struct ReadyReconnect {
    session: String,
    generation: u64,
    runtime_id: String,
    binding: CutexAppServerRuntimeBinding,
}

impl ReadyReconnect {
    /// Only the thread that owns the session lane can lend it to its callback.
    pub fn during<T>(
        record: &CutexSessionRecord,
        effect: impl FnOnce() -> anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        if !session_lane(&record.cutex_session_id)?.held_by_current_thread() {
            return effect();
        }
        anyhow::ensure!(
            SENDING.with_borrow(Option::is_none),
            "nested Ready reconnect callback"
        );
        let permit = Self {
            session: record.cutex_session_id.clone(),
            generation: record.runtime_generation,
            runtime_id: record
                .current_runtime_agent_id
                .clone()
                .ok_or_else(|| anyhow::anyhow!("Ready reconnect runtime identity missing"))?,
            binding: record
                .app_server_runtime
                .clone()
                .ok_or_else(|| anyhow::anyhow!("Ready reconnect binding missing"))?,
        };
        struct Scope;
        impl Drop for Scope {
            fn drop(&mut self) {
                SENDING.replace(None);
            }
        }
        SENDING.replace(Some(permit));
        let _scope = Scope;
        effect()
    }

    pub fn matches(&self, record: &CutexSessionRecord, agent: &AgentBusAgent) -> bool {
        self.session == record.cutex_session_id
            && self.generation == record.runtime_generation
            && self.runtime_id == agent.id
            && record.current_runtime_agent_id.as_deref() == Some(self.runtime_id.as_str())
            && self.binding.pid == agent.pid
            && record.runtime_pid == Some(self.binding.pid)
            && record.app_server_runtime.as_ref() == Some(&self.binding)
            && record.app_server_launch_claim_id.is_none()
    }
}

pub(crate) struct Ticket {
    pub(crate) id: Uuid,
    entry: Entry,
    _sender_thread: std::marker::PhantomData<std::rc::Rc<()>>,
}

impl Drop for Ticket {
    fn drop(&mut self) {
        // If a client timed out after the callback began, finish its roster
        // commit before the caller can release the original session lane.
        self.entry
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .take();
        active()
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .remove(&self.id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn occurrence() -> (CutexSessionRecord, AgentBusRegisterRequest, AgentBusAgent) {
        let mut record = CutexSessionRecord::new(
            format!("cutex.{}", Uuid::new_v4()),
            None,
            "test-host".into(),
            std::env::temp_dir().to_string_lossy().into_owned(),
            None,
        )
        .unwrap();
        record.runtime_generation = 3;
        record.runtime_pid = Some(42);
        record.current_runtime_agent_id = Some("stock.fixture".into());
        record.app_server_runtime = Some(
            serde_json::from_value(json!({
                "transport": "unix_socket", "endpoint": "unix:///private/socket",
                "pid": 42, "runtime_dir": "/private", "diagnostic_journal_path": "/private/journal",
                "schema_version": "test", "schema_sha256": "a".repeat(64),
                "started_at": "2026-10-01T00:00:00Z"
            }))
            .unwrap(),
        );
        let request: AgentBusRegisterRequest = serde_json::from_value(json!({
            "id": "stock.fixture", "name": "Fixture", "profile": "fixture",
            "cwd": record.cwd, "pid": 42
        }))
        .unwrap();
        let agent = crate::agent_bus::groups::agent_from_register_request(request.clone(), 0);
        (record, request, agent)
    }

    #[test]
    fn ready_reconnect_ticket_is_one_use_and_rejects_replacement_occurrences() {
        let (record, request, agent) = occurrence();
        let lane = session_lane(&record.cutex_session_id).unwrap();
        let _reservation = lane.reserve().unwrap();
        ReadyReconnect::during(&record, || {
            let ticket = sending_ticket(&request)?.unwrap();
            let id = ticket.id;
            std::thread::scope(|scope| {
                scope
                    .spawn(|| {
                        consume(Some(id), |permit| {
                            let permit = permit.unwrap();
                            assert!(permit.matches(&record, &agent));

                            let mut changed = record.clone();
                            changed.runtime_generation += 1;
                            assert!(!permit.matches(&changed, &agent));
                            let mut changed = record.clone();
                            let mut wrong_pid = agent.clone();
                            wrong_pid.pid += 1;
                            changed.runtime_pid = Some(wrong_pid.pid);
                            changed.app_server_runtime.as_mut().unwrap().pid = wrong_pid.pid;
                            assert!(!permit.matches(&changed, &wrong_pid));
                            let mut reused_pid = record.clone();
                            reused_pid.app_server_runtime.as_mut().unwrap().started_at =
                                "2026-10-02T00:00:00Z".into();
                            assert!(!permit.matches(&reused_pid, &agent));
                            Ok(())
                        })
                    })
                    .join()
                    .unwrap()
            })?;
            consume(Some(id), |permit| {
                assert!(permit.is_none());
                Ok(())
            })
        })
        .unwrap();
    }

    #[test]
    fn ready_reconnect_revokes_unconsumed_tickets_on_timeout_and_unwind() {
        let (record, request, _) = occurrence();
        let lane = session_lane(&record.cutex_session_id).unwrap();
        let mut dropped = None;
        for panic in [false, true] {
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _reservation = lane.reserve().unwrap();
                ReadyReconnect::during(&record, || -> anyhow::Result<()> {
                    let ticket = sending_ticket(&request)?.unwrap();
                    dropped = Some(ticket.id);
                    if panic {
                        panic!("fixture sender unwinds while holding the lane");
                    }
                    Err(std::io::Error::from(std::io::ErrorKind::TimedOut).into())
                })
            }));
            if panic {
                assert!(result.is_err());
            } else {
                assert!(result.unwrap().is_err());
            }
            consume(dropped, |permit| {
                assert!(permit.is_none());
                Ok(())
            })
            .unwrap();
            assert!(active().lock().unwrap().get(&dropped.unwrap()).is_none());
            if panic {
                // The original reservation deliberately poisons the lane on
                // unwind. Revoking the ticket never clears that protection.
                assert!(matches!(
                    lane.try_lock(),
                    Err(crate::management::v2::session_coordination::ReservationError::Poisoned)
                ));
            } else {
                assert!(lane.try_lock().is_ok());
            }
            assert!(sending_ticket(&request).unwrap().is_none());
        }
    }
}

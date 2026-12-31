//! Busy wake scheduling is presentation metadata, not delivery evidence.
//! The existing admission projection supplies policy/holds/frozen timing.
use serde::{Deserialize, Serialize};
use serde_json::Value;
use crate::agent_bus::busy_delivery::{self, Capability};
use super::input_ledger::{self as il, InputKind, InputLedger, InputRecord, Expect};

use crate::app_server::manager::AppServerManagedRuntimeStatus as Observer;
use crate::session::model::CutexSessionRecord as Record;

pub(super) fn observer_matches(record: &Record, status: &Observer) -> bool {
    status.cutex_session_id == record.cutex_session_id
        && status.runtime_generation == record.runtime_generation
        && Some(status.thread_id.as_str()) == record.app_server_thread_id()
}

/// Missing and disconnected observers may be repaired. An unreadable observer
/// or one referring to a different occurrence grants no such permission.
pub fn owner_queue_disconnected(
    record: &Record,
    status: anyhow::Result<Option<Observer>>,
) -> anyhow::Result<bool> {
    let status = status?;
    if !record.is_active() || record.runtime_generation == 0 || record.app_server_thread_id().is_none()
        || record.claude_session.is_some() || record.dsh_session.is_some()
        || record.app_server_launch_claim_id.is_some()
        || status.is_some_and(|s| s.connected || !observer_matches(record, &s))
    {
        return Ok(false);
    }
    crate::session::runtime_stop::permits_queue_reconnect(&record.cutex_session_id, record.runtime_generation)
}

#[derive(Clone, Copy)]
pub enum OwnerQueueError { Observation, Reconnect }

type ErrorKey = (String, u64, String);
type Errors = std::collections::HashMap<ErrorKey, (std::time::Instant, OwnerQueueError)>;
static ERRORS: std::sync::OnceLock<std::sync::Mutex<Errors>> = std::sync::OnceLock::new();
const ERROR_AGE: std::time::Duration = std::time::Duration::from_secs(90);

fn error_key(record: &Record) -> Option<ErrorKey> {
    Some((record.cutex_session_id.clone(), record.runtime_generation, record.app_server_thread_id()?.into()))
}

/// Transient observer diagnostics only. Neither native delivery nor the
/// durable ledger can be advanced by updating one of these entries.
pub fn owner_queue_error(record: &Record, error: Option<OwnerQueueError>) {
    let Some(key) = error_key(record) else { return };
    let Ok(mut errors) = ERRORS.get_or_init(Default::default).lock() else { return };
    if let Some(error) = error {
        if errors.len() >= 1024 && !errors.contains_key(&key) {
            if let Some(oldest) = errors.iter().min_by_key(|(_, (at, _))| at).map(|(k, _)| k.clone()) {
                errors.remove(&oldest);
            }
        }
        errors.insert(key, (std::time::Instant::now(), error));
    } else {
        errors.remove(&key);
    }
}

pub(super) fn owner_queue_error_code(record: &Record) -> Option<&'static str> {
    let errors = ERRORS.get()?.lock().ok()?;
    if errors.is_empty() { return None; }
    let (at, error) = errors.get(&error_key(record)?)?;
    (at.elapsed() < ERROR_AGE).then_some(match error {
        OwnerQueueError::Observation => "owner_queue_observation_unavailable",
        OwnerQueueError::Reconnect => "owner_queue_reconnect_failed",
    })
}

pub const CAPABILITY: &str = "input-skip-wait-v1";
pub const METHOD: &str = "cutex/input/skipWait";

pub(super) fn skip_wait(ledger: &InputLedger, session: &str, params: &Value)
    -> Result<Value, super::user_input::UserInputExecutionError> {
    let bus = super::agent_bus_state::agent_bus_message_repository().map_err(super::server::persistence_user_input_error)?;
    skip_wait_with(ledger, bus, session, params, || busy_delivery::for_session(session))
}

pub(super) fn skip_wait_with(ledger: &InputLedger, bus: &super::agent_bus_state::AgentBusMessageRepository,
    session: &str, params: &Value, capability: impl FnOnce() -> Capability)
    -> Result<Value, super::user_input::UserInputExecutionError> {
    use super::agent_bus_state::SkipWaitSource;
    use super::server::{exact_params, required_safe_integer_param, required_string_param};
    use serde_json::json;
    let error = |code, message: &str| il::route_error(code, message.into(), false);
    let not_waiting = || error("input_not_waiting", "This input is no longer an unfrozen wake waiting for the current turn.");
    let params = exact_params(params, &["inputId", "expectedRev"])?;
    let id = required_string_param(params, "inputId")?.to_owned();
    let rev = required_safe_integer_param(params, "expectedRev")?;
    if rev == 0 { return Err(error("invalid_request", "expectedRev must be positive.")); }
    let lane = super::user_input::session_input_lock(session).map_err(super::server::persistence_user_input_error)?;
    let _lane = lane.lock().map_err(|_| il::route_error("event_persistence_unavailable", "Session input lock unavailable.".into(), true))?;
    let read = || -> Result<_, super::user_input::UserInputExecutionError> {
        let result = ledger.get(session, std::slice::from_ref(&id)).map_err(il::ledger_error)?;
        let record = result.records.into_iter().next().ok_or_else(|| error("input_not_found", "Input not found."))?;
        Ok((result.ledger_epoch, result.state_revision, record))
    };
    let (epoch, state_revision, record) = read()?;
    let response = |epoch, state_revision, outcome, record: InputRecord| {
        json!({"ledgerEpoch":epoch,"stateRevision":state_revision,"outcome":outcome,"record":record})
    };
    if !wake_kind(&record) ||
        record.intent.delivery_mode.is_none_or(|mode| mode == il::DeliveryMode::Passive) {
        return Err(not_waiting());
    }
    let source = bus.owner_skip_wait_source(session, &id).map_err(super::server::persistence_user_input_error)?;
    let (outcome, at) = if let SkipWaitSource::NextStep(Some(at)) = source {
        ("alreadyNextStep", at)
    } else {
        if record.state != il::InputState::Waiting || source == SkipWaitSource::Unavailable ||
            record.wake_schedule.as_ref().is_some_and(|schedule| schedule.held.is_some()) {
            return Err(not_waiting());
        }
        if capability() != Capability::Soon ||
            record.wake_schedule.as_ref().is_some_and(|schedule| schedule.capability != Capability::Soon) {
            return Err(error("input_skip_wait_unsupported", "The runtime cannot receive this input at its next tool call."));
        }
        let schedule = record.wake_schedule.as_ref().ok_or_else(not_waiting)?;
        if schedule.timing == "nextStep" || source == SkipWaitSource::NextStep(None) {
            return Ok(response(epoch, state_revision, "alreadyNextStep", record));
        }
        if schedule.timing != "afterTurn" { return Err(not_waiting()); }
        if record.rev != rev {
            let mut conflict = error("input_revision_conflict", "The input changed before the request.");
            conflict.details = json!({"inputId":id,"currentRev":record.rev});
            return Err(conflict);
        }
        match bus.set_owner_skip_wait(session, &id).map_err(super::server::persistence_user_input_error)? {
            SkipWaitSource::Applied(at) => ("nextStep", at),
            SkipWaitSource::NextStep(Some(at)) => ("alreadyNextStep", at),
            SkipWaitSource::NextStep(None) => return Ok(response(epoch, state_revision, "alreadyNextStep", record)),
            _ => return Err(not_waiting()),
        }
    };
    super::admission::changed(session);
    // The Bus marker is authoritative. Reconcile a lost projection or a CAS
    // against a concurrent observer without rolling back that durable choice.
    for _ in 0..3 {
        let (epoch, state_revision, record) = read()?;
        let Some(mut schedule) = record.wake_schedule.clone().filter(|schedule|
            record.state == il::InputState::Waiting && schedule.held.is_none() && schedule.timing == "afterTurn") else {
            return Ok(response(epoch, state_revision, outcome, record));
        };
        schedule.timing = "nextStep".into();
        schedule.next_step_at = Some(at.to_rfc3339());
        match ledger.annotate_wake_schedule(session, &id, Expect::rev(record.rev), Some(schedule)) {
            Ok(change) => {
                il::publish(&change).map_err(super::server::persistence_user_input_error)?;
                let (epoch, state_revision, record) = read()?;
                return Ok(response(epoch, state_revision, outcome, record));
            }
            Err(il::LedgerError::Conflict { .. }) => continue,
            Err(error) => return Err(il::ledger_error(error)),
        }
    }
    super::input_ledger_settle::mark_dirty(session);
    let (epoch, state_revision, record) = read()?;
    Ok(response(epoch, state_revision, outcome, record))
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WakeSchedule {
    pub next_step_at: Option<String>,
    pub wait_secs: Option<f64>,
    pub capability: Capability,
    pub timing: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub held: Option<String>,
}

fn wake_kind(record: &InputRecord) -> bool {
    matches!(record.kind, InputKind::AgentMessage | InputKind::PeerMessage | InputKind::Alarm)
        || (record.kind == InputKind::SystemNotice
            && record.sender.id == crate::personal_assistants::crosshost_notice::SOURCE)
}

fn pending_wake(record: &InputRecord) -> bool {
    wake_kind(record) && record.intent.delivery_mode.is_some_and(|mode| mode != il::DeliveryMode::Passive)
        && !record.state.is_settled() && !il::shown_to_agent(record)
}

pub fn project(record: &InputRecord, busy: bool, capability: Capability,
    row: Option<&super::admission::AdmissionNextStep>, wait: Option<std::time::Duration>, held: Option<&str>) -> Option<WakeSchedule> {
    if !busy || !pending_wake(record) { return None; }
    let row = row?;
    let held = held.map(str::to_string).or_else(|| row.held.clone()).or_else(|| row.wait_reason.clone());
    let soon = capability == Capability::Soon;
    Some(WakeSchedule {
        next_step_at: (soon && held.is_none()).then(|| row.next_step_at.clone()).flatten(),
        wait_secs: wait.map(|wait| wait.as_secs_f64()), capability,
        timing: if soon { row.timing.clone() } else { "afterTurn".into() }, held,
    })
}

fn pending_job(record: &InputRecord) -> bool {
    record.sender.kind == il::SenderKind::JobService && record.state == il::InputState::Waiting
        && matches!(record.reason.as_deref(), Some("afterTurn" | "resultCoalescing"))
}

/// An idle session can still be collecting job results. Reflect the same
/// eligibility boundary as the scheduler without changing delivery intent.
pub(super) fn job_window(
    record: &InputRecord,
    row: Option<&super::admission::AdmissionNextStep>,
) -> Option<il::Next> {
    if !pending_job(record) { return None; }
    let due = row.filter(|r| r.wait_reason.as_deref() == Some("resultCoalescing"))
        .and_then(|r| r.next_step_at.as_deref()?.parse::<chrono::DateTime<chrono::Utc>>().ok());
    let reason = if due.is_some() { "resultCoalescing" } else { "afterTurn" };
    let previous = record.deadline.as_deref().and_then(|d| d.parse::<chrono::DateTime<chrono::Utc>>().ok());
    if record.reason.as_deref() == Some(reason) && previous == due { return None; }
    Some(il::Next::waiting(reason).deadline(due).stalled(None))
}

/// Called after C5's delivery projection, outside ledger/bus/authority locks.
/// A changed annotation uses the ordinary transactional outbox + CAS; equal
/// annotations consume no revision. State, receipt, intent and deadlines stay.
pub fn refresh(ledger: &InputLedger, session: &str, delivery: &Value) {
    refresh_and_check_open(ledger,session,delivery);
}

/// Reuse the wake pass's list to skip two more empty reads. A failed read,
/// or a list with any live records, keeps the usual fresh CAS checks.
pub(super) fn refresh_and_check_open(ledger:&InputLedger,session:&str,delivery:&Value)->bool {
    let mut open=true;
    let result = (|| -> anyhow::Result<()> {
        let records = ledger.list(session, il::ListQuery { since_revision: None, include_settled_secs: 0 })?.records;
        open=records.iter().any(|record| !record.state.is_settled());
        if !records.iter().any(|row| pending_wake(row) || pending_job(row) || row.wake_schedule.is_some()) { return Ok(()); }
        let capability = busy_delivery::for_session(session);
        let busy = delivery.get("runtimeConnected") == Some(&Value::Bool(true)) && !delivery["turn"].is_null();
        let asks = crate::asks::store::AskStore::open_default()?.overview(crate::asks::overview::Scope::Admission)?;
        let rows = super::agent_bus_state::agent_bus_message_repository()?.pending_admission_messages(session, &asks)?;
        let wait = crate::agent_bus::delivery::wake_busy_wait();
        let held = delivery.get("reason").and_then(Value::as_str).filter(|_| delivery["state"] == "held");
        for record in records {
            let row = rows.iter().find(|row| row.id == record.input_id);
            if let Some(next) = job_window(&record, row) {
                match ledger.transition(session, &record.input_id, Expect::rev(record.rev), next) {
                    Ok(change) => il::publish(&change)?,
                    Err(il::LedgerError::Conflict { .. } | il::LedgerError::NotFound) => {}
                    Err(error) => return Err(error.into()),
                }
                continue;
            }
            let schedule = project(&record, busy, capability, row, wait, held);
            if record.wake_schedule == schedule { continue; }
            match ledger.annotate_wake_schedule(session, &record.input_id, Expect { rev: Some(record.rev) }, schedule) {
                Ok(change) => il::publish(&change)?,
                Err(il::LedgerError::Conflict { .. } | il::LedgerError::NotFound) => {},
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    })();
    if let Err(error) = result { eprintln!("cutex wake schedule {session}: {error:#}"); return true; }
    open
}

//! Busy wake scheduling is presentation metadata, not delivery evidence.
//! The existing admission projection supplies policy/holds/frozen timing.
use serde::{Deserialize, Serialize};
use serde_json::Value;
use crate::agent_bus::busy_delivery::{self, Capability};
use super::input_ledger::{self as il, InputKind, InputLedger, InputRecord, Expect};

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
    if !matches!(record.kind, InputKind::AgentMessage | InputKind::PeerMessage | InputKind::Alarm) ||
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

fn pending_wake(record: &InputRecord) -> bool {
    matches!(record.kind, InputKind::AgentMessage | InputKind::PeerMessage | InputKind::Alarm)
        && record.intent.delivery_mode.is_some_and(|mode| mode != il::DeliveryMode::Passive)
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

/// Called after C5's delivery projection, outside ledger/bus/authority locks.
/// A changed annotation uses the ordinary transactional outbox + CAS; equal
/// annotations consume no revision. State, receipt, intent and deadlines stay.
pub fn refresh(ledger: &InputLedger, session: &str, delivery: &Value) {
    let result = (|| -> anyhow::Result<()> {
        let records = ledger.list(session, il::ListQuery { since_revision: None, include_settled_secs: 0 })?.records;
        if !records.iter().any(|row| pending_wake(row) || row.wake_schedule.is_some()) { return Ok(()); }
        let capability = busy_delivery::for_session(session);
        let busy = delivery.get("runtimeConnected") == Some(&Value::Bool(true)) && !delivery["turn"].is_null();
        let asks = crate::asks::store::AskStore::open_default()?.shared()?;
        let rows = super::agent_bus_state::agent_bus_message_repository()?.pending_admission_messages(session, &asks)?;
        let wait = crate::agent_bus::delivery::wake_busy_wait();
        let held = delivery.get("reason").and_then(Value::as_str).filter(|_| delivery["state"] == "held");
        for record in records {
            let schedule = project(&record, busy, capability, rows.iter().find(|row| row.id == record.input_id), wait, held);
            if record.wake_schedule == schedule { continue; }
            match ledger.annotate_wake_schedule(session, &record.input_id, Expect { rev: Some(record.rev) }, schedule) {
                Ok(change) => il::publish(&change)?,
                Err(il::LedgerError::Conflict { .. } | il::LedgerError::NotFound) => {},
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    })();
    if let Err(error) = result { eprintln!("cutex wake schedule {session}: {error:#}"); }
}

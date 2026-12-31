//! Durable whole-agent pause. This is deliberately independent of
//! `asks::control`: the older asks pause remains delegation-only.

use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::{json, Value};

use super::now_rfc3339;
use super::store::{ActionLookup, AgentPause, AgentPauseAt, AgentPausePhase, AskError, AskState, AskStore, HeldToolCall};

mod evidence;
pub use evidence::MaintenanceEvidence;
pub(crate) use evidence::{KitProcesses, Registration};
mod layers;
pub use layers::MaintenancePause;
pub(crate) use layers::{maintenance_layer_id, reasons};

pub const PAUSE_METHOD: &str = "cutex/agent/pause";
pub const RESUME_METHOD: &str = "cutex/agent/resume";
pub const CHANGED_EVENT: &str = "cutex/agent/pauseChanged";
pub(crate) const PA_ACTOR: &str = "personalAssistant";

pub fn is_paused(state: &AskState, session: &str) -> bool {
    state.presence.get(session).is_some_and(|presence| presence.agent_pause.is_some())
        || super::project_control::is_paused(state, session)
}

pub fn view(pause: Option<&AgentPause>) -> Value {
    pause.map_or(Value::Null, |pause| {
        serde_json::to_value(pause).expect("agent pause serializes")
    })
}

pub(super) fn emit(state: &mut AskState, session: &str) {
    let pause = view(state.presence.get(session).and_then(|presence| presence.agent_pause.as_ref()));
    state.notice(
        CHANGED_EVENT,
        vec![session.to_string()],
        json!({"agentPause": pause}),
    );
}

/// Install the gate immediately. The already-running turn is never
/// interrupted; it is the only turn allowed to finish behind this gate.
pub fn pause(
    state: &mut AskState,
    session: &str,
    by: &str,
    by_session: Option<&str>,
    now: DateTime<Utc>,
) -> Value {
    pause_with_id(state, session, by, by_session, now, None)
}

pub(crate) fn pause_with_id(
    state: &mut AskState,
    session: &str,
    by: &str,
    by_session: Option<&str>,
    now: DateTime<Utc>,
    pause_id: Option<&str>,
) -> Value {
    let presence = state.presence.entry(session.to_string()).or_default();
    let maintenance = by == "owner" && by_session.is_none()
        && pause_id.is_some_and(|id| id.starts_with(MAINTENANCE_PAUSE_PREFIX));
    if let Some(existing) = presence.agent_pause.as_ref() {
        if maintenance {
            if let Some(current) = layers::maintenance(presence) {
                return json!({"agentPause": view(Some(&current)), "changed": false});
            }
            presence.maintenance_evidence = None;
            presence.maintenance_pause = Some(MaintenancePause {
                pause_id: pause_id.unwrap().into(), requested_at: now_rfc3339(now),
            });
            let layer = layers::maintenance(presence);
            emit(state,session);
            return json!({"agentPause": view(layer.as_ref()), "changed": true});
        }
        if !is_maintenance_pause(existing) {
            // A plain owner pause request on a quota-guard pause takes it over:
            // the guard's resume (bound to its pause ID) then no longer lifts
            // it. A request with its own ID (an incoming review) borrows the
            // guard pause instead, so closing the review leaves it in place.
            let guard = |id: Option<&str>| id.is_some_and(crate::management::v2::quota_guard::is_guard_pause_id);
            if by == "owner" && by_session.is_none() && pause_id.is_none() && guard(existing.pause_id.as_deref()) {
                let mut primary = existing.clone();
                primary.pause_id = Some(pause_id.map(str::to_owned).unwrap_or_else(|| uuid::Uuid::new_v4().to_string()));
                primary.by_cutex_session_id = by_session.map(str::to_owned);
                primary.requested_at = now_rfc3339(now);
                primary.paused_at = (primary.phase == AgentPausePhase::Paused).then(|| primary.requested_at.clone());
                super::automatic_gate::replace_individual(presence, primary);
                let result = view(presence.agent_pause.as_ref());
                emit(state, session);
                return json!({"agentPause": result, "changed": true});
            }
            return json!({"agentPause": view(Some(existing)), "changed": false});
        }
        presence.maintenance_pause = Some(MaintenancePause {
            pause_id: existing.pause_id.clone().unwrap(), requested_at: existing.requested_at.clone(),
        });
        let mut primary = existing.clone();
        primary.pause_id = Some(pause_id.map(str::to_owned).unwrap_or_else(|| uuid::Uuid::new_v4().to_string()));
        primary.by = by.to_owned();
        primary.by_cutex_session_id = by_session.map(str::to_owned);
        primary.requested_at = now_rfc3339(now);
        primary.paused_at = (primary.phase == AgentPausePhase::Paused).then(|| primary.requested_at.clone());
        super::automatic_gate::replace_individual(presence,primary);
        let result = view(presence.agent_pause.as_ref());
        emit(state,session);
        return json!({"agentPause":result,"changed":true});
    }
    presence.maintenance_evidence = None;
    let busy = presence.busy;
    let at = now_rfc3339(now);
    presence.agent_pause = Some(AgentPause {
        automatic_turn_gate: None,
        cutex_session_id: session.to_string(),
        phase: if busy { AgentPausePhase::Pausing } else { AgentPausePhase::Paused },
        requested_at: at.clone(),
        paused_at: (!busy).then_some(at),
        pause_id: Some(pause_id.map(str::to_string).unwrap_or_else(|| uuid::Uuid::new_v4().to_string())),
        by: by.into(),
        by_cutex_session_id: by_session.map(str::to_string),
        at: None,
        tool_gate: None,
        held: Vec::new(),
    });
    presence.paused = true;
    super::automatic_gate::refresh(presence);
    emit(state, session);
    json!({"agentPause": view(state.presence.get(session).and_then(|presence| presence.agent_pause.as_ref())), "changed": true})
}

/// Reopen native admission/backoff without changing any explicit admission pause.
pub(super) fn resume_runtime_gate(state: &mut AskState, session: &str, now: DateTime<Utc>) -> bool {
    let runtime_gate = super::control::runtime_gate_closed(state, session);
    if super::project_control::is_paused(state, session)
        || super::control::stop_held(state, session)
        || (state.pauses.contains_key(session) && !runtime_gate)
    {
        return false;
    }
    if runtime_gate {
        return super::control::owner_resume(state, session, "resumed", now);
    }
    // Transport retry backoff has no cutex pause. Resume-now must still reach
    // the native adapter; queue_command deduplicates until it is consumed.
    let queued = super::control::gate_resume_queued(state, session);
    super::control::queue_command(state,
        super::store::RuntimeCommand::ResumeGate { cutex_session_id: session.to_string() }, now);
    !queued
}

pub fn resume(state: &mut AskState, session: &str) -> Value {
    release(state, session, false, true)
}

fn release(state: &mut AskState, session: &str, maintenance: bool, resume_runtime_failure: bool) -> Value {
    if let Some(p) = state.presence.get_mut(session) {
        if maintenance {
            p.maintenance_evidence = None;
        }
        if let Some(also) = p.maintenance_pause.take() {
            if !maintenance {
                let promoted = also.project(p.agent_pause.as_ref().expect("secondary requires gate"));
                super::automatic_gate::replace_individual(p,promoted);
            }
            p.paused = true;
            let remaining = view(p.agent_pause.as_ref());
            emit(state, session);
            return json!({"agentPause":remaining, "changed":true});
        }
        if p.agent_pause.as_ref().is_some_and(|pause| is_maintenance_pause(pause) != maintenance) {
            return json!({"agentPause":view(p.agent_pause.as_ref()), "changed":false});
        }
    }
    // Native admission or transport backoff can wait without a whole-agent pause.
    let gate_changed = (!maintenance || !state.pauses.contains_key(session))
        && (resume_runtime_failure || !super::control::runtime_gate_closed(state, session))
        && resume_runtime_gate(state, session, Utc::now());
    let asks_paused = state.pauses.contains_key(session) || super::project_control::is_paused(state, session);
    let changed = state.presence.get_mut(session).is_some_and(|presence| {
        let changed = presence.agent_pause.take().is_some();
        presence.paused = asks_paused;
        changed
    });
    if changed {
        emit(state, session);
    }
    json!({"agentPause": null, "changed": changed || gate_changed})
}

/// Reconcile the phase with actual runtime activity. Called on terminal
/// events and periodic presence refresh, so restart cannot strand `pausing`.
pub fn settle(state: &mut AskState, session: &str, busy: bool, now: DateTime<Utc>) -> bool {
    let Some(pause) = state.presence.get_mut(session).and_then(|presence| presence.agent_pause.as_mut()) else {
        return false;
    };
    if busy || pause.phase == AgentPausePhase::Paused
        || pause.automatic_turn_gate == Some(super::automatic_gate::Status::Pending) {
        return false;
    }
    pause.phase = AgentPausePhase::Paused;
    pause.paused_at = Some(now_rfc3339(now));
    emit(state, session);
    true
}

/// Most held calls listed in the pause state (the runtime bounds its own list too).
pub const MAX_HELD: usize = 64;

/// The live runtime was told about the pause (r276 tool gate): with a gate the
/// pause takes effect at its next tool call, otherwise at the end of the turn.
pub fn note_gate(state: &mut AskState, session: &str, tool_gate: bool) -> bool {
    let Some(pause) = state.presence.get_mut(session).and_then(|presence| presence.agent_pause.as_mut()) else {
        return false;
    };
    let at = if tool_gate { AgentPauseAt::ToolBoundary } else { AgentPauseAt::TurnEnd };
    if pause.tool_gate == Some(tool_gate) && pause.at == Some(at) {
        return false;
    }
    pause.tool_gate = Some(tool_gate);
    pause.at = Some(at);
    if !tool_gate {
        pause.held.clear();
    }
    emit(state, session);
    true
}

/// The runtime reported the calls it holds. The first held call completes the
/// pause (`paused`) although its turn is still open; resume lets it run.
/// Without a pause (a late report after resume) nothing changes.
pub fn note_held(state: &mut AskState, session: &str, mut held: Vec<HeldToolCall>, now: DateTime<Utc>) -> bool {
    let Some(pause) = state.presence.get_mut(session).and_then(|presence| presence.agent_pause.as_mut()) else {
        return false;
    };
    held.truncate(MAX_HELD);
    let settles = !held.is_empty() && pause.phase == AgentPausePhase::Pausing
        && pause.automatic_turn_gate != Some(super::automatic_gate::Status::Pending);
    if pause.held == held && !settles {
        return false;
    }
    if !held.is_empty() {
        pause.tool_gate = Some(true);
        pause.at = Some(AgentPauseAt::ToolBoundary);
    }
    pause.held = held;
    if settles {
        pause.phase = AgentPausePhase::Paused;
        pause.paused_at = Some(now_rfc3339(now));
    }
    emit(state, session);
    true
}

/// Return the durable gate phase to Management without waiting for Native.
pub(crate) fn pause_owner_request(
    store: &AskStore, session: &str, now: DateTime<Utc>, id: Option<&str>,
    registration: Option<Registration>,
) -> Result<Value, AskError> {
    let update_only = registration.as_ref().is_some_and(Registration::update_only);
    let result = write_intent(store, session, "owner", None, now, id, registration)?;
    if !update_only {
        super::automatic_gate::schedule_agent(store,session,&result);
    }
    Ok(result)
}

pub fn pause_in_store(
    store: &AskStore,
    session: &str,
    by: &str,
    by_session: Option<&str>,
    now: DateTime<Utc>,
) -> Result<Value, AskError> {
    pause_in_store_with_id(store, session, by, by_session, now, None)
}

pub(crate) fn pause_in_store_with_id(
    store: &AskStore,
    session: &str,
    by: &str,
    by_session: Option<&str>,
    now: DateTime<Utc>,
    pause_id: Option<&str>,
) -> Result<Value, AskError> {
    let mut result = pause_intent(store, session, by, by_session, now, pause_id)?;
    super::automatic_gate::finish_agent(store,session,&mut result);
    Ok(result)
}

pub(crate) fn pause_intent(
    store:&AskStore, session:&str, by:&str, by_session:Option<&str>, now:DateTime<Utc>, pause_id:Option<&str>,
) -> Result<Value, AskError> {
    write_intent(store, session, by, by_session, now, pause_id, None)
}

fn write_intent(
    store: &AskStore, session: &str, by: &str, by_session: Option<&str>,
    now: DateTime<Utc>, pause_id: Option<&str>, registration: Option<Registration>,
) -> Result<Value, AskError> {
    let update_only = registration.as_ref().is_some_and(Registration::update_only);
    let result = store
        .with_state(|state| {
            if let Some(registration) = registration {
                return registration.apply(state, session, pause_id, now);
            }
            let result = pause_with_id(state, session, by, by_session, now, pause_id);
            // Quota-guard pauses are lifted by the guard itself, never by a review.
            if let Some(id) = pause_id.filter(|id| !id.starts_with(MAINTENANCE_PAUSE_PREFIX)
                && !crate::management::v2::quota_guard::is_guard_pause_id(id)) {
                state.presence.get_mut(session).unwrap().review_pause_id = Some(id.into());
            }
            Ok(result)
        })
        .map_err(|error| AskError::new("persistence_unavailable", format!("{error:#}")))??;
    if !update_only {
        crate::management::v2::voice::end_for_policy(session, "paused");
    }
    Ok(result)
}

/// Reserved `pauseId` prefix of a pause the owner's maintenance kit placed.
/// The pause is still `by: "owner"`, so older builds and clients read it as an
/// owner pause; the prefix lets the kit, the desktop and Directors tell it
/// apart without a new persisted field or schema value.
pub const MAINTENANCE_PAUSE_PREFIX: &str = "maintenance:";

pub fn is_maintenance_pause(pause: &AgentPause) -> bool {
    pause.by == "owner" && pause.by_cutex_session_id.is_none()
        && pause.pause_id.as_deref().is_some_and(|id| id.starts_with(MAINTENANCE_PAUSE_PREFIX))
}

/// A fresh identity for a maintenance pause.
pub fn maintenance_pause_id() -> String {
    format!("{MAINTENANCE_PAUSE_PREFIX}{}", uuid::Uuid::new_v4())
}

/// Stable identity of one pause. Phase, `pausedAt` and live tool-gate
/// telemetry are outside the comparison: a runtime restart (an upgrade always
/// restarts runtimes) reopens the automatic-turn barrier, which clears
/// `pausedAt` and settles the same pause again at a new time. `pausedAt` is
/// still accepted from older kits and ignored.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ExpectedPause {
    requested_at: String,
    #[serde(default)]
    #[allow(dead_code)]
    paused_at: Option<String>,
    by: String,
    by_cutex_session_id: Option<String>,
    pause_id: Option<String>,
}

impl ExpectedPause {
    fn matches(&self, pause: &AgentPause) -> bool {
        // A legacy pause without an ID is identified by requestedAt, by and
        // byCutexSessionId; a pause with an ID must match that ID as well.
        self.requested_at == pause.requested_at
            && self.by == pause.by
            && self.by_cutex_session_id == pause.by_cutex_session_id
            && self.pause_id == pause.pause_id
    }
}

pub fn resume_in_store(store: &AskStore, session: &str) -> Result<Value, AskError> {
    resume_manual_in_store(store, session, None, None)
}

pub fn resume_if_current(
    store: &AskStore,
    session: &str,
    expected: &ExpectedPause,
) -> Result<Value, AskError> {
    resume_manual_in_store(store, session, Some(expected), None)
}

pub(crate) fn resume_manual_in_store(
    store: &AskStore, session: &str, expected: Option<&ExpectedPause>, owner_activity: Option<DateTime<Utc>>,
) -> Result<Value, AskError> {
    resume_in_store_checked(store, session, ResumeGuard::Manual { expected, owner_activity })
}

pub(crate) fn resume_review_pause_in_store(
    store: &AskStore, session: &str, pause_id: &str,
) -> Result<Value, AskError> {
    resume_in_store_checked(store, session, ResumeGuard::Review(pause_id))
}

/// Lift the quota guard's own pause `pause_id` (no effect on any other
/// pause). While an incoming review holds the agent (it borrowed the guard
/// pause) this refuses with `revert_review_active`; the guard retries later.
pub(crate) fn resume_guard_pause_in_store(store: &AskStore, session: &str, pause_id: &str) -> Result<Value, AskError> {
    resume_in_store_checked(store, session, ResumeGuard::QuotaGuard(pause_id))
}

/// Director `agent_resume`: lifts only a pause a Director placed. An owner
/// pause (including a maintenance pause) stays until the owner resumes it.
/// Without a whole-agent pause it behaves like the owner's resume (runtime
/// gate and backoff).
pub fn resume_director_pause_in_store(store: &AskStore, session: &str) -> Result<Value, AskError> {
    resume_in_store_checked(store, session, ResumeGuard::Director)
}

enum ResumeGuard<'a> {
    Manual { expected: Option<&'a ExpectedPause>, owner_activity: Option<DateTime<Utc>> },
    Director,
    Review(&'a str),
    /// The quota guard lifting its own pause (by ID, never during a review).
    QuotaGuard(&'a str),
}

/// Review-owned pauses can also be cancelled while still settling. The
/// durable id binds that operation to the single pause it adopted.
fn resume_review_pause(state: &mut AskState, session: &str, pause_id: &str) -> Value {
    if let Some(row) = state.presence.get_mut(session) {
        if row.review_pause_id.as_deref() == Some(pause_id) {
            row.review_pause_id = None;
        }
    }
    let current = state.presence.get(session).and_then(|row| row.agent_pause.as_ref());
    if current.and_then(|pause| pause.pause_id.as_deref()) == Some(pause_id) {
        resume(state, session)
    } else {
        json!({"agentPause": view(current), "changed": false})
    }
}

fn resume_in_store_checked(
    store: &AskStore,
    session: &str,
    guard: ResumeGuard<'_>,
) -> Result<Value, AskError> {
    // Read the legacy review database before taking the AskStore writer.
    // A racing review pins its adoption inside the same writer as the pause.
    let review = if matches!(guard, ResumeGuard::Review(_)) { None } else {
        active_review(session).map_err(|error| AskError::new("persistence_unavailable", format!("{error:#}")))?
    };
    store
        .with_state(|state| {
            let (expected, director, owner_activity) = match guard {
                ResumeGuard::Manual { expected, owner_activity } => (expected, false, owner_activity),
                ResumeGuard::Director => (None, true, None),
                ResumeGuard::Review(pause_id) => return Ok(resume_review_pause(state, session, pause_id)),
                ResumeGuard::QuotaGuard(pause_id) => {
                    let row = state.presence.get(session);
                    let current = row.and_then(|row| row.agent_pause.as_ref());
                    if current.and_then(|pause| pause.pause_id.as_deref()) != Some(pause_id) {
                        return Ok(json!({"agentPause": view(current), "changed": false}));
                    }
                    if review.is_some() || row.is_some_and(|row| row.review_pause_id.is_some()) {
                        return Err(AskError::new("revert_review_active", "an incoming review holds this agent"));
                    }
                    return Ok(resume(state, session));
                }
            };
            if director {
                let current = state.presence.get(session).and_then(|row| row.agent_pause.as_ref());
                // A Director lifts only pauses attributed to a Director.
                if let Some(pause) = current.filter(|pause| pause.by != "director") {
                    let detail = match pause.by.as_str() {
                        PA_ACTOR => "a Personal Assistant paused this agent; the same assistant or the owner can resume it",
                        "owner" => "the owner paused this agent (directly or through maintenance); only the owner can resume it",
                        _ => "the current pause requires the owner to resume it",
                    };
                    return Err(AskError::new("agent_pause_owner_only", detail));
                }
            }
            let row = state.presence.get(session);
            let maintenance = expected.and_then(|expected| expected.pause_id.as_deref())
                .is_some_and(|id| id.starts_with(MAINTENANCE_PAUSE_PREFIX));
            let secondary = maintenance.then(|| row.and_then(layers::maintenance)).flatten();
            let selected = if maintenance {secondary.as_ref()} else {row.and_then(|p| p.agent_pause.as_ref())};
            if expected.is_some_and(|e| !selected.is_some_and(|p| e.matches(p))) {
                return Err(AskError::new("agent_pause_changed", "the expected agent pause is no longer current"));
            }
            let independent = maintenance && row.is_some_and(|p| p.maintenance_pause.is_some())
                && review.as_ref().is_none_or(|r| r.actual_pause_id.as_deref() != selected.and_then(|p| p.pause_id.as_deref()));
            if !independent && (review.is_some() || row.is_some_and(|p| p.review_pause_id.is_some())) {
                return Err(AskError::new("revert_review_active", "close the active incoming review before resuming the agent"));
            }
            if let Some(at) = owner_activity {
                super::wake::record_owner_activity(state, session, at);
            }
            Ok(release(state, session, maintenance, true))
        })
        .map_err(|error| AskError::new("persistence_unavailable", format!("{error:#}")))?
}

fn active_review(session: &str) -> anyhow::Result<Option<crate::management::v2::incoming_review::Review>> {
    crate::management::v2::incoming_review::Store::open_default()?.read_review(session, None)
}

#[derive(Clone, Copy)]
pub(crate) struct PaPauseAction<'a> {
    pub actor: &'a str,
    pub target: &'a str,
    pub action_id: &'a str,
    pub request_digest: &'a str,
    /// Absent for pause. Resume requires the exact pause returned to the PA.
    pub resume_pause_id: Option<&'a str>,
}

/// Use the existing whole-agent pause and action ledger in one AskStore
/// update. Replays return the recorded outcome without restoring an old gate.
pub(crate) fn apply_pa_action<Guard>(
    store: &AskStore,
    action: PaPauseAction<'_>,
    authorize: impl Fn(&crate::agent_management::AgentManagementSnapshot) -> anyhow::Result<Guard>,
) -> anyhow::Result<Option<(Value, bool)>> {
    use super::pause_admission::{self, Admission};
    use super::store::PauseAttempt;

    store.with_prepared_pa_pause(|writer| {
        // Legacy review lookup may open or migrate its own store. New reviews
        // also pin their pause in AskStore, where resume_pa_pause checks it.
        let review = action.resume_pause_id.is_some() && active_review(action.target)?.is_some();
        match pause_admission::try_with_authority(|roster| {
            let _grant = authorize(roster)?;
            writer.apply(
                |state| {
                    anyhow::ensure!(
                        !super::project_control::is_paused_with_roster(state, action.target, roster),
                        crate::personal_assistants::Fault("member_or_project_paused"),
                    );
                    Ok(())
                },
                |state| apply_pa_action_in_state(state, &action, review, Utc::now()),
            )
        })? {
            Admission::Ready(attempt) => Ok(attempt),
            Admission::Deferred => Ok(PauseAttempt::Busy),
        }
    })
}

fn apply_pa_action_in_state(
    state: &mut AskState, action: &PaPauseAction<'_>, review: bool, now: DateTime<Utc>,
) -> (Value, bool) {
    let PaPauseAction { actor, target, action_id, request_digest, resume_pause_id } = *action;
    match state.begin_action(actor, action_id, "pa_member_pause", request_digest, now) {
        ActionLookup::Replay(value) => return (value, false),
        ActionLookup::Conflict => return (AskError::new(
            "idempotency_conflict", "this actionId was used for a different request",
        ).to_json(), false),
        ActionLookup::InFlight => return (json!({
            "ok": false, "status": "response_uncertain", "code": "outcome_unknown", "actionId": action_id,
        }), false),
        ActionLookup::New => {}
    }
    let result = match resume_pause_id {
        Some(pause_id) => resume_pa_pause(state, target, actor, pause_id, review),
        None => Ok(pause(state, target, PA_ACTOR, Some(actor), now)),
    };
    match result {
        Ok(mut value) => {
            let changed = value["changed"] == true;
            value["ok"] = json!(true);
            value["actionId"] = json!(action_id);
            value["target"] = json!(target);
            state.finish_action(actor, action_id, &value);
            (value, changed)
        }
        Err(error) => {
            state.release_action(actor, action_id);
            (error.to_json(), false)
        }
    }
}

fn resume_pa_pause(
    state: &mut AskState, target: &str, actor: &str, pause_id: &str, review: bool,
) -> Result<Value, AskError> {
    let row = state.presence.get(target);
    let current = row.and_then(|presence| presence.agent_pause.as_ref());
    if current.is_some_and(|pause| {
        pause.by != PA_ACTOR || pause.by_cutex_session_id.as_deref() != Some(actor)
    }) {
        return Err(AskError::new("agent_pause_owner_only", "this Personal Assistant did not place the current pause"));
    }
    if current.and_then(|pause| pause.pause_id.as_deref()) != Some(pause_id) {
        return Err(AskError::new("agent_pause_changed", "the expected agent pause is no longer current"));
    }
    if review || row.is_some_and(|presence| presence.review_pause_id.is_some()) {
        return Err(AskError::new("revert_review_active", "close the active incoming review before resuming the agent"));
    }
    Ok(release(state, target, false, false))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::asks::control;
    use crate::asks::model::Hold;
    use crate::asks::store::Presence;
    use crate::asks::store::tests::{new_ask, TARGET};

    #[test]
    fn pa_pause_action_replay_and_resume_are_bound_to_the_actor_and_pause() {
        let mut state = AskState::default();
        let now = Utc::now();
        let action = PaPauseAction {
            actor: "cutex.pa", target: TARGET, action_id: "pause",
            request_digest: "first", resume_pause_id: None,
        };
        let (paused, changed) = apply_pa_action_in_state(&mut state, &action, false, now);
        assert!(changed);
        assert_eq!(paused["agentPause"]["by"], PA_ACTOR);
        assert_eq!(paused["agentPause"]["byCutexSessionId"], action.actor);
        let pause_id = paused["agentPause"]["pauseId"].as_str().unwrap();
        let resume = PaPauseAction {
            actor: action.actor, target: TARGET, action_id: "resume",
            request_digest: "second", resume_pause_id: Some(pause_id),
        };
        for (probe, review, code) in [
            (PaPauseAction { actor: "cutex.other-pa", ..resume }, false, "agent_pause_owner_only"),
            (PaPauseAction { resume_pause_id: Some("old-pause"), ..resume }, false, "agent_pause_changed"),
            (PaPauseAction { ..resume }, true, "revert_review_active"),
        ] {
            let (reply, changed) = apply_pa_action_in_state(&mut state, &probe, review, now);
            assert!(!changed);
            assert_eq!(reply["code"], code);
        }

        assert!(control::runtime_gate_pause(&mut state, TARGET, 1, now));
        let (resumed, changed) = apply_pa_action_in_state(&mut state, &resume, false, now);
        assert!(changed);
        assert!(resumed["agentPause"].is_null());
        assert!(control::runtime_gate_closed(&state, TARGET));
        assert_eq!(apply_pa_action_in_state(&mut state, &action, false, now), (paused, false));
        assert!(state.presence[TARGET].agent_pause.is_none());
    }

    #[test]
    fn pa_resume_preserves_director_owner_and_maintenance_pauses() {
        let now = Utc::now();
        let maintenance = maintenance_pause_id();
        for (by, id) in [("director", None), ("owner", None), ("owner", Some(maintenance.as_str()))] {
            let mut state = AskState::default();
            let pause = pause_with_id(&mut state, TARGET, by, None, now, id);
            let attempted = PaPauseAction {
                actor: "cutex.pa", target: TARGET, action_id: "resume", request_digest: "resume",
                resume_pause_id: pause["agentPause"]["pauseId"].as_str(),
            };
            let (reply, changed) = apply_pa_action_in_state(&mut state, &attempted, false, now);
            assert!(!changed);
            assert_eq!(reply["code"], "agent_pause_owner_only");
            assert_eq!(view(state.presence[TARGET].agent_pause.as_ref()), pause["agentPause"]);
        }
    }

    #[test]
    fn review_resume_never_clears_a_borrowed_pause() {
        let mut state = AskState::default();
        let now = Utc::now();
        let earlier = pause(&mut state, TARGET, "owner", None, now);
        let borrowed = pause_with_id(&mut state, TARGET, "director", Some("cutex.director"), now, Some("review-pause"));
        assert_eq!(borrowed["agentPause"], earlier["agentPause"]);
        assert_eq!(resume_review_pause(&mut state, TARGET, "review-pause")["changed"], false);
        assert!(is_paused(&state, TARGET));
        resume(&mut state, TARGET);
        let own = pause_with_id(&mut state, TARGET, "owner", None, now, Some("review-pause"));
        assert_eq!(own["agentPause"]["pauseId"], "review-pause");
        assert_eq!(resume_review_pause(&mut state, TARGET, "review-pause")["changed"], true);
        assert!(!is_paused(&state, TARGET));
    }

    #[test]
    fn resume_without_cutex_pause_queues_native_resume_and_rearms_after_consumption() {
        for agent_paused in [false, true] {
            let mut state = AskState::default();
            if agent_paused {
                pause(&mut state, TARGET, "director", Some("cutex.director"), Utc::now());
            }
            assert!(state.pauses.is_empty());
            assert_eq!(resume(&mut state, TARGET)["changed"], true);
            assert!(!is_paused(&state, TARGET));
            assert!(control::gate_resume_queued(&state, TARGET));
            assert_eq!(state.commands.len(), 1);
            assert!(matches!(&state.commands[0].command,
                super::super::store::RuntimeCommand::ResumeGate { cutex_session_id } if cutex_session_id == TARGET));
            assert_eq!(resume(&mut state, TARGET)["changed"], false);
            assert_eq!(state.commands.len(), 1);
            state.commands.clear(); // Adapter consumed the prior explicit resume.
            assert_eq!(resume(&mut state, TARGET)["changed"], true);
            assert!(control::gate_resume_queued(&state, TARGET));
            assert_eq!(state.commands.len(), 1);
        }
    }

    #[test]
    fn resume_without_agent_pause_preserves_owner_pause_and_queues_no_command() {
        let now = Utc::now();
        let mut state = AskState::default();
        let ask = state.create_ask(new_ask("owner-pause-no-agent-pause", "work"), now).unwrap().0;
        control::owner_pause(&mut state, TARGET, now);
        let original = control::pause_json(state.pauses.get(TARGET));
        let original_hold = state.asks[&ask.ask_id].hold.clone();
        assert_eq!(resume(&mut state, TARGET)["changed"], false);
        assert_eq!(control::pause_json(state.pauses.get(TARGET)), original);
        assert_eq!(state.asks[&ask.ask_id].hold, original_hold);
        assert!(state.commands.is_empty());
    }

    #[test]
    fn resume_runtime_gate_without_agent_pause_releases_held_ask_once() {
        let now = Utc::now();
        let mut state = AskState::default();
        let ask = state.create_ask(new_ask("resume-runtime-gate", "work"), now).unwrap().0;
        assert!(control::runtime_gate_pause(&mut state, TARGET, 7, now));
        assert_eq!(state.asks[&ask.ask_id].hold,
            Some(Hold::HeldByRuntime { native: Some(control::NATIVE_GATE_CLOSED.into()) }));
        assert!(!state.presence.contains_key(TARGET));

        assert_eq!(resume(&mut state, TARGET)["changed"], true);
        assert!(!control::runtime_gate_closed(&state, TARGET));
        assert_eq!(state.asks[&ask.ask_id].hold, None);
        assert!(control::gate_resume_queued(&state, TARGET));
        assert_eq!(state.commands.len(), 1);
        assert_eq!(resume(&mut state, TARGET)["changed"], false);
        assert_eq!(state.commands.len(), 1, "repeated resume must not duplicate native commands");
    }

    #[test]
    fn resume_clears_agent_and_runtime_pauses_together() {
        let now = Utc::now();
        let mut state = AskState::default();
        pause(&mut state, TARGET, "director", Some("cutex.director"), now);
        control::runtime_gate_pause(&mut state, TARGET, 7, now);
        assert_eq!(resume(&mut state, TARGET)["changed"], true);
        assert!(!is_paused(&state, TARGET));
        assert!(!state.presence[TARGET].paused);
        assert!(state.pauses.is_empty());
        assert!(control::gate_resume_queued(&state, TARGET));
    }

    #[test]
    fn resume_preserves_explicit_admission_pauses_and_stop_holds() {
        for kind in ["ownerPause", "ownerStop", "runtimeGateWithStop"] {
            let now = Utc::now();
            let mut state = AskState::default();
            let ask = state.create_ask(new_ask(kind, "work"), now).unwrap().0;
            pause(&mut state, TARGET, "director", Some("cutex.director"), now);
            match kind {
                "ownerPause" => { control::owner_pause(&mut state, TARGET, now); }
                "ownerStop" => control::owner_stop(&mut state, TARGET, now),
                _ => {
                    control::runtime_gate_pause(&mut state, TARGET, 7, now);
                    state.pauses.get_mut(TARGET).unwrap().stop_hold = true;
                }
            }
            let original = control::pause_json(state.pauses.get(TARGET));
            let original_hold = state.asks[&ask.ask_id].hold.clone();
            assert_eq!(resume(&mut state, TARGET)["changed"], true);
            assert_eq!(control::pause_json(state.pauses.get(TARGET)), original);
            assert_eq!(state.asks[&ask.ask_id].hold, original_hold);
            assert!(state.presence[TARGET].paused);
            assert!(state.commands.is_empty(), "must not reopen a gate behind an owner hold");
            assert_eq!(resume(&mut state, TARGET)["changed"], false);
        }
    }

    #[test]
    fn gate_then_owner_pause_survives_agent_resume_and_runtime_restart() {
        let now = Utc::now();
        let mut state = AskState::default();
        let ask = state.create_ask(new_ask("gate-then-owner-pause", "work"), now).unwrap().0;
        pause(&mut state, TARGET, "director", Some("cutex.director"), now);
        assert!(control::runtime_gate_pause(&mut state, TARGET, 7, now));
        assert!(control::owner_pause(&mut state, TARGET, now));
        assert!(!control::owner_pause(&mut state, TARGET, now), "repeat owner pause is unchanged");
        let owner_pause = &state.pauses[TARGET];
        assert_eq!(owner_pause.origin.as_deref(), Some(control::ORIGIN_OWNER_PAUSE));
        assert_eq!(owner_pause.runtime_generation, None);
        assert!(!control::runtime_gate_closed(&state, TARGET));
        assert_eq!(state.asks[&ask.ask_id].hold, Some(Hold::Paused { by: super::super::model::PausedBy::Owner }));

        assert_eq!(resume(&mut state, TARGET)["changed"], true, "whole-agent pause is released");
        assert!(state.presence[TARGET].agent_pause.is_none());
        assert!(state.presence[TARGET].paused, "explicit owner admission pause remains");
        assert_eq!(state.pauses[TARGET].origin.as_deref(), Some(control::ORIGIN_OWNER_PAUSE));
        assert!(state.commands.is_empty(), "Director resume cannot reopen the owner's gate");
        assert!(!control::runtime_gate_opened(&mut state, TARGET, Some(8), "runtimeRestart", now));
        assert!(!control::runtime_gate_opened(&mut state, TARGET, None, "turnStarted", now));
        assert_eq!(state.asks[&ask.ask_id].hold, Some(Hold::Paused { by: super::super::model::PausedBy::Owner }));
        assert!(control::owner_resume(&mut state, TARGET, "resumed", now));
        assert_eq!(state.asks[&ask.ask_id].hold, None);
        assert!(control::gate_resume_queued(&state, TARGET));
    }

    #[test]
    fn runtime_gate_resume_preserves_project_pause() {
        use crate::asks::project_control::{Mode, RunControl, Scope};
        let now = Utc::now();
        let mut state = AskState::default();
        state.project_control.projects.insert("alpha".into(), RunControl {
            project_id: "alpha".into(), epoch: 1, pause_id: Some("pause-project".into()),
            requested_by: None, requested_at: Some(now), mode: Mode::AfterTurn, scope: Scope::Members,
            membership_revision: 1, excluded_session_ids: Default::default(),
            members: [TARGET.to_string()].into(), interrupt_unknown: Default::default(),
            note: None,
            notice_claimed: Default::default(),
        });
        pause(&mut state, TARGET, "director", Some("cutex.director"), now);
        control::runtime_gate_pause(&mut state, TARGET, 7, now);
        assert_eq!(resume(&mut state, TARGET)["changed"], true);
        assert!(super::super::project_control::is_paused(&state, TARGET));
        assert!(is_paused(&state, TARGET));
        assert!(state.presence[TARGET].paused);
        assert!(state.presence[TARGET].agent_pause.is_none());
        assert!(control::runtime_gate_closed(&state, TARGET), "project pause prevents native gate resume");
        assert!(state.commands.is_empty(), "must not reopen native backoff behind a project pause");
    }

    #[test]
    fn project_pause_without_agent_or_runtime_pause_queues_no_native_resume() {
        use crate::asks::project_control::{Mode, RunControl, Scope};
        let mut state = AskState::default();
        state.project_control.projects.insert("alpha".into(), RunControl {
            project_id: "alpha".into(), epoch: 1, pause_id: Some("pause-project".into()),
            requested_by: None, requested_at: Some(Utc::now()), mode: Mode::AfterTurn, scope: Scope::Members,
            membership_revision: 1, excluded_session_ids: Default::default(),
            members: [TARGET.to_string()].into(), interrupt_unknown: Default::default(),
            note: None,
            notice_claimed: Default::default(),
        });
        assert_eq!(resume(&mut state, TARGET)["changed"], false);
        assert!(super::super::project_control::is_paused(&state, TARGET));
        assert_eq!(state.project_control.projects["alpha"].pause_id.as_deref(), Some("pause-project"));
        assert!(state.commands.is_empty());
    }

    #[test]
    fn runtime_gate_resume_command_survives_store_reopen() {
        let (store, dir) = crate::asks::store::tests::temp_store("agent-resume-runtime-gate");
        store.with_state(|state| {
            control::runtime_gate_pause(state, TARGET, 7, Utc::now());
        }).unwrap();
        assert_eq!(resume_in_store(&store, TARGET).unwrap()["changed"], true);
        drop(store);
        let reopened = AskStore::at(&dir);
        let state = reopened.snapshot().unwrap();
        assert!(!control::runtime_gate_closed(&state, TARGET));
        assert!(control::gate_resume_queued(&state, TARGET));
        assert_eq!(state.commands.len(), 1);
        drop(reopened);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn conditional_resume_checks_stable_identity_in_the_store() {
        let (store, _dir) = crate::asks::store::tests::temp_store("conditional-agent-resume");
        let now = "2026-11-28T23:00:00Z".parse().unwrap();
        pause_in_store(&store, TARGET, "owner", None, now).unwrap();
        // Reproduce a pause written by the r301 predecessor.
        let legacy = store.with_state(|state| {
            let pause = state.presence.get_mut(TARGET).unwrap().agent_pause.as_mut().unwrap();
            pause.pause_id = None;
            ExpectedPause {
                requested_at: pause.requested_at.clone(),
                paused_at: pause.paused_at.clone(),
                by: pause.by.clone(),
                by_cutex_session_id: None,
                pause_id: None,
            }
        }).unwrap();

        let wrong = ExpectedPause { requested_at: "2026-11-28T23:01:00Z".into(), ..legacy };
        assert_eq!(resume_if_current(&store, TARGET, &wrong).unwrap_err().code, "agent_pause_changed");
        let director = ExpectedPause { requested_at: legacy.requested_at.clone(), by: "director".into(),
            paused_at: None, by_cutex_session_id: None, pause_id: None };
        assert_eq!(resume_if_current(&store, TARGET, &director).unwrap_err().code, "agent_pause_changed");
        let state = store.snapshot().unwrap();
        assert!(is_paused(&state, TARGET));
        assert!(state.commands.is_empty());

        // A different pausedAt (a re-settled pause) no longer blocks the match.
        let legacy = ExpectedPause { requested_at: legacy.requested_at.clone(),
            paused_at: Some("2026-11-28T23:05:00Z".into()), ..wrong };
        assert_eq!(resume_if_current(&store, TARGET, &legacy).unwrap()["changed"], true);
        let replacement = pause_in_store(&store, TARGET, "owner", None, now).unwrap();
        assert!(replacement["agentPause"]["pauseId"].is_string());
        // The replacement has the same requestedAt but a new ID: still refused.
        assert_eq!(resume_if_current(&store, TARGET, &legacy).unwrap_err().code, "agent_pause_changed");
        assert!(is_paused(&store.snapshot().unwrap(), TARGET));

        let expected: ExpectedPause = serde_json::from_value(json!({
            "requestedAt": replacement["agentPause"]["requestedAt"],
            "pausedAt": replacement["agentPause"]["pausedAt"],
            "by": "owner",
            "pauseId": replacement["agentPause"]["pauseId"],
        })).unwrap();
        assert_eq!(resume_if_current(&store, TARGET, &expected).unwrap()["changed"], true);
        assert_eq!(resume_if_current(&store, TARGET, &expected).unwrap_err().code, "agent_pause_changed");
    }

    /// r349/r350: the kit records a settled pause, then the upgrade restarts
    /// the runtime. The new generation reopens the automatic-turn barrier,
    /// which clears `pausedAt` (phase `pausing`) and later settles the same
    /// pause at a new time. The kit's conditional resume must still match.
    #[test]
    fn conditional_resume_survives_a_runtime_restart_resettle() {
        for resettle in [false, true] {
            let (store, _dir) = crate::asks::store::tests::temp_store(
                if resettle { "kit-resume-resettled" } else { "kit-resume-pausing" });
            let paused_at: DateTime<Utc> = "2026-12-20T01:00:00Z".parse().unwrap();
            let kit = pause_in_store_with_id(&store, TARGET, "owner", None, paused_at,
                Some(&maintenance_pause_id())).unwrap();
            assert_eq!(kit["agentPause"]["phase"], "paused");
            // The kit's ledger stamp, as recorded before the upgrade.
            let expected: ExpectedPause = serde_json::from_value(json!({
                "requestedAt": kit["agentPause"]["requestedAt"],
                "pausedAt": kit["agentPause"]["pausedAt"],
                "by": "owner",
                "pauseId": kit["agentPause"]["pauseId"],
            })).unwrap();
            store.with_state(|state| {
                let presence = state.presence.get_mut(TARGET).unwrap();
                presence.online = true;
                presence.runtime_generation = Some(7);
                super::super::automatic_gate::refresh(presence);
                let pause = presence.agent_pause.as_ref().unwrap();
                assert_eq!(pause.phase, AgentPausePhase::Pausing);
                assert_eq!(pause.paused_at, None);
            }).unwrap();
            if resettle {
                store.with_state(|state| {
                    let presence = state.presence.get_mut(TARGET).unwrap();
                    presence.agent_pause.as_mut().unwrap().automatic_turn_gate = None;
                    let later = "2026-12-20T01:09:00Z".parse().unwrap();
                    assert!(settle(state, TARGET, false, later));
                    let pause = state.presence[TARGET].agent_pause.as_ref().unwrap();
                    assert_ne!(pause.paused_at.as_deref(), kit["agentPause"]["pausedAt"].as_str());
                }).unwrap();
            }
            let resumed = resume_if_current(&store, TARGET, &expected).unwrap();
            assert_eq!(resumed["changed"], true, "resettle={resettle}");
            assert!(store.snapshot().unwrap().presence[TARGET].agent_pause.is_none());
        }
    }

    #[test]
    fn maintenance_pause_is_an_owner_pause_with_a_reserved_id() {
        let mut state = AskState::default();
        let now = Utc::now();
        let result = pause_with_id(&mut state, TARGET, "owner", None, now, Some(&maintenance_pause_id()));
        assert_eq!(result["agentPause"]["by"], "owner");
        assert!(is_maintenance_pause(state.presence[TARGET].agent_pause.as_ref().unwrap()));
        resume(&mut state, TARGET);
        pause(&mut state, TARGET, "owner", None, now);
        assert!(!is_maintenance_pause(state.presence[TARGET].agent_pause.as_ref().unwrap()));
    }

    #[test]
    fn director_resume_lifts_only_director_pauses() {
        let (store, _dir) = crate::asks::store::tests::temp_store("director-resume-by");
        let now = Utc::now();
        // A Director pause: the Director (any current one) may lift it.
        pause_in_store(&store, TARGET, "director", Some("cutex.director"), now).unwrap();
        assert_eq!(resume_director_pause_in_store(&store, TARGET).unwrap()["changed"], true);
        assert!(!is_paused(&store.snapshot().unwrap(), TARGET));
        // Owner and maintenance pauses stay until the owner resumes them.
        for id in [None, Some(maintenance_pause_id())] {
            pause_in_store_with_id(&store, TARGET, "owner", None, now, id.as_deref()).unwrap();
            let before = store.snapshot().unwrap();
            assert_eq!(resume_director_pause_in_store(&store, TARGET).unwrap_err().code, "agent_pause_owner_only");
            let state = store.snapshot().unwrap();
            assert_eq!(state.presence[TARGET].agent_pause, before.presence[TARGET].agent_pause);
            // The refusal queues nothing (an earlier resume may have queued its own command).
            assert_eq!(state.commands, before.commands);
            if id.is_some() {
                assert_eq!(resume_in_store(&store, TARGET).unwrap()["changed"], false);
                let pause = state.presence[TARGET].agent_pause.as_ref().unwrap();
                let exact = ExpectedPause {requested_at:pause.requested_at.clone(),by:"owner".into(),
                    by_cutex_session_id:None,pause_id:id,paused_at:None};
                assert_eq!(resume_if_current(&store,TARGET,&exact).unwrap()["changed"],true);
            } else {
                assert_eq!(resume_in_store(&store, TARGET).unwrap()["changed"],true);
            }
        }
        // Without a whole-agent pause it keeps the owner's resume behaviour.
        assert_eq!(resume_director_pause_in_store(&store, TARGET).unwrap()["agentPause"], Value::Null);
    }

    #[test]
    fn busy_pause_settles_and_resume_removes_gate() {
        let now = "2026-10-25T00:00:00Z".parse().unwrap();
        let mut state = AskState::default();
        state.presence.insert(
            "cutex.a".into(),
            Presence {
                online: true,
                runtime_generation: Some(7),
                busy: true,
                ..Default::default()
            },
        );
        assert_eq!(
            pause(&mut state, "cutex.a", "owner", None, now)["agentPause"]["phase"],
            "pausing"
        );
        assert!(!settle(&mut state, "cutex.a", true, now));
        assert!(!settle(&mut state, "cutex.a", false, now));
        let expected=crate::asks::automatic_gate::pending(&state,"cutex.a",&crate::agent_management::AgentManagementSnapshot::empty()).unwrap();
        assert!(crate::asks::automatic_gate::acknowledge(&mut state,"cutex.a",&expected,crate::asks::automatic_gate::Status::Confirmed));
        assert!(settle(&mut state, "cutex.a", false, now));
        assert_eq!(state.presence["cutex.a"].agent_pause.as_ref().unwrap().phase, AgentPausePhase::Paused);
        assert_eq!(resume(&mut state, "cutex.a")["changed"], true);
        assert!(!is_paused(&state, "cutex.a"));
    }

    #[test]
    fn pause_survives_store_reopen() {
        let (store, dir) = crate::asks::store::tests::temp_store("agent-pause-restart");
        let now = "2026-10-25T00:00:00Z".parse().unwrap();
        store.with_state(|state| {
            state.presence.insert(
                "cutex.a".into(),
                Presence {
                    online: true,
                    runtime_generation: Some(7),
                    busy: true,
                    ..Default::default()
                },
            );
        }).unwrap();
        pause_in_store(&store, "cutex.a", "director", Some("cutex.director"), now).unwrap();
        drop(store);

        let reopened = AskStore::at(&dir);
        let state = reopened.snapshot().unwrap();
        let pause = state.presence["cutex.a"].agent_pause.as_ref().expect("durable pause");
        assert_eq!(pause.phase, AgentPausePhase::Pausing);
        assert_eq!(pause.by, "director");
        assert_eq!(pause.by_cutex_session_id.as_deref(), Some("cutex.director"));
        assert!(is_paused(&state, "cutex.a"));
        reopened.with_state(|state| {
            state.presence.get_mut("cutex.a").unwrap().busy = false;
            assert!(!settle(state, "cutex.a", false, now));
            let expected=crate::asks::automatic_gate::pending(state,"cutex.a",&crate::agent_management::AgentManagementSnapshot::empty()).unwrap();
            assert!(crate::asks::automatic_gate::acknowledge(state,"cutex.a",&expected,crate::asks::automatic_gate::Status::Confirmed));
        }).unwrap();
        drop(reopened);

        let settled = AskStore::at(&dir).snapshot().unwrap();
        let pause = settled.presence["cutex.a"].agent_pause.as_ref().expect("durable settled pause");
        assert_eq!(pause.phase, AgentPausePhase::Paused);
        assert!(pause.paused_at.is_some());
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn pause_blocks_owner_admission_without_consuming_the_queue() {
        let now = "2026-10-25T00:00:00Z".parse().unwrap();
        let mut state = AskState::default();
        pause(&mut state, "cutex.a", "owner", None, now);
        assert!(!crate::asks::scheduler::owner_may_flush(
            &state,
            "cutex.a",
            &crate::management::v2::admission::AdmissionSnapshot::default(),
            None,
        ));
        assert!(state.presence["cutex.a"].agent_pause.is_some());
    }
}

#[cfg(test)]
#[path = "agent_pause/layers_tests.rs"]
mod layers_tests;

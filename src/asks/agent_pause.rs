//! Durable whole-agent pause. This is deliberately independent of
//! `asks::control`: the older asks pause remains delegation-only.

use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::{json, Value};

use super::now_rfc3339;
use super::store::{AgentPause, AgentPauseAt, AgentPausePhase, AskError, AskState, AskStore, HeldToolCall};

pub const PAUSE_METHOD: &str = "cutex/agent/pause";
pub const RESUME_METHOD: &str = "cutex/agent/resume";
pub const CHANGED_EVENT: &str = "cutex/agent/pauseChanged";

pub fn is_paused(state: &AskState, session: &str) -> bool {
    state.presence.get(session).is_some_and(|presence| presence.agent_pause.is_some())
        || super::project_control::is_paused(state, session)
}

pub fn view(pause: Option<&AgentPause>) -> Value {
    pause.map_or(Value::Null, |pause| {
        serde_json::to_value(pause).expect("agent pause serializes")
    })
}

fn emit(state: &mut AskState, session: &str) {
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
    if let Some(existing) = state.presence.get(session).and_then(|presence| presence.agent_pause.as_ref()) {
        return json!({"agentPause": view(Some(existing)), "changed": false});
    }
    let presence = state.presence.entry(session.to_string()).or_default();
    let busy = presence.busy;
    let at = now_rfc3339(now);
    presence.agent_pause = Some(AgentPause {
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
    // Native admission or transport backoff can wait without a whole-agent pause.
    let gate_changed = resume_runtime_gate(state, session, Utc::now());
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
    if busy || pause.phase == AgentPausePhase::Paused {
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
    let settles = !held.is_empty() && pause.phase == AgentPausePhase::Pausing;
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
    store
        .with_state(|state| pause_with_id(state, session, by, by_session, now, pause_id))
        .map_err(|error| AskError::new("persistence_unavailable", format!("{error:#}")))
}

/// Identity of a pause observed after it settled. Live tool-gate telemetry
/// can change during a restart and is intentionally outside the comparison.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ExpectedPause {
    requested_at: String,
    paused_at: String,
    by: String,
    by_cutex_session_id: Option<String>,
    pause_id: Option<String>,
}

impl ExpectedPause {
    fn matches(&self, pause: &AgentPause) -> bool {
        pause.phase == AgentPausePhase::Paused
            && self.requested_at == pause.requested_at
            && Some(self.paused_at.as_str()) == pause.paused_at.as_deref()
            && self.by == pause.by
            && self.by_cutex_session_id == pause.by_cutex_session_id
            && self.pause_id == pause.pause_id
    }
}

pub fn resume_in_store(store: &AskStore, session: &str) -> Result<Value, AskError> {
    resume_in_store_checked(store, session, ResumeGuard::Manual(None))
}

pub fn resume_if_current(
    store: &AskStore,
    session: &str,
    expected: &ExpectedPause,
) -> Result<Value, AskError> {
    resume_in_store_checked(store, session, ResumeGuard::Manual(Some(expected)))
}

pub(crate) fn resume_review_pause_in_store(
    store: &AskStore, session: &str, pause_id: &str,
) -> Result<Value, AskError> {
    resume_in_store_checked(store, session, ResumeGuard::Review(pause_id))
}

enum ResumeGuard<'a> {
    Manual(Option<&'a ExpectedPause>),
    Review(&'a str),
}

/// Review-owned pauses can also be cancelled while still settling. The
/// durable id binds that operation to the single pause it adopted.
fn resume_review_pause(state: &mut AskState, session: &str, pause_id: &str) -> Value {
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
    store
        .with_state(|state| {
            let expected = match guard {
                ResumeGuard::Manual(expected) => expected,
                ResumeGuard::Review(pause_id) => return Ok(resume_review_pause(state, session, pause_id)),
            };
            let active = crate::management::v2::incoming_review::Store::open_default()
                .and_then(|review| review.read_review(session, None))
                .map_err(|error| AskError::new("persistence_unavailable", format!("{error:#}")))?;
            if active.is_some() {
                return Err(AskError::new("revert_review_active", "close the active incoming review before resuming the agent"));
            }
            if let Some(expected) = expected {
                let current = state.presence.get(session).and_then(|row| row.agent_pause.as_ref());
                if !current.is_some_and(|pause| expected.matches(pause)) {
                    return Err(AskError::new("agent_pause_changed", "the expected agent pause is no longer current"));
                }
            }
            Ok(resume(state, session))
        })
        .map_err(|error| AskError::new("persistence_unavailable", format!("{error:#}")))?
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::asks::control;
    use crate::asks::model::Hold;
    use crate::asks::store::Presence;
    use crate::asks::store::tests::{new_ask, TARGET};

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
                paused_at: pause.paused_at.clone().unwrap(),
                by: pause.by.clone(),
                by_cutex_session_id: None,
                pause_id: None,
            }
        }).unwrap();

        let wrong = ExpectedPause { paused_at: "2026-11-28T23:01:00Z".into(), ..legacy };
        assert_eq!(resume_if_current(&store, TARGET, &wrong).unwrap_err().code, "agent_pause_changed");
        let state = store.snapshot().unwrap();
        assert!(is_paused(&state, TARGET));
        assert!(state.commands.is_empty());

        let legacy = ExpectedPause { paused_at: legacy.paused_at, ..wrong };
        assert_eq!(resume_if_current(&store, TARGET, &legacy).unwrap()["changed"], true);
        let replacement = pause_in_store(&store, TARGET, "owner", None, now).unwrap();
        assert!(replacement["agentPause"]["pauseId"].is_string());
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

    #[test]
    fn busy_pause_settles_and_resume_removes_gate() {
        let now = "2026-10-25T00:00:00Z".parse().unwrap();
        let mut state = AskState::default();
        state.presence.insert(
            "cutex.a".into(),
            Presence {
                online: true,
                busy: true,
                ..Default::default()
            },
        );
        assert_eq!(
            pause(&mut state, "cutex.a", "owner", None, now)["agentPause"]["phase"],
            "pausing"
        );
        assert!(!settle(&mut state, "cutex.a", true, now));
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
            assert!(settle(state, "cutex.a", false, now));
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

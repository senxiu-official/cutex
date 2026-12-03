//! At most one cutex system notice per paused member, in its active turn.

use super::pause_admission::{self, Admission};
use super::project_control::{current_reasons, occurrence, Mode, RunControl};
use super::routing_policy::ActorKind;
use super::scheduler::AskRuntime;
use super::store::{AskState, AskStore};
use crate::management::v2::session_coordination::ReservationError;

struct Candidate {
    project: String,
    pause: String,
    session: String,
    generation: u64,
    turn: String,
}

fn candidates(state: &AskState) -> Vec<Candidate> {
    let mut out = Vec::new();
    for control in state.project_control.projects.values() {
        let Some(pause) = control.pause_id.as_ref() else {
            continue;
        };
        if control.mode != Mode::AfterTurn || control.requested_by.is_none() {
            continue;
        }
        for session in control.members.difference(&control.excluded_session_ids) {
            if control.notice_claimed.contains(session) {
                continue;
            }
            if let Some((generation, turn)) = occurrence(state, session) {
                out.push(Candidate {
                    project: control.project_id.clone(),
                    pause: pause.clone(),
                    session: session.clone(),
                    generation,
                    turn,
                });
            }
        }
    }
    out
}

fn notice(control: &RunControl) -> Option<String> {
    let actor = match control.requested_by.as_ref()?.kind {
        ActorKind::Owner => "The owner",
        ActorKind::Agent => "The project Director",
    };
    let mut text = format!(
        "Cutex system notice: {actor} requested a pause after this turn. Unless instructed otherwise, reach a safe point, save your work, leave notes for resuming, and end the turn. Do not start another long task."
    );
    if let Some(note) = &control.note {
        text.push_str("\nPause note: ");
        text.push_str(note);
    }
    Some(text)
}

pub(super) fn deliver(runtime: &dyn AskRuntime, store: &AskStore) -> anyhow::Result<()> {
    let mut attempted = 0;
    for candidate in store.inspect(candidates)? {
        if attempted == 8 {
            break;
        }
        let status = runtime.target_status(&candidate.session);
        if !status.online
            || status.runtime_generation != candidate.generation
            || status.active_turn_id.as_deref() != Some(candidate.turn.as_str())
        {
            continue;
        }
        let lane = runtime.result_admission_lane(&candidate.session)?;
        let _guard = match lane.as_ref().map(|lane| lane.try_lock()) {
            Some(Ok(guard)) => Some(guard),
            Some(Err(ReservationError::WouldBlock)) => continue,
            Some(Err(error)) => return Err(error.into()),
            None => None,
        };
        let claimed = pause_admission::try_with_state(store, |state, roster| {
            // Other pauses can legitimately prevent reading at this boundary.
            if super::control::stop_held(state, &candidate.session)
                || state
                    .presence
                    .get(&candidate.session)
                    .is_some_and(|p| p.agent_pause.is_some())
                || occurrence(state, &candidate.session)
                    .as_ref()
                    .is_none_or(|(g, t)| *g != candidate.generation || *t != candidate.turn)
            {
                return None;
            }
            if current_reasons(state, &candidate.session, roster)
                .any(|reason| reason.mode == Mode::Interrupt)
            {
                return None;
            }
            let control = state.project_control.projects.get_mut(&candidate.project)?;
            if control.pause_id.as_deref() != Some(candidate.pause.as_str())
                || control.excluded_session_ids.contains(&candidate.session)
                || !control.members.contains(&candidate.session)
                || !control.notice_claimed.insert(candidate.session.clone())
            {
                return None;
            }
            notice(control)
        })?;
        let Admission::Ready(Some(text)) = claimed else {
            continue;
        };
        attempted += 1;
        // The claim is durable before IO. A timeout can follow delivery, so
        // do not replay and do not fall back to an input that can start a turn.
        if let Err(error) = runtime.project_pause_notice(
            &candidate.session,
            candidate.generation,
            &candidate.turn,
            &candidate.pause,
            &text,
        ) {
            eprintln!("project pause notice for {}: {error:#}", candidate.session);
        }
    }
    Ok(())
}

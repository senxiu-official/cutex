//! Idle delivery stalls (r359 idle-priority-stall).
//!
//! An eligible ride-along of an idle agent goes first: the scheduler defers
//! the queued delegation (`resultPriority`) and an owner send waits behind
//! that delegation. When the observer keeps skipping that ride-along, nothing
//! moves. This registry records, in daemon memory only, the observer stage
//! that skipped each such input, whether the stall has been reported (the
//! idle watch's report time) and whether the input stopped holding back the
//! queue (`bypassed`). A bypassed input stays pending and is still offered on
//! every pass; it no longer goes before other deliveries. Nothing is dropped.
//!
//! Lifetime: the observer drops an entry when it submits the input, and on
//! every Bus poll it drops the observed entries that are no longer pending
//! (acknowledged, quarantined or cancelled on any path) and every entry of an
//! older runtime generation ([`retain_pending`]). An entry the observer never
//! skipped (a bypassed `unobserved` input) lives until its generation ends.
//!
//! The view is not part of the persisted admission snapshot: Management
//! reads add it ([`project`]) and [`stamp`] tells the admission worker to
//! publish a change that did not move the admission revision.
//!
//! When the idle watch bypasses the head ride-along it also bypasses every
//! other still-pending input of that session whose first idle skip in this
//! runtime generation is at least as old ([`bypass_stalled`]), whatever its
//! stage, so several stuck inputs do not cost two minutes each. The time
//! counts from that first skip: busy periods (no idle skips) do not reset it.

use std::collections::{HashMap, HashSet};
use std::sync::{Mutex, OnceLock};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stall {
    pub generation: u64,
    pub stage: &'static str,
    pub since: DateTime<Utc>,
    pub skips: u64,
    pub reported: bool,
    pub bypassed: bool,
}

/// The Management projection of a reported stall on a next-step row.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeliveryStallView {
    /// The last observer stage that skipped this input (`admissionStale`,
    /// `ownerHeld`, `ownerCarry`, `notEligible`, …; see [`STAGES`]).
    pub stage: String,
    /// When the idle observer first skipped it.
    pub since: String,
    /// True once it no longer goes before other deliveries.
    #[serde(default)]
    pub bypassed: bool,
}

/// Every stage the observer reports. Clients show unknown stages verbatim.
pub const STAGES: &[&str] = &[
    "maintenance", "notSubmittable", "adapterCapability", "projectionBlocked", "nativeOnly",
    "jobBatch", "alarmCommit", "projectionFailed", "operationNotice", "disposal", "automaticBatch", "orderedAutomatic",
    "ownerCarry", "taskCapture", "continuationHeld", "busyHold", "nativeWithheld", "nativeReconcile", "pauseGate",
    "authorization", "ownerHeld", "admissionUnavailable", "fenceBusy", "admissionStale", "paused",
    "lease", "stopHold", "ownerFirst", "ownerPriority", "notEligible", "unobserved",
];

#[derive(Default)]
struct Sessions {
    inputs: HashMap<String, HashMap<String, Stall>>,
    /// Bumped when a session's projected view changes ([`stamp`]).
    stamps: HashMap<String, u64>,
    /// Sessions to wake the admission worker for once the lock is released.
    changed: Vec<String>,
}

impl Sessions {
    fn touch(&mut self, session: &str) {
        let stamp = self.stamps.entry(session.into()).or_default();
        *stamp = stamp.wrapping_add(1);
        if !self.changed.iter().any(|id| id == session) { self.changed.push(session.into()); }
    }

    /// Keep the entries `keep` accepts; dropping a reported one changes the view.
    fn retain(&mut self, session: &str, mut keep: impl FnMut(&str, &Stall) -> bool) {
        let Some(inputs) = self.inputs.get_mut(session) else { return };
        let mut visible = false;
        inputs.retain(|input, stall| {
            let kept = keep(input, stall);
            visible |= !kept && stall.reported;
            kept
        });
        if inputs.is_empty() { self.inputs.remove(session); }
        if visible { self.touch(session); }
    }
}

fn stalls() -> &'static Mutex<Sessions> {
    static STALLS: OnceLock<Mutex<Sessions>> = OnceLock::new();
    STALLS.get_or_init(Default::default)
}

/// Runs `run` under the registry lock (map work only, no IO, no other
/// lock), then wakes the admission worker for every session whose view
/// changed, after the lock is released.
fn with<T>(run: impl FnOnce(&mut Sessions) -> T) -> T {
    let (result, changed) = {
        let mut sessions = stalls().lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let result = run(&mut sessions);
        (result, std::mem::take(&mut sessions.changed))
    };
    for session in changed { super::admission::changed(&session); }
    result
}

/// Changes whenever the projected stall view of `session` changes. The
/// admission worker publishes on a new revision or a new stamp.
pub fn stamp(session: &str) -> u64 {
    with(|sessions| sessions.stamps.get(session).copied().unwrap_or_default())
}

/// One Bus poll of the idle observer found `pending` for `session` in
/// `generation`: drop entries of other generations and observed entries
/// whose input is no longer pending. Inputs the observer never skipped (no
/// Bus evidence, e.g. an ask delivery bypassed as `unobserved`) stay.
pub fn retain_pending<'a>(session: &str, generation: u64, pending: impl IntoIterator<Item = &'a str>) {
    let pending: HashSet<&str> = pending.into_iter().collect();
    with(|sessions| sessions.retain(session, |input, stall| {
        stall.generation == generation && (stall.skips == 0 || pending.contains(input))
    }));
}

/// The observer skipped `input` of the idle `session` at `stage`. Returns
/// true when the stage is new for this input (log it once).
pub fn note_skip(session: &str, input: &str, generation: u64, stage: &'static str) -> bool {
    note_skip_at(session, input, generation, stage, Utc::now())
}

pub(crate) fn note_skip_at(session: &str, input: &str, generation: u64, stage: &'static str, now: DateTime<Utc>) -> bool {
    with(|sessions| {
        sessions.retain(session, |_, stall| stall.generation == generation);
        let inputs = sessions.inputs.entry(session.into()).or_default();
        let (changed, visible) = match inputs.get_mut(input) {
            Some(stall) => {
                stall.skips = stall.skips.saturating_add(1);
                let changed = stall.stage != stage;
                stall.stage = stage;
                (changed, changed && stall.reported)
            }
            None => {
                inputs.insert(input.into(), Stall {
                    generation, stage, since: now, skips: 1, reported: false, bypassed: false,
                });
                (true, false)
            }
        };
        if visible { sessions.touch(session); }
        changed
    })
}

/// The observer submitted the input: it no longer stalls.
pub fn clear(session: &str, input: &str) {
    with(|sessions| sessions.retain(session, |id, _| id != input));
}

/// Drop every entry of `session`.
pub fn clear_session(session: &str) {
    with(|sessions| sessions.retain(session, |_, _| false));
}

pub fn get(session: &str, input: &str) -> Option<Stall> {
    with(|sessions| sessions.inputs.get(session).and_then(|inputs| inputs.get(input)).cloned())
}

/// The idle watch reports the stall: clients see it from now on.
pub fn report(session: &str, input: &str) -> Option<Stall> {
    with(|sessions| {
        let stall = sessions.inputs.get_mut(session).and_then(|inputs| inputs.get_mut(input))?;
        let first = !std::mem::replace(&mut stall.reported, true);
        let stall = stall.clone();
        if first { sessions.touch(session); }
        Some(stall)
    })
}

/// The stalled input stops going first. It is not dropped or held: the
/// observer keeps offering it and a later pass may still submit it. Without
/// any skip evidence the observer never reached it (`unobserved`).
pub fn bypass(session: &str, input: &str, generation: u64) -> bool {
    bypass_at(session, input, generation, Utc::now())
}

pub(crate) fn bypass_at(session: &str, input: &str, generation: u64, now: DateTime<Utc>) -> bool {
    with(|sessions| {
        sessions.retain(session, |_, stall| stall.generation == generation);
        let stall = sessions.inputs.entry(session.into()).or_default().entry(input.into()).or_insert_with(|| Stall {
            generation, stage: "unobserved", since: now, skips: 0, reported: false, bypassed: false,
        });
        stall.reported = true;
        let first = !std::mem::replace(&mut stall.bypassed, true);
        if first { sessions.touch(session); }
        first
    })
}

/// [`bypass`] `input`, and every other input of `session` the observer first
/// skipped at least `min_age` ago in this generation (any stage; not
/// necessarily skipped ever since). Returns those other inputs.
pub fn bypass_stalled(session: &str, input: &str, generation: u64, min_age: std::time::Duration) -> Vec<String> {
    bypass_stalled_at(session, input, generation, min_age, Utc::now())
}

pub(crate) fn bypass_stalled_at(
    session: &str, input: &str, generation: u64, min_age: std::time::Duration, now: DateTime<Utc>,
) -> Vec<String> {
    bypass_at(session, input, generation, now);
    let cutoff = chrono::Duration::from_std(min_age).map_or(now, |age| now - age);
    with(|sessions| {
        let Some(inputs) = sessions.inputs.get_mut(session) else { return Vec::new() };
        let mut others: Vec<String> = inputs.iter_mut()
            .filter(|(id, stall)| id.as_str() != input && !stall.bypassed && stall.skips > 0 && stall.since <= cutoff)
            .map(|(id, stall)| {
                stall.reported = true;
                stall.bypassed = true;
                id.clone()
            })
            .collect();
        others.sort();
        if !others.is_empty() { sessions.touch(session); }
        others
    })
}

pub fn bypassed(session: &str, input: &str) -> bool {
    with(|sessions| sessions.inputs.get(session).and_then(|inputs| inputs.get(input)).is_some_and(|stall| stall.bypassed))
}

/// Annotate next-step rows with their reported stalls. Management reads
/// only: the persisted admission snapshot never carries this view.
pub fn project(session: &str, rows: &mut [super::admission::AdmissionNextStep]) {
    with(|sessions| {
        let inputs = sessions.inputs.get(session);
        for row in rows {
            row.delivery_stall = inputs.and_then(|inputs| inputs.get(&row.id)).filter(|stall| stall.reported)
                .map(|stall| DeliveryStallView {
                    stage: stall.stage.into(),
                    since: stall.since.to_rfc3339(),
                    bypassed: stall.bypassed,
                });
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn session() -> String { format!("delivery-stall-{}", uuid::Uuid::new_v4()) }

    #[test]
    fn records_stage_changes_once_and_resets_on_a_new_generation() {
        let session = session();
        let now = Utc::now();
        assert!(note_skip_at(&session, "m", 4, "admissionStale", now));
        assert!(!note_skip_at(&session, "m", 4, "admissionStale", now));
        assert!(note_skip_at(&session, "m", 4, "ownerHeld", now));
        let stall = get(&session, "m").unwrap();
        assert_eq!((stall.stage, stall.skips, stall.since, stall.reported), ("ownerHeld", 3, now, false));
        // A new runtime generation is new evidence: the old skips are void.
        assert!(note_skip_at(&session, "m", 5, "ownerHeld", now + chrono::Duration::seconds(9)));
        assert_eq!(get(&session, "m").unwrap().skips, 1);
        clear(&session, "m");
        assert!(get(&session, "m").is_none());
    }

    #[test]
    fn only_reported_stalls_are_projected_and_bypass_is_one_way_until_cleared() {
        let session = session();
        note_skip(&session, "ctask-1", 1, "notEligible");
        let mut rows = vec![super::super::admission::tests_support::next_step("ctask-1")];
        project(&session, &mut rows);
        assert_eq!(rows[0].delivery_stall, None, "a transient skip is not shown");
        assert!(!bypassed(&session, "ctask-1"));
        assert!(report(&session, "ctask-1").is_some());
        project(&session, &mut rows);
        assert_eq!(rows[0].delivery_stall.as_ref().map(|view| (view.stage.as_str(), view.bypassed)), Some(("notEligible", false)));
        assert!(bypass(&session, "ctask-1", 1));
        assert!(!bypass(&session, "ctask-1", 1), "already bypassed");
        assert!(bypassed(&session, "ctask-1"));
        project(&session, &mut rows);
        assert!(rows[0].delivery_stall.as_ref().unwrap().bypassed);
        // The observer never reached it: still bypassed, named as such.
        assert!(bypass(&session, "unseen", 1));
        assert_eq!(get(&session, "unseen").map(|stall| (stall.stage, stall.skips)), Some(("unobserved", 0)));
        clear_session(&session);
        assert!(!bypassed(&session, "ctask-1"));
        project(&session, &mut rows);
        assert_eq!(rows[0].delivery_stall, None);
    }

    /// Review P3: entries end with the input or the runtime generation, and
    /// every visible change moves the stamp the admission worker publishes on.
    #[test]
    fn a_poll_drops_settled_and_old_generation_entries_and_view_changes_move_the_stamp() {
        let session = session();
        let start = stamp(&session);
        note_skip(&session, "acked", 3, "notEligible");
        note_skip(&session, "pending", 3, "notEligible");
        assert_eq!(stamp(&session), start, "an unreported skip is not visible");
        report(&session, "acked");
        let reported = stamp(&session);
        assert_ne!(reported, start);
        report(&session, "acked");
        assert_eq!(stamp(&session), reported, "reporting twice changes nothing");
        note_skip(&session, "acked", 3, "ownerHeld");
        let restaged = stamp(&session);
        assert_ne!(restaged, reported, "a new stage of a reported stall is visible");
        assert!(bypass(&session, "answer-1", 3), "an ask delivery the observer never saw");
        let bypassed_stamp = stamp(&session);
        assert_ne!(bypassed_stamp, restaged);
        // "acked" was settled on another path: the next poll no longer lists it.
        retain_pending(&session, 3, ["pending"]);
        assert!(get(&session, "acked").is_none());
        assert!(get(&session, "pending").is_some());
        assert!(bypassed(&session, "answer-1"), "no Bus evidence: kept for this generation");
        assert_ne!(stamp(&session), bypassed_stamp);
        // A new runtime generation voids every entry, bypassed ones included.
        retain_pending(&session, 4, ["pending"]);
        assert!(get(&session, "pending").is_none());
        assert!(!bypassed(&session, "answer-1"));
    }

    /// Review P3: several stuck inputs are bypassed together, not one per
    /// two minutes. Only inputs skipped for as long as the head count.
    #[test]
    fn bypassing_the_head_also_bypasses_inputs_skipped_as_long() {
        let session = session();
        let now = Utc::now();
        let old = now - chrono::Duration::seconds(130);
        note_skip_at(&session, "head", 2, "notEligible", old);
        note_skip_at(&session, "second", 2, "taskCapture", old);
        note_skip_at(&session, "fresh", 2, "notEligible", now - chrono::Duration::seconds(10));
        let others = bypass_stalled_at(&session, "head", 2, std::time::Duration::from_secs(120), now);
        assert_eq!(others, vec!["second".to_string()]);
        assert!(bypassed(&session, "head") && bypassed(&session, "second"));
        assert!(!bypassed(&session, "fresh"));
        let mut rows = vec![super::super::admission::tests_support::next_step("second")];
        project(&session, &mut rows);
        assert_eq!(rows[0].delivery_stall.as_ref().map(|view| (view.stage.as_str(), view.bypassed)), Some(("taskCapture", true)));
        clear_session(&session);
    }
}

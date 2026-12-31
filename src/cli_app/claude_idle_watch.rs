//! A selected, unheld Claude head that waits for a ride-along on an idle
//! agent: after one idle minute report the stall (with the observer stage
//! that skipped the ride-along) and recheck delivery once; after two, the
//! ride-along stops going first (`delivery_stall::bypass_stalled`): it stays
//! pending, and the delegation and owner input behind it may start. Other
//! pending inputs of that agent first skipped at least two minutes ago in
//! this generation (any stage) stop going first at the same time, so N stuck
//! inputs do not cost N × 2 min.
//! No submission, lease, startup or interrupt APIs belong here.
use super::super::claude_runtime;
use cutex::asks::{
    scheduler::{IdleHead, TickReport},
    store::AskStore,
};
use cutex::management::v2::{admission, claude_observer, delivery_stall, profile_switch, quota_continue};
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

const REPORT: Duration = Duration::from_secs(60);
const BYPASS: Duration = Duration::from_secs(120);
/// A gap longer than this between two samples starts a new observation.
const LIMIT: Duration = BYPASS;
struct Sample {
    head: IdleHead,
    since: Instant,
    last: Instant,
    reported: bool,
    bypassed: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Due {
    Wait,
    Report,
    Bypass,
}

#[derive(Default)]
pub(super) struct Watch(BTreeMap<String, Sample>);

impl Watch {
    pub(super) fn clear(&mut self) {
        self.0.clear();
    }

    fn sample(&mut self, session: &str, head: &IdleHead, now: Instant) -> Due {
        let sample = self.0.entry(session.into()).or_insert_with(|| Sample {
            head: head.clone(),
            since: now,
            last: now,
            reported: false,
            bypassed: false,
        });
        if sample.head != *head || now.duration_since(sample.last) > LIMIT {
            sample.head = head.clone();
            sample.since = now;
            sample.reported = false;
            sample.bypassed = false;
        }
        sample.last = now;
        let waited = now.duration_since(sample.since);
        if !sample.reported && waited >= REPORT {
            sample.reported = true;
            return Due::Report;
        }
        // Only a head that waits for a ride-along can stop waiting for it.
        if sample.reported && !sample.bypassed && waited >= BYPASS && head.priority_input.is_some() {
            sample.bypassed = true;
            return Due::Bypass;
        }
        Due::Wait
    }

    pub(super) fn after_tick(&mut self, store: &AskStore, report: &TickReport) {
        let now = Instant::now();
        // A round-robin scan can defer a target. A real hold, disappearance,
        // admission, or change of generation must not inherit elapsed time.
        self.0.retain(|id, sample| {
            report.idle_heads.contains_key(id)
                || ((report.targets_deferred > 0 || report.yielded_for_results)
                    && !report.waits.contains_key(id)
                    && now.duration_since(sample.last) < LIMIT)
        });
        if report.idle_heads.is_empty() {
            return;
        }
        let Ok(state) = store.shared() else {
            self.clear();
            return;
        };
        for (id, head) in &report.idle_heads {
            let idle = || {
                claude_runtime::manager()
                    .status(id)
                    .ok()
                    .flatten()
                    .is_some_and(|s| {
                        s.connected
                            && s.runtime_generation == head.generation
                            && s.active_turn_id.is_none()
                    })
            };
            if !idle() || !head.current(&state, id, chrono::Utc::now()) {
                self.0.remove(id);
                continue;
            }
            let due = self.sample(id, head, now);
            if due == Due::Wait {
                continue;
            }
            // The scheduler holds the background dispatch permit. Re-read all
            // mutable gates before signalling the two ordinary consumers.
            if quota_continue::held_default(id)
                || profile_switch::pending_switch(id).is_some()
                || cutex::asks::pause_admission::is_held(store, id).unwrap_or(true)
                || !store
                    .shared()
                    .is_ok_and(|fresh| head.current(&fresh, id, chrono::Utc::now()))
                || !idle()
            {
                self.0.remove(id);
                continue;
            }
            let input = head.priority_input.as_deref();
            match due {
                Due::Report => {
                    let stall = input.and_then(|input| delivery_stall::report(id, input));
                    eprintln!("Claude idle queue stalled session={id} generation={} ask={} priorityInput={:?} stage={} skips={} retry=schedule",
                        head.generation, head.ask_id, head.priority_input,
                        stall.as_ref().map_or("unobserved", |stall| stall.stage),
                        stall.as_ref().map_or(0, |stall| stall.skips));
                    claude_observer::with_state(|s| s.reschedule_delivery(id, head.generation, now));
                    claude_runtime::wake_delivery(id);
                }
                Due::Bypass => {
                    let Some(input) = input else { continue };
                    let others = delivery_stall::bypass_stalled(id, input, head.generation, BYPASS);
                    let stage = delivery_stall::get(id, input).map_or("unobserved", |stall| stall.stage);
                    eprintln!("Claude idle queue bypassed session={id} generation={} ask={} priorityInput={input} stage={stage} alsoBypassed={others:?}: they stay pending and no longer go first",
                        head.generation, head.ask_id);
                }
                Due::Wait => continue,
            }
            admission::changed(id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The 12-28 Griffin stall: an idle Claude agent, a stopped background
    /// task notice as the eligible ride-along, the delegation behind it
    /// deferred (`resultPriority`) for 15 minutes. The watch reports after
    /// one minute and makes the notice stop going first after two.
    #[test]
    fn idle_queue_without_progress_reports_then_bypasses_once_per_stable_head() {
        let mut watch = Watch::default();
        let start = Instant::now();
        let at = |s| start + Duration::from_secs(s);
        let mut head = IdleHead {
            generation: 8,
            ask_id: "a".into(),
            revision: 1,
            priority_input: Some("ctask-stopped".into()),
        };
        for t in [0, 20, 40, 59] {
            assert_eq!(watch.sample("s", &head, at(t)), Due::Wait);
        }
        assert_eq!(watch.sample("s", &head, at(60)), Due::Report);
        for t in [61, 90, 119] {
            assert_eq!(watch.sample("s", &head, at(t)), Due::Wait);
        }
        assert_eq!(watch.sample("s", &head, at(120)), Due::Bypass);
        assert_eq!(watch.sample("s", &head, at(240)), Due::Wait, "once per stable head");
        // A new generation is a new observation.
        head.generation += 1;
        assert_eq!(watch.sample("s", &head, at(241)), Due::Wait);
        assert_eq!(watch.sample("s", &head, at(301)), Due::Report);
        // A different ride-along or head starts over.
        head.priority_input = Some("other".into());
        assert_eq!(watch.sample("s", &head, at(302)), Due::Wait);
        // A head that waits for no ride-along is only reported.
        head.priority_input = None;
        head.ask_id = "b".into();
        assert_eq!(watch.sample("s", &head, at(400)), Due::Wait);
        assert_eq!(watch.sample("s", &head, at(460)), Due::Report);
        assert_eq!(watch.sample("s", &head, at(600)), Due::Wait);
        // A gap longer than the bypass time restarts the observation.
        watch.clear();
        head.priority_input = Some("ctask-stopped".into());
        assert_eq!(watch.sample("s", &head, at(1000)), Due::Wait);
        assert_eq!(watch.sample("s", &head, at(1500)), Due::Wait);
        assert_eq!(watch.sample("s", &head, at(1560)), Due::Report);
    }
}

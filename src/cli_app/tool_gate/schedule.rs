//! In-memory scheduling only. The durable pause and gate receipt still
//! decide admission. No scheduler state is held across transport calls.
use cutex::asks::automatic_gate::Intent;
use std::collections::HashMap;
use std::time::{Duration, Instant};
use uuid::Uuid;

pub(super) const RETRY: Duration = Duration::from_secs(10);
pub(super) const MAX_PUSHES: usize = 8;
const TICK_BUDGET: Duration = Duration::from_millis(250);

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Demand {
    pub(super) generation: Option<u64>,
    pub(super) tools: bool,
    pub(super) automatic: bool,
    pub(super) workflow_generation: Option<u64>,
    pub(super) pending: Option<Intent>,
    pub(super) stamp: Uuid,
}

/// What one push did: the runtime has a gate and was set, or it has none.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Push {
    Set,
    Legacy,
    Unsupported,
}

struct Failure {
    // Only a locally deferred acknowledgement can skip a transport call.
    reply: Option<(Push, u32)>,
    demand: Demand,
    retry_at: Instant,
}

#[derive(Default)]
pub(super) struct Schedule {
    failures: HashMap<String, Failure>,
    after: Option<String>,
    promoted_last: bool,
}

pub(super) struct Batch {
    started: Instant,
    attempted: usize,
    promoted: Option<String>,
}

impl Batch {
    // Only the first candidate can borrow one more attempt. The retry
    // itself still goes through Schedule::attempt and its ordinary limits.
    pub(super) fn can_retry_open(&self, now: Instant) -> bool {
        self.attempted == 1 && now.duration_since(self.started) < TICK_BUDGET
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Decision {
    Push,
    Backoff,
    Yield,
}

impl Schedule {
    pub(super) fn forget(&mut self, session: &str) {
        self.failures.remove(session);
    }

    pub(super) fn retain(&mut self, live: impl Fn(&str) -> bool) {
        self.failures.retain(|id, _| live(id));
    }

    /// Presence and workflow rows come from separate maps. Use a stable
    /// session order and resume after the last *attempt*, even if it left.
    pub(super) fn begin<T>(&self, rows: &mut [T], id: impl Fn(&T) -> &str, now: Instant) -> Batch {
        rows.sort_unstable_by(|a, b| id(a).cmp(id(b)));
        if let Some(after) = self.after.as_deref() {
            let start = rows.partition_point(|row| id(row) <= after);
            rows.rotate_left(start);
        }
        Batch {
            started: now,
            attempted: 0,
            promoted: None,
        }
    }

    /// One pending close or reopen may go first on alternate passes. Keep the
    /// ordinary cursor intact even when this call uses the entire budget.
    pub(super) fn promote_control(&mut self, batch: &mut Batch, session: Option<&str>) -> bool {
        if std::mem::take(&mut self.promoted_last) { return false; }
        let Some(id) = session else { return false };
        batch.promoted = Some(id.to_owned());
        true
    }

    /// Peek without consuming a retry or retiring a different demand.
    pub(super) fn cooling_down(&self, id: &str, demand: &Demand, now: Instant) -> bool {
        self.failures.get(id).is_some_and(|last| last.demand == *demand && now < last.retry_at)
    }

    pub(super) fn attempt(
        &mut self,
        batch: &mut Batch,
        id: &str,
        demand: &Demand,
        now: Instant,
    ) -> Decision {
        // A running RPC is not preemptible. After one slow push, return to
        // delegation scheduling before starting any further RPCs.
        if batch.attempted >= MAX_PUSHES
            || (batch.attempted > 0 && now.duration_since(batch.started) >= TICK_BUDGET)
        {
            return Decision::Yield;
        }
        if self.cooling_down(id, demand, now) {
            return Decision::Backoff;
        }
        if self.failures.get(id).is_some_and(|last| last.demand != *demand) {
            self.forget(id);
        }
        batch.attempted += 1;
        if batch.promoted.as_deref() == Some(id) {
            // A skipped candidate never costs the next pass its slot.
            self.promoted_last = true;
        } else {
            self.after = Some(id.to_owned());
        }
        Decision::Push
    }

    pub(super) fn reply_conflicts(&self, id: &str, held: bool) -> bool {
        self.failures.get(id).is_some_and(|last| last.reply.is_some() && last.demand.tools != held)
    }

    pub(super) fn has_reply_for(&self, id: &str, demand: &Demand) -> bool {
        self.failures.get(id).is_some_and(|last| last.reply.is_some() && last.demand == *demand)
    }

    pub(super) fn reply(&self, id: &str) -> Option<Push> {
        self.failures.get(id)?.reply.map(|(outcome, _)| outcome)
    }

    pub(super) fn defer_reply(&mut self, id: &str, demand: Demand, outcome: Push, now: Instant) -> u32 {
        let count = self.failures.get(id).and_then(|last| last.reply)
            .map_or(1, |(_, n)| n.saturating_add(1));
        self.failures.insert(id.to_owned(), Failure {
            demand,
            retry_at: now + Duration::from_millis(250),
            reply: Some((outcome, count)),
        });
        count
    }

    pub(super) fn failed(&mut self, id: String, demand: Demand, dirty: bool, finished: Instant) {
        // Only an unacknowledged pause or receipt change gets a single
        // fast retry. A repeated failure waits from completion, not tick start.
        let first = !self.failures.contains_key(&id);
        let delay = if dirty && first {
            Duration::ZERO
        } else {
            RETRY
        };
        self.failures.insert(
            id,
            Failure {
                reply: None,
                demand,
                retry_at: finished + delay,
            },
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn demand(generation: u64, pause: &str) -> Demand {
        Demand {
            generation: Some(generation),
            tools: true,
            automatic: true,
            workflow_generation: None,
            pending: Some(
                serde_json::from_value(serde_json::json!({
                    "generation": generation, "individual": pause, "projects": []
                }))
                .unwrap(),
            ),
            stamp: Uuid::nil(),
        }
    }

    #[test]
    fn deferred_reply_reports_attempts_without_consuming_the_cached_set() {
        let mut plan = Schedule::default();
        let now = Instant::now();
        for n in 1..=65 {
            assert_eq!(plan.defer_reply("a", demand(7, "p"), Push::Set, now), n);
            assert_eq!(plan.reply("a"), Some(Push::Set));
            assert!(plan.cooling_down("a", &demand(7, "p"), now + Duration::from_millis(249)));
            assert!(!plan.cooling_down("a", &demand(7, "p"), now + Duration::from_millis(250)));
        }
        plan.forget("a");
        assert_eq!(plan.defer_reply("a", demand(8, "q"), Push::Set, now), 1);
    }

    #[test]
    fn one_quick_retry_then_backoff_from_completion_for_the_exact_intent() {
        let mut plan = Schedule::default();
        let t = Instant::now();
        let mut run = |id: &str, d: Demand, dirty: bool, at: Instant, finished: Instant| {
            let mut batch = plan.begin(&mut [id.to_owned()], String::as_str, at);
            let decision = plan.attempt(&mut batch, id, &d, at);
            if decision == Decision::Push {
                plan.failed(id.into(), d, dirty, finished);
            }
            decision
        };
        let end = t + Duration::from_secs(12);
        assert_eq!(run("a", demand(7, "p"), true, t, t), Decision::Push);
        assert_eq!(run("a", demand(7, "p"), true, t, end), Decision::Push);
        assert_eq!(run("a", demand(7, "p"), true, end, end), Decision::Backoff);
        let early = end + RETRY - Duration::from_millis(1);
        assert_eq!(
            run("a", demand(7, "p"), true, early, early),
            Decision::Backoff
        );
        let due = end + RETRY;
        assert_eq!(run("a", demand(7, "p"), true, due, due), Decision::Push);
        assert_eq!(run("a", demand(7, "p"), true, due, due), Decision::Backoff);
        assert_eq!(run("b", demand(7, "p"), true, due, due), Decision::Push);
        for next in [
            demand(8, "p"),
            demand(8, "q"),
            Demand {
                stamp: Uuid::new_v4(),
                ..demand(8, "q")
            },
        ] {
            assert_eq!(run("a", next, false, due, due), Decision::Push);
        }
        let open = || Demand {
            automatic: false,
            tools: false,
            pending: None,
            ..demand(8, "q")
        };
        assert_eq!(run("a", open(), false, due, due), Decision::Push);
        assert_eq!(run("a", open(), false, due, due), Decision::Backoff);
        plan.retain(|_| false);
        assert!(plan.failures.is_empty());
    }

    #[test]
    fn skipped_reopen_preserves_the_slot_and_only_an_identical_demand_cools() {
        let mut plan = Schedule::default();
        let t = Instant::now();
        plan.failed("a".into(), demand(7, "p"), false, t);
        assert!(plan.cooling_down("a", &demand(7, "p"), t));
        assert!(!plan.cooling_down("a", &demand(8, "p"), t));
        assert!(!plan.cooling_down("a", &demand(7, "p"), t + RETRY));
        let mut rows = ["a".to_owned(), "b".to_owned()];
        let mut batch = plan.begin(&mut rows, String::as_str, t);
        assert!(plan.promote_control(&mut batch, Some("a")));
        assert_eq!(plan.attempt(&mut batch, "a", &demand(7, "p"), t), Decision::Backoff);
        assert_eq!(batch.attempted, 0);
        let mut batch = plan.begin(&mut rows, String::as_str, t);
        assert!(plan.promote_control(&mut batch, Some("b")));
        assert_eq!(plan.attempt(&mut batch, "b", &demand(7, "p"), t), Decision::Push);
        let mut batch = plan.begin(&mut rows, String::as_str, t);
        assert!(!plan.promote_control(&mut batch, Some("a")));
    }

    #[test]
    fn bounded_batches_rotate_past_timeouts_and_removed_sessions() {
        let mut plan = Schedule::default();
        let t = Instant::now();
        let mut rows: Vec<_> = (0..MAX_PUSHES + 3)
            .rev()
            .map(|i| format!("{i:02}"))
            .collect();
        let mut visit = |rows: &mut Vec<String>, now: Instant, delay: Duration| {
            let mut batch = plan.begin(rows, String::as_str, now);
            let mut ids = vec![];
            let mut clock = now;
            for id in rows {
                match plan.attempt(&mut batch, id, &demand(7, "p"), clock) {
                    Decision::Push => {
                        ids.push(id.clone());
                        clock += delay;
                        plan.failed(id.clone(), demand(7, "p"), true, clock);
                    }
                    Decision::Backoff => continue,
                    Decision::Yield => break,
                }
            }
            ids
        };
        assert_eq!(visit(&mut rows, t, Duration::ZERO).len(), MAX_PUSHES);
        let slow = Duration::from_secs(2);
        assert_eq!(visit(&mut rows, t, slow), ["08"]);
        rows.retain(|s| s != "08");
        assert_eq!(visit(&mut rows, t + slow, slow), ["09"]);
        assert_eq!(visit(&mut rows, t + slow * 2, slow), ["10"]);
        assert_eq!(visit(&mut rows, t + slow * 3, slow), ["00"]);
    }
}

//! One batch's newly deferred pause receipts. The regular schedule owns the
//! reply throughout, including on timeout. This path can never call a runtime.
use super::*;

pub(super) struct LocalReply {
    pub session: String,
    pub demand: Demand,
    pub revision: u64,
}

impl LocalReply {
    fn current(&self, state: &Pushed) -> bool {
        state.revision == self.revision
            && state.schedule.has_reply_for(&self.session, &self.demand)
            && state.schedule.reply(&self.session) == Some(Push::Set)
    }

    // Only a busy local writer warrants another probe. Reclaim the flight
    // for this attempt alone, after any delay and before checking the cache.
    fn retry(&self, store: &AskStore) -> anyhow::Result<bool> {
        let id = &self.session;
        let Some(_flight) = resume::Flight::claim(id) else {
            return Ok(false);
        };
        if observed_gates()
            .lock()
            .map_err(|_| anyhow::anyhow!("observed tool gate state poisoned"))?
            .get(id)
            .is_some_and(|held| *held != self.demand.tools)
        {
            return Ok(false);
        }
        let stale = {
            let state = pushed()
                .lock()
                .map_err(|_| anyhow::anyhow!("tool gate state poisoned"))?;
            if !self.current(&state) {
                return Ok(false);
            }
            let Some(occurrence) = state.occurrences.get(id) else {
                return Ok(false);
            };
            if occurrence.generation != self.demand.generation {
                return Ok(false);
            }
            occurrence.stale.clone()
        };
        // The authorized write itself rechecks generation, stamp and the
        // exact current individual and project reasons inside the edit.
        let Some(valid) = record(store, id, &self.demand, &stale, Push::Set)? else {
            return Ok(true);
        };
        let mut state = pushed()
            .lock()
            .map_err(|_| anyhow::anyhow!("tool gate state poisoned"))?;
        if self.current(&state) {
            if valid {
                state.confirm(id.clone(), &self.demand, Push::Set);
            } else {
                state.schedule.forget(id);
            }
        }
        Ok(false)
    }
}

// Each round first gives every remaining reply one chance in dispatch order.
// These bounds are shared by the batch, never multiplied by the session count.
// All store, cache and flight guards have dropped before a delay.
pub(super) fn finish(store: &AskStore, mut replies: Vec<LocalReply>) {
    let deadline = Instant::now() + Duration::from_millis(80);
    let mut remaining = schedule::MAX_PUSHES;
    for delay in [8, 16, 32] {
        let delay = Duration::from_millis(delay);
        if replies.is_empty() || remaining == 0 || Instant::now() + delay >= deadline {
            break;
        }
        checked_operation!(RetrySleep, std::thread::sleep(delay));
        replies.retain(|reply| {
            if remaining == 0 || Instant::now() >= deadline {
                return false;
            }
            remaining -= 1;
            reply.retry(store).unwrap_or_else(|error| {
                eprintln!(
                    "agent pause: local gate reply of {} deferred: {error:#}",
                    reply.session
                );
                false
            })
        });
    }
}

pub(super) fn record(
    store: &AskStore,
    id: &str,
    demand: &Demand,
    stale: &[HeldToolCall],
    outcome: Push,
) -> anyhow::Result<Option<bool>> {
    automatic_gate::try_record_push(
        store,
        id,
        automatic_gate::PushReply {
            generation: demand.generation,
            stamp: demand.stamp,
            pending: demand.pending.as_ref(),
            stale_held: stale,
            status: if outcome == Push::Set {
                Status::Confirmed
            } else {
                Status::Unsupported
            },
            closing_tools: demand.tools,
            tool_supported: outcome != Push::Unsupported,
        },
    )
}

impl Pushed {
    pub(super) fn confirm(&mut self, id: String, demand: &Demand, outcome: Push) {
        self.schedule.forget(&id);
        if let Some(occurrence) = self.occurrences.get_mut(&id) {
            occurrence.stale.clear();
        }
        self.confirmed.insert(
            id.clone(),
            (demand.generation, demand.tools, demand.automatic),
        );
        if demand.stamp.is_nil() || (!demand.automatic && !demand.tools && outcome == Push::Set) {
            self.stamps.remove(&id);
        } else {
            self.stamps.insert(id, demand.stamp);
        }
    }
}

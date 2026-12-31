//! Suspend repeated numbered-queue projections behind a live exclusive turn.
//! A watch can only reproduce a diagnostic wait. No work, permission, order,
//! receiver capability or submission decision is cached.
use super::{AskState, ExecutionState, Hold, IfBusy, LeaseHolder, TargetStatus};
use crate::management::v2::model_overload_retry;
use crate::session::model::CutexSessionRecord;
use crate::store::StoreHead;
use std::cell::RefCell;
use std::collections::{hash_map::DefaultHasher, BTreeMap};
use std::hash::{Hash, Hasher};
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Weak,
};
use std::time::{Duration, Instant};

// No transaction survives a keyed lookup. A changed revision, a missing
// row or a busy probe falls back to the normal per-target checks.
type SessionRead = dyn Fn(&str) -> anyhow::Result<Option<Arc<CutexSessionRecord>>>;

struct Sessions {
    read: Box<SessionRead>,
}

impl Sessions {
    fn open() -> Option<Self> {
        use crate::session::store;
        let path = store::cutex_sessions_path().ok()?;
        let read = store::prepare_session_pass(&path).ok()?;
        Some(Self { read: Box::new(read) })
    }

    fn row(&self, id: &str) -> Option<Arc<CutexSessionRecord>> {
        (self.read)(id).ok().flatten()
    }
}

#[derive(Default)]
pub(super) struct Pass {
    assistants: crate::personal_assistants::lifecycle::ProtectionScan,
    sessions: std::cell::OnceCell<Option<Sessions>>,
    overload: std::cell::OnceCell<Option<model_overload_retry::Store>>,
}

impl Pass {
    fn row(&self, id: &str) -> Option<Arc<CutexSessionRecord>> {
        self.sessions.get_or_init(Sessions::open).as_ref()?.row(id)
    }

    pub(super) fn assistant(&self, id: &str) -> anyhow::Result<bool> {
        if let Some(row) = self.row(id) {
            // The independent PA binding database must still be checked live.
            return self.assistants.protects(id, &row);
        }
        crate::personal_assistants::boundaries::is_assistant_session(id)
    }

    pub(super) fn holds(&self, id: &str, turn: &str) -> bool {
        // Reuse the resolved journal path only. Never retain retry state.
        match self
            .overload
            .get_or_init(|| model_overload_retry::Store::open_default().ok())
        {
            Some(store) => store.snapshot().is_ok_and(|s| s.holds(id, Some(turn))),
            None => model_overload_retry::holds_default(id, Some(turn)),
        }
    }

    pub(super) fn active(
        &self,
        runtime: &dyn super::AskRuntime,
        lease: &super::AdmissionLease,
    ) -> bool {
        let Some(turn) = lease.turn_id.as_deref() else {
            return false;
        };
        let id = &lease.cutex_session_id;
        self.row(id).is_some_and(|row| {
            row.claude_session.is_none()
                && row.dsh_session.is_none()
                && row.runtime_generation == lease.runtime_generation
                && runtime.native_turn_active(id, lease.runtime_generation, turn)
        })
    }
}

const LIMIT: usize = 1024;
const RECHECK: Duration = Duration::from_secs(30);
thread_local! {
    // Only the scheduler reads its waits. A move to another thread simply
    // requires another full projection.
    static WATCHES: RefCell<BTreeMap<String, Watch>> = const { RefCell::new(BTreeMap::new()) };
}

// Admission changes can also originate on the owner path. A bounded array
// keeps those notifications allocation-free and independent of the scheduler.
// A collision forces a redundant projection, never a missed invalidation.
static CHANGES: [AtomicU64; 1024] = [const { AtomicU64::new(0) }; 1024];

fn changes(session: &str) -> &'static AtomicU64 {
    let mut hash = DefaultHasher::new();
    session.hash(&mut hash);
    &CHANGES[hash.finish() as usize % CHANGES.len()]
}

pub(crate) fn invalidate(session: &str) {
    changes(session).fetch_add(1, Ordering::Release);
}

pub(super) struct Watch {
    state: Weak<AskState>,
    queue: StoreHead,
    started: Instant,
    generation: u64,
}

impl Watch {
    /// Store the generation from before the projection. A concurrent change
    /// will fail the generation check even when confirmation runs last.
    pub(super) fn confirm(self, session: &str) {
        WATCHES.with_borrow_mut(|watches| {
            if watches.len() >= LIMIT {
                watches.clear();
            }
            watches.insert(session.into(), self);
        });
    }
}

pub(super) enum Check {
    Waiting,
    Project(Option<Watch>),
}

pub(super) fn observe(
    session: &str,
    ids: &[String],
    scanned: &Arc<AskState>,
    current: &Arc<AskState>,
    status: &TargetStatus,
    queue_head: impl FnOnce() -> Option<StoreHead>,
) -> Check {
    // If the scan raced a commit, even the membership of ids may be stale.
    // Continuations and timed holds are deliberately never parked.
    let busy = Arc::ptr_eq(scanned, current)
        && status.online
        && !status.reconnectable
        && !status.plan_mode
        && status.blocked.is_none()
        && status.active_turn_id.is_some()
        && current.leases.get(session).is_some_and(|lease| {
            matches!(lease.holder, LeaseHolder::Ask { .. })
                && lease.runtime_generation == status.runtime_generation
                && lease.turn_id == status.active_turn_id
        })
        && !current.owner_action.contains_key(session)
        && !current.pauses.contains_key(session)
        && !ids.is_empty()
        && ids.iter().all(|id| {
            current.asks.get(id).is_some_and(|ask| {
                ask.execution == ExecutionState::Queued
                    && ask.options.if_busy != IfBusy::Fail
                    && matches!(ask.hold, Some(Hold::TargetBusy { .. }))
                    && !ask.resume_pending()
                    && ask.submit_retry.is_none()
                    && crate::workflows::asks_bridge::capacity_deadline(ask).is_none()
            })
        });
    // One durable owner-queue watermark per pass catches peer writes
    // without an in-process notification.
    let generation = changes(session).load(Ordering::Acquire);
    let Some(queue) = busy.then(queue_head).flatten() else {
        WATCHES.with_borrow_mut(|watches| watches.remove(session));
        return Check::Project(None);
    };
    let state = Arc::downgrade(current);
    WATCHES.with_borrow_mut(|watches| {
        if watches.get(session).is_some_and(|watch| {
            watch.generation == generation
                && watch.state.ptr_eq(&state)
                && watch.queue == queue
                && watch.started.elapsed() < RECHECK
        }) {
            return Check::Waiting;
        }
        watches.remove(session);
        Check::Project(Some(Watch {
            state,
            queue,
            started: Instant::now(),
            generation,
        }))
    })
}

#[cfg(test)]
#[path = "scheduler_busy_queue_tests.rs"]
mod tests;

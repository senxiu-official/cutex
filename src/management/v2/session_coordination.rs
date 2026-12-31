//! Process-local operation reservations. The mutex protects admission metadata
//! only; an admitted operation owns a token, never a mutex guard, during IO.
//!
//! Reservations are deliberately non-preemptible: a successor cannot send,
//! revert or settle the same session while its predecessor is still executing.
//! This closes the check/forward race without treating an epoch comparison as
//! permission to send. Durable delivery/receipt CAS remains the crash fence;
//! these process-local tokens do not authorize replay after a restart.

use std::collections::BTreeSet;
use std::sync::{Condvar, Mutex, MutexGuard};
use crate::platform::lock_accounting::runtime::{Timed, Wait};
use std::time::{Duration, Instant};

thread_local! {
    /// Live reservations owned by this thread (any lane, nesting counted).
    static LANES_HELD: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
    /// The dedicated owner admission worker may only TRY a lane (r271 lock
    /// protocol): waiting on a lane while it may hold the host authority
    /// fence would invert lifecycle's fence -> lane order.
    static TRY_ONLY: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Whether this thread owns any session lane reservation. The host authority
/// fence must never be awaited while this is true (debug guard in
/// `AgentManagementStore::lock_mutations`).
pub fn thread_holds_lane() -> bool {
    LANES_HELD.with(|held| held.get() > 0)
}

/// Mark the current thread as lane try-only (the owner admission worker).
pub fn set_thread_lane_try_only(try_only: bool) {
    TRY_ONLY.with(|flag| flag.set(try_only));
}

/// Whether this thread may only try lanes (the owner admission worker).
pub fn thread_lane_try_only() -> bool {
    TRY_ONLY.with(|flag| flag.get())
}

fn note_lane_acquired() {
    LANES_HELD.with(|held| held.set(held.get().saturating_add(1)));
}

/// The single process-local lane registry shared by HTTP, input, lifecycle and
/// registration fences. Resolve aliases to durable session IDs before calling.
pub fn session_lane(session: &str) -> anyhow::Result<std::sync::Arc<OperationLane>> {
    static LANES: std::sync::OnceLock<
        Mutex<std::collections::HashMap<String, std::sync::Arc<OperationLane>>>,
    > = std::sync::OnceLock::new();
    let wait = Wait::start();
    let lanes = LANES
        .get_or_init(Default::default)
        .lock()
        .map_err(|_| anyhow::anyhow!("session operation registry poisoned"))?;
    let mut lanes = wait.guard(lanes, "session_registry");
    Ok(lanes
        .entry(session.to_string())
        .or_insert_with(|| std::sync::Arc::new(OperationLane::new()))
        .clone())
}

#[derive(Debug, Default)]
pub struct OperationLane {
    state: Mutex<State>,
    changed: Condvar,
}

#[derive(Debug, Default)]
struct State {
    next: u64,
    serving: u64,
    cancelled: BTreeSet<u64>,
    active: Option<u64>,
    owner: Option<std::thread::ThreadId>,
    depth: u32,
    ingress_waiting: bool,
    poisoned: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LaneSnapshot {
    pub active: Option<u64>,
    pub waiting: u64,
    pub poisoned: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReservationError {
    Poisoned,
    Exhausted,
    WouldBlock,
}

impl std::fmt::Display for ReservationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Poisoned => "session operation lane is poisoned",
            Self::Exhausted => "session operation sequence is exhausted",
            Self::WouldBlock => "session operation lane is occupied",
        })
    }
}

impl std::error::Error for ReservationError {}

/// An exclusive execution capability, including settlement. Dropping it makes
/// the next ticket eligible; no reference to business/store data is exposed.
#[derive(Debug)]
pub struct OperationReservation<'a> {
    lane: &'a OperationLane,
    token: u64,
    // Nested admission is valid only on the owning execution thread.
    _thread_bound: std::marker::PhantomData<std::rc::Rc<()>>,
}

impl OperationLane {
    pub fn new() -> Self {
        Self::default()
    }

    #[track_caller]
    fn state(&self) -> Result<Timed<MutexGuard<'_, State>>, ReservationError> {
        let wait = Wait::start();
        let guard = self.state.lock().map_err(|_| ReservationError::Poisoned)?;
        Ok(wait.guard(guard, "session_state"))
    }

    /// FIFO admission. Condvar::wait releases the metadata mutex while queued.
    /// The returned reservation contains no MutexGuard; callers may do IO.
    pub fn reserve(&self) -> Result<OperationReservation<'_>, ReservationError> {
        self.reserve_until(None)
    }

    pub fn lock_with_timeout(&self, timeout: Duration) -> Result<OperationReservation<'_>, ReservationError> {
        self.reserve_until(Instant::now().checked_add(timeout))
    }

    fn reserve_until(&self, deadline: Option<Instant>) -> Result<OperationReservation<'_>, ReservationError> {
        super::input_ledger::assert_ledger_lock_not_held("a session lane");
        let mut state = self.state()?;
        if state.poisoned {
            return Err(ReservationError::Poisoned);
        }
        if state.owner == Some(std::thread::current().id()) {
            state.depth = state
                .depth
                .checked_add(1)
                .ok_or(ReservationError::Exhausted)?;
            note_lane_acquired();
            return Ok(OperationReservation {
                lane: self,
                token: state.active.expect("owner has token"),
                _thread_bound: std::marker::PhantomData,
            });
        }
        if cfg!(debug_assertions)
            && TRY_ONLY.with(|flag| flag.get())
            && (state.active.is_some() || state.next != state.serving)
        {
            drop(state); // never poison the lane metadata
            panic!("r271 lock protocol: the owner admission worker may only try a session lane");
        }
        let token = state.next;
        state.next = state
            .next
            .checked_add(1)
            .ok_or(ReservationError::Exhausted)?;
        while state.active.is_some() || state.serving != token {
            let next = match deadline {
                Some(deadline) => {
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        state.cancelled.insert(token);
                        return Err(ReservationError::WouldBlock);
                    }
                    // Condvar releases the mutex while asleep. Split the two holds.
                    state.1.finish();
                    let wait = Wait::start();
                    let guard = self.changed.wait_timeout(state.0, remaining)
                        .map_err(|_| ReservationError::Poisoned)?.0;
                    wait.guard(guard, "session_state")
                }
                None => {
                    state.1.finish();
                    let wait = Wait::start();
                    let guard = self.changed.wait(state.0).map_err(|_| ReservationError::Poisoned)?;
                    wait.guard(guard, "session_state")
                }
            };
            state = next;
            if state.poisoned {
                return Err(ReservationError::Poisoned);
            }
        }
        state.active = Some(token);
        state.owner = Some(std::thread::current().id());
        state.depth = 1;
        note_lane_acquired();
        Ok(OperationReservation {
            lane: self,
            token,
            _thread_bound: std::marker::PhantomData,
        })
    }

    /// Whether the calling thread owns this lane (a `reserve` would nest).
    pub fn held_by_current_thread(&self) -> bool {
        self.state().is_ok_and(|state| state.owner == Some(std::thread::current().id()) && state.depth > 0)
    }

    /// Compatibility entrypoint for callers migrating from session_input_lock.
    pub fn lock(&self) -> Result<OperationReservation<'_>, ReservationError> {
        self.reserve()
    }

    pub fn try_lock(&self) -> Result<OperationReservation<'_>, ReservationError> {
        self.try_reserve(false)
    }

    /// Register a coalesced wake only on an occupied lane. Never queue a
    /// ticket or jump ahead of a synchronous request (including Stop).
    pub(super) fn try_ingress(&self) -> Result<OperationReservation<'_>, ReservationError> {
        self.try_reserve(true)
    }

    fn try_reserve(&self, ingress: bool) -> Result<OperationReservation<'_>, ReservationError> {
        super::input_ledger::assert_ledger_lock_not_held("a session lane");
        let mut state = self.state()?;
        if state.poisoned {
            return Err(ReservationError::Poisoned);
        }
        if state.active.is_some() || state.next != state.serving {
            state.ingress_waiting |= ingress;
            return Err(ReservationError::WouldBlock);
        }
        let token = state.next;
        state.next = state
            .next
            .checked_add(1)
            .ok_or(ReservationError::Exhausted)?;
        state.active = Some(token);
        state.owner = Some(std::thread::current().id());
        state.depth = 1;
        note_lane_acquired();
        Ok(OperationReservation {
            lane: self,
            token,
            _thread_bound: std::marker::PhantomData,
        })
    }

    /// Observers can inspect admission even while a native operation is waiting.
    pub fn snapshot(&self) -> Result<LaneSnapshot, ReservationError> {
        let state = self.state()?;
        Ok(LaneSnapshot {
            active: state.active,
            waiting: state.next - state.serving - state.cancelled.len() as u64 - u64::from(state.active.is_some()),
            poisoned: state.poisoned,
        })
    }
}

impl OperationReservation<'_> {
    pub fn token(&self) -> u64 {
        self.token
    }

    /// Validate an existing execution capability without admitting another owner.
    /// Tokens alone are not identities: independent lanes may have equal tokens.
    /// The private fields and !Send/!Sync marker prevent manufacturing or moving
    /// a reservation to bypass the owning thread's native-operation fence.
    pub(crate) fn is_current_for(&self, lane: &OperationLane) -> Result<bool, ReservationError> {
        if !std::ptr::eq(self.lane, lane) {
            return Ok(false);
        }
        let state = lane.state()?;
        Ok(!state.poisoned
            && state.active == Some(self.token)
            && state.owner == Some(std::thread::current().id())
            && state.depth > 0)
    }
}

impl Drop for OperationReservation<'_> {
    fn drop(&mut self) {
        LANES_HELD.with(|held| held.set(held.get().saturating_sub(1)));
        // Poison is fail-closed as with the previous mutex: unwinding through
        // native/store IO cannot authorize the next mutation as a safe retry.
        let wait = Wait::start();
        let state = self
            .lane
            .state
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let mut state = wait.guard(state, "session_state");
        if state.active != Some(self.token) {
            state.poisoned = true;
        } else {
            state.poisoned |= std::thread::panicking();
            state.depth -= 1;
            if state.depth == 0 {
                state.active = None;
                state.owner = None;
                state.serving = self.token + 1; // reserve checked the successor.
                loop {
                    let serving = state.serving;
                    if !state.cancelled.remove(&serving) {
                        break;
                    }
                    state.serving += 1;
                }
            }
        }
        let notify = state.ingress_waiting && !state.poisoned
            && state.active.is_none() && state.next == state.serving;
        if notify {
            state.ingress_waiting = false;
        }
        drop(state);
        self.lane.changed.notify_all();
        if notify {
            super::owner_ingress::wake();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{mpsc, Arc};
    use std::time::{Duration, Instant};

    #[test]
    fn existing_capability_validates_lane_thread_and_poison_without_readmission() {
        let first = OperationLane::new();
        let second = OperationLane::new();
        let held = first.reserve().unwrap();
        let other = second.reserve().unwrap();
        assert_eq!(held.token(), other.token(), "tokens alone are not proof");
        assert!(held.is_current_for(&first).unwrap());
        assert!(!held.is_current_for(&second).unwrap());
        assert_eq!(first.state.lock().unwrap().depth, 1, "validation adds no admission");
        let owner = std::thread::current().id();
        let foreign = std::thread::spawn(|| std::thread::current().id()).join().unwrap();
        first.state.lock().unwrap().owner = Some(foreign);
        assert!(!held.is_current_for(&first).unwrap());
        first.state.lock().unwrap().owner = Some(owner);
        first.state.lock().unwrap().poisoned = true;
        assert!(!held.is_current_for(&first).unwrap());
        first.state.lock().unwrap().poisoned = false;
        assert!(held.is_current_for(&first).unwrap());
    }

    fn await_waiters(lane: &OperationLane, expected: u64) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while lane.snapshot().unwrap().waiting != expected {
            assert!(
                Instant::now() < deadline,
                "waiter failed to reach admission barrier"
            );
            std::thread::yield_now();
        }
    }

    /// r271 guard (b): the owner admission worker only tries lanes.
    #[cfg(debug_assertions)]
    #[test]
    fn try_only_thread_panics_instead_of_waiting_for_a_lane() {
        let lane = session_lane(&uuid::Uuid::new_v4().to_string()).unwrap();
        let (held_tx, held_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let holder = {
            let lane = lane.clone();
            std::thread::spawn(move || {
                let _held = lane.reserve().unwrap();
                held_tx.send(()).unwrap();
                let _ = release_rx.recv();
            })
        };
        held_rx.recv().unwrap();
        let waited = std::thread::spawn({
            let lane = lane.clone();
            move || {
                set_thread_lane_try_only(true);
                assert_eq!(lane.try_lock().unwrap_err(), ReservationError::WouldBlock);
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| lane.reserve().map(|_| ()))).is_err()
            }
        }).join().unwrap();
        assert!(waited, "a try-only thread must not block on a lane");
        release_tx.send(()).unwrap();
        holder.join().unwrap();
        // The panic inside reserve left the lane usable.
        assert!(lane.try_lock().is_ok());
        assert!(!thread_holds_lane());
    }

    #[test]
    fn registry_shares_one_lane_per_identity_and_other_sessions_progress() {
        let id = uuid::Uuid::new_v4().to_string();
        let first = session_lane(&id).unwrap();
        let same = session_lane(&id).unwrap();
        assert!(Arc::ptr_eq(&first, &same));
        let _held = first.reserve().unwrap();
        assert_eq!(same.try_lock().unwrap_err(), ReservationError::WouldBlock);
        let other = session_lane(&uuid::Uuid::new_v4().to_string()).unwrap();
        assert!(other.try_lock().is_ok());
    }

    #[test]
    fn native_wait_holds_capability_but_not_metadata_mutex() {
        let lane = Arc::new(OperationLane::new());
        let lease = lane.reserve().unwrap();
        // Directly prove that the execution capability contains no locked mutex.
        assert!(lane.state.try_lock().is_ok());
        let other = Arc::clone(&lane);
        let (tx, rx) = mpsc::channel();
        let worker = std::thread::spawn(move || {
            let next = other.reserve().unwrap();
            tx.send(next.token()).unwrap();
        });
        await_waiters(&lane, 1);
        assert_eq!(lane.snapshot().unwrap().active, Some(lease.token()));
        assert!(matches!(rx.try_recv(), Err(mpsc::TryRecvError::Empty)));
        assert_eq!(lane.try_lock().unwrap_err(), ReservationError::WouldBlock);
        drop(lease);
        assert_eq!(rx.recv_timeout(Duration::from_secs(5)).unwrap(), 1);
        worker.join().unwrap();
        assert_eq!(lane.snapshot().unwrap().waiting, 0);
    }

    #[test]
    fn stop_then_revert_cannot_overtake_pending_native_settlement() {
        let lane = Arc::new(OperationLane::new());
        let sending = lane.reserve().unwrap();
        let (tx, rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let stop_lane = Arc::clone(&lane);
        let stop_tx = tx.clone();
        let stop = std::thread::spawn(move || {
            let lease = stop_lane.reserve().unwrap();
            stop_tx.send(("stop", lease.token())).unwrap();
            release_rx.recv().unwrap();
        });
        await_waiters(&lane, 1);
        let revert_lane = Arc::clone(&lane);
        let revert = std::thread::spawn(move || {
            let lease = revert_lane.reserve().unwrap();
            tx.send(("revert", lease.token())).unwrap();
        });
        await_waiters(&lane, 2);
        drop(sending); // durable/native settlement has finished.
        assert_eq!(
            rx.recv_timeout(Duration::from_secs(5)).unwrap(),
            ("stop", 1)
        );
        assert!(matches!(rx.try_recv(), Err(mpsc::TryRecvError::Empty)));
        release_tx.send(()).unwrap();
        assert_eq!(
            rx.recv_timeout(Duration::from_secs(5)).unwrap(),
            ("revert", 2)
        );
        stop.join().unwrap();
        revert.join().unwrap();
    }

    #[test]
    fn unwind_fails_closed_and_wakes_existing_waiter() {
        let lane = Arc::new(OperationLane::new());
        let first = lane.reserve().unwrap();
        let other = Arc::clone(&lane);
        let waiter = std::thread::spawn(move || other.reserve().unwrap_err());
        await_waiters(&lane, 1);
        let failure = std::panic::catch_unwind(move || {
            let _lease = first;
            panic!("injected uncertain native outcome");
        });
        assert!(failure.is_err());
        assert_eq!(waiter.join().unwrap(), ReservationError::Poisoned);
        assert_eq!(lane.try_lock().unwrap_err(), ReservationError::Poisoned);
    }

    #[test]
    fn nested_input_keeps_outer_lifecycle_capability_until_final_settlement() {
        let lane = Arc::new(OperationLane::new());
        let outer = lane.reserve().unwrap();
        let nested = lane.reserve().unwrap();
        assert_eq!(outer.token(), nested.token());
        let other = Arc::clone(&lane);
        let (tx, rx) = mpsc::channel();
        let waiter = std::thread::spawn(move || {
            let lease = other.reserve().unwrap();
            tx.send(lease.token()).unwrap();
        });
        await_waiters(&lane, 1);
        drop(nested);
        assert!(matches!(rx.try_recv(), Err(mpsc::TryRecvError::Empty)));
        assert_eq!(lane.snapshot().unwrap().active, Some(outer.token()));
        drop(outer);
        assert_eq!(rx.recv_timeout(Duration::from_secs(5)).unwrap(), 1);
        waiter.join().unwrap();
    }
}

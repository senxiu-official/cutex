//! Business threads only try the sample cache. Totals and guard checks are
//! independent of cache capacity and contention, including failed attempts.
use super::{HeldMarker, Kind, Lock, Site};
use crate::management::v2::control_timing::{http, Histogram};
use serde_json::{json, Value};
use std::{
    collections::VecDeque,
    panic::Location,
    sync::{
        atomic::{AtomicU64, Ordering::Relaxed},
        Arc, Mutex, OnceLock,
    },
    time::{Duration, Instant},
};

const ACTIVE_LIMIT: usize = 128;
const RECENT_LIMIT: usize = 64;
const RECENT_SLOW_LIMIT: usize = 16;
const SLOW_NS: u64 = 250_000_000;
const RATE_NS: u64 = 1_000_000_000;

#[derive(Clone, Copy)]
enum Role {
    Authority,
    Delivery,
    AsksWrite,
    AsksRead,
    Other,
}
impl Role {
    fn classify(lock: Lock, kind: Kind) -> Self {
        // Both entry points take the SAME OS fence. Keep Lock::Authority
        // for holder matching and the lock-order guard.
        match (lock, kind) {
            (Lock::Authority, Kind::Blocking) => Self::Authority,
            (Lock::Authority, Kind::Try) => Self::Delivery,
            (Lock::AsksWrite, _) => Self::AsksWrite,
            _ => Self::Other,
        }
    }
    fn label(self) -> &'static str {
        match self {
            Self::Authority => "authority",
            Self::Delivery => "delivery_mutations",
            Self::AsksWrite => "asks_write",
            Self::AsksRead => "asks_read",
            Self::Other => "other",
        }
    }
}

#[derive(Default)]
struct Totals {
    attempts: AtomicU64,
    failed: AtomicU64,
    wait: Histogram,
    hold: Histogram,
    slow: AtomicU64,
    next_log: AtomicU64,
    suppressed: AtomicU64,
}
impl Totals {
    fn finish(&self, wait: u64, hold: Option<u64>, now: u64) -> bool {
        self.wait.record(wait);
        if let Some(ns) = hold {
            self.hold.record(ns);
        } else {
            self.failed.fetch_add(1, Relaxed);
        }
        if wait.max(hold.unwrap_or_default()) < SLOW_NS {
            return false;
        }
        self.slow.fetch_add(1, Relaxed);
        let next = self.next_log.load(Relaxed);
        if now >= next
            && self
                .next_log
                .compare_exchange(next, now.saturating_add(RATE_NS), Relaxed, Relaxed)
                .is_ok()
        {
            return true;
        }
        self.suppressed.fetch_add(1, Relaxed);
        false
    }
    fn snapshot(&self) -> Value {
        json!({"attempts":self.attempts.load(Relaxed),"failed":self.failed.load(Relaxed),
            "wait":self.wait.snapshot(),"hold":self.hold.snapshot(),
            "slow":self.slow.load(Relaxed),"slowLogsSuppressed":self.suppressed.load(Relaxed)})
    }
}

pub(crate) struct Active {
    ticket: u64,
    lock: Lock,
    role: Role,
    kind: Kind,
    operation: &'static str,
    caller: Site,
    request_id: Option<http::RequestId>,
    thread: std::thread::ThreadId,
    start: Instant,
    acquired: OnceLock<Instant>,
    released: OnceLock<Instant>,
    waited_for: Vec<u64>,
}
impl Active {
    // The shared and exclusive operations use one AskStore lock file.
    fn conflicts(&self, lock: Lock, role: Role) -> bool {
        self.lock == lock && !matches!((self.role, role), (Role::AsksRead, Role::AsksRead))
    }
    fn active_sample(&self) -> Option<Value> {
        // A guard may close between cloning the cache and encoding the row.
        // Observe release once and never put a completed row in "active".
        let acquired = self.acquired.get().copied();
        let now = Instant::now();
        self.released
            .get()
            .is_none()
            .then(|| self.sample(acquired, now, false))
    }
    pub(crate) fn completed_sample(&self) -> Value {
        self.sample(
            self.acquired.get().copied(),
            *self.released.get().unwrap(),
            true,
        )
    }
    fn sample(&self, acquired: Option<Instant>, end: Instant, completed: bool) -> Value {
        let mut value = json!({"schema":1,"lock":self.lock.label(),"role":self.role.label(),
            "mode":if matches!(self.role, Role::AsksRead) {"shared"} else {"exclusive"},
            "operation":self.operation,"kind":self.kind.label(),"pid":std::process::id(),"ticket":self.ticket,
            "thread":format!("{:?}",self.thread),"caller":{"file":super::source(self.caller),"line":self.caller.line()},
            "acquired":acquired.is_some(),"waitNs":ns(acquired.unwrap_or(end).duration_since(self.start)),
            "holdNs":acquired.map(|at| ns(end.duration_since(at))).unwrap_or_default(),
            "observedLocalHolderTickets":self.waited_for});
        if acquired.is_some() {
            value["holder"] = json!(format!(
                "{}@{}:{}",
                self.operation,
                super::source(self.caller),
                self.caller.line()
            ));
        }
        if let Some(key) = self.request_id {
            value["requestId"] = json!(key.to_string());
        }
        if completed {
            let at =
                chrono::Utc::now() - chrono::Duration::from_std(end.elapsed()).unwrap_or_default();
            value["observedAt"] = json!(at.to_rfc3339_opts(chrono::SecondsFormat::Millis, true));
        } else {
            value["phase"] = json!(if acquired.is_some() {
                "held"
            } else {
                "waiting"
            });
            value["elapsedNs"] = json!(ns(end.duration_since(self.start)));
        }
        value
    }
}

fn ns(d: Duration) -> u64 {
    d.as_nanos().min(u128::from(u64::MAX)) as u64
}

#[derive(Default)]
struct Samples {
    active: Vec<Arc<Active>>,
    recent: VecDeque<Arc<Active>>,
    slow: VecDeque<Arc<Active>>,
}
struct Registry {
    origin: Instant,
    attempts: AtomicU64,
    completed: AtomicU64,
    dropped: AtomicU64,
    recent_drops: AtomicU64,
    totals: [Totals; 5],
    samples: Mutex<Samples>,
}
impl Registry {
    fn new() -> Self {
        Self {
            origin: Instant::now(),
            attempts: 0.into(),
            completed: 0.into(),
            dropped: 0.into(),
            recent_drops: 0.into(),
            totals: Default::default(),
            samples: Mutex::new(Samples::default()),
        }
    }
}
fn registry() -> &'static Registry {
    static R: OnceLock<Registry> = OnceLock::new();
    R.get_or_init(Registry::new)
}

pub struct Attempt {
    reg: &'static Registry,
    active: Arc<Active>,
    marker: Option<HeldMarker>,
    capture: Option<super::runtime::Hold>,
}
impl Attempt {
    #[track_caller]
    pub fn begin(lock: Lock, kind: Kind) -> Self {
        Self::start(registry(), lock, kind, Role::classify(lock, kind).label())
    }
    #[track_caller]
    pub(crate) fn asks(kind: Kind, operation: &'static str, shared: bool) -> Self {
        let role = if shared {
            Role::AsksRead
        } else {
            Role::AsksWrite
        };
        Self::start_as(registry(), Lock::AsksWrite, kind, operation, role)
    }
    #[track_caller]
    fn start(reg: &'static Registry, lock: Lock, kind: Kind, operation: &'static str) -> Self {
        Self::start_as(reg, lock, kind, operation, Role::classify(lock, kind))
    }
    #[track_caller]
    fn start_as(
        reg: &'static Registry,
        lock: Lock,
        kind: Kind,
        operation: &'static str,
        role: Role,
    ) -> Self {
        let _ = super::reporter();
        let ticket = reg.attempts.fetch_add(1, Relaxed).wrapping_add(1);
        reg.totals[role as usize].attempts.fetch_add(1, Relaxed);
        let mut samples = reg.samples.try_lock().ok();
        let mut waited_for = Vec::new();
        if let Some(s) = &mut samples {
            // Finish never waits for this cache, so reclaim missed releases.
            s.active.retain(|a| a.released.get().is_none());
            waited_for.extend(
                s.active
                    .iter()
                    .filter(|a| a.conflicts(lock, role) && a.acquired.get().is_some())
                    .map(|a| a.ticket)
                    .take(16),
            );
        }
        let active = Arc::new(Active {
            ticket,
            lock,
            role,
            kind,
            operation,
            caller: Location::caller(),
            request_id: http::request_id(),
            thread: std::thread::current().id(),
            start: Instant::now(),
            acquired: OnceLock::new(),
            released: OnceLock::new(),
            waited_for,
        });
        if let Some(mut s) = samples.filter(|s| s.active.len() < ACTIVE_LIMIT) {
            s.active.push(active.clone());
        } else {
            reg.dropped.fetch_add(1, Relaxed);
        }
        Self {
            reg,
            active,
            marker: None,
            capture: None,
        }
    }
    pub fn acquired(&mut self) {
        let a = &self.active;
        if a.acquired.get().is_none() {
            let at = *a.acquired.get_or_init(Instant::now);
            let label = match a.role {
                Role::Other => a.lock.label(),
                role => role.label(),
            };
            let mode = if matches!(a.role, Role::AsksRead) { "shared" } else { "exclusive" };
            self.capture = super::runtime::Hold::enter(label, mode, a.caller, a.start, at);
        }
        // The existing lock-order check covers exclusive guards only.
        if !matches!(a.role, Role::AsksRead) {
            self.marker
                .get_or_insert_with(|| HeldMarker::enter(a.lock, a.caller));
        }
    }
    pub fn released(&mut self) {
        let end = *self.active.released.get_or_init(Instant::now);
        if let Some(hold) = self.capture.take() { hold.release(end); }
        drop(self.marker.take());
    }
}
impl Drop for Attempt {
    fn drop(&mut self) {
        self.released();
        let a = &self.active;
        let end = *a.released.get().unwrap();
        let acquired = a.acquired.get().copied();
        let wait = ns(acquired.unwrap_or(end).duration_since(a.start));
        let hold = acquired.map(|t| ns(end.duration_since(t)));
        let reg = self.reg;
        reg.completed.fetch_add(1, Relaxed);
        let emit =
            reg.totals[a.role as usize].finish(wait, hold, ns(end.duration_since(reg.origin)));
        let slow = wait.max(hold.unwrap_or_default()) >= SLOW_NS;
        if let Ok(mut s) = reg.samples.try_lock() {
            s.active.retain(|slot| slot.released.get().is_none());
            if s.recent.len() == RECENT_LIMIT {
                s.recent.pop_front();
            }
            s.recent.push_back(a.clone());
            if slow {
                if s.slow.len() == RECENT_SLOW_LIMIT {
                    s.slow.pop_front();
                }
                s.slow.push_back(a.clone());
            }
        } else {
            reg.recent_drops.fetch_add(1, Relaxed);
        }
        if slow {
            crate::management::v2::control_timing::file_log::lock(a);
        }
        if acquired.is_none()
            && a.request_id.is_some()
            && matches!(a.kind, Kind::Try)
            && matches!(a.lock, Lock::Authority | Lock::AsksWrite)
        {
            http::failed_try(a);
        }
        if emit {
            // The OS lock has closed. An outer authority lock may still be
            // held, so even JSON formatting happens on the reporter thread.
            let sample = a.clone();
            super::async_report("cutex-lock-accounting", move || {
                sample.completed_sample().to_string()
            });
        }
    }
}

pub fn snapshot() -> Value {
    snapshot_of(registry())
}

fn snapshot_of(r: &Registry) -> Value {
    let (active, recent, slow) = {
        let s = r.samples.lock().unwrap_or_else(|e| e.into_inner());
        (s.active.clone(), s.recent.clone(), s.slow.clone())
    };
    let mut roles = serde_json::Map::new();
    for role in [
        Role::Authority,
        Role::Delivery,
        Role::AsksWrite,
        Role::AsksRead,
        Role::Other,
    ] {
        roles.insert(role.label().into(), r.totals[role as usize].snapshot());
    }
    json!({"scope":"process","pid":std::process::id(),"attempts":r.attempts.load(Relaxed),"completed":r.completed.load(Relaxed),
        "overflow":r.dropped.load(Relaxed),"recentDrops":r.recent_drops.load(Relaxed),"logDrops":super::LOG_DROPS.load(Relaxed),
        "roles":roles,"approximate":true,"slowThresholdMs":SLOW_NS/1_000_000,"slowLogIntervalMs":RATE_NS/1_000_000,
        "bucketUpperMs":[1,5,10,50,100,250,500,1000,5000,null],
        "active":active.iter().filter_map(|a|a.active_sample()).collect::<Vec<_>>(),
        "recentSlow":slow.iter().map(|a|a.completed_sample()).collect::<Vec<_>>(),
        "recent":recent.iter().map(|a|a.completed_sample()).collect::<Vec<_>>()})
}

#[cfg(test)]
pub(crate) fn completed_fixture() -> Arc<Active> {
    let mut attempt = Attempt::asks(Kind::Try, "write", false);
    attempt.acquired();
    attempt.released();
    attempt.active.clone()
}

#[cfg(test)]
mod tests {
    use super::super::FileGuard;
    use super::*;

    #[test]
    fn shared_readers_do_not_block_one_another_and_slow_samples_survive_fast_churn() {
        let reg: &'static Registry = Box::leak(Box::new(Registry::new()));
        let read =
            || Attempt::start_as(reg, Lock::AsksWrite, Kind::Try, "snapshot", Role::AsksRead);
        let mut reader = read();
        reader.acquired();
        assert!(reader.marker.is_none());
        assert!(read().active.waited_for.is_empty());
        let writer = Attempt::start(reg, Lock::AsksWrite, Kind::Try, "write");
        assert_eq!(writer.active.waited_for, [reader.active.ticket]);
        drop(writer);
        let at = *reader.active.acquired.get().unwrap();
        reader
            .active
            .released
            .set(at + Duration::from_nanos(SLOW_NS))
            .unwrap();
        drop(reader);
        for _ in 0..RECENT_LIMIT {
            drop(read());
        }
        let snapshot = snapshot_of(reg);
        let row = &snapshot["recentSlow"][0];
        assert_eq!(row["mode"], "shared");
        assert_eq!(row["role"], "asks_read");
        assert_eq!(row["holdNs"], SLOW_NS);
        assert_eq!(snapshot["roles"]["asks_read"]["hold"]["count"], 1);
        assert!(snapshot["recent"]
            .as_array()
            .unwrap()
            .iter()
            .all(|r| r["ticket"] != row["ticket"]));
    }

    #[test]
    fn cache_reader_never_delays_an_attempt_or_hides_totals() {
        let reg = Box::leak(Box::new(Registry::new()));
        let _held = reg.samples.lock().unwrap();
        let mut a = Attempt::start(reg, Lock::Authority, Kind::Try, "delivery_mutations");
        a.acquired();
        drop(a);
        drop(Attempt::start(reg, Lock::AsksWrite, Kind::Try, "write"));
        let delivery = reg.totals[Role::Delivery as usize].snapshot();
        assert_eq!(delivery["hold"]["count"], 1);
        assert_eq!(delivery["wait"]["count"], 1);
        let asks = reg.totals[Role::AsksWrite as usize].snapshot();
        assert_eq!(asks["hold"]["count"], 0);
        assert_eq!(asks["failed"], 1);
        assert_eq!(reg.dropped.load(Relaxed), 2);
        assert_eq!(reg.recent_drops.load(Relaxed), 2);
    }

    #[test]
    fn a_cached_reference_does_not_report_a_released_lock_as_active() {
        let reg = Box::leak(Box::new(Registry::new()));
        let mut guard = Attempt::start(reg, Lock::AsksWrite, Kind::Try, "archive");
        let observed = guard.active.clone();
        assert_eq!(observed.active_sample().unwrap()["phase"], "waiting");
        guard.acquired();
        let held = observed.active_sample().unwrap();
        assert_eq!(held["phase"], "held");
        assert_eq!(held["operation"], "archive");
        assert_eq!(held["kind"], "try");
        guard.released();
        assert!(observed.active_sample().is_none());
        let hold = observed.completed_sample()["holdNs"].clone();
        drop(guard);
        assert_eq!(snapshot_of(reg)["recent"][0]["holdNs"], hold);
    }

    #[test]
    fn slow_wait_and_hold_share_a_per_role_log_window() {
        let totals = Totals::default();
        assert!(!totals.finish(SLOW_NS - 1, Some(SLOW_NS - 1), 0));
        assert!(totals.finish(SLOW_NS, None, 1));
        assert!(!totals.finish(0, Some(SLOW_NS), RATE_NS));
        assert!(totals.finish(0, Some(SLOW_NS), RATE_NS + 1));
        assert_eq!(totals.snapshot()["slow"], 3);
        assert_eq!(totals.snapshot()["slowLogsSuppressed"], 1);
    }

    #[test]
    fn waste_guard_accounting_overflow_is_bounded_and_never_blocks_acquisition() {
        let mut attempts = Vec::new();
        for _ in 0..256 {
            let mut attempt = Attempt::begin(Lock::Usage, Kind::Try);
            attempt.acquired();
            attempts.push(attempt);
        }
        {
            let r = registry().samples.lock().unwrap();
            assert!(r.active.len() <= 128);
            assert!(registry().dropped.load(Relaxed) > 0);
        }
        drop(attempts);
        let r = registry().samples.lock().unwrap();
        assert!(!r.active.iter().any(|a| a.released.get().is_none()
            && a.lock == Lock::Usage
            && a.thread == std::thread::current().id()));
    }
    #[test]
    fn waste_guard_lock_accounting_closes_before_observation_and_tracks_try_waiter() {
        let path = std::env::temp_dir().join(format!("accounting-{}.lock", uuid::Uuid::new_v4()));
        let open = || {
            std::fs::OpenOptions::new()
                .create(true)
                .truncate(false)
                .read(true)
                .write(true)
                .open(&path)
                .unwrap()
        };
        // Isolate the bounded sample ring from parallel tests and overflows.
        let reg: &'static Registry = Box::leak(Box::new(Registry::new()));
        let id = uuid::Uuid::new_v4().to_string();
        let _worker = http::worker(&id);
        let held = FileGuard::acquire_with(
            open(),
            Attempt::start(reg, Lock::Authority, Kind::Blocking, "authority"),
        )
        .unwrap();
        let ticket = held.attempt.as_ref().unwrap().active.ticket;
        assert!(FileGuard::try_acquire_with(
            open(),
            Attempt::start(reg, Lock::Authority, Kind::Try, "delivery_mutations")
        )
        .unwrap()
        .is_none());
        let observed = snapshot_of(reg);
        let holder = &observed["active"][0];
        assert_eq!(holder["ticket"], ticket);
        assert_eq!(holder["role"], "authority");
        assert_eq!(holder["phase"], "held");
        assert!(holder["holder"].as_str().unwrap().starts_with("authority@"));
        assert_eq!(holder["requestId"], id);
        assert!(holder["caller"]["line"].is_u64());
        let failed = observed["recent"]
            .as_array()
            .unwrap()
            .iter()
            .find(|v| {
                v["observedLocalHolderTickets"]
                    .as_array()
                    .is_some_and(|xs| xs.iter().any(|v| v == ticket))
            })
            .cloned()
            .unwrap();
        assert_eq!(failed["acquired"], false);
        assert_eq!(failed["kind"], "try");
        assert_eq!(failed["role"], "delivery_mutations");
        assert_eq!(failed["requestId"], id);
        assert_eq!(failed["holdNs"], 0);
        drop(held);
        let reacquired = FileGuard::try_acquire(open(), Lock::Authority)
            .unwrap()
            .expect("release before logging");
        drop(reacquired);
        assert!(!snapshot_of(reg)["active"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v["ticket"] == ticket));
        std::fs::remove_file(path).unwrap();
    }
    #[test]
    fn waste_guard_attempt_error_and_unwind_remove_live_slot() {
        let ticket = {
            let attempt = Attempt::begin(Lock::AsksWrite, Kind::Blocking);
            attempt.active.ticket
        };
        assert!(!snapshot()["active"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v["ticket"] == ticket));
        let result = std::panic::catch_unwind(|| {
            let mut attempt = Attempt::begin(Lock::Usage, Kind::Blocking);
            attempt.acquired();
            panic!("synthetic test unwind");
        });
        assert!(result.is_err());
        let r = registry().samples.lock().unwrap();
        assert!(!r.active.iter().any(|a| a.released.get().is_none()
            && a.lock == Lock::Usage
            && a.thread == std::thread::current().id()));
    }
}

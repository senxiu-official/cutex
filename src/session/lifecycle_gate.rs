//! Shared with Management retirement, restoration, fork and storage cleanup.
//! Callers take this gate before the durable session-store file lock.
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::OnceLock;
use crate::management::v2::session_coordination::{
    OperationLane, OperationReservation, ReservationError, session_lane,
};

pub static MANAGEMENT_V2_SESSION_MUTATION_LOCK: OnceLock<OperationLane> = OnceLock::new();

// Cleanup and deletion need exclusion even while an adapter has not published
// a durable binding yet. Register under the global lane BEFORE releasing it.
// Only departures can race an exclusive check made under that same lane.
static ADAPTERS: AtomicUsize = AtomicUsize::new(0);

// Publish before decrementing the final count. A cleanup observing zero
// must also observe any unsettled effect, even after its guard is gone.
static UNSETTLED: AtomicBool = AtomicBool::new(false);

#[derive(Debug, PartialEq, Eq)]
pub enum AdapterFence {
    Busy,
    RestartRequired,
}

impl AdapterFence {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Busy => "adapter_lifecycle_busy",
            Self::RestartRequired => "adapter_lifecycle_restart_required",
        }
    }
}

impl std::fmt::Display for AdapterFence {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Busy => "adapter lifecycle busy; retry after it finishes",
            Self::RestartRequired => "adapter operation panicked; restart the management service",
        })
    }
}
impl std::error::Error for AdapterFence {}

fn lane() -> &'static OperationLane {
    MANAGEMENT_V2_SESSION_MUTATION_LOCK.get_or_init(OperationLane::new)
}

fn reserve() -> anyhow::Result<OperationReservation<'static>> {
    lane().lock().map_err(|_| anyhow::anyhow!("management v2 session mutation lock poisoned"))
}

fn exclusive(guard: OperationReservation<'static>) -> anyhow::Result<OperationReservation<'static>> {
    let active = ADAPTERS.load(Ordering::Acquire);
    if UNSETTLED.load(Ordering::Acquire) {
        return Err(AdapterFence::RestartRequired.into());
    }
    if active != 0 {
        return Err(anyhow::Error::new(ReservationError::WouldBlock)
            .context(AdapterFence::Busy));
    }
    Ok(guard)
}

pub fn lock() -> anyhow::Result<OperationReservation<'static>> {
    exclusive(reserve()?)
}

pub(crate) fn try_lock_for_cleanup() -> anyhow::Result<OperationReservation<'static>> {
    exclusive(lane().try_lock().map_err(|_| anyhow::anyhow!("session mutation busy; cleanup deferred"))?)
}

/// Starts under the whole-store lane. Once preflight resolves a session-local
/// adapter, keep the caller's canonical session reservation and the exclusion
/// against cleanup for the rest of the effect, including its row CAS. Never
/// reacquire the global lane under provider or adapter locks.
pub struct RuntimeAdmission {
    global: Option<OperationReservation<'static>>,
}

impl RuntimeAdmission {
    pub fn acquire() -> anyhow::Result<Self> {
        Ok(Self { global: Some(reserve()?) })
    }

    pub fn enter_adapter(&mut self, id: &str) -> anyhow::Result<()> {
        anyhow::ensure!(self.global.is_some() && session_lane(id)?.held_by_current_thread(),
            "adapter operation requires the canonical session reservation");
        ADAPTERS.fetch_add(1, Ordering::AcqRel);
        drop(self.global.take());
        Ok(())
    }
}

impl Drop for RuntimeAdmission {
    fn drop(&mut self) {
        // The canonical session lane poisons on unwind. Keep destructive
        // whole-store work fenced too if an effect did not settle normally.
        if self.global.is_none() {
            if std::thread::panicking() {
                UNSETTLED.store(true, Ordering::Release);
            }
            ADAPTERS.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rv214_adapter_panic_returns_count_but_keeps_restart_fence() {
        // UNSETTLED is process-wide and must never be reset by a test.
        const CHILD: &str = "CUTEX_TEST_RV214_PANIC_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "session::lifecycle_gate::tests::rv214_adapter_panic_returns_count_but_keeps_restart_fence", "--nocapture"])
                .env(CHILD, "1").output().unwrap();
            let err = String::from_utf8_lossy(&output.stderr);
            assert!(output.status.success() && err.contains("rv214 panic fence verified"), "{err}");
            return;
        }
        let panic = std::thread::spawn(|| {
            let id = "cutex.rv214-panic";
            let lane = session_lane(id).unwrap();
            let _session = lane.reserve().unwrap();
            let mut admission = RuntimeAdmission::acquire().unwrap();
            admission.enter_adapter(id).unwrap();
            panic!("rv214 injected panic");
        }).join().unwrap_err();
        assert_eq!(panic.downcast_ref::<&str>(), Some(&"rv214 injected panic"));
        for result in [lock(), try_lock_for_cleanup()] {
            let error = result.err().expect("destructive operation must stay fenced");
            assert_eq!(error.downcast_ref::<AdapterFence>(), Some(&AdapterFence::RestartRequired));
        }
        assert_eq!(ADAPTERS.load(Ordering::Acquire), 0);
        eprintln!("rv214 panic fence verified");
    }
}

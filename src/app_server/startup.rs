//! Startup-only budget for an owned Native process. Existing connections and
//! ordinary native RPCs keep their own timeouts.
use std::cell::Cell;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use super::client::{AppServerClientError, AppServerEndpoint};

pub const NATIVE_STARTUP_TIMEOUT: Duration = Duration::from_secs(40);
// An admitted start may consume its whole budget. Allow one full turn plus
// the final polling interval before leaving the original action retryable.
const STARTUP_ADMISSION_WAIT: Duration = Duration::from_secs(42);
const LISTENER_POLL: Duration = Duration::from_millis(100);
const MAX_NATIVE_STARTS: usize = 2;
static ACTIVE_STARTS: AtomicUsize = AtomicUsize::new(0);
thread_local! {
    static REGISTRATION_DEADLINE: Cell<Option<Instant>> = const { Cell::new(None) };
}

pub(crate) fn registration_deadline() -> Option<Instant> {
    REGISTRATION_DEADLINE.get()
}

/// The initial bridge registration is synchronous. Scope its timeout to
/// this caller so future heartbeats and re-registrations keep their defaults.
pub fn with_registration_deadline<T>(deadline: Option<Instant>, register: impl FnOnce() -> T) -> T {
    struct Restore(Option<Instant>);
    impl Drop for Restore {
        fn drop(&mut self) {
            REGISTRATION_DEADLINE.set(self.0);
        }
    }
    let _restore = Restore(REGISTRATION_DEADLINE.replace(deadline));
    register()
}

/// A permit is held through Native readiness. Admission never blocks a
/// lifecycle fence or starts a new process when this daemon is at capacity.
pub struct NativeStartupPermit<'a>(&'a AtomicUsize);

impl Drop for NativeStartupPermit<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
    }
}

#[derive(Debug)]
pub struct NativeStartupCapacity;

impl std::fmt::Display for NativeStartupCapacity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("native startup capacity busy")
    }
}

impl std::error::Error for NativeStartupCapacity {}

fn try_reserve(active: &AtomicUsize) -> Result<NativeStartupPermit<'_>, NativeStartupCapacity> {
    active.fetch_update(Ordering::AcqRel, Ordering::Acquire, |count| {
        (count < MAX_NATIVE_STARTS).then_some(count + 1)
    }).map_err(|_| NativeStartupCapacity)?;
    Ok(NativeStartupPermit(active))
}

pub fn reserve_native_startup() -> Result<NativeStartupPermit<'static>, NativeStartupCapacity> {
    try_reserve(&ACTIVE_STARTS)
}

pub(crate) struct NativeStartupBackoff {
    deadline: Instant,
    delay: Duration,
}

impl NativeStartupBackoff {
    pub(crate) fn new() -> Self {
        Self {
            deadline: Instant::now() + STARTUP_ADMISSION_WAIT,
            delay: Duration::from_millis(250),
        }
    }

    /// Call only after a typed capacity refusal and after releasing the host
    /// fence. The last retry runs at the end of the budget.
    pub(crate) fn wait(&mut self) -> bool {
        let wait = self.delay.min(self.deadline.saturating_duration_since(Instant::now()));
        if wait.is_zero() || crate::platform::lock_accounting::thread_holds_file_lock() {
            return false;
        }
        crate::checked_operation!(RetrySleep, std::thread::sleep(wait));
        self.delay = (self.delay * 2).min(Duration::from_secs(2));
        true
    }
}

pub fn remaining(deadline: Instant, method: &str) -> Result<Duration, AppServerClientError> {
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return Err(AppServerClientError::Timeout { method: method.into() });
    }
    Ok(remaining)
}

pub fn wait_for_native_listener(
    endpoint: &AppServerEndpoint,
    deadline: Instant,
    mut verify_owner: impl FnMut() -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    wait_for_listener(deadline, &mut verify_owner, || endpoint_ready(endpoint))
}

fn endpoint_ready(endpoint: &AppServerEndpoint) -> bool {
    match endpoint {
        #[cfg(unix)]
        AppServerEndpoint::UnixSocket { socket_path } => {
            use std::os::unix::fs::FileTypeExt;
            socket_path.metadata().is_ok_and(|metadata| metadata.file_type().is_socket())
        }
        AppServerEndpoint::LoopbackWebSocket { url, .. } => super::runtime::loopback_listener_is_reachable(url),
    }
}

fn wait_for_listener(
    deadline: Instant,
    mut verify_owner: impl FnMut() -> anyhow::Result<()>,
    mut ready: impl FnMut() -> bool,
) -> anyhow::Result<()> {
    loop {
        verify_owner()?;
        remaining(deadline, "native listener")?;
        if ready() {
            verify_owner()?;
            remaining(deadline, "native listener")?;
            return Ok(());
        }
        std::thread::park_timeout(remaining(deadline, "native listener")?.min(LISTENER_POLL));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn member_startup_capacity_refusal_has_a_retryable_code_and_a_bounded_wait() {
        use crate::schedules::runtime::RuntimeOnlineFailure;
        let error = anyhow::Error::new(NativeStartupCapacity).context("startup unavailable");
        let reason = RuntimeOnlineFailure::from_error(&error).unwrap();
        assert_eq!(reason.code(), "runtime_start_busy");
        assert_eq!(RuntimeOnlineFailure::from_code(reason.code()), Some(reason));
        assert!(reason.retryable());
        let mut backoff = NativeStartupBackoff::new();
        backoff.deadline = Instant::now();
        assert!(!backoff.wait());
    }

    #[test]
    fn member_startup_releases_launch_capacity_when_its_owner_exits() {
        let active = AtomicUsize::new(0);
        let first = try_reserve(&active).unwrap();
        let _second = try_reserve(&active).unwrap();
        assert!(try_reserve(&active).is_err());
        drop(first);
        assert!(try_reserve(&active).is_ok());
    }

    #[test]
    fn member_startup_checks_the_owner_before_and_after_a_successful_probe() {
        let mut checks = 0;
        let deadline = Instant::now() + NATIVE_STARTUP_TIMEOUT;
        let result = wait_for_listener(deadline, || {
            checks += 1;
            anyhow::ensure!(checks == 1, "startup owner changed");
            Ok(())
        }, || true);
        assert_eq!(result.unwrap_err().to_string(), "startup owner changed");
        assert_eq!(checks, 2);
        let result = wait_for_listener(deadline, || anyhow::bail!("startup owner exited"), || panic!("probe after exit"));
        assert_eq!(result.unwrap_err().to_string(), "startup owner exited");
    }
}

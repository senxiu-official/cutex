//! Core accounts for all persisted declarations and in-flight attempts in
//! the host's AskStore transaction. The execution pool also covers the interval
//! between cancellation and completed tree teardown, including ceiling changes.
use super::*;
use crate::config::ExternalCommandLimits;
use std::collections::HashMap;
use std::sync::{Condvar, LazyLock, Mutex};

#[derive(Default)]
struct Pool {
    active: Mutex<HashMap<String, u32>>,
    changed: Condvar,
}
static POOL: LazyLock<Pool> = LazyLock::new(Pool::default);

pub(super) struct Permit<'a> {
    pool: &'a Pool,
    owner: String,
}
impl Drop for Permit<'_> {
    fn drop(&mut self) {
        let mut active = self.pool.active.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(count) = active.get_mut(&self.owner) {
            *count -= 1;
            if *count == 0 {
                active.remove(&self.owner);
            }
        }
        self.pool.changed.notify_all();
    }
}

impl Pool {
    fn acquire(
        &'static self,
        ctx: &Context,
        cancel: &Cancel,
        limits: impl Fn() -> Check<ExternalCommandLimits>,
    ) -> Result<Permit<'static>, Outcome> {
        if cancel.is_cancelled() {
            return Err(Outcome::Cancelled);
        }
        let owner = &ctx.attempt.owner_session_id;
        cancel.on_cancel(move || {
            let _lock = self.active.lock().unwrap_or_else(|e| e.into_inner());
            self.changed.notify_all();
        });
        loop {
            let bound = limits().map_err(Outcome::Failed)?;
            let mut active = self.active.lock().unwrap_or_else(|e| e.into_inner());
            if cancel.is_cancelled() {
                return Err(Outcome::Cancelled);
            }
            let left = remaining(ctx);
            if left.is_zero() {
                return Err(Outcome::Timeout);
            }
            if active.values().sum::<u32>() < bound.per_host
                && active.get(owner).copied().unwrap_or_default() < bound.per_agent
            {
                *active.entry(owner.clone()).or_default() += 1;
                return Ok(Permit {
                    pool: self,
                    owner: owner.clone(),
                });
            }
            // Only oversubscribed claims wait here after a limit reduction.
            // Permit release and cancellation both signal immediately.
            drop(
                self.changed
                    .wait_timeout(active, left.min(Duration::from_secs(10)))
                    .unwrap_or_else(|e| e.into_inner()),
            );
        }
    }
}
pub(super) fn acquire(ctx: &Context, cancel: &Cancel) -> Result<Permit<'static>, Outcome> {
    POOL.acquire(ctx, cancel, || {
        crate::config::external_command_limits().map_err(|_| "commandLimitsUnavailable")
    })
}

#[test]
fn limits_preserve_active_permits_and_wake_queued_claims() {
    let pool: &'static Pool = Box::leak(Box::new(Pool::default()));
    let a = super::tests::context();
    let mut b = a.clone();
    b.attempt.owner_session_id = "second".into();
    let bound = || {
        Ok(ExternalCommandLimits {
            per_agent: 1,
            per_host: 2,
            timeout_seconds: 10,
        })
    };
    let pa = pool.acquire(&a, &Cancel::new(), bound).unwrap();
    let pb = pool.acquire(&b, &Cancel::new(), bound).unwrap();
    let cancel = Cancel::new();
    std::thread::scope(|scope| {
        let waiter = scope.spawn(|| pool.acquire(&a, &cancel, bound));
        cancel.cancel();
        assert!(matches!(waiter.join().unwrap(), Err(Outcome::Cancelled)));
    });
    drop(pb);
    let mut short = b.clone();
    short.deadline_at = Utc::now() + chrono::Duration::milliseconds(20);
    assert!(matches!(
        pool.acquire(&short, &Cancel::new(), || Ok(ExternalCommandLimits {
            per_host: 1,
            ..bound()?
        })),
        Err(Outcome::Timeout)
    ));
    drop(pa);
    assert!(pool.acquire(&a, &Cancel::new(), bound).is_ok());
}

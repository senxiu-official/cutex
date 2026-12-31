//! Fixed-cardinality admission telemetry. No I/O, allocation, label lookup
//! or diagnostic lock on the hot path. The diagnostics reader builds JSON.
use super::{nanos, Histogram};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

macro_rules! metric {
    ($name:ident { $($item:ident),+ $(,)? }) => {
        #[derive(Clone, Copy, Debug)]
        #[repr(usize)]
        pub enum $name { $($item),+ }
        impl $name {
            const ALL: &'static [Self] = &[$(Self::$item),+];
            pub(super) const fn name(self) -> &'static str {
                match self { $(Self::$item => stringify!($item)),+ }
            }
        }
    };
}

// The route branch that chose to hold or queue, not a guessed lock owner.
metric!(IngressDecision {
    SessionLane, MigrationCheck, ExistingHold, BehindHold, OwnerGate,
    StartView, StartDeferred, SteerDeferred, Unclassified,
});

static INGRESS_DECISIONS: [AtomicU64; IngressDecision::ALL.len()] =
    [const { AtomicU64::new(0) }; IngressDecision::ALL.len()];

impl IngressDecision {
    pub(super) fn count(self) {
        INGRESS_DECISIONS[self as usize].fetch_add(1, Relaxed);
    }

    pub(super) fn snapshot() -> Value {
        let mut counts = serde_json::Map::new();
        for &site in Self::ALL {
            counts.insert(site.name().into(), json!(INGRESS_DECISIONS[site as usize].load(Relaxed)));
        }
        Value::Object(counts)
    }
}

metric!(Reason {
    Migration, AuthorityBusy, AskReadBusy, AskWriteBusy, PositionChanged,
    WriterBusy, SqliteBusy, DeliveryChanged, Reserved, ReservationError,
    SessionProbeBusy, AskProbeBusy, RosterProbeBusy, DeliveryWriterBusy, DeliverySqliteBusy, DeliveryLeaseTimeout,
    GateOpen, GatePaused, GateDeferred, GateRetry, FinalPaused,
    DirectPauseVeto, ControlReadOnly, ControlFallback, ProbeBusy, SteerReadOnly,
    CacheHit, CacheHitAfterWait, CacheDelta, CacheFull, CacheBootstrap,
    ViewHit, ViewMiss, ViewUnversioned, ViewConcurrentMiss, ViewDelta,
    SteerBusy, SteerRetry, SteerLaneBusy, SteerBudgetExpired, SteerTargetChanged,
    HeldLaneBusy, HeldWriterBusy, HeldQueueBusy, HeldHeadCooling, HeldRetry,
    HeldClaimed, HeldDeferredAfterClaim, HeldExpired, HeldAlreadyClaimed,
    InContext, Failed, Rejected, Uncertain, Discarded, Superseded,
    SuppressedUnderAuthority, RoutingDeltaFallback, RoutingPreparationBusy,
    AskRefreshBusy, GateAskLockBusy,
});
metric!(Phase {
    Gate, FinalAdmission, WorkerLockWait, AuthorityLockWait, AuthorityHold,
    AuthorityPrepare, AskReadWait, AskWriteWait, RefreshWait, RefreshLoad,
    ProbePrepare, ProbeRecheck,
    Prepare, PrepareUnderAuthority, AskWriteTransaction, AskControlTransaction, AskWriteLateBusy, DeliveryReservation,
    DeliveryTransaction, DeliveryWriterQueue, ViewBuild, SteerBackoff, HeldBackoff, HeldClaim,
    OwnerToContext, OwnerToFailure, OwnerToRejection, BusReferenceRead,
});

static COUNTS: [AtomicU64; Reason::ALL.len()] = [const { AtomicU64::new(0) }; Reason::ALL.len()];
struct Timing {
    started: AtomicU64,
    total: Histogram,
}
static PHASES: [Timing; Phase::ALL.len()] = [const {
    Timing { started: AtomicU64::new(0), total: Histogram::new() }
}; Phase::ALL.len()];

impl Reason {
    pub fn count(self) {
        COUNTS[self as usize].fetch_add(1, Relaxed);
        if matches!(self, Self::AuthorityBusy | Self::AskReadBusy | Self::AskWriteBusy |
            Self::WriterBusy | Self::SqliteBusy | Self::Migration | Self::ProbeBusy |
            Self::SessionProbeBusy | Self::AskProbeBusy | Self::RosterProbeBusy |
            Self::DeliveryWriterBusy | Self::DeliverySqliteBusy |
            Self::SteerBusy | Self::SteerLaneBusy | Self::SteerBudgetExpired) {
            super::http::busy_signal(self);
        }
    }
}

#[must_use]
pub struct Span(Phase, Instant);
impl Drop for Span {
    fn drop(&mut self) {
        PHASES[self.0 as usize].total.record(nanos(self.1.elapsed()));
    }
}
impl Phase {
    pub fn start(self) -> Span {
        PHASES[self as usize].started.fetch_add(1, Relaxed);
        Span(self, Instant::now())
    }
    pub fn observe(self, duration: Duration) {
        let sample = &PHASES[self as usize];
        sample.started.fetch_add(1, Relaxed);
        sample.total.record(nanos(duration));
    }
}

thread_local! {
    static AUTHORITY: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
}
pub(crate) struct AuthorityScope(std::marker::PhantomData<std::rc::Rc<()>>);
pub(crate) fn authority_scope() -> AuthorityScope {
    AUTHORITY.with(|n| n.set(n.get() + 1));
    AuthorityScope(std::marker::PhantomData)
}
impl Drop for AuthorityScope {
    fn drop(&mut self) {
        AUTHORITY.with(|n| n.set(n.get() - 1));
    }
}
pub(crate) fn under_authority() -> bool {
    AUTHORITY.with(|n| n.get() != 0) || crate::asks::pause_admission::worker_fence_held()
}

pub(super) fn snapshot() -> Value {
    let mut reasons = serde_json::Map::new();
    for &reason in Reason::ALL {
        reasons.insert(reason.name().into(), json!(COUNTS[reason as usize].load(Relaxed)));
    }
    let mut phases = serde_json::Map::new();
    for &phase in Phase::ALL {
        let timing = &PHASES[phase as usize];
        let started = timing.started.load(Relaxed);
        let mut value = timing.total.snapshot();
        value["started"] = json!(started);
        // Approximate during concurrent updates: starts and completions
        // are sampled independently and can straddle the same operation.
        value["inFlight"] = json!(started.saturating_sub(timing.total.count.load(Relaxed)));
        phases.insert(phase.name().into(), value);
    }
    json!({"reasons": reasons, "phases": phases})
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn counts_success_waits_and_in_flight_without_caller_labels() {
        let before = snapshot();
        let phase = Phase::FinalAdmission.start();
        assert!(snapshot()["phases"]["FinalAdmission"]["inFlight"].as_u64().unwrap() >= 1);
        drop(phase);
        Reason::Reserved.count();
        let after = snapshot();
        assert!(after["phases"]["FinalAdmission"]["count"].as_u64() >
            before["phases"]["FinalAdmission"]["count"].as_u64());
        assert!(after["reasons"]["Reserved"].as_u64() > before["reasons"]["Reserved"].as_u64());
        assert_eq!(after["reasons"].as_object().unwrap().len(), Reason::ALL.len());
        assert_eq!(after["phases"].as_object().unwrap().len(), Phase::ALL.len());
    }
}

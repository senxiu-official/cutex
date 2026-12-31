//! Exclusive wall-clock attribution inside a Submit, Steer, InterruptSend or Worker.
//! Nested work pauses its parent. No strings, per-message keys, maps or logging on
//! the measured path. The only correlation is the enclosing HTTP sample's id.
//! Guards are thread-bound: start a fresh worker scope from the durable request
//! id at dispatch. A nested synchronous drain stays charged to its caller too,
//! so different rows must never be added together.
pub(crate) mod refresh;

use super::{nanos, Phase, CURRENT};
use serde_json::{json, Value};
use std::{marker::PhantomData, rc::Rc, time::Instant};

macro_rules! steps {
    ($($step:ident),+ $(,)?) => {
        #[derive(Clone, Copy, Debug, Eq, PartialEq)]
        pub enum Step { $($step),+ }
        impl Step {
            const ALL: &'static [Self] = &[$(Self::$step),+];
            fn label(self) -> &'static str {
                match self { $(Self::$step => stringify!($step)),+ }
            }
        }
    };
}

steps! {
    HttpOther, DispatchOther, WorkspaceAdmission,
    IngressCheck, IngressCommit, IngressMirror, IngressResult, IngressDbWait, IngressDb, MirrorPending, MirrorProject, MirrorWait, MirrorApply,
    WorkerMirror, WorkerClaim, WorkerRecover, WorkerRegistry, WorkerSession, WorkerAuthorize,
    WorkerStop, WorkerRoute, WorkerSettle, WorkerRetry, HeldAdmission, DrainEarlier,
    ValidateSubmit, RememberSubmit, MentionGrant, RouteEvent, RouteLedger, ImageStage,
    RegisterIdentity, OwnerActivity, SubmitHandler, PublishOutcome,
    SessionLane, SessionGate, RepositoryOpen, HeldCheck, CancelWaits, IdentityCheck,
    ActiveTurn, History, Route, OwnerGate, OwnerGateContext, OwnerStartView, MigrationView, PauseReader, QueueHead, QueueRead, QueueWrite, QueueFlush,
    Reserve, NativeSending, PrepareNative, Payload, RuntimeStatus, ReadNotes, ReadLedger,
    OwnerCarries, CarryLookup, CarryNotes, CarryResults, CarryBus, CarryFlush, CarryRecord, SettleCarries, NativeHandle, BindGeneration, FinalChecks, SyncNotes, NotesLookup, NotesBinding, NotesOrdered, NotesRpc,
    NativeRpc, NativeResult, NativeAccepted, NativeUnknown, SettleDelivery,
    EchoWait, EchoPair, LedgerOpen, LedgerRead, LedgerPayloadRead, LedgerPayloadWrite, LedgerWriteWait, LedgerConnectionWait,
    LedgerBegin, LedgerTransaction, LedgerCommit, DisposalOpen, DisposalWait, DisposalRead,
    PublishLock, OutboxRead, OutboxAppend, OutboxAck, EventAppend, EventQueue,
    RepositoryProcessWait, RepositoryFileWait, RepositoryAction,
    RefreshWait, SessionRefresh, RefreshWriteWait, RefreshWriteHold,
    AskRefreshWait, AskRefreshHold, LookupRefreshWait, LookupRefreshHold,
    ImageConnect, ImageCapability, BusProcessWait, BusFileWait, BusAction,
    BusIndexWait, BusIndexRefresh, BusSelect,
    PauseControlRows, PauseOrderView,
}

#[derive(Clone, Default)]
struct Bucket {
    ns: u64,
    calls: u32,
}

#[derive(Clone)]
pub(super) struct Timeline {
    buckets: [Bucket; Step::ALL.len()],
    active: Option<Step>,
    last: Instant,
    age_ms: Option<u64>,
    retry: Option<bool>,
    refresh_holders: u16,
    state: Option<ReceiptState>,
    first_native: Option<Instant>,
    last_native: Option<Instant>,
}

impl Timeline {
    pub(super) fn new(start: Instant) -> Self {
        Self {
            buckets: std::array::from_fn(|_| Bucket::default()),
            active: None,
            last: start,
            age_ms: None,
            retry: None,
            refresh_holders: 0,
            state: None,
            first_native: None,
            last_native: None,
        }
    }

    pub(super) fn charge(&mut self, phase: Phase, now: Instant) {
        let step = self.active.unwrap_or(match phase {
            Phase::Dispatch => Step::DispatchOther,
            _ => Step::HttpOther,
        });
        let bucket = &mut self.buckets[step as usize];
        bucket.ns = bucket
            .ns
            .saturating_add(nanos(now.duration_since(self.last)));
        self.last = now;
    }

    fn replace(&mut self, phase: Phase, next: Option<Step>, entering: bool) -> Option<Step> {
        self.charge(phase, Instant::now());
        if !entering && self.active == Some(Step::NativeRpc) {
            self.last_native = Some(self.last);
        }
        if entering && next == Some(Step::NativeRpc) {
            self.first_native.get_or_insert(self.last);
        }
        if let (true, Some(step)) = (entering, next) {
            let calls = &mut self.buckets[step as usize].calls;
            *calls = calls.saturating_add(1);
        }
        std::mem::replace(&mut self.active, next)
    }

    pub(super) fn slow_refresh(&self) -> bool {
        self.refresh_holders != 0
    }

    pub(super) fn queue_slow(&self) -> bool {
        self.retry == Some(false)
            && self.age_ms.is_some_and(|age| age >= super::SLOW_NS / 1_000_000)
    }

    pub(super) fn record(&self, route: super::Route) {
        if let (super::Route::Worker, Some(age), Some(retry)) = (route, self.age_ms, self.retry) {
            let histogram = if retry { &RETRY_AGE } else { &FIRST_QUEUE };
            histogram.record(age.saturating_mul(1_000_000));
        }
        if let Some(histograms) = histograms(route) {
            for (bucket, histogram) in self.buckets.iter().zip(histograms) {
                if bucket.calls > 0 || bucket.ns > 0 {
                    histogram.record(bucket.ns);
                }
            }
        }
    }

    pub(super) fn write(&self, row: &mut Value, total: u64) {
        let mut ns = serde_json::Map::new();
        let mut calls = serde_json::Map::new();
        for &step in Step::ALL {
            let bucket = &self.buckets[step as usize];
            if bucket.ns > 0 || bucket.calls > 0 {
                ns.insert(step.label().into(), json!(bucket.ns));
            }
            if bucket.calls > 0 {
                calls.insert(step.label().into(), json!(bucket.calls));
            }
        }
        row["inputNs"] = Value::Object(ns);
        row["inputCalls"] = Value::Object(calls);
        // Sum only exclusive work. A coarse wrapper is not evidence that
        // its own time was attributed to an operation inside it.
        let gap = [
            Step::DispatchOther, Step::WorkerClaim, Step::WorkerRoute, Step::WorkerSettle, Step::WorkerRecover,
            Step::HeldAdmission, Step::DrainEarlier, Step::SubmitHandler, Step::Route,
            Step::OwnerGateContext, Step::OwnerGate, Step::OwnerStartView, Step::QueueHead,
            Step::QueueFlush, Step::Reserve, Step::PrepareNative, Step::NativeSending,
            Step::OwnerCarries, Step::CarryNotes, Step::CarryBus, Step::FinalChecks,
        ].iter().fold(0u64, |sum, &step| sum.saturating_add(self.buckets[step as usize].ns));
        row["dispatchGapNs"] = json!(gap);
        if self.refresh_holders != 0 {
            row["refreshHoldersAtWaitStart"] = json!(refresh::labels(self.refresh_holders));
        }
        row["dispatchGapExceeded"] = json!(gap > (total / 20).min(50_000_000));
        if let Some(first) = self.first_native {
            row["beforeNativeNs"] =
                json!(total.saturating_sub(nanos(self.last.duration_since(first))));
        }
        if let Some(last) = self.last_native {
            row["afterNativeNs"] = json!(nanos(self.last.duration_since(last)));
        }
        if let Some(state) = self.state {
            row["ingressState"] = json!(state);
        }
        if let Some(age) = self.age_ms {
            row["ingressAgeMs"] = json!(age);
            if let Some(retry) = self.retry {
                row["ingressAttempt"] = json!(if retry { "retry" } else { "first" });
                row["queueSlow"] = json!(self.queue_slow());
            }
        }
    }
}

// Lazy snapshots use the existing control histogram bounds. Record one
// exclusive sum per visited step per attempt, including subthreshold ones.
// Queue age is wall time before this attempt and must never be added to
// the exclusive monotonic timeline. Retry age includes prior attempts.
static FIRST_QUEUE: super::Histogram = super::Histogram::new();
static RETRY_AGE: super::Histogram = super::Histogram::new();

type Histograms = [super::Histogram; Step::ALL.len()];
const EMPTY: Histograms = [const { super::Histogram::new() }; Step::ALL.len()];
fn histograms(route: super::Route) -> Option<&'static Histograms> {
    static SUBMIT: Histograms = EMPTY;
    static STEER: Histograms = EMPTY;
    static INTERRUPT_SEND: Histograms = EMPTY;
    static WORKER: Histograms = EMPTY;
    static MIRROR: Histograms = EMPTY;
    match route {
        super::Route::Submit => Some(&SUBMIT),
        super::Route::Steer => Some(&STEER),
        super::Route::InterruptSend => Some(&INTERRUPT_SEND),
        super::Route::Worker => Some(&WORKER),
        super::Route::IngressMirror => Some(&MIRROR),
        _ => None,
    }
}

pub(super) fn snapshot(route: super::Route) -> Option<Value> {
    let mut steps = serde_json::Map::new();
    for (&step, h) in Step::ALL.iter().zip(histograms(route)?) {
        if h.count.load(std::sync::atomic::Ordering::Relaxed) != 0 {
            steps.insert(step.label().into(), h.snapshot());
        }
    }
    if route == super::Route::Worker {
        steps.insert("IngressQueue".into(), FIRST_QUEUE.snapshot());
        steps.insert("IngressRetryAge".into(), RETRY_AGE.snapshot());
    }
    Some(Value::Object(steps))
}

// Also called from low-level stores on threads with no HTTP scope, including
// teardown. Never borrow recursively or panic during thread-local destruction.
fn edit<T>(f: impl FnOnce(&mut Timeline, Phase) -> T) -> Option<T> {
    CURRENT
        .try_with(|slot| {
            let mut slot = slot.try_borrow_mut().ok()?;
            let span = slot.as_mut()?;
            if span.done {
                return None;
            }
            Some(f(span.input.as_mut()?, span.phase))
        })
        .ok()
        .flatten()
}

#[must_use]
pub struct Guard {
    previous: Option<Option<Step>>,
    _local: PhantomData<Rc<()>>,
}

impl Step {
    pub fn enter(self) -> Guard {
        Guard {
            previous: edit(|t, phase| t.replace(phase, Some(self), true)),
            _local: PhantomData,
        }
    }
}

impl Guard {
    pub fn next(&mut self, step: Step) {
        if self.previous.is_some() {
            edit(|t, phase| t.replace(phase, Some(step), true));
        }
    }
}

impl Drop for Guard {
    fn drop(&mut self) {
        if let Some(previous) = self.previous {
            edit(|t, phase| t.replace(phase, previous, false));
        }
    }
}

/// Only the already-sanitized correlation and monotonic enqueue instant cross
/// threads. A detached projection must not inflate dispatch-worker statistics.
pub(crate) struct MirrorTrace(Option<(super::RequestId, Instant)>);

impl MirrorTrace {
    pub(crate) fn capture() -> Self {
        Self(super::request_id().map(|id| (id, Instant::now())))
    }

    pub(crate) fn enter(self) -> Option<super::Scope> {
        let (id, queued) = self.0?;
        let mut span = super::Span::new(id, super::Route::IngressMirror, Phase::Dispatch, queued);
        let mut input = Box::new(Timeline::new(queued));
        input.active = Some(Step::MirrorPending);
        input.buckets[Step::MirrorPending as usize].calls = 1;
        input.replace(Phase::Dispatch, Some(Step::MirrorProject), true);
        span.input = Some(input);
        Some(super::Scope::enter(span))
    }
}

#[derive(Clone, Copy, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ReceiptState {
    Dispatching,
    HandedOff,
    Received,
    Failed,
    Uncertain,
}

// Report committed receipt state only. Never log result, code or diagnostic text.
pub(crate) fn committed(state: ReceiptState) {
    edit(|t, _| {
        if t.age_ms.is_some() {
            if matches!(state, ReceiptState::Dispatching) {
                t.retry.get_or_insert(false);
            }
            t.state = Some(state);
        }
    });
}

/// Only a won receipt CAS can supply this flag. A losing sweep must not
/// count a second first dispatch, and later settlement keeps the same flag.
pub(crate) fn dispatched(retry: bool) {
    edit(|t, _| {
        if t.age_ms.is_some() { t.retry.get_or_insert(retry); }
    });
    committed(ReceiptState::Dispatching);
}

/// Wall-clock age includes previous retries and time across restarts. It is
/// not part of this attempt's execution time. Omit on clock rollback.
pub(crate) fn ingress_age(age: chrono::Duration) {
    edit(|t, _| t.age_ms = age.to_std().ok().map(|d| d.as_millis() as u64));
}

#[cfg(test)]
pub(crate) fn capture_claim(id: &str, age: chrono::Duration, claim: impl FnOnce()) -> Value {
    let _scope = super::worker(id);
    ingress_age(age);
    claim();
    let mut row = None;
    super::update(|s| {
        // Inspect before the normal logging policy drops fast retry rows.
        let mut data = json!({"requestId": s.id.to_string()});
        let timeline = s.input.as_ref().unwrap();
        timeline.write(&mut data, 0);
        row = Some(data);
    });
    row.unwrap()
}

#[cfg(test)]
mod tests {
    use super::super::{request_id, update, worker, RequestId};
    use super::*;
    use std::time::Duration;

    // Simulate a ten second delay, without sleeping or depending on the
    // process-global slow cache or the diagnostic log writer.
    fn delay() {
        update(|s| {
            s.start -= Duration::from_secs(10);
            s.last -= Duration::from_secs(10);
            s.input.as_mut().unwrap().last -= Duration::from_secs(10);
        });
    }

    fn finish() -> Value {
        let mut result = None;
        update(|s| result = s.complete());
        let row = result.unwrap().value();
        for key in ["stagesNs", "inputNs"] {
            let sum: u64 = row[key]
                .as_object()
                .unwrap()
                .values()
                .map(|v| v.as_u64().unwrap())
                .sum();
            assert_eq!(sum, row["totalNs"].as_u64().unwrap());
        }
        row
    }

    #[test]
    fn b2_first_queue_delay_is_visible_even_on_fast_execution() {
        let _root = worker("private-fast-request");
        ingress_age(chrono::Duration::seconds(10));
        committed(ReceiptState::Dispatching);
        update(|s| {
            let elapsed = Duration::from_millis(10);
            s.start -= elapsed;
            s.last -= elapsed;
            s.input.as_mut().unwrap().last -= elapsed;
        });
        let row = finish();
        assert_eq!(row["requestId"], RequestId::from_id("private-fast-request").to_string());
        assert_eq!(row["ingressAgeMs"], 10_000);
        assert_eq!(row["ingressAttempt"], "first");
        assert_eq!(row["queueSlow"], true);
        assert!(!row.to_string().contains("private"));
        assert!(snapshot(super::super::Route::Worker).unwrap()["IngressQueue"]["count"].as_u64().unwrap() > 0);
    }

    #[test]
    fn b2_retry_age_and_lost_claim_do_not_emit_duplicate_queue_samples() {
        for claim in [None, Some(true), Some(false)] {
            let _root = worker("private-retry");
            ingress_age(chrono::Duration::milliseconds(if claim == Some(false) { 249 } else { 10_000 }));
            if let Some(retry) = claim { dispatched(retry); }
            update(|s| {
                let input = s.input.as_ref().unwrap();
                assert_eq!(input.retry, claim);
                assert!(!input.queue_slow());
                assert!(s.complete().is_none());
            });
        }
        assert!(RETRY_AGE.snapshot()["count"].as_u64().unwrap() > 0);
        let _root = worker("private-threshold");
        ingress_age(chrono::Duration::milliseconds(250));
        dispatched(false);
        committed(ReceiptState::HandedOff);
        let row = finish();
        assert_eq!(row["queueSlow"], true);
        assert_eq!(row["ingressState"], "handed_off");
        assert!(!row.to_string().contains("private"));
    }

    #[test]
    fn b2_queue_head_self_time_counts_as_unattributed() {
        let _root = worker("private-broad-step");
        let _head = Step::QueueHead.enter();
        delay();
        let row = finish();
        assert_eq!(row["dispatchGapExceeded"], true);
        assert!(row["dispatchGapNs"].as_u64().unwrap() >= 10_000_000_000);
        assert!(!row.to_string().contains("private"));
    }

    #[test]
    fn b2_session_refresh_and_lookup_refresh_are_distinct() {
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let (store, dir) = crate::asks::store::tests::temp_store("private-refresh");
        store.with_state(|s| s.next_seq = 41).unwrap();
        let _root = worker("private-refresh-reader");
        store.clear_test_snapshot();
        store.lookup_ask("private-ask").unwrap();
        store.clear_test_snapshot();
        store.lookup_snapshot(&[]).unwrap();
        delay();
        let row = finish();
        std::fs::remove_dir_all(dir).unwrap();
        for key in ["AskRefreshWait", "AskRefreshHold", "LookupRefreshWait", "LookupRefreshHold"] {
            assert_eq!(row["inputCalls"][key], 1, "{key}");
        }
        assert!(!row.to_string().contains("private"));
    }

    #[test]
    fn b2_gate_and_start_view_time_each_real_projection() {
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let (store, dir) = crate::asks::store::tests::temp_store("private-pause");
        store.with_state(|s| s.next_seq = 41).unwrap();
        let _root = worker("private-gate");
        for _ in 0..2 {
            crate::asks::pause_admission::owner_gate(&store, "private-session").unwrap();
        }
        crate::asks::pause_admission::owner_start_view(&store, "private-session").unwrap();
        crate::asks::pause_admission::owner_start_recheck(&store, "private-session", &Default::default()).unwrap();
        delay();
        let row = finish();
        std::fs::remove_dir_all(dir).unwrap();
        assert_eq!(row["inputCalls"]["OwnerGate"], 2);
        assert_eq!(row["inputCalls"]["OwnerStartView"], 2);
        assert_eq!(row["inputCalls"]["PauseControlRows"], 3);
        assert_eq!(row["inputCalls"]["PauseOrderView"], 1);
        for key in ["MigrationView", "PauseReader"] {
            assert!(row["inputCalls"][key].as_u64().unwrap() >= 3, "{key}");
        }
        assert!(!row.to_string().contains("private"));
    }

    #[test]
    fn b2_session_refresh_writer_has_distinct_wait_and_hold() {
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let _root = worker("private-refresh-writer");
        crate::session::store::save_cutex_session_store(&Default::default()).unwrap();
        delay();
        let row = finish();
        for key in ["RefreshWriteWait", "RefreshWriteHold"] {
            assert_eq!(row["inputCalls"][key], 1, "{key}");
        }
        assert!(!row.to_string().contains("private"));
    }

    #[test]
    fn nested_and_repeated_steps_restore_after_errors_and_worker_handoffs() {
        let _root = worker("private request");
        let mut parent = Step::WorkerRoute.enter();
        ingress_age(chrono::Duration::milliseconds(45));
        committed(ReceiptState::HandedOff);
        let failed = std::panic::catch_unwind(|| {
            let _guard = Step::EchoWait.enter();
            delay();
            panic!("private error");
        });
        assert!(failed.is_err());
        delay();
        {
            let _native = Step::NativeRpc.enter();
            delay();
        }
        parent.next(Step::WorkerSettle);
        {
            let _inner = worker("other request");
            ingress_age(chrono::Duration::milliseconds(-1));
            let _check = Step::FinalChecks.enter();
            delay();
            let row = finish();
            assert!(row.get("ingressAgeMs").is_none());
            assert!(row["inputCalls"].get("WorkerRoute").is_none());
            assert_eq!(row["inputCalls"]["FinalChecks"], 1);
        }
        for _ in 0..2 {
            let _guard = Step::OutboxAppend.enter();
            delay();
        }
        delay();
        drop(parent);
        let row = finish();
        assert_eq!(row["ingressAgeMs"], 45);
        assert_eq!(row["ingressState"], "handed_off");
        assert!(row["beforeNativeNs"].is_u64() && row["afterNativeNs"].is_u64());
        assert_eq!(row["dispatchGapExceeded"], true);
        assert!(
            snapshot(super::super::Route::Worker).unwrap()["NativeRpc"]["count"]
                .as_u64()
                .unwrap()
                > 0
        );
        assert_eq!(row["inputCalls"]["WorkerRoute"], 1);
        assert_eq!(row["inputCalls"]["OutboxAppend"], 2);
        for step in ["WorkerRoute", "WorkerSettle", "EchoWait", "OutboxAppend"] {
            assert!(row["inputNs"][step].as_u64().unwrap() >= 10_000_000_000);
        }
        assert_eq!(
            row["requestId"],
            RequestId::from_id("private request").to_string()
        );
        assert!(!row.to_string().contains("private"));
    }

    #[test]
    fn detached_projection_has_its_own_queue_and_sanitized_identity() {
        assert!(MirrorTrace::capture().enter().is_none());
        let _root = worker("secret-correlation");
        let mut trace = MirrorTrace::capture();
        trace.0.as_mut().unwrap().1 -= Duration::from_secs(10);
        let row = std::thread::spawn(move || {
            let _scope = trace.enter().unwrap();
            let _detail = Step::MirrorApply.enter();
            delay();
            finish()
        })
        .join()
        .unwrap();
        assert_eq!(row["route"], "IngressMirror");
        assert_eq!(row["requestId"], request_id().unwrap().to_string());
        assert!(!row.to_string().contains("secret-correlation"));
        assert!(row["inputNs"]["MirrorPending"].as_u64().unwrap() >= 10_000_000_000);
        assert!(row["inputNs"]["MirrorApply"].as_u64().unwrap() >= 10_000_000_000);
        delay();
        assert!(finish()["inputCalls"].get("MirrorPending").is_none());
    }

    #[test]
    fn fresh_thread_attributes_actual_ledger_io_to_its_own_request() {
        let _root = worker("parent");
        let _outer = Step::HeldCheck.enter();
        delay();
        let row = std::thread::spawn(|| {
            use crate::management::v2::input_ledger::InputLedger;
            assert!(request_id().is_none());
            let _scope = worker("private async id");
            let _guard = Step::IngressMirror.enter();
            delay();
            let dir = std::env::temp_dir().join(format!("cutex-timing-{}", uuid::Uuid::new_v4()));
            let db = InputLedger::open(dir.join("private.sqlite3"));
            let body = json!({"message":"private payload"});
            db.put_payload("private-session", "private-input", &body)
                .unwrap();
            assert_eq!(
                db.payload("private-session", "private-input").unwrap(),
                Some(body)
            );
            drop(db);
            std::fs::remove_dir_all(dir).unwrap();
            finish()
        })
        .join()
        .unwrap();
        assert_eq!(row["route"], "Worker");
        for key in [
            "DisposalWait",
            "LedgerWriteWait",
            "LedgerConnectionWait",
            "LedgerPayloadWrite",
            "LedgerPayloadRead",
        ] {
            assert!(row["inputCalls"][key].as_u64().unwrap() > 0, "{key}");
        }
        assert!(!row.to_string().contains("private"));
        assert!(row["inputCalls"].get("HeldCheck").is_none());
        assert!(finish()["inputCalls"].get("LedgerWriteWait").is_none());
    }
}

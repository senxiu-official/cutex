//! One sequential timeline per synchronous Management request. Keep-alive
//! idle and the lifetime of an SSE subscription are not request latency.
//! Routes and stages are finite. Correlation keys never index a metric.
pub mod input;

use super::{admission::IngressDecision, nanos, Histogram, LOG_INTERVAL_NS, SLOW_NS};
use crate::http::server::SimpleHttpRequest;
use crate::platform::lock_accounting::LockSample;
use serde_json::{json, Value};
use std::{
    cell::RefCell,
    collections::VecDeque,
    fmt,
    marker::PhantomData,
    rc::Rc,
    sync::{
        atomic::{AtomicU64, Ordering::Relaxed},
        Arc, Mutex,
    },
    time::Instant,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RequestId {
    Uuid(uuid::Uuid),
    Digest([u8; 32]),
    Local(u64),
}

impl RequestId {
    fn local() -> Self {
        static SERIAL: AtomicU64 = AtomicU64::new(1);
        Self::Local(SERIAL.fetch_add(1, Relaxed))
    }

    fn from_id(id: &str) -> Self {
        use sha2::Digest;
        match uuid::Uuid::parse_str(id) {
            Ok(id) => Self::Uuid(id),
            Err(_) => Self::Digest(sha2::Sha256::digest(id.as_bytes()).into()),
        }
    }
}

impl fmt::Display for RequestId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Uuid(id) => write!(f, "{id}"),
            Self::Digest(bytes) => {
                f.write_str("sha256:")?;
                for b in bytes {
                    write!(f, "{b:02x}")?;
                }
                Ok(())
            }
            Self::Local(n) => write!(f, "local-{}-{n}", std::process::id()),
        }
    }
}

macro_rules! labels {
    ($name:ident { $($item:ident),+ $(,)? }) => {
        #[derive(Clone, Copy, Debug, Eq, PartialEq)]
        pub(crate) enum $name { $($item),+ }
        impl $name {
            const ALL: &'static [Self] = &[$(Self::$item),+];
            fn label(self) -> &'static str {
                match self { $(Self::$item => stringify!($item)),+ }
            }
        }
    };
}
labels!(Route {
    Submit,
    Steer,
    QueueList,
    QueueChange,
    Interrupt,
    InterruptSend,
    Pause,
    Resume,
    InputRead,
    Host,
    SessionRead,
    SessionPage,
    SessionChanges,
    SessionBootstrap,
    SessionHistory,
    ProjectBackground,
    Summary,
    EventPage,
    DesktopGet,
    EventsStream,
    SummaryStream,
    ProjectStream,
    OtherStream,
    LongPoll,
    Replay,
    Push,
    Worker,
    IngressMirror,
    Other,
});
labels!(Phase {
    Read,
    Capacity,
    Authentication,
    Dispatch,
    Validation,
    SessionWait,
    SessionResource,
    IdempotencyBegin,
    IdempotencyComplete,
    Ingress,
    Serialize,
    Encode,
    Write,
    Subscribe,
    Replay,
    Push,
});

fn classify(method: &str, path: &str) -> Route {
    let path = path.split('?').next().unwrap_or_default();
    match (method, path) {
        // Side-chat detail can wait for a revision (query or JSON body).
        // Browser commands wait for desktop receipts. Keep their histograms
        // separate and never compete with real latency samples.
        ("GET", p)
            if p.contains("/side-chats/")
                && matches!(
                    super::super::side_chats::parse_path(p),
                    Some((_, Some(_), None))
                ) =>
        {
            Route::LongPoll
        }
        ("POST", "/v2/browser/commands") => Route::LongPoll,
        ("GET", "/v2/pan/events") => Route::OtherStream,
        ("GET", "/v2/events/stream") => Route::EventsStream,
        ("GET", "/v2/summary/events") => Route::SummaryStream,
        ("GET", p) if p.starts_with("/v2/projects/") && p.ends_with("/events/stream") => {
            Route::ProjectStream
        }
        ("GET", p) if p.ends_with("/stream") || p.ends_with("/fs/watch") => Route::OtherStream,
        ("GET", "/v2/host") => Route::Host,
        ("GET", "/v2/sessions/page") => Route::SessionPage,
        ("GET", "/v2/sessions/changes") => Route::SessionChanges,
        ("GET", p) if p.starts_with("/v2/sessions/") && p.ends_with("/bootstrap") => {
            Route::SessionBootstrap
        }
        ("GET", p) if p.starts_with("/v2/projects/") && p.ends_with("/background") => {
            Route::ProjectBackground
        }
        ("GET", "/v2/summary") => Route::Summary,
        ("GET", p) if p.ends_with("/events") => Route::EventPage,
        ("GET", p) if p.ends_with("/history") => Route::SessionHistory,
        ("GET", p)
            if p == "/v2/sessions"
                || p.starts_with("/v2/sessions/")
                || p.starts_with("/v2/host/sessions/") =>
        {
            Route::SessionRead
        }
        ("GET", _) => Route::DesktopGet,
        ("POST", p) if p.ends_with("/pause") => Route::Pause,
        ("POST", p) if p.ends_with("/resume") => Route::Resume,
        _ => Route::Other,
    }
}
fn operation(method: &str) -> Route {
    use super::super::{asks, queue_order, queue_pause};
    match method {
        "cutex/userInput/submit" | "turn/start" => Route::Submit,
        queue_order::STEER_METHOD | "turn/steer" => Route::Steer,
        "cutex/userInput/queue/list" => Route::QueueList,
        "cutex/input/get" | "cutex/input/list" | "cutex/focus/get" => Route::InputRead,
        "cutex/input/interruptSend" => Route::InterruptSend,
        "turn/interrupt" | queue_pause::STOP_METHOD => Route::Interrupt,
        queue_pause::PAUSE_METHOD | asks::AGENT_PAUSE_METHOD | asks::PAUSE_METHOD => Route::Pause,
        queue_pause::RESUME_METHOD
        | asks::AGENT_RESUME_METHOD
        | asks::RESUME_METHOD
        | asks::ASK_RESUME_METHOD => Route::Resume,
        m if m.starts_with("cutex/userInput/queue/") => Route::QueueChange,
        _ => Route::Other,
    }
}

struct Counters {
    active: [AtomicU64; Phase::ALL.len()],
    stages: [Histogram; Phase::ALL.len()],
    total: Histogram,
    slow: AtomicU64,
    suppressed: AtomicU64,
    next_log: AtomicU64,
}
impl Counters {
    const fn new() -> Self {
        Self {
            active: [const { AtomicU64::new(0) }; Phase::ALL.len()],
            stages: [const { Histogram::new() }; Phase::ALL.len()],
            total: Histogram::new(),
            slow: AtomicU64::new(0),
            suppressed: AtomicU64::new(0),
            next_log: AtomicU64::new(0),
        }
    }
    fn snapshot(&self) -> Option<Value> {
        let mut stages = serde_json::Map::new();
        for &phase in Phase::ALL {
            let h = &self.stages[phase as usize];
            let active = self.active[phase as usize].load(Relaxed);
            if active != 0 || h.count.load(Relaxed) != 0 {
                let mut value = h.snapshot();
                value["inFlight"] = json!(active);
                stages.insert(phase.label().into(), value);
            }
        }
        if stages.is_empty() {
            return None;
        }
        Some(
            json!({"total":self.total.snapshot(),"stages":stages,"slow":self.slow.load(Relaxed),
            "slowLogsSuppressed":self.suppressed.load(Relaxed)}),
        )
    }
}
static ROUTES: [Counters; Route::ALL.len()] = [const { Counters::new() }; Route::ALL.len()];
static RECENT: Mutex<VecDeque<Sample>> = Mutex::new(VecDeque::new());
static LOST: AtomicU64 = AtomicU64::new(0);
// Response observations include idempotent replays. They are not a count
// of unique inputs or durable acceptances.
static HELD_BUSY: AtomicU64 = AtomicU64::new(0);
static QUEUED_BUSY: AtomicU64 = AtomicU64::new(0);
static LAST_BUSY: Mutex<Option<RequestId>> = Mutex::new(None);
static INGRESS_HELD: AtomicU64 = AtomicU64::new(0);
static INGRESS_QUEUED: AtomicU64 = AtomicU64::new(0);
static INGRESS_RETRY: AtomicU64 = AtomicU64::new(0);
static INGRESS_EXPIRED: AtomicU64 = AtomicU64::new(0);
static INGRESS_FAILED: AtomicU64 = AtomicU64::new(0);
static BACKOFF: AtomicU64 = AtomicU64::new(0);
static FINISHED: AtomicU64 = AtomicU64::new(0);
static EXPIRED: AtomicU64 = AtomicU64::new(0);

#[derive(Clone)]
pub(super) struct Sample {
    timestamp: chrono::DateTime<chrono::Utc>,
    id: RequestId,
    route: Route,
    status: u16,
    total: u64,
    stages: [Option<u64>; Phase::ALL.len()],
    // Existing control traces can overlap one another and the HTTP stages.
    components: [u64; super::PATHS.len()],
    input: Option<Box<input::Timeline>>,
}
impl Sample {
    pub(super) fn is_owner_input(&self) -> bool {
        matches!(self.route, Route::Submit | Route::Steer | Route::InterruptSend | Route::Worker)
    }
    pub(super) fn value(&self) -> Value {
        let phases: serde_json::Map<_, _> = Phase::ALL
            .iter()
            .filter_map(|&p| self.stages[p as usize].map(|ns| (p.label().into(), json!(ns))))
            .collect();
        let components: serde_json::Map<_, _> = super::PATHS
            .iter()
            .filter_map(|&p| {
                let ns = self.components[p as usize];
                (ns != 0).then(|| (p.name().into(), json!(ns)))
            })
            .collect();
        let mut row = json!({"schema":1,"componentNs":components,"timestamp":self.timestamp.to_rfc3339_opts(chrono::SecondsFormat::Millis,true),
            "requestId":self.id.to_string(),"pid":std::process::id(),"route":self.route.label(),
            "status":self.status,"totalNs":self.total,"stagesNs":phases});
        if let Some(input) = &self.input {
            input.write(&mut row, self.total);
        }
        row
    }
}

// Only evidence observed in this request. A replay or a worker handoff can
// legitimately leave both fields empty. Neither is proof of causality.
#[derive(Default)]
struct Evidence {
    decision: Option<IngressDecision>,
    last_signal: Option<super::admission::Reason>,
    last_failed: Option<Arc<LockSample>>,
}
#[derive(Clone, Copy)]
pub(super) enum BusyStage {
    HttpResponse,
    IngressResult,
    IngressRetry,
    IngressTerminal,
    HeldBackoff,
    HeldTerminal,
}
impl BusyStage {
    fn label(self) -> &'static str {
        match self {
            Self::HttpResponse => "httpResponse",
            Self::IngressResult => "ingressResult",
            Self::IngressRetry => "ingressRetry",
            Self::IngressTerminal => "ingressTerminal",
            Self::HeldBackoff => "heldBackoff",
            Self::HeldTerminal => "heldTerminal",
        }
    }
}
pub(super) struct Busy {
    timestamp: chrono::DateTime<chrono::Utc>,
    id: RequestId,
    pub(super) stage: BusyStage,
    disposition: &'static str,
    evidence: Evidence,
}
impl Busy {
    pub(super) fn value(&self) -> Value {
        let decision = matches!(self.stage, BusyStage::IngressResult)
            .then(|| self.evidence.decision.unwrap_or(IngressDecision::Unclassified).name());
        json!({"schema":1,"pid":std::process::id(),"requestId":self.id.to_string(),
            "timestamp":self.timestamp.to_rfc3339_opts(chrono::SecondsFormat::Millis,true),
            "stage":self.stage.label(),"disposition":self.disposition,"reason":"hostBusy",
            "decisionSite":decision,
            "lastAdmissionSignal":self.evidence.last_signal.map(|r|r.name()),
            "lastFailedTry":self.evidence.last_failed.as_ref().map(|a|a.completed_sample())})
    }
}

struct Span {
    id: RequestId,
    route: Route,
    phase: Phase,
    start: Instant,
    last: Instant,
    stages: [Option<u64>; Phase::ALL.len()],
    // Existing control traces can overlap one another and the HTTP stages.
    components: [u64; super::PATHS.len()],
    input: Option<Box<input::Timeline>>,
    status: u16,
    done: bool,
    reported_busy: bool,
    evidence: Evidence,
}
impl Span {
    fn new(id: RequestId, route: Route, phase: Phase, start: Instant) -> Self {
        ROUTES[route as usize].active[phase as usize].fetch_add(1, Relaxed);
        Self {
            id,
            route,
            phase,
            start,
            last: start,
            stages: [None; Phase::ALL.len()],
            components: [0; super::PATHS.len()],
            input: matches!(route, Route::Worker).then(|| Box::new(input::Timeline::new(start))),
            status: 0,
            done: false,
            reported_busy: false,
            evidence: Evidence::default(),
        }
    }
    fn end_phase(&mut self, now: Instant) {
        if let Some(input) = &mut self.input {
            input.charge(self.phase, now);
        }
        let i = self.phase as usize;
        ROUTES[self.route as usize].active[i].fetch_sub(1, Relaxed);
        let elapsed = nanos(now.duration_since(self.last));
        self.stages[i] = Some(self.stages[i].unwrap_or(0).saturating_add(elapsed));
        self.last = now;
    }
    fn advance(&mut self, route: Route, phase: Phase) {
        if self.done || (self.phase == phase && self.route == route) {
            return;
        }
        if self.input.is_none() && matches!(route, Route::Submit | Route::Steer | Route::InterruptSend) {
            self.input = Some(Box::new(input::Timeline::new(self.start)));
        }
        self.end_phase(Instant::now());
        self.route = route;
        self.phase = phase;
        ROUTES[route as usize].active[phase as usize].fetch_add(1, Relaxed);
    }
    fn complete(&mut self) -> Option<Sample> {
        if self.done {
            return None;
        }
        self.done = true;
        let now = Instant::now();
        self.end_phase(now);
        let total = nanos(now.duration_since(self.start));
        let c = &ROUTES[self.route as usize];
        c.total.record(total);
        if let Some(input) = &self.input {
            input.record(self.route);
        }
        for (h, ns) in c.stages.iter().zip(self.stages) {
            if let Some(ns) = ns {
                h.record(ns);
            }
        }
        // Keep rejected credentials and incomplete bodies in aggregate
        // histograms without allowing them to rotate out useful samples.
        let slow_queue = self.route == Route::Worker && self.input.as_ref().is_some_and(|t| t.queue_slow());
        let slow_refresh = self.input.as_ref().is_some_and(|t| t.slow_refresh());
        if (total < SLOW_NS && !slow_queue && !slow_refresh)
            || self.route == Route::LongPoll
            || self.phase == Phase::Read
            || matches!(self.status, 401 | 403)
        {
            return None;
        }
        c.slow.fetch_add(1, Relaxed);
        Some(Sample {
            timestamp: chrono::Utc::now(),
            id: self.id,
            route: self.route,
            status: self.status,
            total,
            stages: self.stages,
            components: self.components,
            input: self.input.take(),
        })
    }
    fn finish(&mut self) {
        let Some(sample) = self.complete() else {
            return;
        };
        super::file_log::request(&sample);
        let c = &ROUTES[self.route as usize];
        if let Ok(mut cache) = RECENT.try_lock() {
            if cache.len() == 32 {
                cache.pop_front();
            }
            cache.push_back(sample.clone());
        } else {
            LOST.fetch_add(1, Relaxed);
        }
        let now = nanos(super::registry().origin.elapsed());
        let next = c.next_log.load(Relaxed);
        if now >= next
            && c.next_log
                .compare_exchange(next, now.saturating_add(LOG_INTERVAL_NS), Relaxed, Relaxed)
                .is_ok()
        {
            crate::platform::lock_accounting::async_report("cutex-http-slow", move || {
                sample.value().to_string()
            });
        } else {
            c.suppressed.fetch_add(1, Relaxed);
        }
    }
}

thread_local! {
    static CURRENT: RefCell<Option<Span>> = const { RefCell::new(None) };
}
pub(crate) fn request_id() -> Option<RequestId> {
    CURRENT
        .try_with(|slot| slot.try_borrow().ok()?.as_ref().map(|s| s.id))
        .ok()
        .flatten()
}
fn update(f: impl FnOnce(&mut Span)) {
    CURRENT.with(|slot| {
        if let Some(s) = slot.borrow_mut().as_mut() {
            f(s);
        }
    });
}

fn observe_submit(f: impl FnOnce(&mut Evidence)) {
    let _ = CURRENT.try_with(|slot| {
        if let Ok(mut state) = slot.try_borrow_mut() {
            if let Some(s) = state
                .as_mut()
                .filter(|s| matches!(s.route, Route::Submit | Route::Worker) && !s.done)
            {
                f(&mut s.evidence);
            }
        }
    });
}
pub(crate) fn failed_try(sample: &Arc<LockSample>) {
    observe_submit(|e| e.last_failed = Some(sample.clone()));
}
pub(super) fn busy_signal(reason: super::admission::Reason) {
    // steer_unavailable wraps both gate and C-010 failures. Keep its
    // counter, but do not lose the concrete signal from the same attempt.
    observe_submit(|e| {
        if e.last_signal.is_none() || !matches!(reason, super::admission::Reason::SteerBusy) {
            e.last_signal = Some(reason);
        }
    });
}

/// Stash a candidate only. A failed store transition never counts as a handoff.
pub fn ingress_decision(site: IngressDecision) {
    observe_submit(|e| e.decision = Some(site));
}

pub(crate) struct Scope(Option<Span>, PhantomData<Rc<()>>);
impl Scope {
    fn enter(span: Span) -> Self {
        Self(CURRENT.with(|slot| slot.replace(Some(span))), PhantomData)
    }
}
impl Drop for Scope {
    fn drop(&mut self) {
        let old = CURRENT.with(|slot| slot.replace(self.0.take()));
        if let Some(mut s) = old {
            s.finish();
        }
    }
}

pub(crate) fn begin(request: &SimpleHttpRequest, started: Instant) -> Scope {
    let id = request
        .headers
        .get("x-cutex-request-id")
        .or_else(|| request.headers.get("x-request-id"))
        .filter(|value| !value.is_empty() && value.len() <= 256)
        .map(|value| RequestId::from_id(value))
        .unwrap_or_else(RequestId::local);
    Scope::enter(Span::new(
        id,
        classify(&request.method, &request.path),
        Phase::Read,
        started,
    ))
}

/// Mark the durable acceptance step before the dispatcher takes over.
pub fn ingress() {
    phase(Phase::Ingress);
}

/// New owner ingress workers can propagate the durable managementRequestId
/// without inheriting the caller's thread-local state.
pub fn worker(request_id: &str) -> impl Drop {
    Scope::enter(Span::new(
        RequestId::from_id(request_id),
        Route::Worker,
        Phase::Dispatch,
        Instant::now(),
    ))
}

/// Reuse the existing JSON request hint parser; never parse the body again.
pub(crate) fn bind(value: &Value) {
    update(|s| {
        if let Some(id) = value
            .get("requestId")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty() && id.len() <= 1024)
        {
            s.id = RequestId::from_id(id);
        }
        if let Some(m) = value
            .get("method")
            .or_else(|| value.pointer("/native/message/method"))
            .and_then(Value::as_str)
        {
            s.advance(operation(m), Phase::Validation);
        }
    });
}
/// Project pause and resume use actionId as their idempotency key.
pub(crate) fn project_action(id: &str) {
    if !id.is_empty() && id.len() <= 1024 {
        update(|s| s.id = RequestId::from_id(id));
    }
}
pub(super) fn component(path: super::Path, total: u64) {
    update(|s| {
        if !s.done {
            let elapsed = &mut s.components[path as usize];
            *elapsed = elapsed.saturating_add(total);
        }
    });
}
pub(crate) fn phase(phase: Phase) {
    update(|s| s.advance(s.route, phase));
}
pub(crate) fn response(status: u16) {
    update(|s| {
        s.status = status;
        s.advance(s.route, Phase::Write);
    });
}
/// Called only after a successful response write. Avoid traversing or
/// retaining the response object for any other route.
pub(crate) fn json_written(value: &Value) {
    record_response(value, super::file_log::busy)
}
fn record_response(value: &Value, submit: impl FnOnce(Busy)) {
    update(|s| {
        if s.route != Route::Submit || s.status != 200 {
            return;
        }
        let Some(result) = value.pointer("/cutex/result") else {
            return;
        };
        let Some(sample) = busy_result(s, result) else {
            return;
        };
        submit(sample);
        if let Ok(mut id) = LAST_BUSY.try_lock() {
            *id = Some(s.id);
        } else {
            LOST.fetch_add(1, Relaxed);
        }
    });
}

// The HTTP receipt and the eventual ingress result are distinct. A legacy
// heldBy=ownerIngress receipt says nothing about host contention.
fn busy_result(s: &mut Span, result: &Value) -> Option<Busy> {
    if s.done || s.reported_busy {
        return None;
    }
    let (stage, held, queued) = match s.route {
        Route::Submit => (BusyStage::HttpResponse, &HELD_BUSY, &QUEUED_BUSY),
        Route::Worker => (BusyStage::IngressResult, &INGRESS_HELD, &INGRESS_QUEUED),
        _ => return None,
    };
    let (counter, disposition) = match result.get("disposition")?.as_str()? {
        "held" if result.get("heldBy")?.as_str()? == "hostBusy" => (held, "held"),
        "queued" if result.get("queuedReason")?.as_str()? == "hostBusy" => (queued, "queued"),
        _ => return None,
    };
    s.reported_busy = true;
    counter.fetch_add(1, Relaxed);
    if s.route == Route::Worker {
        s.evidence.decision.unwrap_or(IngressDecision::Unclassified).count();
    }
    Some(Busy {
        timestamp: chrono::Utc::now(),
        id: s.id,
        stage,
        disposition,
        evidence: std::mem::take(&mut s.evidence),
    })
}

pub(crate) fn ingress_result(result: &Value) {
    update(|s| {
        if s.route == Route::Worker {
            if let Some(sample) = busy_result(s, result) {
                super::file_log::busy(sample);
            }
        }
    });
}

pub(crate) enum IngressBusy {
    Retry,
    Expired,
    Failed,
}

pub(crate) fn ingress_busy(request: &str, change: IngressBusy) {
    let (stage, disposition, counter) = match change {
        IngressBusy::Retry => (BusyStage::IngressRetry, "deferred", &INGRESS_RETRY),
        IngressBusy::Expired => (BusyStage::IngressTerminal, "expired", &INGRESS_EXPIRED),
        IngressBusy::Failed => (BusyStage::IngressTerminal, "failed", &INGRESS_FAILED),
    };
    committed_busy(request, stage, disposition, counter);
}

pub(crate) enum HeldChange {
    Backoff,
    Finished,
    Expired,
}

// Called only after the held store has changed and released its locks.
// Finished means the hold ended, including stop/disposal, not native delivery.
pub(crate) fn held_change(request: &str, change: HeldChange) {
    let (stage, disposition, counter) = match change {
        HeldChange::Backoff => (BusyStage::HeldBackoff, "deferred", &BACKOFF),
        HeldChange::Finished => (BusyStage::HeldTerminal, "finished", &FINISHED),
        HeldChange::Expired => (BusyStage::HeldTerminal, "expired", &EXPIRED),
    };
    committed_busy(request, stage, disposition, counter);
}

fn committed_busy(request: &str, stage: BusyStage, disposition: &'static str, counter: &AtomicU64) {
    counter.fetch_add(1, Relaxed);
    let id = RequestId::from_id(request);
    let mut evidence = Evidence::default();
    update(|s| {
        if s.route == Route::Worker && s.id == id && !s.done {
            evidence = std::mem::take(&mut s.evidence);
        }
    });
    super::file_log::busy(Busy {
        timestamp: chrono::Utc::now(),
        id,
        stage,
        disposition,
        evidence,
    });
}

pub(crate) fn sse_ready() {
    update(|s| {
        s.status = 200;
        s.finish();
    });
}
pub(crate) fn replay() -> Option<Scope> {
    request_id().map(|id| Scope::enter(Span::new(id, Route::Replay, Phase::Replay, Instant::now())))
}
pub(crate) fn push() -> Option<Scope> {
    request_id().map(|id| Scope::enter(Span::new(id, Route::Push, Phase::Push, Instant::now())))
}
pub(super) fn snapshot() -> Value {
    let routes: serde_json::Map<_, _> = Route::ALL
        .iter()
        .filter_map(|&r| {
            ROUTES[r as usize].snapshot().map(|mut value| {
                if let Some(steps) = input::snapshot(r) {
                    value["inputSteps"] = steps;
                }
                (r.label().into(), value)
            })
        })
        .collect();
    let recent = RECENT.lock().unwrap_or_else(|e| e.into_inner()).clone();
    let last_busy = *LAST_BUSY.lock().unwrap_or_else(|e| e.into_inner());
    json!({"routes":routes,"hostBusyResponses":{"held":HELD_BUSY.load(Relaxed),
        "queued":QUEUED_BUSY.load(Relaxed),"lastRequestId":last_busy.map(|id|id.to_string())},
        "hostBusyBackground":{"ingressResult":{"held":INGRESS_HELD.load(Relaxed),"queued":INGRESS_QUEUED.load(Relaxed)},
            "ingressResultByDecision":IngressDecision::snapshot(),
            "ingressRetry":INGRESS_RETRY.load(Relaxed),
            "ingressTerminal":{"expired":INGRESS_EXPIRED.load(Relaxed),"failed":INGRESS_FAILED.load(Relaxed)},
            "heldBackoff":BACKOFF.load(Relaxed),"heldTerminal":{"finished":FINISHED.load(Relaxed),"expired":EXPIRED.load(Relaxed)}},
        "recentSlow":recent.iter().map(Sample::value).collect::<Vec<_>>(),
        "recentDrops":LOST.load(Relaxed),"slowThresholdMs":SLOW_NS/1_000_000,
        "slowLogIntervalMs":LOG_INTERVAL_NS/1_000_000})
}

#[cfg(test)]
pub(super) fn slow_fixture(request: &SimpleHttpRequest) -> Sample {
    let _scope = begin(
        request,
        Instant::now() - std::time::Duration::from_millis(300),
    );
    bind(&serde_json::from_slice(&request.body).unwrap());
    response(200);
    CURRENT.with(|slot| slot.borrow_mut().as_mut().unwrap().complete().unwrap())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn request(path: &str) -> SimpleHttpRequest {
        SimpleHttpRequest {
            method: "GET".into(),
            path: path.into(),
            headers: Default::default(),
            body: Vec::new(),
        }
    }

    #[test]
    fn bounded_routes_cover_management_input_and_desktop_streams() {
        for (method, expected) in [
            ("cutex/userInput/submit", Route::Submit),
            ("cutex/userInput/queue/steer", Route::Steer),
            ("turn/steer", Route::Steer),
            ("cutex/userInput/queue/list", Route::QueueList),
            ("cutex/userInput/queue/update", Route::QueueChange),
            ("cutex/userInput/queue/merge", Route::QueueChange),
            ("cutex/userInput/queue/flush", Route::QueueChange),
            ("cutex/userInput/queue/remove", Route::QueueChange),
            ("cutex/userInput/queue/move", Route::QueueChange),
            ("cutex/userInput/queue/yield", Route::QueueChange),
            ("cutex/userInput/queue/pause", Route::Pause),
            ("cutex/userInput/queue/resume", Route::Resume),
            ("cutex/agent/pause", Route::Pause),
            ("cutex/asks/resume", Route::Resume),
            ("cutex/input/get", Route::InputRead),
            ("turn/interrupt", Route::Interrupt),
            ("cutex/turn/stop", Route::Interrupt),
            ("cutex/input/interruptSend", Route::InterruptSend),
            ("private-method", Route::Other),
        ] {
            assert_eq!(operation(method), expected, "{method}");
        }
        for (path, expected) in [
            ("/v2/sessions/secret/history?q=1", Route::SessionHistory),
            ("/v2/sessions", Route::SessionRead),
            ("/v2/sessions/changes?after=secret", Route::SessionChanges),
            ("/v2/sessions/page", Route::SessionPage),
            ("/v2/sessions/s/bootstrap", Route::SessionBootstrap),
            ("/v2/projects/p/background", Route::ProjectBackground),
            ("/v2/summary", Route::Summary),
            ("/v2/summary/events?a=b", Route::SummaryStream),
            ("/v2/events/stream?token=secret", Route::EventsStream),
            ("/v2/projects/id/events/stream", Route::ProjectStream),
            ("/v2/sessions/id/fs/watch", Route::OtherStream),
            ("/v2/capabilities", Route::DesktopGet),
        ] {
            assert_eq!(classify("GET", path), expected);
        }
        assert_eq!(classify("POST", "/v2/projects/private/pause"), Route::Pause);
        assert_eq!(
            classify("POST", "/v2/projects/private/resume"),
            Route::Resume
        );
    }

    #[test]
    fn nested_worker_and_error_scopes_restore_request_identity() {
        assert!(request_id().is_none());
        let req = request("/v2/summary");
        {
            let _scope = begin(&req, Instant::now());
            let id = uuid::Uuid::new_v4();
            bind(
                &json!({"requestId":id.to_string(),"native":{"message":{"method":"turn/interrupt"}}}),
            );
            assert_eq!(request_id(), Some(RequestId::Uuid(id)));
            update(|s| assert_eq!(s.route, Route::Interrupt));
            let unwind = std::panic::catch_unwind(|| {
                let _worker = worker("not for logs");
                assert_eq!(
                    request_id().unwrap().to_string(),
                    super::super::input_message_key("not for logs")
                );
                panic!("test worker failure");
            });
            assert!(unwind.is_err());
            assert_eq!(request_id(), Some(RequestId::Uuid(id)));
        }
        assert!(request_id().is_none());
        let _next = begin(&req, Instant::now());
        assert!(matches!(request_id(), Some(RequestId::Local(_))));
    }

    #[test]
    fn slow_samples_link_request_and_stages_without_payload_or_credentials() {
        let mut req = request("/v2/sessions/secret?token=secret");
        req.headers
            .insert("authorization".into(), "Bearer secret".into());
        let id = uuid::Uuid::new_v4();
        let mut captured = None;
        {
            let _scope = begin(&req, Instant::now() - Duration::from_millis(300));
            phase(Phase::Capacity);
            phase(Phase::Authentication);
            bind(
                &json!({"method":"cutex/userInput/submit","requestId":id.to_string(),
                "params":{"body":"secret"}}),
            );
            phase(Phase::SessionWait);
            phase(Phase::Dispatch);
            phase(Phase::Serialize);
            component(super::super::Path::InputQueue, 20);
            component(super::super::Path::InputQueue, 30);
            response(202);
            // The shared sample cache may legitimately drop or evict a row
            // during parallel tests. Inspect this request's completed record.
            update(|s| {
                captured = s.complete();
                assert!(s.complete().is_none());
            });
        }
        let sample = captured.unwrap().value();
        assert_eq!(sample["requestId"], id.to_string());
        assert_eq!(sample["route"], "Submit");
        assert_eq!(sample["status"], 202);
        assert_eq!(sample["componentNs"]["input.queue"], 50);
        assert!(!sample.to_string().contains("secret"));
        let stages = sample["stagesNs"].as_object().unwrap();
        assert!(stages["Read"].as_u64().unwrap() >= SLOW_NS);
        assert!(stages.contains_key("Capacity") && stages.contains_key("Authentication"));
        assert!(stages.contains_key("SessionWait") && stages.contains_key("Write"));
        assert_eq!(
            stages.values().map(|ns| ns.as_u64().unwrap()).sum::<u64>(),
            sample["totalNs"].as_u64().unwrap()
        );
    }

    #[test]
    fn input_attribution_partitions_both_submit_and_worker_without_payload() {
        for is_worker in [false, true] {
            let _scope = if is_worker {
                Scope::enter(Span::new(RequestId::from_id("private-id"), Route::Worker,
                    Phase::Dispatch, Instant::now() - Duration::from_secs(10)))
            } else {
                let scope = begin(&request("/v2/sessions/secret/cutex/requests"), Instant::now() - Duration::from_secs(10));
                bind(&json!({"method":"cutex/userInput/submit","params":{"input":"secret-text"}}));
                phase(Phase::Dispatch);
                scope
            };
            let mut row = None;
            update(|s| row = s.complete());
            let row = row.unwrap().value();
            assert_eq!(row["dispatchGapExceeded"],is_worker);
            assert!(row["inputNs"].is_object(), "missing exclusive input timing");
            assert_eq!(row["inputNs"].as_object().unwrap().values()
                .map(|ns| ns.as_u64().unwrap()).sum::<u64>(), row["totalNs"].as_u64().unwrap());
            assert!(!row.to_string().contains("private-id"));
            assert!(!row.to_string().contains("secret"));
        }
    }

    #[test]
    fn fast_host_busy_responses_are_counted_separately_from_slow_samples() {
        let _scope = begin(
            &request("/v2/sessions/fixture/cutex/requests"),
            Instant::now(),
        );
        bind(&json!({"method":"cutex/userInput/submit","requestId":"sensitive"}));
        use crate::platform::lock_accounting::{Attempt, Kind, Lock};
        drop(Attempt::begin(Lock::Authority, Kind::Try));
        super::super::admission::Reason::AuthorityBusy.count();
        response(200);
        let held = HELD_BUSY.load(Relaxed);
        let queued = QUEUED_BUSY.load(Relaxed);
        record_response(
            &json!({"cutex":{"result":{"disposition":"held","heldBy":"maintenance"}}}),
            |_| panic!("other reasons must not consume a busy sample"),
        );
        let mut samples = Vec::new();
        record_response(
            &json!({"cutex":{"result":{"disposition":"held","heldBy":"hostBusy"}}}),
            |b| samples.push(b.value()),
        );
        record_response(
            &json!({"cutex":{"result":{"disposition":"held","heldBy":"hostBusy"}}}),
            |_| panic!("one HTTP response was counted twice"),
        );
        let _next = begin(
            &request("/v2/sessions/fixture/cutex/requests"),
            Instant::now(),
        );
        bind(&json!({"method":"cutex/userInput/submit","requestId":"next"}));
        response(200);
        record_response(
            &json!({"cutex":{"result":{"disposition":"queued","queuedReason":"hostBusy"}}}),
            |b| samples.push(b.value()),
        );
        assert_eq!(samples.len(), 2);
        assert_eq!(samples[0]["stage"], "httpResponse");
        assert_eq!(samples[0]["disposition"], "held");
        assert_eq!(samples[0]["lastAdmissionSignal"], "AuthorityBusy");
        assert_eq!(
            samples[0]["lastFailedTry"]["requestId"],
            samples[0]["requestId"]
        );
        assert_eq!(samples[0]["lastFailedTry"]["acquired"], false);
        assert!(samples[0]["lastFailedTry"]["observedLocalHolderTickets"].is_array());
        assert_eq!(samples[1]["disposition"], "queued");
        assert!(
            samples[1]["lastAdmissionSignal"].is_null() && samples[1]["lastFailedTry"].is_null()
        );
        assert!(!json!(samples).to_string().contains("sensitive"));
        assert!(HELD_BUSY.load(Relaxed) > held);
        assert!(QUEUED_BUSY.load(Relaxed) > queued);
        assert!(!snapshot()["hostBusyResponses"]
            .to_string()
            .contains("sensitive"));
    }

    #[test]
    fn steer_busy_preserves_the_underlying_signal_within_one_worker() {
        use super::super::admission::Reason;
        for reason in [None, Some(Reason::ProbeBusy), Some(Reason::WriterBusy), Some(Reason::SqliteBusy),
            Some(Reason::SessionProbeBusy), Some(Reason::AskProbeBusy), Some(Reason::RosterProbeBusy),
            Some(Reason::DeliveryWriterBusy), Some(Reason::DeliverySqliteBusy)] {
            let rows = super::super::file_log::capture_busy(|| {
                let _worker = worker("attempt");
                if let Some(signal) = reason { signal.count(); }
                Reason::SteerBusy.count();
                ingress_result(&json!({"disposition":"held","heldBy":"hostBusy"}));
            });
            assert_eq!(rows[0]["lastAdmissionSignal"], reason.unwrap_or(Reason::SteerBusy).name());
        }
    }

    #[test]
    fn worker_decision_counts_only_committed_busy_handoffs() {
        let site = || snapshot()["hostBusyBackground"]["ingressResultByDecision"]["BehindHold"]
            .as_u64().unwrap();
        let initial = site();
        let rows = super::super::file_log::capture_busy(|| {
            let _worker = worker("first");
            {
                let _other = worker("interrupted");
                ingress_decision(IngressDecision::BehindHold);
            }
            let held = json!({"disposition":"held","heldBy":"hostBusy"});
            ingress_result(&held);
            let _second = worker("second");
            ingress_decision(IngressDecision::BehindHold);
            ingress_result(&held);
            ingress_result(&held);
        });
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["decisionSite"], "Unclassified");
        assert_eq!(rows[1]["decisionSite"], "BehindHold");
        assert_eq!(site(), initial + 1);
    }

    #[test]
    fn worker_queued_host_busy_is_counted_once_and_never_as_a_response() {
        let before = INGRESS_QUEUED.load(Relaxed);
        let rows = super::super::file_log::capture_busy(|| {
            let _worker = worker("secret-request");
            let result = json!({"disposition":"queued","queuedReason":"hostBusy"});
            json_written(&json!({"cutex":{"result":result}}));
            ingress_result(&json!({"disposition":"queued","queuedReason":"paused"}));
            ingress_result(&result);
            ingress_result(&result);
        });
        assert!(INGRESS_QUEUED.load(Relaxed) > before);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["stage"], "ingressResult");
        assert_eq!(rows[0]["disposition"], "queued");
        assert_eq!(
            rows[0]["requestId"],
            super::super::input_message_key("secret-request")
        );
    }

    #[test]
    fn rejected_credentials_and_unfinished_bodies_do_not_consume_slow_samples() {
        for status in [None, Some(401), Some(403)] {
            let _scope = begin(
                &request("/v2/sessions"),
                Instant::now() - Duration::from_secs(1),
            );
            if let Some(status) = status {
                response(status);
            }
            update(|s| assert!(s.complete().is_none()));
        }
    }

    #[test]
    fn long_polls_keep_separate_histograms_and_never_generate_slow_records() {
        let before = ROUTES[Route::LongPoll as usize].total.count.load(Relaxed);
        for (method, path) in [
            ("GET", "/v2/sessions/s/side-chats/c?waitMs=25000"),
            ("GET", "/v2/sessions/s/side-chats/c"),
            ("POST", "/v2/browser/commands"),
        ] {
            let mut req = request(path);
            req.method = method.into();
            let _scope = begin(&req, Instant::now() - Duration::from_secs(25));
            response(200);
            update(|s| {
                assert_eq!(s.route, Route::LongPoll);
                assert!(s.complete().is_none());
            });
        }
        assert!(ROUTES[Route::LongPoll as usize].total.count.load(Relaxed) >= before + 3);
        assert_ne!(
            classify("GET", "/v2/sessions/s/side-chats"),
            Route::LongPoll
        );
        assert_ne!(
            classify("POST", "/v2/browser/commands/c/result"),
            Route::LongPoll
        );
        assert_ne!(
            classify("GET", "/v2/sessions/s?waitMs=100"),
            Route::LongPoll
        );
    }

    #[test]
    fn browser_and_pan_handshakes_exclude_open_stream_time() {
        for path in ["/v2/browser/devices/d/commands/stream", "/v2/pan/events"] {
            let _scope = begin(&request(path), Instant::now());
            let mut wire = Vec::new();
            let head = crate::http::server::sse_response_head();
            crate::http::server::write_sse_head(&mut wire, head.as_bytes()).unwrap();
            assert_eq!(wire, head.as_bytes());
            update(|s| {
                assert_eq!(s.route, Route::OtherStream);
                assert!(s.done);
                assert_eq!(s.status, 200);
                // Model an arbitrary idle interval after the successful flush.
                s.start -= Duration::from_millis(300);
                assert!(s.complete().is_none());
            });
        }
    }

    #[test]
    fn sse_header_stops_clock_before_replay_and_push() {
        let _scope = begin(&request("/v2/events/stream"), Instant::now());
        let id = request_id();
        phase(Phase::Subscribe);
        sse_ready();
        update(|s| {
            assert!(s.done);
            assert_eq!(s.status, 200);
        });
        {
            let _replay = replay();
            update(|s| assert_eq!(s.route, Route::Replay));
            let _push = push();
            update(|s| assert_eq!(s.route, Route::Push));
            assert_eq!(request_id(), id);
        }
        update(|s| {
            assert!(s.done);
            assert_eq!(s.route, Route::EventsStream);
        });
    }
}

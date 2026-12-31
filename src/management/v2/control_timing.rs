//! Process-local, bounded-cardinality control-path diagnostics. Never accept
//! payloads, error text, URLs or caller labels. Input-only slow logs may carry
//! a fixed-size message correlation key; metrics remain unlabeled.
//! Stages are sequential: repeated visits are summed for one request, then
//! recorded once in that stage's histogram. Snapshots are approximate during
//! concurrent updates. In particular, inFlight samples starts and finishes
//! independently. slowLogsSuppressed counts rate limits only. Policy skips
//! (including fast owner-held retry events) never consume a logging window.
use serde_json::{json, Value};
use std::sync::{
    atomic::{AtomicU64, Ordering},
    OnceLock,
};
use std::time::Instant;

pub mod admission;
pub mod http;
pub(crate) mod file_log;

const SLOW_NS: u64 = 250_000_000;
const LOG_INTERVAL_NS: u64 = 1_000_000_000;
const UPPER_NS: [u64; 9] = [
    1_000_000,
    5_000_000,
    10_000_000,
    50_000_000,
    100_000_000,
    250_000_000,
    500_000_000,
    1_000_000_000,
    5_000_000_000,
];
const BUCKETS: usize = UPPER_NS.len() + 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(usize)]
pub enum Path {
    InputSubmit,
    InputHistory,
    InputNative,
    InputQueue,
    BusFanout,
    UserInput,
    ManagementRead,
    AsksAdmission,
    AsksDispatch,
    AsksStoreRead,
    AsksStoreWrite,
    ControlOther,
    McpAgentDelegate,
    McpAgentCreate,
    McpAgentList,
    McpAgentTell,
    McpDelegationAwait,
    McpDelegationClose,
    McpDelegationProgress,
    McpDelegationRead,
    McpDelegationReopen,
    McpDelegationResume,
    McpDelegationStop,
    McpDelegationWait,
    McpQuestionAnswer,
    McpResolveIds,
    Other,
    EventAppend,
    EventFanout,
    LivePublish,
    LiveObserve,
    NativeEventSend,
    EventRepositoryLock,
    EventReplayLock,
    OwnerHeldDelivery,
    AdmissionProjection,
    ProjectDelegationTree,
    QueueSteer,
    QueueMove,
    QueueYield,
    QueueUpdate,
    QueueMerge,
    InterruptSend,
}
const PATHS: [Path; 43] = [
    Path::InputSubmit,
    Path::InputHistory,
    Path::InputNative,
    Path::InputQueue,
    Path::BusFanout,
    Path::UserInput,
    Path::ManagementRead,
    Path::AsksAdmission,
    Path::AsksDispatch,
    Path::AsksStoreRead,
    Path::AsksStoreWrite,
    Path::ControlOther,
    Path::McpAgentDelegate,
    Path::McpAgentCreate,
    Path::McpAgentList,
    Path::McpAgentTell,
    Path::McpDelegationAwait,
    Path::McpDelegationClose,
    Path::McpDelegationProgress,
    Path::McpDelegationRead,
    Path::McpDelegationReopen,
    Path::McpDelegationResume,
    Path::McpDelegationStop,
    Path::McpDelegationWait,
    Path::McpQuestionAnswer,
    Path::McpResolveIds,
    Path::Other,
    Path::EventAppend,
    Path::EventFanout,
    Path::LivePublish,
    Path::LiveObserve,
    Path::NativeEventSend,
    Path::EventRepositoryLock,
    Path::EventReplayLock,
    Path::OwnerHeldDelivery,
    Path::AdmissionProjection,
    Path::ProjectDelegationTree,
    Path::QueueSteer,
    Path::QueueMove,
    Path::QueueYield,
    Path::QueueUpdate,
    Path::QueueMerge,
    Path::InterruptSend,
];
impl Path {
    pub(super) fn control_method(method: &str) -> Self {
        match method {
            "cutex/userInput/submit" => Self::UserInput,
            super::queue_order::STEER_METHOD => Self::QueueSteer,
            super::queue_order::MOVE_METHOD => Self::QueueMove,
            super::queue_order::YIELD_METHOD => Self::QueueYield,
            "cutex/userInput/queue/update" => Self::QueueUpdate,
            "cutex/userInput/queue/merge" => Self::QueueMerge,
            "cutex/input/interruptSend" => Self::InterruptSend,
            _ => Self::ControlOther,
        }
    }
    pub fn from_tool(name: &str) -> Self {
        match name {
            "agent_delegate" => Self::McpAgentDelegate,
            "agent_create" => Self::McpAgentCreate,
            "agent_list" => Self::McpAgentList,
            "agent_tell" => Self::McpAgentTell,
            "delegation_await" => Self::McpDelegationAwait,
            "delegation_close" => Self::McpDelegationClose,
            "delegation_progress" => Self::McpDelegationProgress,
            "delegation_read" => Self::McpDelegationRead,
            "delegation_reopen" => Self::McpDelegationReopen,
            "delegation_resume" => Self::McpDelegationResume,
            "delegation_stop" => Self::McpDelegationStop,
            "delegation_wait" => Self::McpDelegationWait,
            "question_answer" => Self::McpQuestionAnswer,
            _ => Self::Other,
        }
    }
    pub const fn name(self) -> &'static str {
        match self {
            Self::InputSubmit => "input.submit",
            Self::InputHistory => "input.history",
            Self::InputNative => "input.native",
            Self::InputQueue => "input.queue",
            Self::BusFanout => "bus.fanout",
            Self::UserInput => "user_input",
            Self::QueueSteer => "input.queue.steer",
            Self::QueueMove => "input.queue.move",
            Self::QueueYield => "input.queue.yield",
            Self::QueueUpdate => "input.queue.update",
            Self::QueueMerge => "input.queue.merge",
            Self::InterruptSend => "input.interrupt_send",
            Self::ManagementRead => "management_read",
            Self::AsksAdmission => "asks.admission",
            Self::AsksDispatch => "asks.dispatch",
            Self::AsksStoreRead => "asks.store_read",
            Self::AsksStoreWrite => "asks.store_write",
            Self::ControlOther => "control_other",
            Self::McpAgentDelegate => "mcp.agent_delegate",
            Self::McpAgentCreate => "mcp.agent_create",
            Self::McpAgentList => "mcp.agent_list",
            Self::McpAgentTell => "mcp.agent_tell",
            Self::McpDelegationAwait => "mcp.delegation_await",
            Self::McpDelegationClose => "mcp.delegation_close",
            Self::McpDelegationProgress => "mcp.delegation_progress",
            Self::McpDelegationRead => "mcp.delegation_read",
            Self::McpDelegationReopen => "mcp.delegation_reopen",
            Self::McpDelegationResume => "mcp.delegation_resume",
            Self::McpDelegationStop => "mcp.delegation_stop",
            Self::McpDelegationWait => "mcp.delegation_wait",
            Self::McpQuestionAnswer => "mcp.question_answer",
            Self::McpResolveIds => "mcp.resolve_ids",
            Self::Other => "other",
            Self::EventAppend => "management.event_append",
            Self::EventFanout => "management.event_fanout",
            Self::LivePublish => "management.live_publish",
            Self::LiveObserve => "management.live_observe",
            Self::NativeEventSend => "native.event_send",
            Self::EventRepositoryLock => "management.repository_lock",
            Self::EventReplayLock => "management.replay_lock",
            Self::OwnerHeldDelivery => "input.held_delivery",
            Self::AdmissionProjection => "admission.projection",
            Self::ProjectDelegationTree => "projects.delegation_tree",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(usize)]
pub enum Stage {
    Tool,
    Validation,
    ContextRead,
    LockWait,
    StoreRead,
    StoreWrite,
    Dispatch,
    Fanout,
    ResponseWrite,
    ApprovalWait,
    QueueWait,
}
const STAGES: [Stage; 11] = [
    Stage::Tool,
    Stage::Validation,
    Stage::ContextRead,
    Stage::LockWait,
    Stage::StoreRead,
    Stage::StoreWrite,
    Stage::Dispatch,
    Stage::Fanout,
    Stage::ResponseWrite,
    Stage::ApprovalWait,
    Stage::QueueWait,
];
impl Stage {
    pub const fn name(self) -> &'static str {
        match self {
            Self::Tool => "tool",
            Self::Validation => "validation",
            Self::ContextRead => "context_read",
            Self::LockWait => "lock_wait",
            Self::StoreRead => "store_read",
            Self::StoreWrite => "store_write",
            Self::Dispatch => "dispatch",
            Self::Fanout => "fanout",
            Self::ResponseWrite => "response_write",
            Self::ApprovalWait => "approval_wait",
            Self::QueueWait => "queue_wait",
        }
    }
}

#[derive(Default)]
pub(crate) struct Histogram {
    count: AtomicU64,
    sum_ns: AtomicU64,
    max_ns: AtomicU64,
    buckets: [AtomicU64; BUCKETS],
}
impl Histogram {
    const fn new() -> Self {
        Self {
            count: AtomicU64::new(0),
            sum_ns: AtomicU64::new(0),
            max_ns: AtomicU64::new(0),
            buckets: [const { AtomicU64::new(0) }; BUCKETS],
        }
    }
    pub(crate) fn record(&self, ns: u64) {
        self.count.fetch_add(1, Ordering::Relaxed);
        let _ = self
            .sum_ns
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |sum| {
                Some(sum.saturating_add(ns))
            });
        self.max_ns.fetch_max(ns, Ordering::Relaxed);
        let bucket = UPPER_NS
            .iter()
            .position(|upper| ns <= *upper)
            .unwrap_or(UPPER_NS.len());
        self.buckets[bucket].fetch_add(1, Ordering::Relaxed);
    }
    pub(crate) fn snapshot(&self) -> Value {
        let buckets = self.buckets.each_ref().map(|bucket| bucket.load(Ordering::Relaxed));
        let samples = buckets.iter().sum::<u64>();
        let p95_upper_ns = if samples == 0 {
            None
        } else {
            let rank = samples - samples / 20;
            let mut cumulative = 0;
            buckets.iter().zip(UPPER_NS).find_map(|(count, upper)| {
                cumulative += count;
                (cumulative >= rank).then_some(upper)
            })
        };
        json!({"count":self.count.load(Ordering::Relaxed),"sumNs":self.sum_ns.load(Ordering::Relaxed),"maxNs":self.max_ns.load(Ordering::Relaxed),
            "buckets":buckets,"p95UpperNs":p95_upper_ns})
    }
}
struct Counters {
    started: AtomicU64,
    total: Histogram,
    stages: [Histogram; STAGES.len()],
    active_stages: [AtomicU64; STAGES.len()],
    status_classes: [AtomicU64; 7],
    slow: AtomicU64,
    suppressed: AtomicU64,
    metrics_only: AtomicU64,
    under_authority: AtomicU64,
    next_log_ns: AtomicU64,
}
impl Counters {
    fn new() -> Self {
        Self {
            started: AtomicU64::new(0),
            total: Histogram::new(),
            stages: std::array::from_fn(|_| Histogram::new()),
            active_stages: std::array::from_fn(|_| AtomicU64::new(0)),
            status_classes: std::array::from_fn(|_| AtomicU64::new(0)),
            slow: AtomicU64::new(0),
            suppressed: AtomicU64::new(0),
            metrics_only: AtomicU64::new(0),
            under_authority: AtomicU64::new(0),
            next_log_ns: AtomicU64::new(0),
        }
    }
}
struct Registry {
    origin: Instant,
    paths: [Counters; PATHS.len()],
}
impl Registry {
    fn new() -> Self {
        Self {
            origin: Instant::now(),
            paths: std::array::from_fn(|_| Counters::new()),
        }
    }
    fn record(
        &self,
        path: Path,
        status: u16,
        total: u64,
        stages: &[u64; STAGES.len()],
        seen: &[bool; STAGES.len()],
        log_time_ns: Option<u64>,
    ) -> bool {
        let counters = &self.paths[path as usize];
        counters.total.record(total);
        for stage in STAGES {
            if seen[stage as usize] {
                counters.stages[stage as usize].record(stages[stage as usize]);
            }
        }
        let class = if status == 0 {
            0
        } else if (100..600).contains(&status) {
            usize::from(status / 100)
        } else {
            6
        };
        counters.status_classes[class].fetch_add(1, Ordering::Relaxed);
        // Owner-held retries are also diagnostic events. The two delivery
        // workers back off on this result, so even fast deferrals are bounded.
        let held_retry = path == Path::OwnerHeldDelivery && status == 503;
        if total >= SLOW_NS {
            counters.slow.fetch_add(1, Ordering::Relaxed);
        } else if !held_retry {
            return false;
        }
        let Some(now_ns) = log_time_ns else {
            counters.metrics_only.fetch_add(1, Ordering::Relaxed);
            return false;
        };
        if admission::under_authority() {
            counters.under_authority.fetch_add(1, Ordering::Relaxed);
            admission::Reason::SuppressedUnderAuthority.count();
            return false;
        }
        if held_retry {
            return true;
        }
        let next = counters.next_log_ns.load(Ordering::Relaxed);
        if now_ns >= next
            && counters
                .next_log_ns
                .compare_exchange(
                    next,
                    now_ns.saturating_add(LOG_INTERVAL_NS),
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                )
                .is_ok()
        {
            return true;
        }
        counters.suppressed.fetch_add(1, Ordering::Relaxed);
        false
    }
    fn snapshot(&self) -> Value {
        let mut paths = serde_json::Map::new();
        for path in PATHS {
            let counters = &self.paths[path as usize];
            let started = counters.started.load(Ordering::Relaxed);
            if started == 0 {
                continue;
            }
            let mut stages = serde_json::Map::new();
            for stage in STAGES {
                let histogram = &counters.stages[stage as usize];
                let active = counters.active_stages[stage as usize].load(Ordering::Relaxed);
                if active != 0 || histogram.count.load(Ordering::Relaxed) != 0 {
                    let mut value = histogram.snapshot();
                    value["inFlight"] = json!(active);
                    stages.insert(stage.name().into(), value);
                }
            }
            paths.insert(path.name().into(), json!({"started":started,"inFlight":started.saturating_sub(counters.total.count.load(Ordering::Relaxed)),
                "total":counters.total.snapshot(),"stages":stages,"statusClasses":counters.status_classes.each_ref().map(|count| count.load(Ordering::Relaxed)),
                "slow":counters.slow.load(Ordering::Relaxed),"slowLogsSuppressed":counters.suppressed.load(Ordering::Relaxed),
                "logsSkippedMetricsOnly":counters.metrics_only.load(Ordering::Relaxed),
                "logsSkippedUnderAuthority":counters.under_authority.load(Ordering::Relaxed)}));
        }
        json!({"schema":1,"scope":"process","approximate":true,"slowThresholdMs":250,"slowLogIntervalMs":1000,
            "bucketUpperMs":[1,5,10,50,100,250,500,1000,5000,null],"statusClassLabels":["unset","1xx","2xx","3xx","4xx","5xx","other"],"paths":paths})
    }
}
static REGISTRY: OnceLock<Registry> = OnceLock::new();
fn registry() -> &'static Registry {
    REGISTRY.get_or_init(Registry::new)
}
fn nanos(duration: std::time::Duration) -> u64 {
    duration.as_nanos().min(u128::from(u64::MAX)) as u64
}

#[derive(Clone, Copy)]
pub enum InputPhase {
    AskPrepare,
    AdmissionCheck,
    Reservation,
    NativeAck,
    Receipt,
    OwnerClaim,
}

const INPUT_PHASES: [&str; 6] = [
    "ask_prepare", "admission_check", "reservation", "native_ack", "receipt", "owner_claim",
];

struct InputAttempt {
    message_key: String,
    phase_ns: [u64; INPUT_PHASES.len()],
    calls: [u64; INPUT_PHASES.len()],
}

thread_local! {
    static INPUT_ATTEMPT: std::cell::RefCell<Option<InputAttempt>> = const { std::cell::RefCell::new(None) };
}

/// Fixed-size correlation for a client message without logging arbitrary caller strings.
pub fn input_message_key(id: &str) -> String {
    uuid::Uuid::parse_str(id).map(|uuid| uuid.hyphenated().to_string())
        .unwrap_or_else(|_| {
            use sha2::Digest;
            format!("sha256:{:x}", sha2::Sha256::digest(id.as_bytes()))
        })
}

/// Reuse the outer attempt on nested synchronous calls. Arbitrary caller
/// strings never enter logs; the desktop's canonical UUID is directly usable.
pub fn start_input_attempt(message_id: Option<&str>) -> impl Drop {
    struct Reset(bool, std::marker::PhantomData<std::rc::Rc<()>>);
    impl Drop for Reset {
        fn drop(&mut self) {
            if self.0 {
                INPUT_ATTEMPT.with(|slot| slot.borrow_mut().take());
            }
        }
    }
    let started = INPUT_ATTEMPT.with(|slot| {
        let mut slot = slot.borrow_mut();
        if slot.is_some() { return false; }
        let Some(id) = message_id else { return false; };
        let message_key = input_message_key(id);
        *slot = Some(InputAttempt {
            message_key, phase_ns: [0; INPUT_PHASES.len()], calls: [0; INPUT_PHASES.len()],
        });
        true
    });
    Reset(started, std::marker::PhantomData)
}

/// Record an overlapping phase separately from the sequential path histogram.
pub fn input_phase<T>(phase: InputPhase, run: impl FnOnce() -> T) -> T {
    let start = INPUT_ATTEMPT.with(|slot| slot.borrow().as_ref().map(|_| Instant::now()));
    let result = run();
    if let Some(start) = start {
        record_input_phase(phase, start.elapsed());
    }
    result
}

pub fn record_input_phase(phase: InputPhase, elapsed: std::time::Duration) {
    INPUT_ATTEMPT.with(|slot| {
        if let Some(attempt) = slot.borrow_mut().as_mut() {
            let i = phase as usize;
            attempt.phase_ns[i] = attempt.phase_ns[i].saturating_add(nanos(elapsed));
            attempt.calls[i] = attempt.calls[i].saturating_add(1);
        }
    });
}

pub struct Trace {
    registry: &'static Registry,
    path: Path,
    started: Instant,
    last: Instant,
    current: Stage,
    elapsed: [u64; STAGES.len()],
    seen: [bool; STAGES.len()],
    dispatch_steps: Vec<(&'static str, u64)>,
    status: u16,
    emit_slow_log: bool,
}
impl Trace {
    pub fn new(path: Path) -> Self {
        Self::with_registry(path, registry())
    }
    /// Nested hot-path metrics must not synchronously write stderr while the
    /// repository or live coordinator is held. Outer request traces still log.
    pub fn metrics_only(path: Path) -> Self {
        let mut trace = Self::new(path);
        trace.emit_slow_log = false;
        trace
    }
    fn with_registry(path: Path, registry: &'static Registry) -> Self {
        registry.paths[path as usize]
            .started
            .fetch_add(1, Ordering::Relaxed);
        registry.paths[path as usize].active_stages[Stage::Tool as usize]
            .fetch_add(1, Ordering::Relaxed);
        let now = Instant::now();
        let mut seen = [false; STAGES.len()];
        seen[Stage::Tool as usize] = true;
        Self {
            registry,
            path,
            started: now,
            last: now,
            current: Stage::Tool,
            elapsed: [0; STAGES.len()],
            seen,
            dispatch_steps: Vec::new(),
            status: 0,
            emit_slow_log: true,
        }
    }
    pub fn stage(&mut self, stage: Stage) {
        if stage == self.current {
            return;
        }
        self.finish_stage();
        let counters = &self.registry.paths[self.path as usize];
        counters.active_stages[self.current as usize].fetch_sub(1, Ordering::Relaxed);
        counters.active_stages[stage as usize].fetch_add(1, Ordering::Relaxed);
        self.current = stage;
        self.seen[stage as usize] = true;
    }
    pub fn status(&mut self, status: u16) {
        self.status = status;
    }
    pub fn dispatch_step<T>(&mut self, step: &'static str, run: impl FnOnce() -> T) -> T {
        let started = Instant::now();
        let result = run();
        self.record_dispatch_step(step, started.elapsed());
        result
    }

    pub(super) fn record_dispatch_step(&mut self, step: &'static str, elapsed: std::time::Duration) {
        let elapsed = nanos(elapsed);
        if let Some((_, sum)) = self.dispatch_steps.iter_mut().find(|(name, _)| *name == step) {
            *sum = sum.saturating_add(elapsed);
        } else {
            self.dispatch_steps.push((step, elapsed));
        }
    }

    pub fn dispatch_steps(&self) -> Value {
        Value::Object(self.dispatch_steps.iter().map(|&(step, ns)| (step.into(), json!(ns))).collect())
    }

    fn slow_record(&self, total: u64) -> Value {
        let mut stages = serde_json::Map::new();
        for stage in STAGES {
            if self.seen[stage as usize] {
                stages.insert(stage.name().into(), json!(self.elapsed[stage as usize]));
            }
        }
        // Wall clock identifies when the completed slow sample was emitted.
        let mut record = json!({"schema":1,"timestamp":chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            "path":self.path.name(),"status":self.status,"totalNs":total,"stagesNs":stages});
        if let Some(id) = http::request_id() {
            record["requestId"] = json!(id.to_string());
        }
        if let Some(client) = super::error_log::client() {
            record["client"] = client;
        }
        if !self.dispatch_steps.is_empty() {
            record["dispatchStepsNs"] = self.dispatch_steps();
        }
        if matches!(self.path, Path::UserInput | Path::OwnerHeldDelivery | Path::InputSubmit
            | Path::InputHistory | Path::InputQueue | Path::InputNative | Path::AsksStoreRead) {
            INPUT_ATTEMPT.with(|slot| {
                let slot = slot.borrow();
                let Some(attempt) = slot.as_ref() else { return; };
                record["inputMessageKey"] = json!(attempt.message_key);
                if matches!(self.path, Path::UserInput | Path::OwnerHeldDelivery) {
                    let phases: serde_json::Map<_, _> = INPUT_PHASES.iter().enumerate()
                        .filter(|(i, _)| attempt.calls[*i] > 0)
                        .map(|(i, phase)| ((*phase).into(), json!({"ns":attempt.phase_ns[i],"count":attempt.calls[i]})))
                        .collect();
                    record["inputPhases"] = Value::Object(phases);
                }
            });
        }
        record
    }
    fn finish_stage(&mut self) {
        let now = Instant::now();
        let at = self.current as usize;
        self.elapsed[at] = self.elapsed[at].saturating_add(nanos(now.duration_since(self.last)));
        self.last = now;
    }
}
impl Drop for Trace {
    fn drop(&mut self) {
        self.finish_stage();
        self.registry.paths[self.path as usize].active_stages[self.current as usize]
            .fetch_sub(1, Ordering::Relaxed);
        let total = nanos(self.started.elapsed());
        http::component(self.path, total);
        if self.registry.record(
            self.path,
            self.status,
            total,
            &self.elapsed,
            &self.seen,
            self.emit_slow_log.then(|| nanos(self.registry.origin.elapsed())),
        ) {
            // Numeric status is supplied by the caller (MCP uses logical
            // success/refusal/error classes); no original error is logged.
            let value = self.slow_record(total);
            crate::platform::lock_accounting::async_report("cutex-control-slow", move || value.to_string());
        }
    }
}

/// Only this process is included: an MCP adapter and the daemon intentionally
/// have separate registries. No filesystem, environment, token or RPC reads.
pub fn snapshot() -> Value {
    let mut value = registry().snapshot();
    value["admission"] = admission::snapshot();
    value["http"] = http::snapshot();
    value["fileLog"] = file_log::counters();
    value["scheduler"] = crate::asks::scheduler::diagnostics();
    value["presence"] = crate::asks::scheduler_health::SCHEDULER.presence_snapshot();
    value["ledgerBackgroundPublish"] = super::input_ledger::publisher_counts();
    value["ownerIngressDispatch"] = super::owner_ingress::dispatch_counts();
    value["askHistoryColdMergesDiscarded"] = json!(crate::asks::store::history_cold_merge_discarded());
    value["sessionActivityLoadFailures"] = json!(super::session::activity_load_failures());
    value
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn unknown_tool_labels_are_bounded_and_never_reach_diagnostics() {
        for name in [
            "delegation_arbitrary-secret",
            "agent_list/session-secret",
            "Bearer credential",
            "",
        ] {
            assert_eq!(Path::from_tool(name), Path::Other);
        }
        assert_eq!(Path::from_tool("agent_delegate"), Path::McpAgentDelegate);
        let local = Box::leak(Box::new(Registry::new()));
        {
            let mut trace = Trace::with_registry(Path::from_tool("Bearer credential"), local);
            trace.status(403);
        }
        let snapshot = local.snapshot().to_string();
        assert!(!snapshot.contains("credential") && !snapshot.contains("Bearer"));
        assert_eq!(local.snapshot()["paths"]["other"]["statusClasses"][4], 1);
    }
    #[test]
    fn drop_records_one_request_and_repeated_stage_visits_once() {
        let local = Box::leak(Box::new(Registry::new()));
        let mut trace = Trace::with_registry(Path::UserInput, local);
        assert_eq!(local.snapshot()["paths"]["user_input"]["inFlight"], 1);
        trace.stage(Stage::Validation);
        trace.stage(Stage::StoreRead);
        trace.stage(Stage::Validation);
        trace.status(200);
        assert_eq!(
            local.snapshot()["paths"]["user_input"]["stages"]["validation"]["inFlight"],
            1
        );
        drop(trace);
        let path = &local.snapshot()["paths"]["user_input"];
        assert_eq!(path["inFlight"], 0);
        assert_eq!(path["total"]["count"], 1);
        assert_eq!(path["stages"]["validation"]["count"], 1);
        assert_eq!(path["stages"]["validation"]["inFlight"], 0);
        assert_eq!(path["stages"]["store_read"]["count"], 1);
        assert_eq!(path["statusClasses"][2], 1);
    }
    #[test]
    fn control_timing_p95_reports_bucket_upper_bound_or_null() {
        let histogram = Histogram::new();
        assert!(histogram.snapshot()["p95UpperNs"].is_null());
        for _ in 0..19 {
            histogram.record(6_000_000);
        }
        histogram.record(6_000_000_000);
        assert_eq!(histogram.snapshot()["p95UpperNs"], 10_000_000);
        histogram.record(6_000_000_000);
        assert!(histogram.snapshot()["p95UpperNs"].is_null());
    }
    #[test]
    fn histogram_boundaries_and_slow_log_rate_limit_are_exact() {
        let local = Registry::new();
        let stages = [0; STAGES.len()];
        let seen = [false; STAGES.len()];
        let path = Path::McpAgentTell;
        for ns in [0, 1_000_000, 1_000_001, 5_000_000_001] {
            local.record(path, 200, ns, &stages, &seen, Some(0));
        }
        let counters = &local.paths[path as usize];
        assert_eq!(counters.total.buckets[0].load(Ordering::Relaxed), 2);
        assert_eq!(counters.total.buckets[1].load(Ordering::Relaxed), 1);
        assert_eq!(counters.total.buckets[9].load(Ordering::Relaxed), 1);
        // The >5s sample above logged at monotonic t=0.
        assert!(!local.record(path, 500, SLOW_NS, &stages, &seen, Some(LOG_INTERVAL_NS - 1)));
        assert!(local.record(path, 500, SLOW_NS, &stages, &seen, Some(LOG_INTERVAL_NS)));
        assert_eq!(counters.slow.load(Ordering::Relaxed), 3);
        assert_eq!(counters.suppressed.load(Ordering::Relaxed), 1);
    }
    #[test]
    fn policy_skips_never_spend_the_next_slow_log_window() {
        let local = Registry::new();
        let path = Path::UserInput;
        let counters = &local.paths[path as usize];
        let record = |at| {
            counters.started.fetch_add(1, Ordering::Relaxed);
            local.record(path, 200, SLOW_NS, &[0; STAGES.len()], &[false; STAGES.len()], at)
        };
        assert!(!record(None));
        {
            let _scope = admission::authority_scope();
            assert!(!record(Some(0)));
            assert!(!record(None)); // metrics-only takes precedence
        }
        assert_eq!(counters.next_log_ns.load(Ordering::Relaxed), 0);
        assert!(record(Some(0)));
        assert!(!record(Some(1)));
        let count = &local.snapshot()["paths"]["user_input"];
        assert_eq!(count["slow"], 5);
        assert_eq!(count["slowLogsSuppressed"], 1);
        assert_eq!(count["logsSkippedMetricsOnly"], 2);
        assert_eq!(count["logsSkippedUnderAuthority"], 1);
        assert_eq!(count["inFlight"], 0);
    }

    #[test]
    fn concurrent_requests_keep_exact_counts_and_status_classes() {
        let local = std::sync::Arc::new(Registry::new());
        std::thread::scope(|scope| {
            for thread in 0..8 {
                let local = local.clone();
                scope.spawn(move || {
                    for _ in 0..1000 {
                        local.paths[Path::McpAgentList as usize]
                            .started
                            .fetch_add(1, Ordering::Relaxed);
                        local.record(
                            Path::McpAgentList,
                            if thread % 2 == 0 { 200 } else { 500 },
                            10_000_000,
                            &[0; STAGES.len()],
                            &[false; STAGES.len()],
                            Some(0),
                        );
                    }
                });
            }
        });
        let path = &local.snapshot()["paths"]["mcp.agent_list"];
        assert_eq!(path["started"], 8000);
        assert_eq!(path["inFlight"], 0);
        assert_eq!(path["total"]["count"], 8000);
        assert_eq!(path["total"]["sumNs"], 80_000_000_000_u64);
        assert_eq!(path["statusClasses"][2], 4000);
        assert_eq!(path["statusClasses"][5], 4000);
    }
    #[test]
    fn owner_held_retries_trace_the_same_bounded_message_key_and_phases() {
        let local = Box::leak(Box::new(Registry::new()));
        let id = "2fd87e01-3c51-4ab6-8c23-026179432861";
        let _attempt = start_input_attempt(Some(id));
        let _nested = start_input_attempt(Some("arbitrary caller data"));
        record_input_phase(InputPhase::AskPrepare, std::time::Duration::from_millis(12));
        let mut trace = Trace::with_registry(Path::OwnerHeldDelivery, local);
        trace.emit_slow_log = false;
        trace.status(503);
        let record = trace.slow_record(15_000_000);
        assert_eq!(record["inputMessageKey"], id);
        assert_eq!(record["inputPhases"]["ask_prepare"]["ns"], 12_000_000);
        assert_eq!(record["inputPhases"]["ask_prepare"]["count"], 1);
        assert!(local.record(Path::OwnerHeldDelivery, 503, 15_000_000, &[0; STAGES.len()], &[false; STAGES.len()], Some(0)));
        assert!(!record.to_string().contains("arbitrary caller data"));
    }

    #[test]
    fn slow_record_has_utc_time_and_only_fixed_labels() {
        let local = Box::leak(Box::new(Registry::new()));
        let mut trace = Trace::with_registry(Path::from_tool("Bearer secret /session/user-body"), local);
        trace.status(503);
        trace.stage(Stage::LockWait);
        trace.finish_stage();
        let before = chrono::Utc::now().timestamp_millis();
        let record = trace.slow_record(300_000_000);
        let after = chrono::Utc::now().timestamp_millis();
        let timestamp = record["timestamp"].as_str().unwrap();
        assert!(timestamp.ends_with('Z'));
        let parsed = chrono::DateTime::parse_from_rfc3339(timestamp).unwrap().timestamp_millis();
        assert!((before..=after).contains(&parsed));
        assert_eq!(record["schema"], 1);
        assert_eq!(record["path"], "other");
        assert_eq!(record["status"], 503);
        assert_eq!(record["totalNs"], 300_000_000);
        assert!(record["stagesNs"]["lock_wait"].is_u64());
        assert_eq!(record.as_object().unwrap().len(), 6);
        assert!(!record.to_string().contains("secret"));
        assert!(!record.to_string().contains("user-body"));
        assert!(!record.to_string().contains("Bearer"));
    }

}

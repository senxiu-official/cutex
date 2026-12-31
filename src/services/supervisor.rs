//! Daemon-side services supervisor: health probes, process supervision for
//! `managed` services, bounded log rings, and change events.
//!
//! One background thread ticks every second (or when kicked): it reloads the
//! registry when its `revision` moved (agents write it through the Agent Bus),
//! reconciles processes, probes health every
//! 15 s (every 2 s while something is starting) with bounded concurrency, and
//! persists runtime facts to `state.json` for other readers.

use crate::platform::lock_accounting::checked_operation;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::fs::File;
use std::fs::OpenOptions;
use std::io::Read;
use std::io::Write;
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::mpsc;
use std::sync::Arc;
use std::sync::Condvar;
use std::sync::Mutex;
use std::sync::OnceLock;
use std::time::Duration;
use std::time::Instant;

use serde_json::json;
use serde_json::Value;

use super::health::compute_health;
use super::health::probe;
use super::health::ProcessFacts;
use super::health::RuntimeSnapshot;
use super::health::ServiceHealth;
use super::process::ProcessTree;
use super::store::now_rfc3339;
use super::store::service_view;
use super::store::Registry;
use super::store::ServiceRecord;
use super::store::ServiceRuntime;
use super::store::ServiceStore;
use super::store::ServicesError;
use super::store::ServicesResult;
use super::store::ServicesSettings;
#[path = "idle_supervisor.rs"]
mod idle_supervisor;

pub const LOG_RING_BYTES: usize = 256 * 1024;
const LOG_FILE_MAX_BYTES: u64 = 5 * 1024 * 1024;
const TICK: Duration = Duration::from_secs(1);
pub const HEALTH_INTERVAL: Duration = Duration::from_secs(15);
const STARTING_HEALTH_INTERVAL: Duration = Duration::from_secs(2);
const PROBE_CONCURRENCY: usize = 8;
const BACKOFF_MIN: Duration = Duration::from_secs(1);
const BACKOFF_MAX: Duration = Duration::from_secs(60);
/// A process that stayed up this long resets the crash backoff.
const BACKOFF_RESET_UPTIME: Duration = Duration::from_secs(60);
const LAST_SEEN_PERSIST_INTERVAL: Duration = Duration::from_secs(60);
const LOG_SUBSCRIBER_CAPACITY: usize = 512;
const SSE_KEEPALIVE: Duration = Duration::from_secs(15);
const OPEN_READY_TIMEOUT: Duration = Duration::from_secs(15);
/// A login-link command (`loginLinkCommand`) gets this long before its tree is killed.
const LOGIN_LINK_TIMEOUT: Duration = Duration::from_secs(15);

/// A change clients should refresh on (`cutex/services/changed`).
#[derive(Clone, Debug, PartialEq)]
pub struct ServiceEvent {
    /// `registered` | `updated` | `removed` | `health` | `started` | `exited` | `stopped` | `settings`.
    pub reason: &'static str,
    pub slug: Option<String>,
    /// Current client view (absent for `removed` / `settings`).
    pub service: Option<Value>,
}

impl ServiceEvent {
    pub fn params(&self) -> Value {
        json!({
            "reason": self.reason,
            "slug": self.slug,
            "service": self.service,
            "hostId": crate::platform::host::current_host_name(),
        })
    }
}

pub type EventSink = Box<dyn Fn(ServiceEvent) + Send + Sync>;

#[derive(Clone)]
pub enum LogEvent {
    /// `(end offset after this chunk, text)`.
    Output(u64, Arc<String>),
    State(Value),
}

#[derive(Default)]
struct LogRingState {
    bytes: VecDeque<u8>,
    end_offset: u64,
    subscribers: Vec<mpsc::SyncSender<LogEvent>>,
    file: Option<File>,
    file_path: Option<PathBuf>,
    file_bytes: u64,
}

/// Bounded in-memory log for one service, mirrored to its log file.
#[derive(Default)]
pub struct LogRing {
    state: Mutex<LogRingState>,
}

impl LogRing {
    fn open_file(&self, path: PathBuf) {
        let mut state = self.state.lock().expect("log ring");
        if let Some(parent) = path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        if std::fs::metadata(&path).is_ok_and(|meta| meta.len() > LOG_FILE_MAX_BYTES) {
            let _ = std::fs::rename(&path, path.with_extension("log.1"));
        }
        state.file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .ok();
        state.file_bytes = std::fs::metadata(&path).map(|meta| meta.len()).unwrap_or(0);
        state.file_path = Some(path);
    }

    pub fn push(&self, bytes: &[u8]) {
        let text = String::from_utf8_lossy(bytes).into_owned();
        let mut state = self.state.lock().expect("log ring");
        state.bytes.extend(text.as_bytes());
        let overflow = state.bytes.len().saturating_sub(LOG_RING_BYTES);
        if overflow > 0 {
            state.bytes.drain(..overflow);
        }
        state.end_offset += text.len() as u64;
        let mut rotate = false;
        if let Some(file) = state.file.as_mut() {
            let _ = file.write_all(text.as_bytes());
            rotate = true;
        }
        if rotate {
            state.file_bytes += text.len() as u64;
            if state.file_bytes > LOG_FILE_MAX_BYTES {
                if let Some(path) = state.file_path.clone() {
                    state.file = None;
                    let _ = std::fs::rename(&path, path.with_extension("log.1"));
                    state.file = OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(&path)
                        .ok();
                    state.file_bytes = 0;
                }
            }
        }
        let event = LogEvent::Output(state.end_offset, Arc::new(text));
        state
            .subscribers
            .retain(|subscriber| subscriber.try_send(event.clone()).is_ok());
    }

    fn note(&self, line: &str) {
        self.push(format!("[cutex] {line}\n").as_bytes());
    }

    fn publish_state(&self, value: Value) {
        let mut state = self.state.lock().expect("log ring");
        let event = LogEvent::State(value);
        state
            .subscribers
            .retain(|subscriber| subscriber.try_send(event.clone()).is_ok());
    }

    /// The last `lines` lines held in memory.
    pub fn tail(&self, lines: usize) -> (String, u64) {
        let state = self.state.lock().expect("log ring");
        let bytes: Vec<u8> = state.bytes.iter().copied().collect();
        (
            tail_lines(&String::from_utf8_lossy(&bytes), lines),
            state.end_offset,
        )
    }

    fn subscribe(&self, lines: usize) -> (mpsc::Receiver<LogEvent>, String, u64) {
        let mut state = self.state.lock().expect("log ring");
        let (sender, receiver) = mpsc::sync_channel(LOG_SUBSCRIBER_CAPACITY);
        state.subscribers.push(sender);
        let bytes: Vec<u8> = state.bytes.iter().copied().collect();
        (
            receiver,
            tail_lines(&String::from_utf8_lossy(&bytes), lines),
            state.end_offset,
        )
    }
}

/// The last `lines` lines of `text` (a trailing partial line counts).
pub fn tail_lines(text: &str, lines: usize) -> String {
    if lines == 0 {
        return String::new();
    }
    let trimmed = text.strip_suffix('\n').unwrap_or(text);
    let mut start = trimmed.len();
    let mut seen = 0;
    for (index, byte) in trimmed.bytes().enumerate().rev() {
        if byte == b'\n' {
            seen += 1;
            if seen == lines {
                start = index + 1;
                break;
            }
        }
        start = index;
    }
    text[start..].to_string()
}

struct Running {
    tree: Arc<ProcessTree>,
    generation: u64,
    spawned_at: Instant,
    reached: bool,
    resource_cpu: Option<super::resources::CpuBaseline>,
}

struct Entry {
    snapshot: RuntimeSnapshot,
    running: Option<Running>,
    fingerprint: String,
    backoff: Duration,
    next_restart: Option<Instant>,
    logs: Arc<LogRing>,
    last_probe_ok: bool,
    last_seen_persisted: Option<Instant>,
    max_restarts: Option<u32>,
    crash_looped: bool,
    idle_waking: bool,
    idle_wake_failed: bool,
}

impl Entry {
    fn new(record: &ServiceRecord, persisted: Option<RuntimeSnapshot>) -> Self {
        let mut snapshot = persisted.unwrap_or(RuntimeSnapshot {
            idle_stop_at: None,
            idle_blocked_reason: None,
            resources: None,
            record_created_at: None,
            active_connections: 0,
            leases: 0,
            last_traffic_at: None,
            health: ServiceHealth::Unreachable,
            last_seen_at: None,
            last_probe_at: None,
            pid: None,
            started_at: None,
            restarts: 0,
            last_exit_code: None,
            last_exit_at: None,
            next_restart_at: None,
        });
        if snapshot.record_created_at.as_ref().is_some_and(|created| created != &record.created_at) {
            snapshot.last_traffic_at = None;
        }
        snapshot.record_created_at = Some(record.created_at.clone());
        snapshot.active_connections = 0;
        snapshot.leases = 0;
        let crash_looped = record.lifetime == super::store::ServiceLifetime::Ephemeral
            && snapshot.health == ServiceHealth::CrashLooped;
        snapshot.pid = None;
        snapshot.started_at = None;
        snapshot.resources = None;
        snapshot.next_restart_at = None;
        if record.lifetime == super::store::ServiceLifetime::Persistent {
            snapshot.restarts = 0;
        }
        snapshot.health = if crash_looped {
            ServiceHealth::CrashLooped
        } else if record.runtime.supervised() {
            ServiceHealth::Stopped
        } else {
            snapshot.health
        };
        Self {
            snapshot,
            running: None,
            fingerprint: record.launch_fingerprint(),
            backoff: BACKOFF_MIN,
            next_restart: None,
            logs: Arc::new(LogRing::default()),
            last_probe_ok: false,
            last_seen_persisted: None,
            max_restarts: None,
            crash_looped,
            idle_waking: false,
            idle_wake_failed: false,
        }
    }

    fn process_facts(&self, record: &ServiceRecord) -> ProcessFacts {
        match &self.running {
            Some(running) => ProcessFacts::Running {
                since_spawn: running.spawned_at.elapsed(),
                reached_since_spawn: running.reached,
            },
            None if self.next_restart.is_some() && wants_running(record) => {
                ProcessFacts::RestartPending
            }
            None => ProcessFacts::Down,
        }
    }
}

fn wants_running(record: &ServiceRecord) -> bool {
    match record.runtime {
        ServiceRuntime::External | ServiceRuntime::Static | ServiceRuntime::Integration => false,
        ServiceRuntime::Managed | ServiceRuntime::Worker => !record.stopped && !record.archived && record.stopped_idle_at.is_none(),
    }
}

#[derive(Default)]
struct Inner {
    revision: Option<u64>,
    settings: ServicesSettings,
    records: BTreeMap<String, ServiceRecord>,
    activity: Arc<super::usage::Activity>,
    activity_unreadable: bool,
    entries: HashMap<String, Entry>,
    generation: u64,
    state_dirty: bool,
    last_health: Option<Instant>,
    last_resource_sample: Option<Instant>,
    shutdown: bool,
    /// Slugs whose `restartRequestedAt` changed since the last reload
    /// (`service_restart`, possibly written by the Agent Bus process).
    pending_restarts: Vec<String>,
    registry_stamp: Option<crate::platform::file_stamp::FileStamp>,
    reclaim_inputs: Option<ReclaimInputs>,
    next_reclaim: Option<chrono::DateTime<chrono::Utc>>,
    reclaim_watch: ReclaimWatch,
}

#[derive(Clone, Copy, Default)]
struct ReclaimWatch {
    session_archive: bool,
    project_archive: bool,
    ephemeral_activity: bool,
}

impl ReclaimWatch {
    fn for_registry(registry: &Registry) -> Self {
        let mut watch = Self::default();
        for record in registry.services.values().filter(|record| {
            record.lifetime == super::store::ServiceLifetime::Ephemeral && !record.archived
        }) {
            watch.ephemeral_activity = true;
            if registry.settings.reclaim_on_owner_archive {
                watch.session_archive |= record.owner_scope.is_session() && record.owner_cutex_session_id.is_some();
                watch.project_archive |= !record.owner_scope.is_session() && record.project_id.is_some();
            }
        }
        watch
    }
}

#[derive(Clone,PartialEq,Eq)]
struct ReclaimInputs {
    activity_current: bool,
    /// SQL roster commit stamp (project archive watch).
    roster: Option<crate::agent_management::RosterStamp>,
    registry: Option<crate::platform::file_stamp::FileStamp>,
    scopes: Vec<Option<crate::platform::file_stamp::FileStamp>>,
    session_revision: Option<u64>,
    leases: u64,
    traffic: u64,
}

type WakeUses = BTreeMap<(String, String), (ServiceRecord, chrono::DateTime<chrono::Utc>, &'static str)>;

pub struct Supervisor {
    activity_cache: super::usage::Cache,
    wake_uses: Mutex<WakeUses>,
    state_writer_active: std::sync::atomic::AtomicBool,
    idle_gates: Mutex<HashMap<String, Arc<std::sync::atomic::AtomicBool>>>,
    store: ServiceStore,
    inner: Mutex<Inner>,
    wake: Condvar,
    sink: EventSink,
    default_cwd: PathBuf,
    lifecycle: Arc<super::lifecycle::Lifecycle>,
}

impl Supervisor {
    pub fn new(store: ServiceStore, sink: EventSink) -> Arc<Self> {
        let default_cwd = crate::config::paths::home_dir().unwrap_or_else(std::env::temp_dir);
        let lifecycle = super::lifecycle::for_store(&store);
        Arc::new(Self {
            activity_cache: super::usage::Cache::default(),
            wake_uses: Mutex::new(WakeUses::new()),
            state_writer_active: std::sync::atomic::AtomicBool::new(false),
            idle_gates: Mutex::new(HashMap::new()),
            lifecycle,
            store,
            inner: Mutex::new(Inner::default()),
            wake: Condvar::new(),
            sink,
            default_cwd,
        })
    }

    pub fn store(&self) -> &ServiceStore {
        &self.store
    }

    /// Load the registry, reap leftovers from a previous daemon, start managed
    /// services and run the background loop.
    pub fn start(self: &Arc<Self>) -> anyhow::Result<()> {
        std::fs::create_dir_all(self.store.dir())?;
        self.store.mutate(|_| Ok(()))?;
        let activity = self.read_activity();
        self.mark_overdue_before_start(&activity.activity)?;
        reap_previous_processes(&self.store);
        self.reclaim_with_activity(&activity);
        let mut events = Vec::new();
        {
            let mut inner = self.inner.lock().expect("services supervisor");
            inner.activity = activity.activity;
            inner.activity_unreadable = !activity.current;
            self.reload_locked(&mut inner, &mut events, true);
            self.reconcile_locked(&mut inner, &mut events);
            self.persist_locked(&mut inner, &mut events);
        }
        self.emit(events);
        let supervisor = self.clone();
        std::thread::Builder::new()
            .name("cutex-services".into())
            .spawn(move || supervisor.run_loop())?;
        Ok(())
    }

    /// Stop the loop and every supervised process (tests / shutdown).
    pub fn shutdown(&self) {
        self.flush_released_leases();
        self.flush_proxy_use(true);
        self.flush_wake_uses();
        self.flush_state();
        let mut inner = self.inner.lock().expect("services supervisor");
        inner.shutdown = true;
        for entry in inner.entries.values_mut() {
            if let Some(running) = entry.running.take() {
                running.tree.kill();
            }
        }
        self.wake.notify_all();
    }

    pub fn kick(&self) {
        self.wake.notify_all();
    }

    fn emit(&self, events: Vec<ServiceEvent>) {
        self.flush_state();
        if events.is_empty() {
            return;
        }
        let (activity, records): (_, Vec<_>) = {
            let inner = self.inner.lock().expect("services supervisor");
            let records = events.iter().map(|event| event.slug.as_ref().and_then(|slug| inner.records.get(slug)).cloned()).collect();
            (Arc::clone(&inner.activity), records)
        };
        for (mut event, record) in events.into_iter().zip(records) {
            if let (Some(view), Some(record)) = (&mut event.service, record) {
                if view["createdAt"].as_str() == Some(record.created_at.as_str()) {
                    let traffic = super::traffic::snapshot_for(&record);
                    super::usage::augment(view, &record, super::usage::last(&activity, &record), traffic.last_traffic_at.as_deref());
                }
            }
            (self.sink)(event);
        }
    }

    fn run_loop(self: Arc<Self>) {
        loop {
            {
                let inner = self.inner.lock().expect("services supervisor");
                if inner.shutdown {
                    return;
                }
                let (inner, _) = self
                    .wake
                    .wait_timeout(inner, TICK)
                    .expect("services supervisor");
                if inner.shutdown {
                    return;
                }
            }
            self.tick();
        }
    }

    /// One supervision pass (also called directly by tests).
    pub fn tick(self: &Arc<Self>) {
        self.flush_released_leases();
        self.flush_proxy_use(false);
        self.flush_wake_uses();
        let activity = self.read_activity();
        self.stop_idle_services(&activity, chrono::Utc::now());
        self.reclaim_with_activity(&activity);
        let mut events = Vec::new();
        let due = {
            let mut inner = self.inner.lock().expect("services supervisor");
            inner.activity = activity.activity;
            inner.activity_unreadable = !activity.current;
            self.reload_locked(&mut inner, &mut events, false);
            self.reconcile_locked(&mut inner, &mut events);
            let starting = inner
                .entries
                .values()
                .any(|entry| entry.snapshot.health == ServiceHealth::Starting);
            let interval = if starting {
                STARTING_HEALTH_INTERVAL
            } else {
                HEALTH_INTERVAL
            };
            inner
                .last_health
                .is_none_or(|last| last.elapsed() >= interval)
        };
        self.emit(events);
        self.run_pending_restarts();
        self.sample_process_resources();
        if due {
            self.probe_all();
        }
        let mut events = Vec::new();
        self.persist_locked(&mut self.inner.lock().expect("services supervisor"), &mut events);
        self.emit(events);
    }

    /// Sample live managed processes together. The lock is released before
    /// opening process handles or enumerating the host.
    fn sample_process_resources(&self) {
        let targets = {
            let mut inner = self.inner.lock().expect("services supervisor");
            if inner.last_resource_sample.is_some_and(|last| last.elapsed() < super::resources::INTERVAL) {
                return;
            }
            let targets: Vec<_> = inner.records.iter().filter_map(|(slug, record)| {
                if record.runtime != ServiceRuntime::Managed {
                    return None;
                }
                let running = inner.entries.get(slug)?.running.as_ref()?;
                (!running.tree.has_exited()).then(|| (slug.clone(), running.generation, Arc::clone(&running.tree)))
            }).collect();
            if targets.is_empty() {
                return;
            }
            inner.last_resource_sample = Some(Instant::now());
            targets
        };
        let trees: Vec<_> = targets.iter().map(|(_, _, tree)| tree.as_ref()).collect();
        let readings = checked_operation!(ProcessScan, super::resources::sweep(&trees));
        let at = Instant::now();
        let sampled_at = now_rfc3339();
        let samples = {
            let mut inner = self.inner.lock().expect("services supervisor");
            let mut samples = BTreeMap::new();
            for ((slug, generation, _), reading) in targets.into_iter().zip(readings) {
                if inner.records.get(&slug).is_none_or(|record| record.runtime != ServiceRuntime::Managed) {
                    continue;
                }
                let Some(entry) = inner.entries.get_mut(&slug) else { continue; };
                let Some(running) = entry.running.as_mut()
                    .filter(|running| running.generation == generation && !running.tree.has_exited())
                else { continue; };
                entry.snapshot.resources = reading.finish(&mut running.resource_cpu, at, &sampled_at);
                if let Some(sample) = super::resources::CachedSample::from_snapshot(&entry.snapshot) {
                    samples.insert(slug, sample);
                }
            }
            samples
        };
        if let Err(error) = self.store.save_resources(&samples) {
            eprintln!("services: could not save process resources: {error:#}");
        }
    }

    /// Restart the services an owning agent asked to restart
    /// (`ServiceStore::request_restart`) through the same path as the owner's
    /// `POST /v2/services/{slug}/restart`. A service the owner stopped (or that
    /// is no longer managed) since the request stays as it is.
    fn run_pending_restarts(self: &Arc<Self>) {
        let pending = {
            let mut inner = self.inner.lock().expect("services supervisor");
            std::mem::take(&mut inner.pending_restarts)
        };
        for slug in pending {
            match self.store.get(&slug) {
                Ok(record) if record.runtime.supervised() && !record.stopped => {
                    if let Ok(logs) = self.ring(&slug) {
                        logs.note("restart requested by an agent");
                    }
                    if record.stopped_idle_at.is_some() {
                        let supervisor = self.clone();
                        let _ = std::thread::Builder::new().name(format!("service-wake-{slug}")).spawn(move || {
                            if let Err(error) = supervisor.restart_service_inner(&slug, None) { eprintln!("services: idle restart of {slug} failed: {error}"); }
                        });
                        continue;
                    }
                    if let Err(error) = self.restart_service_inner(&slug, None) {
                        eprintln!("services: agent restart of {slug} failed: {error}");
                    }
                }
                Ok(_) => {
                    if let Ok(logs) = self.ring(&slug) {
                        logs.note("agent restart request ignored: service stopped or not managed");
                    }
                }
                Err(_) => {}
            }
        }
    }

    fn reload_locked(&self, inner: &mut Inner, events: &mut Vec<ServiceEvent>, initial: bool) {
        let stamp = crate::platform::file_stamp::FileStamp::of(&self.store.registry_path());
        if !initial && inner.revision.is_some() && inner.registry_stamp == stamp {
            return;
        }
        let registry: Registry = match self.store.load() {
            Ok(registry) => registry,
            Err(error) => {
                eprintln!("services: registry unavailable: {error}");
                return;
            }
        };
        inner.registry_stamp = stamp;
        if inner.revision == Some(registry.revision) {
            return;
        }
        inner.revision = Some(registry.revision);
        if inner.settings != registry.settings && !initial {
            events.push(ServiceEvent {
                reason: "settings",
                slug: None,
                service: None,
            });
        }
        inner.settings = registry.settings.clone();
        let persisted = if initial {
            self.store.load_state()
        } else {
            BTreeMap::new()
        };
        let removed: Vec<String> = inner
            .records
            .keys()
            .filter(|slug| !registry.services.contains_key(*slug))
            .cloned()
            .collect();
        for slug in removed {
            self.idle_gates.lock().expect("service idle gates").remove(&slug);
            inner.records.remove(&slug);
            if let Some(mut entry) = inner.entries.remove(&slug) {
                if let Some(running) = entry.running.take() {
                    entry.logs.note("service unregistered; stopping");
                    running.tree.kill();
                }
            }
            super::traffic::forget(&slug);
            inner.state_dirty = true;
            events.push(ServiceEvent {
                reason: if registry.tombstones.contains_key(&slug) {
                    "reclaimed"
                } else {
                    "removed"
                },
                slug: Some(slug),
                service: None,
            });
        }
        for (slug, record) in registry.services {
            let previous = inner.records.insert(slug.clone(), record.clone());
            if previous
                .as_ref()
                .is_some_and(|previous| previous.created_at != record.created_at)
            {
                // Unregistered (or reclaimed) and registered again between two
                // passes: a new service under the old slug. Nothing of the old
                // one carries over (process, restarts, health, traffic).
                if let Some(mut entry) = inner.entries.remove(&slug) {
                    if let Some(running) = entry.running.take() {
                        entry
                            .logs
                            .note("service registered again; stopping the previous one");
                        running.tree.kill();
                    }
                }
                if let Some(previous) = &previous {
                    super::traffic::forget_record(previous);
                }
                self.lifecycle.forget(&slug);
            }
            let entry = inner
                .entries
                .entry(slug.clone())
                .or_insert_with(|| Entry::new(&record, persisted.get(&slug).cloned()));
            entry.max_restarts = (record.lifetime == super::store::ServiceLifetime::Ephemeral)
                .then_some(inner.settings.ephemeral_max_restarts);
            if record.lifetime == super::store::ServiceLifetime::Persistent {
                entry.crash_looped = false;
            }
            if !record.runtime.supervised() {
                entry.next_restart = None;
                if entry.snapshot.health == ServiceHealth::Stopped {
                    entry.snapshot.health = ServiceHealth::Unreachable;
                }
            }
            if !initial
                && record.restart_requested_at.is_some()
                && previous.as_ref().is_some_and(|previous| {
                    previous.restart_requested_at != record.restart_requested_at
                })
                && !inner.pending_restarts.contains(&slug)
            {
                inner.pending_restarts.push(slug.clone());
            }
            let reason = match &previous {
                None if initial => None,
                None => Some("registered"),
                Some(previous) if *previous != record => Some("updated"),
                Some(_) => None,
            };
            if previous.is_some_and(|previous| previous.runtime != record.runtime) {
                // A runtime switch forces fresh health (e.g. external -> managed).
                inner.last_health = None;
            }
            if record.runtime.supervised() && record.stopped {
                inner.entries.get_mut(&slug).unwrap().next_restart = None;
            }
            if let Some(reason) = reason {
                inner.state_dirty = true;
                inner.last_health = None;
                let entry = &inner.entries[&slug];
                events.push(ServiceEvent {
                    reason,
                    slug: Some(slug.clone()),
                    service: Some(service_view(&record, Some(&entry.snapshot))),
                });
            }
        }
    }

    fn reconcile_locked(self: &Arc<Self>, inner: &mut Inner, events: &mut Vec<ServiceEvent>) {
        let slugs: Vec<String> = inner.records.keys().cloned().collect();
        for slug in slugs {
            let record = inner.records[&slug].clone();
            let generation = inner.generation + 1;
            let entry = inner.entries.get_mut(&slug).expect("entry per record");
            let fingerprint = record.launch_fingerprint();
            let want = (wants_running(&record) || (entry.idle_waking && !record.stopped && !record.archived)) && !entry.crash_looped;
            if let Some(running) = &entry.running {
                let stale = fingerprint != entry.fingerprint;
                if !want || stale {
                    entry.logs.note(if stale {
                        "configuration changed; restarting"
                    } else {
                        "stopping"
                    });
                    running.tree.kill();
                    entry.running = None;
                    entry.snapshot.pid = None;
                    entry.snapshot.started_at = None;
                    entry.next_restart = None;
                    entry.backoff = BACKOFF_MIN;
                    entry.snapshot.health = if want {
                        ServiceHealth::Starting
                    } else {
                        ServiceHealth::Stopped
                    };
                    entry.logs.publish_state(json!({"event": "stopped"}));
                    inner.state_dirty = true;
                    events.push(ServiceEvent {
                        reason: "stopped",
                        slug: Some(slug.clone()),
                        service: Some(service_view(&record, Some(&entry.snapshot))),
                    });
                }
            }
            entry.fingerprint = fingerprint;
            if !want && entry.running.is_none() && record.runtime.supervised() {
                entry.next_restart = None;
                entry.snapshot.next_restart_at = None;
                if entry.snapshot.health != ServiceHealth::Stopped && !entry.crash_looped {
                    entry.snapshot.health = ServiceHealth::Stopped;
                    inner.state_dirty = true;
                    events.push(ServiceEvent {
                        reason: "health",
                        slug: Some(slug.clone()),
                        service: Some(service_view(&record, Some(&entry.snapshot))),
                    });
                }
            }
            if want
                && record.stopped_idle_at.is_none()
                && entry.running.is_none()
                && entry.next_restart.is_none_or(|at| Instant::now() >= at)
            {
                inner.generation = generation;
                self.spawn_locked(&record, entry, generation, events);
                inner.state_dirty = true;
                inner.last_health = None;
            }
        }
    }

    fn spawn_locked(
        self: &Arc<Self>,
        record: &ServiceRecord,
        entry: &mut Entry,
        generation: u64,
        events: &mut Vec<ServiceEvent>,
    ) {
        if entry.logs.state.lock().expect("log ring").file.is_none() {
            entry.logs.open_file(self.store.log_path(&record.slug));
        }
        let spawned = super::process::build_command(record, &self.default_cwd).and_then(|mut command| {
            if let Ok(Some(token)) = super::notifications::Store::supervised_token(self.store.dir(), record) {
                command.env(super::notifications::TOKEN_ENV, token)
                    .env(super::notifications::PATH_ENV, format!("/v2/services/{}/notifications", record.slug));
            }
            super::process::spawn(command)
        });
        let (mut child, tree) = match spawned {
            Ok(spawned) => spawned,
            Err(error) => {
                entry.logs.note(&format!("failed to start: {error:#}"));
                self.schedule_restart(record, entry);
                if !entry.crash_looped {
                    entry.snapshot.health = ServiceHealth::Unreachable;
                }
                events.push(ServiceEvent {
                    reason: "exited",
                    slug: Some(record.slug.clone()),
                    service: Some(service_view(record, Some(&entry.snapshot))),
                });
                return;
            }
        };
        let tree = Arc::new(tree);
        entry.logs.note(&if record.runtime == ServiceRuntime::Worker {
            format!("started worker pid {}", tree.pid())
        } else {
            format!("started pid {} on port {}", tree.pid(), record.port)
        });
        entry
            .logs
            .publish_state(json!({"event": "started", "pid": tree.pid()}));
        if let Some(stdout) = child.stdout.take() {
            spawn_reader(stdout, entry.logs.clone(), &record.slug);
        }
        if let Some(stderr) = child.stderr.take() {
            spawn_reader(stderr, entry.logs.clone(), &record.slug);
        }
        entry.running = Some(Running {
            tree: tree.clone(),
            generation,
            spawned_at: Instant::now(),
            reached: false,
            resource_cpu: None,
        });
        entry.next_restart = None;
        entry.snapshot.pid = Some(tree.pid());
        entry.snapshot.resources = None;
        entry.snapshot.started_at = Some(now_rfc3339());
        entry.snapshot.next_restart_at = None;
        entry.snapshot.health = if record.runtime == ServiceRuntime::Worker { ServiceHealth::Reachable } else { ServiceHealth::Starting };
        events.push(ServiceEvent {
            reason: "started",
            slug: Some(record.slug.clone()),
            service: Some(service_view(record, Some(&entry.snapshot))),
        });
        let supervisor = self.clone();
        let slug = record.slug.clone();
        let _ = std::thread::Builder::new()
            .name(format!("cutex-service-wait-{slug}"))
            .spawn(move || {
                let code = checked_operation!(ProcessWait, child.wait()).ok().and_then(|status| status.code());
                tree.mark_exited();
                // Children of an exited root die with it.
                tree.kill();
                supervisor.on_exit(&slug, generation, code);
            });
    }

    fn schedule_restart(&self, record: &ServiceRecord, entry: &mut Entry) {
        if !record.runtime.supervised() || record.stopped || record.stopped_idle_at.is_some() {
            entry.next_restart = None;
            entry.snapshot.next_restart_at = None;
            return;
        }
        if entry
            .max_restarts
            .is_some_and(|max| entry.snapshot.restarts >= max)
        {
            entry.crash_looped = true;
            entry.snapshot.health = ServiceHealth::CrashLooped;
            entry.next_restart = None;
            entry.snapshot.next_restart_at = None;
            entry
                .logs
                .note("restart budget exhausted; owner start/open is required");
            return;
        }
        let delay = entry.backoff;
        entry.backoff = (entry.backoff * 2).min(BACKOFF_MAX);
        entry.next_restart = Some(Instant::now() + delay);
        entry.snapshot.restarts += 1;
        entry.snapshot.next_restart_at = Some(
            (chrono::Utc::now() + chrono::Duration::from_std(delay).unwrap_or_default())
                .to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        );
        entry
            .logs
            .note(&format!("restarting in {} s", delay.as_secs()));
    }

    fn on_exit(&self, slug: &str, generation: u64, code: Option<i32>) {
        let mut events = Vec::new();
        {
            let mut guard = self.inner.lock().expect("services supervisor");
            let inner = &mut *guard;
            let Some(record) = inner.records.get(slug).cloned() else {
                return;
            };
            let Some(entry) = inner.entries.get_mut(slug) else {
                return;
            };
            let Some(running) = entry
                .running
                .as_ref()
                .filter(|running| running.generation == generation)
            else {
                return;
            };
            let uptime = running.spawned_at.elapsed();
            entry.running = None;
            entry.snapshot.pid = None;
            entry.snapshot.resources = None;
            entry.snapshot.last_exit_code = code;
            entry.snapshot.last_exit_at = Some(now_rfc3339());
            entry.logs.note(&format!(
                "exited with code {}",
                code.map_or_else(|| "unknown".to_string(), |code| code.to_string())
            ));
            entry
                .logs
                .publish_state(json!({"event": "exited", "exitCode": code}));
            if uptime >= BACKOFF_RESET_UPTIME {
                entry.backoff = BACKOFF_MIN;
            }
            self.schedule_restart(&record, entry);
            if !entry.crash_looped {
                entry.snapshot.health =
                    compute_health(record.runtime, entry.process_facts(&record), false);
            }
            inner.state_dirty = true;
            let entry = &inner.entries[slug];
            events.push(ServiceEvent {
                reason: "exited",
                slug: Some(slug.to_string()),
                service: Some(service_view(&record, Some(&entry.snapshot))),
            });
        }
        self.emit(events);
        self.kick();
    }

    /// Probe every service that can be up (bounded concurrency, outside the lock).
    pub fn probe_all(&self) {
        let targets: Vec<(String, u16, Option<String>, Option<String>)> = {
            let mut inner = self.inner.lock().expect("services supervisor");
            inner.last_health = Some(Instant::now());
            inner
                .records
                .values()
                .filter(|record| {
                    record.runtime.has_view() && (!record.runtime.supervised()
                        || inner
                            .entries
                            .get(&record.slug)
                            .is_some_and(|entry| entry.running.is_some()))
                })
                .map(|record| {
                    (
                        record.slug.clone(),
                        record.port,
                        record.path.clone(),
                        if record.runtime == ServiceRuntime::Static {
                            record.root.clone()
                        } else {
                            None
                        },
                    )
                })
                .collect()
        };
        let mut results: HashMap<String, bool> = HashMap::new();
        for chunk in targets.chunks(PROBE_CONCURRENCY) {
            std::thread::scope(|scope| {
                let handles: Vec<_> = chunk
                    .iter()
                    .map(|(slug, port, path, root)| {
                        scope.spawn(move || {
                            (
                                slug.clone(),
                                root.as_deref().map_or_else(
                                    || probe(*port, path.as_deref()),
                                    |p| std::path::Path::new(p).exists(),
                                ),
                            )
                        })
                    })
                    .collect();
                for handle in handles {
                    if let Ok((slug, ok)) = checked_operation!(ThreadWait, handle.join()) {
                        results.insert(slug, ok);
                    }
                }
            });
        }
        let mut events = Vec::new();
        {
            let mut guard = self.inner.lock().expect("services supervisor");
            let inner = &mut *guard;
            let now = now_rfc3339();
            let slugs: Vec<String> = inner.records.keys().cloned().collect();
            for slug in slugs {
                let record = inner.records[&slug].clone();
                let Some(entry) = inner.entries.get_mut(&slug) else {
                    continue;
                };
                let probe_ok = results.get(&slug).copied().unwrap_or(false);
                if results.contains_key(&slug) {
                    entry.snapshot.last_probe_at = Some(now.clone());
                }
                if probe_ok {
                    entry.snapshot.last_seen_at = Some(now.clone());
                    if let Some(running) = entry.running.as_mut() {
                        running.reached = true;
                    }
                    if entry
                        .last_seen_persisted
                        .is_none_or(|at| at.elapsed() >= LAST_SEEN_PERSIST_INTERVAL)
                    {
                        entry.last_seen_persisted = Some(Instant::now());
                        inner.state_dirty = true;
                    }
                }
                let entry = inner.entries.get_mut(&slug).unwrap();
                entry.last_probe_ok = probe_ok;
                let health = if entry.crash_looped {
                    ServiceHealth::CrashLooped
                } else {
                    compute_health(record.runtime, entry.process_facts(&record), probe_ok)
                };
                if health != entry.snapshot.health {
                    entry.snapshot.health = health;
                    inner.state_dirty = true;
                    let entry = &inner.entries[&slug];
                    events.push(ServiceEvent {
                        reason: "health",
                        slug: Some(slug.clone()),
                        service: Some(service_view(&record, Some(&entry.snapshot))),
                    });
                }
            }
        }
        self.emit(events);
    }

    fn flush_proxy_use(&self, force: bool) {
        let pending = {
            let inner = self.inner.lock().expect("services supervisor");
            inner.records.values().filter_map(|record| {
                super::traffic::take_persisted_timestamp_for(record, force).map(|at| (record.clone(), at))
            }).collect::<Vec<_>>()
        };
        if pending.is_empty() {
            return;
        }
        if let Err(error) = super::usage::record_proxies(&self.store, &pending) {
            for (record, _) in pending {
                super::traffic::retry_persist(&record);
            }
            eprintln!("services: could not save proxy activity: {error}");
            return;
        }
        let mut inner = self.inner.lock().expect("services supervisor");
        for (record, at) in pending {
            if inner.records.get(&record.slug).is_none_or(|current| current.created_at != record.created_at) {
                continue;
            }
            if let Some(entry) = inner.entries.get_mut(&record.slug) {
                if super::usage::latest(entry.snapshot.last_traffic_at.as_deref(), Some(&at)) == Some(&at) {
                    entry.snapshot.last_traffic_at = Some(at);
                    inner.state_dirty = true;
                }
            }
        }
    }

    pub(crate) fn read_activity(&self) -> super::usage::Snapshot {
        let pending = self.wake_uses.lock().expect("service wake activity").clone();
        let mut activity = self.activity_cache.read(&self.store);
        for (key, (_, at, kind)) in pending.iter() {
            let newest = activity.activity.get(key).and_then(|value| super::lifecycle::parse_time(&value.at));
            if newest.is_none_or(|newest| *at > newest) {
                Arc::make_mut(&mut activity.activity).insert(key.clone(), super::usage::Usage {
                    at: at.to_rfc3339(),
                    kind: (*kind).into(),
                });
            }
        }
        activity
    }

    fn record_wake_use(&self, record: &ServiceRecord, at: chrono::DateTime<chrono::Utc>, kind: &'static str) {
        if let Err(error) = super::usage::record(&self.store, record, at, kind) {
            eprintln!("services: could not save wake activity for {}: {error}", record.slug);
            self.defer_wake_use(record.clone(), at, kind);
        }
    }

    fn defer_wake_use(&self, record: ServiceRecord, at: chrono::DateTime<chrono::Utc>, kind: &'static str) {
        let mut pending = self.wake_uses.lock().expect("service wake activity");
        let key = (record.slug.clone(), record.created_at.clone());
        if pending.get(&key).is_none_or(|(_, existing, _)| *existing < at) {
            pending.insert(key, (record, at, kind));
        }
    }

    fn flush_wake_uses(&self) {
        let pending = self.wake_uses.lock().expect("service wake activity").clone();
        for (key, (record, at, kind)) in pending {
            if super::usage::record(&self.store, &record, at, kind).is_ok() {
                let mut current = self.wake_uses.lock().expect("service wake activity");
                if current.get(&key).is_some_and(|(_, queued_at, _)| *queued_at == at) {
                    current.remove(&key);
                }
            }
        }
    }

    fn persist_locked(&self, inner: &mut Inner, events: &mut Vec<ServiceEvent>) {
        let now = chrono::Utc::now();
        for (slug, entry) in &mut inner.entries {
            if let Some(record) = inner.records.get(slug) {
                let traffic = super::traffic::snapshot_for(record);
                let leases = self.lifecycle.facts(slug, now).0;
                inner.state_dirty |= (entry.snapshot.leases == 0) != (leases == 0)
                    || (entry.snapshot.active_connections == 0) != (traffic.active_connections == 0);
                entry.snapshot.leases = leases;
                entry.snapshot.active_connections = traffic.active_connections;
                // Match the persisted lastTrafficAt cadence, rather than writing
                // state on every packet. Live connections and leases still clear
                // the estimate immediately; Management views use live facts.
                let usage = super::usage::last(&inner.activity, record).map(|value| value.at.as_str());
                let proxy = entry.snapshot.last_traffic_at.as_deref();
                let current = !inner.activity_unreadable;
                let at = current.then(|| self.lifecycle.idle_stop_at(record, super::usage::latest(usage, proxy), traffic.active_connections, now)).flatten().map(|at| at.to_rfc3339());
                let reason = super::lifecycle::idle_blocked_reason(record, &inner.settings, current);
                let block_changed = entry.snapshot.idle_blocked_reason.as_deref() != reason;
                if block_changed {
                    entry.snapshot.idle_blocked_reason = reason.map(str::to_owned);
                    inner.state_dirty = true;
                }
                if entry.snapshot.idle_stop_at != at {
                    entry.snapshot.idle_stop_at = at;
                    inner.state_dirty = true;
                }
                if block_changed {
                    events.push(ServiceEvent {
                        reason: "updated",
                        slug: Some(slug.clone()),
                        service: Some(service_view(record, Some(&entry.snapshot))),
                    });
                }
            }
        }
    }

    fn flush_state(&self) {
        // Elect a single flush without holding the state mutex during I/O.
        let Some(_writer) = idle_supervisor::IdleReservation::try_acquire(&self.state_writer_active) else {
            return;
        };
        let state: BTreeMap<String, RuntimeSnapshot> = {
            let mut inner = self.inner.lock().expect("services supervisor");
            if !std::mem::take(&mut inner.state_dirty) {
                return;
            }
            inner.entries.iter().map(|(slug, entry)| (slug.clone(), entry.snapshot.clone())).collect()
        };
        if let Err(error) = self.store.save_state(&state) {
            self.inner.lock().expect("services supervisor").state_dirty = true;
            eprintln!("services: could not save state: {error:#}");
        }
    }

    /// A tile can reuse the supervisor's committed registration after the
    /// registry stamp is checked. Missing or changed records go to the store
    /// so tombstones and writes from the other process are visible immediately.
    pub(crate) fn tile_record(&self, slug: &str) -> Option<(ServiceRecord, Option<RuntimeSnapshot>)> {
        let stamp = crate::platform::file_stamp::FileStamp::of(&self.store.registry_path())?;
        let inner = self.inner.lock().expect("services supervisor");
        if inner.registry_stamp.as_ref() != Some(&stamp) {
            return None;
        }
        let record = inner.records.get(slug)?.clone();
        let snapshot = inner.entries.get(slug).map(|entry| entry.snapshot.clone());
        Some((record, snapshot))
    }

    pub(crate) fn snapshot(&self, slug: &str) -> Option<RuntimeSnapshot> {
        let inner = self.inner.lock().expect("services supervisor");
        inner.entries.get(slug).map(|entry| entry.snapshot.clone())
    }

    /// Current runtime facts (fresher than `state.json`).
    pub fn snapshots(&self) -> BTreeMap<String, RuntimeSnapshot> {
        let inner = self.inner.lock().expect("services supervisor");
        inner
            .entries
            .iter()
            .map(|(slug, entry)| (slug.clone(), entry.snapshot.clone()))
            .collect()
    }

    /// Pull a registry change made through this process in right away.
    pub fn sync(self: &Arc<Self>) {
        let activity = self.read_activity();
        let mut events = Vec::new();
        {
            let mut inner = self.inner.lock().expect("services supervisor");
            inner.activity = activity.activity;
            inner.activity_unreadable = !activity.current;
            self.reload_locked(&mut inner, &mut events, false);
            self.reconcile_locked(&mut inner, &mut events);
            self.persist_locked(&mut inner, &mut events);
        }
        self.emit(events);
        self.run_pending_restarts();
        self.kick();
    }

    pub fn view(&self, slug: &str) -> ServicesResult<Value> {
        let activity = self.read_activity();
        let inner = self.inner.lock().expect("services supervisor");
        let record = inner
            .records
            .get(slug)
            .ok_or_else(|| ServicesError::not_found(slug))?;
        let mut view = service_view(record, inner.entries.get(slug).map(|entry| &entry.snapshot));
        let traffic = super::traffic::snapshot_for(record);
        super::usage::augment(&mut view, record, super::usage::last(&activity.activity, record), traffic.last_traffic_at.as_deref());
        self.lifecycle.augment_view(
            record,
            &inner.settings,
            traffic.last_traffic_at.as_deref(),
            traffic.active_connections,
            activity.current,
            &mut view,
        );
        Ok(view)
    }

    #[cfg(test)]
    fn reclaim(&self) {
        self.reclaim_with_activity(&self.read_activity());
    }

    fn reclaim_with_activity(&self, snapshot: &super::usage::Snapshot) {
        let now = chrono::Utc::now();
        let (watch, previous_inputs, previous_activity, next) = {
            let inner = self.inner.lock().expect("services supervisor");
            (inner.reclaim_watch, inner.reclaim_inputs.clone(), Arc::clone(&inner.activity), inner.next_reclaim)
        };
        let inputs = self.reclaim_inputs(watch, snapshot.current);
        if previous_inputs.as_ref() == Some(&inputs) && previous_activity == snapshot.activity
            && next.is_none_or(|deadline| now < deadline)
        {
            return;
        }

        let registry = match self.store.load() {
            Ok(registry) => registry,
            Err(error) => {
                eprintln!("services: reclamation failed: {error}");
                return;
            }
        };
        let watch = ReclaimWatch::for_registry(&registry);
        let inputs = self.reclaim_inputs(watch, snapshot.current);
        let archived_owners = watch.session_archive
            .then(|| owners_archived(registry.services.values())).unwrap_or_default();
        let archived_projects = watch.project_archive
            .then(|| projects_archived(registry.services.values())).unwrap_or_default();

        // A changed snapshot must be picked up on the next pass. No supervisor
        // mutex spans archive reads or the durable registry transaction.
        let archive_versions = self.reclaim_inputs(watch, snapshot.current);
        if archive_versions.roster != inputs.roster || archive_versions.session_revision != inputs.session_revision {
            return;
        }
        let reason = |record: &ServiceRecord, settings: &ServicesSettings| {
            let archived = if record.owner_scope.is_session() {
                record.owner_cutex_session_id.as_deref().is_some_and(|owner| archived_owners.contains(owner))
            } else {
                record.project_id.as_deref().is_some_and(|project| archived_projects.contains(project))
            };
            if snapshot.current {
                let traffic = super::traffic::snapshot_for(record);
                let use_at = super::usage::last(&snapshot.activity, record).map(|value| value.at.as_str());
                self.lifecycle.reason(
                    record, settings,
                    super::usage::latest(traffic.last_traffic_at.as_deref(), use_at),
                    traffic.active_connections, archived, now,
                )
            } else {
                super::lifecycle::archive_reclaim_reason(record, settings, archived)
            }
        };
        let cutoff = now - chrono::Duration::days(registry.settings.tombstone_days.into());
        let keep_tombstone = |tomb: &super::store::ServiceTombstone| {
            super::lifecycle::parse_time(&tomb.reclaimed_at).is_some_and(|at| at > cutoff)
        };
        let may_change = registry.services.values().any(|record| reason(record, &registry.settings).is_some())
            || registry.tombstones.values().any(|tomb| !keep_tombstone(tomb));
        let result = if may_change {
            self.store.mutate(|current| {
                if current.revision != registry.revision {
                    return Ok(None);
                }
                let victims: Vec<_> = current.services.values().filter_map(|record| {
                    reason(record, &current.settings).map(|reason| (record.clone(), reason))
                }).collect();
                for (record, reason) in &victims {
                    current.services.remove(&record.slug);
                    current.tombstones.insert(
                        record.slug.clone(),
                        super::lifecycle::tombstone(record, reason, now),
                    );
                }
                current.tombstones.retain(|_, tomb| keep_tombstone(tomb));
                let next = self.next_reclaim_at(current, snapshot, now);
                Ok(Some((victims, next)))
            })
        } else {
            Ok(Some((Vec::new(), self.next_reclaim_at(&registry, snapshot, now))))
        };
        let (victims, next) = match result {
            Ok(Some(outcome)) => outcome,
            Ok(None) => return,
            Err(error) => {
                eprintln!("services: reclamation failed: {error}");
                return;
            }
        };
        let mut events = Vec::new();
        let mut stopped = Vec::new();
        {
            let mut inner = self.inner.lock().expect("services supervisor");
            inner.activity = Arc::clone(&snapshot.activity);
            inner.activity_unreadable = !snapshot.current;
            inner.next_reclaim = next;
            inner.reclaim_watch = watch;
            inner.reclaim_inputs = Some(inputs);
            for (record, _) in &victims {
                let replaced = inner.records.get(&record.slug).is_some_and(|current| current.created_at != record.created_at);
                if !replaced {
                    self.lifecycle.forget(&record.slug);
                    inner.records.remove(&record.slug);
                    if let Some(running) = inner.entries.remove(&record.slug).and_then(|entry| entry.running) {
                        stopped.push(running);
                    }
                    super::traffic::forget(&record.slug);
                    inner.state_dirty = true;
                    events.push(ServiceEvent {
                        reason: "reclaimed",
                        slug: Some(record.slug.clone()),
                        service: None,
                    });
                }
            }
        }
        for running in stopped {
            running.tree.kill();
        }
        for (record, _) in victims {
            super::usage::retire(&self.store, &record);
        }
        self.emit(events);
    }

    fn reclaim_inputs(&self, watch: ReclaimWatch, activity_current: bool) -> ReclaimInputs {
        use crate::platform::file_stamp::FileStamp;
        // SQLite commits cannot be inferred from WAL file timestamps (notably
        // on Windows with open handles). Use its shared incremental revision.
        let session_revision = watch.session_archive.then(|| {
            crate::session::store::with_cutex_session_store(|store| store.store_revision.get()).ok()
        }).flatten();
        let roster = watch.project_archive.then(|| crate::config::paths::runtime_dir().ok())
            .flatten().and_then(|root| crate::agent_management::roster_stamp(&root.join("agent-management/v1")));
        let uses_activity = watch.ephemeral_activity && activity_current;
        ReclaimInputs {
            activity_current,
            roster,
            registry: FileStamp::of(&self.store.registry_path()),
            scopes: Vec::new(),
            session_revision,
            leases: if uses_activity { self.lifecycle.revision() } else { 0 },
            traffic: if uses_activity { super::traffic::revision() } else { 0 },
        }
    }

    fn next_reclaim_at(
        &self,
        registry: &Registry,
        snapshot: &super::usage::Snapshot,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Option<chrono::DateTime<chrono::Utc>> {
        let mut deadlines = Vec::new();
        for record in registry.services.values().filter(|record| {
            snapshot.current && record.lifetime == super::store::ServiceLifetime::Ephemeral && !record.archived
        }) {
            deadlines.extend(super::lifecycle::expires_at(record, &registry.settings));
            let traffic = super::traffic::snapshot_for(record);
            deadlines.extend(self.lifecycle.idle_at(
                record,
                &registry.settings,
                super::usage::latest(traffic.last_traffic_at.as_deref(), super::usage::last(&snapshot.activity, record).map(|value| value.at.as_str())),
                traffic.active_connections,
                now,
            ));
            deadlines.extend(self.lifecycle.next_lease_expiry(&record.slug));
        }
        deadlines.extend(registry.tombstones.values().filter_map(|tomb| {
            super::lifecycle::parse_time(&tomb.reclaimed_at)
                .map(|at| at + chrono::Duration::days(registry.settings.tombstone_days.into()))
        }));
        deadlines.into_iter().min()
    }

    fn require_supervised(&self, slug: &str) -> ServicesResult<ServiceRecord> {
        let record = self.store.get(slug)?;
        if record.archived {
            return Err(ServicesError::new(
                409,
                "service_archived",
                format!("service `{slug}` is archived; restore it before starting it"),
            ));
        }
        if !record.runtime.supervised() {
            return Err(ServicesError::new(
                409,
                "not_supervised",
                format!(
                    "`{slug}` is a {} service; cutex does not run a process for it (delete it to remove it)",
                    record.runtime.label()
                ),
            ));
        }
        Ok(record)
    }

    /// `POST /v2/services/{slug}/start`.
    pub fn start_service(self: &Arc<Self>, slug: &str) -> ServicesResult<Value> {
        self.start_service_with_reason(slug, None)
    }

    pub fn start_service_with_reason(self: &Arc<Self>, slug: &str, reason: Option<&str>) -> ServicesResult<Value> {
        self.start_service_inner(slug, Some((super::change_notice::Action::Start, reason)), false)
    }

    fn start_service_inner(self: &Arc<Self>, slug: &str,
        notice: Option<(super::change_notice::Action, Option<&str>)>, preserve_owner_stop: bool) -> ServicesResult<Value> {
        super::change_notice::validate_reason(notice.and_then(|(_, reason)| reason))?;
        let record = self.require_supervised(slug)?;
        if record.stopped_idle_at.is_some() && !record.stopped {
            self.store.mutate(|registry| {
                let current = registry.services.get_mut(slug).ok_or_else(|| ServicesError::not_found(slug))?;
                if current.stopped || current.archived { return Err(ServicesError::new(409, "service_changed", "Service was stopped while waking.")); }
                current.idle_wake_failed_at = None;
                Ok(())
            })?;
            if let Some(entry) = self.inner.lock().expect("services supervisor").entries.get_mut(slug) { entry.idle_wake_failed = false; }
            let wake_notice = notice.map(|(action, reason)| {
                let wake = if action == super::change_notice::Action::Restart { action } else { super::change_notice::Action::Wake };
                (wake, reason)
            });
            self.ready_for_proxy_with_notice(slug, wake_notice)?;
            return self.view(slug);
        }
        let updated = self.store.set_stopped_with_notice(slug, false, notice, preserve_owner_stop)?;
        if let Some((action, _)) = notice {
            let kind = if action == super::change_notice::Action::Restart { "restart" } else { "start" };
            super::usage::record(&self.store, &updated, chrono::Utc::now(), kind)?;
        }
        let activity = self.read_activity();
        {
            let mut inner = self.inner.lock().expect("services supervisor");
            let mut events = Vec::new();
            inner.activity = activity.activity;
            inner.activity_unreadable = !activity.current;
            self.reload_locked(&mut inner, &mut events, false);
            if let Some(entry) = inner.entries.get_mut(slug) {
                entry.idle_waking = false;
                entry.idle_wake_failed = false;
                entry.next_restart = None;
                entry.backoff = BACKOFF_MIN;
                entry.crash_looped = false;
                entry.snapshot.restarts = 0;
                entry.snapshot.health = ServiceHealth::Stopped;
            }
            self.reconcile_locked(&mut inner, &mut events);
            self.persist_locked(&mut inner, &mut events);
            drop(inner);
            self.emit(events);
        }
        self.view(slug)
    }

    /// `POST /v2/services/{slug}/stop`.
    pub fn stop_service(self: &Arc<Self>, slug: &str) -> ServicesResult<Value> {
        self.stop_service_with_reason(slug, None)
    }

    pub fn stop_service_with_reason(self: &Arc<Self>, slug: &str, reason: Option<&str>) -> ServicesResult<Value> {
        self.require_supervised(slug)?;
        self.store.set_stopped_with_notice(slug, true, Some((super::change_notice::Action::Stop, reason)), false)?;
        {
            let mut inner = self.inner.lock().expect("services supervisor");
            let mut events = Vec::new();
            self.reload_locked(&mut inner, &mut events, false);
            if let Some(entry) = inner.entries.get_mut(slug) {
                entry.next_restart = None;
            }
            self.reconcile_locked(&mut inner, &mut events);
            self.persist_locked(&mut inner, &mut events);
            drop(inner);
            self.emit(events);
        }
        self.view(slug)
    }

    /// `POST /v2/services/{slug}/restart`: kill (if running) and start again.
    pub fn restart_service(self: &Arc<Self>, slug: &str) -> ServicesResult<Value> {
        self.restart_service_with_reason(slug, None)
    }

    pub fn restart_service_with_reason(self: &Arc<Self>, slug: &str, reason: Option<&str>) -> ServicesResult<Value> {
        super::change_notice::validate_reason(reason)?;
        self.restart_service_inner(slug, Some((super::change_notice::Action::Restart, reason)))
    }

    fn restart_service_inner(self: &Arc<Self>, slug: &str,
        notice: Option<(super::change_notice::Action, Option<&str>)>) -> ServicesResult<Value> {
        let record = self.require_supervised(slug)?;
        if notice.is_none() && record.stopped {
            return Err(ServicesError::new(409, "service_stopped", "Service was stopped by the owner."));
        }
        if record.stopped_idle_at.is_some() && !record.stopped { return self.start_service_inner(slug, notice, notice.is_none()); }
        let killed = {
            let mut inner = self.inner.lock().expect("services supervisor");
            inner.entries.get_mut(slug).is_some_and(|entry| {
                entry.running.take().is_some_and(|running| {
                    entry.logs.note("restart requested");
                    running.tree.kill();
                    entry.snapshot.pid = None;
                    true
                })
            })
        };
        if killed && record.runtime != ServiceRuntime::Worker {
            // Let the old tree release the port before the new one binds it.
            let deadline = Instant::now() + Duration::from_secs(5);
            while Instant::now() < deadline && probe(record.port, None) {
                std::thread::sleep(Duration::from_millis(100));
            }
        }
        self.start_service_inner(slug, notice, notice.is_none())
    }

    /// `POST /v2/services/{slug}/open`: start a stopped (or not yet running)
    /// managed service, clearing its `stopped` flag, wait up to 15 s for it to
    /// answer, and return its URLs. External services are returned as is.
    /// The login-link path of a running managed service with a `loginLinkCommand`
    /// (`process::login_link_path`); `None` when it is not running.
    pub fn login_link(
        &self,
        record: &crate::services::store::ServiceRecord,
    ) -> Option<Result<String, super::process::LoginLinkError>> {
        let running = {
            let inner = self.inner.lock().expect("services supervisor");
            inner
                .entries
                .get(&record.slug)
                .is_some_and(|entry| entry.running.is_some())
        };
        running
            .then(|| super::process::login_link_path(record, &self.default_cwd, LOGIN_LINK_TIMEOUT))
    }

    pub fn open_service(self: &Arc<Self>, slug: &str) -> ServicesResult<Value> {
        self.open_service_with_reason(slug, None)
    }

    pub fn open_service_with_reason(self: &Arc<Self>, slug: &str, reason: Option<&str>) -> ServicesResult<Value> {
        super::change_notice::validate_reason(reason)?;
        self.open_service_inner(slug, true, reason)
    }

    pub fn open_for_view_ticket(self: &Arc<Self>, slug: &str) -> ServicesResult<Value> {
        self.open_service_inner(slug, false, None)
    }

    fn open_service_inner(self: &Arc<Self>, slug: &str, notify_owner: bool, reason: Option<&str>) -> ServicesResult<Value> {
        let record = self.store.get(slug)?;
        record.require_view()?;
        if super::idle::eligible(&record) && record.stopped {
            return Err(ServicesError::new(503, "service_manually_stopped", "Stopped by the owner; use Start in the service menu."));
        }
        if record.archived {
            return Err(ServicesError::new(
                409,
                "service_archived",
                format!("service `{slug}` is archived; restore it before opening it"),
            ));
        }
        if record.runtime == ServiceRuntime::Managed {
            let running = {
                let inner = self.inner.lock().expect("services supervisor");
                inner
                    .entries
                    .get(slug)
                    .is_some_and(|entry| entry.running.is_some())
            };
            if record.stopped_idle_at.is_some() && !record.stopped {
                self.ready_for_proxy_with_notice(slug, notify_owner.then_some((super::change_notice::Action::Wake, reason)))?;
            } else {
                if record.stopped || !running {
                    self.start_service_inner(slug, notify_owner.then_some((super::change_notice::Action::Start, reason)), false)?;
                }
                let deadline = Instant::now() + OPEN_READY_TIMEOUT;
                let ready = loop {
                    if super::health::probe_until(record.port, record.path.as_deref(), deadline) {
                        self.probe_all();
                        break true;
                    }
                    if Instant::now() >= deadline {
                        break false;
                    }
                    let alive = {
                        let inner = self.inner.lock().expect("services supervisor");
                        inner
                            .entries
                            .get(slug)
                            .is_some_and(|entry| entry.running.is_some())
                    };
                    if !alive {
                        break false;
                    }
                    std::thread::sleep(Duration::from_millis(250));
                };
                if !ready {
                    // A ticket would immediately redirect to a backend which
                    // still cannot answer (and turn startup into a 502).
                    // Leave the process alone; a later open can find it ready.
                    return Err(ServicesError::new(503, "service_start_timeout",
                        "Service is not ready after waiting for startup. Try opening it again; it may still be starting."));
                }
            }
        }
        let view = self.view(slug)?;
        Ok(json!({
            "slug": slug,
            "url": view["url"],
            "localUrl": view["localUrl"],
            "health": view["health"],
            "service": view,
        }))
    }

    fn ring(&self, slug: &str) -> ServicesResult<Arc<LogRing>> {
        let inner = self.inner.lock().expect("services supervisor");
        inner
            .entries
            .get(slug)
            .map(|entry| entry.logs.clone())
            .ok_or_else(|| ServicesError::not_found(slug))
    }

    /// `GET /v2/services/{slug}/logs?tail=`: memory ring, else the log file.
    pub fn logs(&self, slug: &str, tail: usize) -> ServicesResult<Value> {
        let ring = self.ring(slug)?;
        let (mut text, offset) = ring.tail(tail);
        let mut source = "memory";
        if offset == 0 {
            text = read_log_file_tail(&self.store, slug, tail);
            source = "file";
        }
        Ok(json!({"slug": slug, "text": text, "offset": offset, "source": source}))
    }

    /// `GET /v2/services/{slug}/logs/stream?tail=` (SSE):
    /// `ready {slug, offset}`, `log {text, replay?}` (id = end offset),
    /// `state {event: started|exited|stopped, pid?, exitCode?}`.
    pub fn stream_logs(
        &self,
        stream: &mut TcpStream,
        slug: &str,
        tail: usize,
    ) -> anyhow::Result<()> {
        let ring = match self.ring(slug) {
            Ok(ring) => ring,
            Err(error) => return write_error(stream, &error),
        };
        let (receiver, replay, offset) = ring.subscribe(tail);
        let replay = if offset == 0 {
            read_log_file_tail(&self.store, slug, tail)
        } else {
            replay
        };
        stream.set_write_timeout(Some(Duration::from_secs(10))).ok();
        let _ = (|| -> anyhow::Result<()> {
            stream.write_all(
                b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nConnection: keep-alive\r\n\r\n",
            )?;
            write_sse(
                stream,
                "ready",
                None,
                &json!({"slug": slug, "offset": offset}),
            )?;
            if !replay.is_empty() {
                write_sse(
                    stream,
                    "log",
                    Some(offset),
                    &json!({"text": replay, "replay": true}),
                )?;
            }
            let mut last_write = Instant::now();
            let mut watch = crate::management::listeners::RevocationWatch::for_stream(stream)?;
            loop {
                if watch.disconnected()? { return Ok(()); }
                match checked_operation!(ThreadWait, receiver.recv_timeout(crate::management::listeners::STREAM_TICK)) {
                    Ok(LogEvent::Output(end, text)) => {
                        write_sse(stream, "log", Some(end), &json!({"text": text.as_str()}))?;
                        last_write = Instant::now();
                    }
                    Ok(LogEvent::State(value)) => {
                        write_sse(stream, "state", None, &value)?;
                        last_write = Instant::now();
                    },
                    Err(mpsc::RecvTimeoutError::Timeout) => {
                        if last_write.elapsed() >= SSE_KEEPALIVE {
                            stream.write_all(b": keepalive\n\n")?;
                            stream.flush()?;
                            last_write = Instant::now();
                        }
                    }
                    Err(mpsc::RecvTimeoutError::Disconnected) => return Ok(()),
                }
            }
        })();
        let _ = stream.shutdown(std::net::Shutdown::Both);
        Ok(())
    }
}

fn write_sse(
    stream: &mut TcpStream,
    event: &str,
    id: Option<u64>,
    data: &Value,
) -> anyhow::Result<()> {
    if let Some(id) = id {
        write!(stream, "id: {id}\n")?;
    }
    write!(
        stream,
        "event: {event}\ndata: {}\n\n",
        serde_json::to_string(data)?
    )?;
    stream.flush()?;
    Ok(())
}

pub(crate) fn write_error(stream: &mut TcpStream, error: &ServicesError) -> anyhow::Result<()> {
    let reason = match error.status {
        400 => "Bad Request",
        403 => "Forbidden",
        404 => "Not Found",
        409 => "Conflict",
        _ => "Service Unavailable",
    };
    crate::http::server::write_json_response(
        stream,
        error.status,
        reason,
        &json!({"error": {"code": error.code, "message": error.message, "retryable": error.status == 503}}),
    )
}

fn read_log_file_tail(store: &ServiceStore, slug: &str, lines: usize) -> String {
    let path = store.log_path(slug);
    let Ok(mut file) = File::open(&path) else {
        return String::new();
    };
    let len = file.metadata().map(|meta| meta.len()).unwrap_or(0);
    let start = len.saturating_sub(LOG_RING_BYTES as u64);
    use std::io::Seek;
    if file.seek(std::io::SeekFrom::Start(start)).is_err() {
        return String::new();
    }
    let mut bytes = Vec::new();
    let _ = file.read_to_end(&mut bytes);
    tail_lines(&String::from_utf8_lossy(&bytes), lines)
}

fn spawn_reader(mut reader: impl Read + Send + 'static, ring: Arc<LogRing>, slug: &str) {
    let _ = std::thread::Builder::new()
        .name(format!("cutex-service-log-{slug}"))
        .spawn(move || {
            let mut buffer = vec![0_u8; 8 * 1024];
            loop {
                match reader.read(&mut buffer) {
                    Ok(0) => break,
                    Ok(count) => ring.push(&buffer[..count]),
                    Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(_) => break,
                }
            }
        });
}

/// The owners (of `records`) whose Agent is gone or archived. Reads the shared
/// session-store snapshot only when some record has an owner; an unreadable
/// store counts as "not archived" (nothing is reclaimed for it this tick).
fn owners_archived<'a>(
    records: impl Iterator<Item = &'a ServiceRecord>,
) -> std::collections::BTreeSet<String> {
    // Project services are not reclaimed with their registrant.
    let owners: std::collections::BTreeSet<&str> = records
        .filter(|record| record.owner_scope.is_session())
        .filter_map(|record| record.owner_cutex_session_id.as_deref())
        .collect();
    if owners.is_empty() {
        return Default::default();
    }
    crate::session::store::with_cutex_session_store(|store| {
        owners
            .iter()
            .filter(|owner| store.sessions.get(**owner).is_none_or(|r| r.is_retired()))
            .map(|owner| owner.to_string())
            .collect()
    })
    .unwrap_or_default()
}

/// Project services follow project archive/removal, never registrant archive.
/// Missing legacy project-state records and unreadable snapshots fail closed:
/// neither is positive evidence that the project was archived.
fn projects_archived<'a>(
    records: impl Iterator<Item = &'a ServiceRecord>,
) -> std::collections::BTreeSet<String> {
    let projects: std::collections::BTreeSet<&str> = records
        .filter(|record| !record.owner_scope.is_session())
        .filter_map(|record| record.project_id.as_deref())
        .collect();
    if projects.is_empty() {
        return Default::default();
    }
    crate::memory::load_agent_management_directory()
        .map(|snapshot| {
            snapshot.project_states.values()
                .filter(|state| projects.contains(state.project_id.as_str()))
                .filter(|state| state.lifecycle != crate::agent_management::ProjectLifecycle::Active)
                .map(|state| state.project_id.as_str().to_owned())
                .collect()
        })
        .unwrap_or_default()
}

/// Unix: kill surviving process groups only when the recorded process matches.
/// Windows job objects already took them down when the old daemon exited.
fn reap_previous_processes(store: &ServiceStore) {
    #[cfg(unix)]
    for snapshot in store.load_state().values() {
        let (Some(pid), Some(started_at)) = (snapshot.pid, snapshot.started_at.as_deref()) else {
            continue;
        };
        let Ok(recorded) = chrono::DateTime::parse_from_rfc3339(started_at) else {
            continue;
        };
        let Ok(actual) = crate::platform::process::process_started_at(pid) else {
            continue;
        };
        if (actual - recorded.with_timezone(&chrono::Utc))
            .num_seconds()
            .abs()
            <= 5
        {
            unsafe {
                libc::kill(-(pid as i32), libc::SIGKILL);
            }
        }
    }
    #[cfg(not(unix))]
    let _ = store;
}

static GLOBAL: OnceLock<Arc<Supervisor>> = OnceLock::new();

/// The daemon's supervisor, once [`start_global`] ran.
pub fn global() -> Option<Arc<Supervisor>> {
    GLOBAL.get().cloned()
}

/// Start the daemon's supervisor on the default store (idempotent).
pub fn start_global(sink: EventSink) -> anyhow::Result<Arc<Supervisor>> {
    if let Some(existing) = GLOBAL.get() {
        return Ok(existing.clone());
    }
    let store = ServiceStore::open_default()?;
    std::fs::create_dir_all(store.dir())?;
    #[cfg(windows)]
    if let Err(error) = crate::platform::private_fs::secure_directory(store.dir()) {
        eprintln!(
            "services: could not secure {}: {error:?}",
            store.dir().display()
        );
    }
    let supervisor = Supervisor::new(store, sink);
    if GLOBAL.set(supervisor.clone()).is_err() {
        return Ok(GLOBAL.get().expect("set").clone());
    }
    supervisor.start()?;
    Ok(supervisor)
}

#[cfg(test)]
#[path = "worker_tests.rs"]
mod worker_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::store::Caller;
    use crate::services::store::RegisterRequest;
    use crate::services::store::ServiceCommand;
    use std::net::TcpListener;

    #[test]
    #[ignore = "EVA-scale services fixture; scripts/perf/waste-runtime.ps1"]
    fn waste_scale_b8_idle_services() {
        use crate::test_support::waste_runtime_scale as scale;
        let root = scale::Root::new("b8");
        let store =
            ServiceStore::new(root.path().to_path_buf(), "scale-host").with_port_probe(|_| false);
        for i in 0..40 {
            store
                .register(
                    RegisterRequest {
                        slug: format!("scale-{i}"),
                        port: Some(40000 + i),
                        lifetime: Some("ephemeral".into()),
                        ..Default::default()
                    },
                    &Caller::Owner,
                )
                .unwrap();
        }
        let (supervisor, _) = recording_supervisor(store.clone());
        supervisor.inner.lock().unwrap().last_health = Some(Instant::now());
        supervisor.tick();
        super::super::store::REGISTRY_READS.with(|n| n.set(0));
        let mut samples = Vec::new();
        for _ in 0..100 {
            let start = Instant::now();
            supervisor.tick();
            samples.push(start.elapsed());
        }
        let reads = super::super::store::REGISTRY_READS.with(|n| n.get());
        scale::emit(
            "B8",
            serde_json::json!({"services":40,"registry_bytes":std::fs::metadata(store.registry_path()).unwrap().len()}),
            &samples,
            serde_json::json!({"registry_full_reads":reads}),
        );
        if !scale::before() {
            assert_eq!(
                reads, 0,
                "no full registry read between lifecycle deadlines or source changes"
            );
        }
    }

    #[test]
    fn tile_record_reuses_current_registration_and_falls_back_on_a_write() {
        let store = temp_store().with_port_probe(|_| true);
        store.register(
            RegisterRequest {
                slug: "perf-tile".into(),
                port: Some(48257),
                ..Default::default()
            },
            &Caller::Owner,
        ).unwrap();
        let (supervisor, _) = recording_supervisor(store.clone());
        let reload = || {
            let mut inner = supervisor.inner.lock().unwrap();
            supervisor.reload_locked(&mut inner, &mut Vec::new(), false);
        };
        reload();
        super::super::store::REGISTRY_READS.with(|reads| reads.set(0));

        let (record, state) = supervisor.tile_record("perf-tile").unwrap();
        assert_eq!(record.slug, "perf-tile");
        assert!(state.is_some());
        assert!(supervisor.snapshot("perf-tile").is_some());
        assert!(supervisor.tile_record("unknown").is_none());
        super::super::store::REGISTRY_READS.with(|reads| assert_eq!(reads.get(), 0));

        store.mutate(|registry| {
            registry.services.get_mut("perf-tile").unwrap().archived = true;
            Ok(())
        }).unwrap();
        assert!(supervisor.tile_record("perf-tile").is_none());
        assert!(store.get("perf-tile").unwrap().archived);
        reload();
        assert!(supervisor.tile_record("perf-tile").unwrap().0.archived);

        store.mutate(|registry| {
            registry.services.remove("perf-tile").unwrap();
            Ok(())
        }).unwrap();
        assert!(supervisor.tile_record("perf-tile").is_none());
        assert_eq!(store.get("perf-tile").unwrap_err().status, 404);
        reload();
        assert!(supervisor.snapshot("perf-tile").is_none());
        std::fs::remove_dir_all(store.dir()).unwrap();
    }

    fn temp_store() -> ServiceStore {
        let dir = std::env::temp_dir().join(format!(
            "cutex-services-sup-{}",
            uuid::Uuid::new_v4().simple()
        ));
        ServiceStore::new(dir, "testhost")
    }

    /// `Supervisor::new` captures `home_dir()` as the default process cwd. A
    /// parallel test's `TestHome` points `HOME` at a temp dir it deletes on
    /// drop, so a supervisor built inside that window spawned its services in
    /// a missing cwd (`failed to start: No such file or directory`). Build it
    /// under the same `HOME` lock.
    fn recording_supervisor(
        store: ServiceStore,
    ) -> (Arc<Supervisor>, Arc<Mutex<Vec<ServiceEvent>>>) {
        let _home_lock = crate::config::paths::test_home_env_lock();
        recording_supervisor_unlocked(store)
    }

    /// For tests that already hold the `HOME` lock through `TestHome`.
    fn recording_supervisor_unlocked(
        store: ServiceStore,
    ) -> (Arc<Supervisor>, Arc<Mutex<Vec<ServiceEvent>>>) {
        let events = Arc::new(Mutex::new(Vec::new()));
        let sink_events = events.clone();
        let supervisor = Supervisor::new(
            store,
            Box::new(move |event| sink_events.lock().unwrap().push(event)),
        );
        (supervisor, events)
    }

    /// Stop accepting on `listener` for good. A plain `drop` is not enough
    /// while parallel tests spawn processes: a child between fork and exec
    /// holds a copy of every fd (CLOEXEC closes it only at exec), so the
    /// socket kept listening and a probe right after `drop` still connected.
    /// `shutdown` acts on the socket itself, i.e. on every copy.
    fn stop_listening(listener: TcpListener) {
        #[cfg(unix)]
        {
            use std::os::fd::AsRawFd;
            // SAFETY: a valid, owned socket fd; dropped right below.
            unsafe { libc::shutdown(listener.as_raw_fd(), libc::SHUT_RDWR) };
        }
        // Windows: std sockets are not inheritable, so the drop closes it.
        drop(listener);
    }

    fn wait_until(timeout: Duration, mut condition: impl FnMut() -> bool) -> bool {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if condition() {
                return true;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        false
    }

    /// PERF-01: the per-second pass copies no session store, and with no
    /// owned service it does not read the store at all; owner archival still
    /// reclaims (archived and missing owners), live owners keep theirs.
    #[test]
    fn snapshot_coalesces_active_connection_counts_until_they_cross_zero() {
        let store = temp_store();
        let (record, _) = store.register(serde_json::from_value(json!({"slug":"state-coalesce"})).unwrap(),
            &super::super::store::Caller::Owner).unwrap();
        let supervisor = Supervisor::new(store.clone(), Box::new(|_| {}));
        supervisor.sync();
        assert_eq!(store.load_state()[&record.slug].active_connections, 0);
        let first = super::super::traffic::begin_for(&record);
        supervisor.sync();
        assert_eq!(store.load_state()[&record.slug].active_connections, 1);
        let second = super::super::traffic::begin_for(&record);
        supervisor.sync();
        assert_eq!(supervisor.snapshots()[&record.slug].active_connections, 2);
        assert_eq!(store.load_state()[&record.slug].active_connections, 1);
        drop(first);
        drop(second);
        supervisor.sync();
        assert_eq!(store.load_state()[&record.slug].active_connections, 0);
    }

    #[test]
    #[ignore = "private owned child for managed-process resource sampling"]
    fn process_resource_tree_fixture() {
        const FIXTURE: &str = "services::supervisor::tests::process_resource_tree_fixture";
        let ready = crate::config::env::var_os("CUTEX_RESOURCE_TEST_READY").expect("private resource fixture marker");
        if crate::config::env::var_os("CUTEX_RESOURCE_TEST_CHILD").is_none() {
            let _ = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", FIXTURE, "--ignored"])
                .env_remove("TETHYS_UNE_RESOURCE_TEST_CHILD")
                .env("CUTEX_RESOURCE_TEST_CHILD", "1")
                .status().unwrap();
            return;
        }
        let memory = vec![1u8; 32 * 1024 * 1024];
        std::hint::black_box(&memory);
        std::fs::write(ready, "ready").unwrap();
        std::thread::sleep(Duration::from_secs(30));
        std::hint::black_box(memory);
    }

    #[cfg(any(windows, target_os = "linux", target_os = "macos"))]
    #[test]
    fn background_sampler_exposes_the_managed_tree_and_clears_it_after_stop() {
        const FIXTURE: &str = "services::supervisor::tests::process_resource_tree_fixture";
        let store = temp_store().with_port_probe(|_| true);
        let ready = store.dir().join("resident-child.ready");
        let (record, _) = store.register(RegisterRequest {
            slug: "resource-tree".into(),
            runtime: Some("managed".into()),
            command: Some(ServiceCommand::Argv(vec![
                std::env::current_exe().unwrap().to_string_lossy().into_owned(),
                "--exact".into(), FIXTURE.into(), "--ignored".into(),
            ])),
            env: Some(BTreeMap::from([("CUTEX_RESOURCE_TEST_READY".into(), ready.to_string_lossy().into_owned())])),
            ..Default::default()
        }, &Caller::Owner).unwrap();
        let (supervisor, _) = recording_supervisor(store.clone());
        struct Stop(Arc<Supervisor>);
        impl Drop for Stop {
            fn drop(&mut self) { self.0.shutdown(); }
        }
        let _stop = Stop(supervisor.clone());
        supervisor.sync();
        assert!(wait_until(Duration::from_secs(12), || ready.exists()));
        let slug = &record.slug;
        assert!(supervisor.view(slug).unwrap()["process"].get("sampledAt").is_none());
        let state_stamp = crate::platform::file_stamp::FileStamp::of(&store.state_path()).unwrap();

        supervisor.sample_process_resources();
        let first = supervisor.view(slug).unwrap()["process"].clone();
        assert!(first["rssBytes"].as_u64().is_some_and(|rss| rss >= 32 * 1024 * 1024));
        assert!(first["sampledAt"].is_string());
        assert!(first.get("cpuPercent").is_none());
        supervisor.sample_process_resources();
        assert_eq!(supervisor.view(slug).unwrap()["process"], first);

        // Admit the second observation without sleeping for the normal interval.
        supervisor.inner.lock().unwrap().last_resource_sample = None;
        supervisor.sample_process_resources();
        supervisor.flush_state();
        assert_eq!(
            crate::platform::file_stamp::FileStamp::of(&store.state_path()),
            Some(state_stamp),
        );
        let view = supervisor.view(slug).unwrap();
        assert!(view["process"]["cpuPercent"].is_number());
        crate::management::v2::schema_export::assert_valid("services", "service", &view);
        assert!(store.load_state()[slug].resources.is_none());
        let bus_view = service_view(&record, store.load_view_state().get(slug));
        assert_eq!(bus_view["process"], view["process"]);

        let stopped = supervisor.stop_service(slug).unwrap();
        for key in ["rssBytes", "cpuPercent", "sampledAt"] {
            assert!(stopped["process"].get(key).is_none());
        }
        assert!(store.load_view_state()[slug].resources.is_none());
    }

    #[test]
    fn idle_block_reason_projects_to_state_and_clears_after_recovery() {
        let store = temp_store().with_port_probe(|_| true);
        let (record, _) = store.register(RegisterRequest {
            slug: "ledger-state".into(),
            lifetime: Some("ephemeral".into()),
            ..Default::default()
        }, &Caller::Owner).unwrap();
        let (supervisor, events) = recording_supervisor(store.clone());
        let ledger = store.dir().join("activity.sqlite");
        std::fs::write(&ledger, b"broken activity ledger").unwrap();
        supervisor.sync();
        let view = supervisor.view(&record.slug).unwrap();
        let code = super::super::usage::UNREADABLE;
        assert_eq!(view["idleBlockedReason"], code);
        assert!(view["idleReclaimAt"].is_null());
        assert_eq!(store.load_state()[&record.slug].idle_blocked_reason.as_deref(), Some(code));
        assert!(events.lock().unwrap().iter().any(|event| {
            event.service.as_ref().is_some_and(|service| service["idleBlockedReason"] == code)
        }));

        std::fs::remove_file(ledger).unwrap();
        supervisor.sync();
        let view = supervisor.view(&record.slug).unwrap();
        assert!(view.get("idleBlockedReason").is_none());
        assert!(!view["idleReclaimAt"].is_null());
        assert!(store.load_state()[&record.slug].idle_blocked_reason.is_none());
    }

    #[test]
    fn reclaim_reads_only_owner_state_without_copying_the_session_store() {
        use crate::session::model::{CutexSessionArchiveState, CutexSessionRecord, CutexSessionStore};
        use crate::session::store::whole_store_copies_on_this_thread;
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let record = |id: &str, retired: bool| {
            let mut record = CutexSessionRecord::new_at(
                id.into(),
                None,
                crate::platform::host::current_host_name(),
                "/tmp".into(),
                None,
                "2026-10-15T00:00:00Z".into(),
            )
            .unwrap();
            if retired {
                record.archive_state = CutexSessionArchiveState::Retired;
            }
            record
        };
        let mut sessions = CutexSessionStore::default();
        for (id, retired) in [("cutex.live", false), ("cutex.archived", true)] {
            sessions.sessions.insert(id.into(), record(id, retired));
        }
        crate::session::store::save_cutex_session_store(&sessions).unwrap();

        // Empty registry: no session-store copy (the old pass copied it every tick).
        let empty = temp_store();
        let (supervisor, _) = recording_supervisor_unlocked(empty);
        let before = whole_store_copies_on_this_thread();
        for _ in 0..5 {
            supervisor.tick();
        }
        assert_eq!(whole_store_copies_on_this_thread(), before);

        let store = temp_store();
        let listeners: Vec<_> = (0..3).map(|_| TcpListener::bind(("127.0.0.1", 0)).unwrap()).collect();
        for ((slug, owner), listener) in [
            ("live-owner", "cutex.live"),
            ("archived-owner", "cutex.archived"),
            ("missing-owner", "cutex.missing"),
        ]
        .into_iter()
        .zip(&listeners)
        {
            let port = listener.local_addr().unwrap().port();
            store
                .register(
                    RegisterRequest {
                        slug: slug.into(),
                        port: Some(port),
                        lifetime: Some("ephemeral".into()),
                        owner_cutex_session_id: Some(owner.into()),
                        ..Default::default()
                    },
                    &Caller::Owner,
                )
                .unwrap();
        }
        let (supervisor, _) = recording_supervisor_unlocked(store.clone());
        let before = whole_store_copies_on_this_thread();
        supervisor.tick();
        assert_eq!(whole_store_copies_on_this_thread(), before);
        assert!(store.get("live-owner").is_ok());
        for slug in ["archived-owner", "missing-owner"] {
            assert_eq!(
                store.get_tombstone(slug).unwrap().unwrap().reason,
                "owner_archived",
                "{slug}"
            );
        }
        // Retiring the remaining owner must reclaim its registration even
        // while the usage ledger prevents every timed idle action.
        std::fs::write(store.dir().join("activity.sqlite"), b"broken activity ledger").unwrap();
        assert!(!supervisor.read_activity().current);
        supervisor.reclaim();
        assert!(store.get("live-owner").is_ok());
        let mut latest=crate::session::store::load_cutex_session_store_shared().unwrap().as_ref().clone();
        latest.sessions.get_mut("cutex.live").unwrap().archive_state=CutexSessionArchiveState::Retired;
        crate::session::store::save_cutex_session_store(&latest).unwrap();
        supervisor.reclaim();
        assert_eq!(store.get_tombstone("live-owner").unwrap().unwrap().reason,"owner_archived");
    }

    #[test]
    fn project_reclaim_follows_project_lifecycle_not_registrant() {
        use crate::agent_management::{AgentManagementStore, ProjectId, ProjectStateRecord};
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let projects = AgentManagementStore::open_default().unwrap();
        projects
            .with_state(true, |mut snapshot| {
                for (project, lifecycle) in [
                    ("active", "active"),
                    ("archived", "archived"),
                    ("removed", "removed"),
                ] {
                    let state: ProjectStateRecord = serde_json::from_value(json!({
                        "project_id": project, "lifecycle": lifecycle, "revision": 1,
                        "created_at": "2026-10-28T00:00:00Z", "updated_at": "2026-10-28T00:00:00Z"
                    }))
                    .unwrap();
                    snapshot
                        .project_states
                        .insert(ProjectId::new(project).unwrap(), state);
                }
                Ok((snapshot, (), true))
            })
            .unwrap();
        let store = temp_store();
        store
            .mutate(|registry| {
                for project in ["active", "archived", "removed", "legacy"] {
                    let record: ServiceRecord = serde_json::from_value(json!({
                        "slug": project, "displayName": project, "host": "testhost", "port": 1,
                        "runtime": "external", "lifetime": "ephemeral", "pinned": true,
                        "ownerScope": "project", "projectId": project,
                        "ownerCutexSessionId": "cutex.missing",
                        "createdAt": chrono::Utc::now().to_rfc3339(),
                        "updatedAt": chrono::Utc::now().to_rfc3339()
                    }))
                    .unwrap();
                    registry.services.insert(project.into(), record);
                }
                Ok(())
            })
            .unwrap();
        let (supervisor, _) = recording_supervisor_unlocked(store.clone());
        supervisor.reclaim();
        for project in ["active", "legacy"] {
            assert!(
                store.get(project).is_ok(),
                "missing registrant is not the project's archive"
            );
        }
        for project in ["archived", "removed"] {
            let tombstone = store.get_tombstone(project).unwrap().unwrap();
            assert_eq!(tombstone.reason, "project_archived");
            crate::management::v2::schema_export::assert_valid(
                "services",
                "tombstone",
                &serde_json::to_value(&tombstone).unwrap(),
            );
        }
        // A project archived after the cached pass must invalidate the
        // schedule even though services/registry.json itself did not change.
        projects
            .with_state(true, |mut snapshot| {
                snapshot
                    .project_states
                    .get_mut(&ProjectId::new("active").unwrap())
                    .unwrap()
                    .lifecycle = crate::agent_management::ProjectLifecycle::Archived;
                Ok((snapshot, (), true))
            })
            .unwrap();
        supervisor.reclaim();
        assert_eq!(
            store.get_tombstone("active").unwrap().unwrap().reason,
            "project_archived"
        );
    }

    #[test]
    fn waste_guard_b8_idle_registry_budget_and_deadline_recheck() {
        use crate::test_support::waste_runtime_scale as scale;
        let root = scale::Root::new("b8-guard");
        let store =
            ServiceStore::new(root.path().to_path_buf(), "scale-host").with_port_probe(|_| false);
        store
            .register(
                RegisterRequest {
                    slug: "kept".into(),
                    port: Some(40123),
                    lifetime: Some("persistent".into()),
                    ..Default::default()
                },
                &Caller::Owner,
            )
            .unwrap();
        let (supervisor, _) = recording_supervisor(store.clone());
        supervisor.reclaim();
        super::super::store::REGISTRY_READS.with(|n| n.set(0));
        for _ in 0..20 {
            supervisor.reclaim();
        }
        assert_eq!(super::super::store::REGISTRY_READS.with(|n| n.get()), 0);
        // Force a due deadline, but upgrade retention before the delete CAS:
        // the locked predicate must re-read the real registry, never delete
        // according to a cached expiry decision.
        store
            .mutate(|registry| {
                let record = registry.services.get_mut("kept").unwrap();
                record.lifetime = super::super::store::ServiceLifetime::Ephemeral;
                record.created_at = (chrono::Utc::now() - chrono::Duration::hours(25)).to_rfc3339();
                Ok(())
            })
            .unwrap();
        store
            .mutate(|registry| {
                registry.services.get_mut("kept").unwrap().lifetime =
                    super::super::store::ServiceLifetime::Persistent;
                Ok(())
            })
            .unwrap();
        super::super::store::REGISTRY_READS.with(|n| n.set(0));
        supervisor.inner.lock().unwrap().next_reclaim =
            Some(chrono::Utc::now() - chrono::Duration::seconds(1));
        supervisor.reclaim();
        assert!(store.get("kept").is_ok());
        assert_eq!(super::super::store::REGISTRY_READS.with(|n| n.get()), 2); // due scan + this get
    }

    #[test]
    fn busy_ledger_before_first_read_defers_ephemeral_reclaim() {
        use crate::services::{lifecycle::Lifecycle, usage};

        let store = temp_store();
        let (record, _) = store.register(RegisterRequest {
            slug: "busy-ephemeral".into(),
            port: Some(40125),
            lifetime: Some("ephemeral".into()),
            ..Default::default()
        }, &Caller::Owner).unwrap();
        let now = chrono::Utc::now();
        store.mutate(|registry| {
            registry.services.get_mut(&record.slug).unwrap().created_at =
                (now - chrono::Duration::hours(3)).to_rfc3339();
            Ok(())
        }).unwrap();
        let record = store.get(&record.slug).unwrap();
        let mut supervisor = Supervisor::new(store.clone(), Box::new(|_| {}));
        Arc::get_mut(&mut supervisor).unwrap().lifecycle =
            Arc::new(Lifecycle::new(now - chrono::Duration::hours(2)));
        assert_eq!(supervisor.lifecycle.reason(&record, &store.load().unwrap().settings, None, 0, false, now),
            Some("idle"));
        usage::record(&store, &record, now, "lease").unwrap();
        let writer = rusqlite::Connection::open(store.dir().join("activity.sqlite")).unwrap();
        writer.execute_batch("BEGIN EXCLUSIVE").unwrap();
        let snapshot = supervisor.read_activity();
        assert!(!snapshot.current);
        assert!(snapshot.activity.is_empty());
        supervisor.reclaim_with_activity(&snapshot);
        assert!(store.get(&record.slug).is_ok());
        writer.execute_batch("ROLLBACK").unwrap();

        let fresh = supervisor.read_activity();
        assert!(fresh.current);
        assert_eq!(usage::last(&fresh.activity, &record).unwrap().kind, "lease");
        supervisor.reclaim_with_activity(&fresh);
        assert!(store.get(&record.slug).is_ok());
    }

    #[test]
    fn scheduled_reclaim_follows_lease_release_and_traffic_changes() {
        let store = temp_store().with_port_probe(|_| false);
        store
            .register(
                RegisterRequest {
                    slug: "ephemeral".into(),
                    port: Some(40124),
                    lifetime: Some("ephemeral".into()),
                    ..Default::default()
                },
                &Caller::Owner,
            )
            .unwrap();
        let (supervisor, _) = recording_supervisor(store.clone());
        let now = chrono::Utc::now();
        let lease = supervisor
            .lifecycle
            .lease("ephemeral", None, None, now)
            .unwrap();
        supervisor.reclaim();
        let with_lease = supervisor.inner.lock().unwrap().reclaim_inputs.clone();
        assert!(supervisor.inner.lock().unwrap().next_reclaim.is_some());
        assert!(supervisor
            .lifecycle
            .release("ephemeral", &lease.lease_id, now));
        supervisor.reclaim();
        let after_release = supervisor.inner.lock().unwrap().reclaim_inputs.clone();
        assert!(with_lease != after_release);
        let connection = super::super::traffic::begin("ephemeral");
        supervisor.reclaim();
        let active = supervisor.inner.lock().unwrap().reclaim_inputs.clone();
        drop(connection);
        supervisor.reclaim();
        assert!(active != supervisor.inner.lock().unwrap().reclaim_inputs);
        assert!(store.get("ephemeral").is_ok());
    }

    #[test]
    fn tail_lines_takes_last_lines() {
        assert_eq!(tail_lines("a\nb\nc\n", 2), "b\nc\n");
        assert_eq!(tail_lines("a\nb\nc", 2), "b\nc");
        assert_eq!(tail_lines("a\nb\n", 10), "a\nb\n");
        assert_eq!(tail_lines("abc", 1), "abc");
        assert_eq!(tail_lines("a\nb", 0), "");
    }

    #[test]
    fn ephemeral_ttl_reclaims_external_without_killing_listener_and_expires_tombstones() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        let store = temp_store();
        store
            .register(
                RegisterRequest {
                    slug: "external".into(),
                    port: Some(port),
                    lifetime: Some("ephemeral".into()),
                    ..Default::default()
                },
                &Caller::Owner,
            )
            .unwrap();
        store
            .mutate(|registry| {
                registry.services.get_mut("external").unwrap().created_at =
                    (chrono::Utc::now() - chrono::Duration::hours(25)).to_rfc3339();
                Ok(())
            })
            .unwrap();
        let (supervisor, events) = recording_supervisor(store.clone());
        supervisor.tick();
        assert!(TcpStream::connect(("127.0.0.1", port)).is_ok());
        assert_eq!(store.get("external").unwrap_err().status, 410);
        assert_eq!(
            store.get_tombstone("external").unwrap().unwrap().reason,
            "ttl"
        );
        assert!(events
            .lock()
            .unwrap()
            .iter()
            .any(|event| event.reason == "reclaimed"));
        store
            .mutate(|registry| {
                registry
                    .tombstones
                    .get_mut("external")
                    .unwrap()
                    .reclaimed_at = (chrono::Utc::now() - chrono::Duration::days(8)).to_rfc3339();
                Ok(())
            })
            .unwrap();
        supervisor.tick();
        assert_eq!(store.get("external").unwrap_err().status, 404);
        std::fs::remove_dir_all(store.dir()).unwrap();
    }

    #[test]
    fn ephemeral_restart_budget_and_owner_start_reset() {
        let store = temp_store();
        let (record, _) = store
            .register(
                RegisterRequest {
                    slug: "crash".into(),
                    runtime: Some("managed".into()),
                    command: Some(ServiceCommand::Argv(vec![
                        "cutex-nonexistent-task10-program".into(),
                    ])),
                    lifetime: Some("ephemeral".into()),
                    ..Default::default()
                },
                &Caller::Owner,
            )
            .unwrap();
        store
            .update_settings(super::super::store::SettingsPatch {
                ephemeral_max_restarts: Some(0),
                ..Default::default()
            })
            .unwrap();
        let (supervisor, _) = recording_supervisor(store.clone());
        supervisor.tick();
        assert_eq!(
            supervisor.snapshots()["crash"].health,
            ServiceHealth::CrashLooped
        );
        assert_eq!(supervisor.snapshots()["crash"].restarts, 0);
        // Explicit start resets the exhausted state and tries the command once.
        let view = supervisor.start_service("crash").unwrap();
        assert_eq!(view["health"], "crashLooped");
        let mut entry = Entry::new(&record, None);
        entry.max_restarts = Some(2);
        supervisor.schedule_restart(&record, &mut entry);
        supervisor.schedule_restart(&record, &mut entry);
        assert_eq!(entry.snapshot.restarts, 2);
        assert!(!entry.crash_looped);
        supervisor.schedule_restart(&record, &mut entry);
        assert!(entry.crash_looped);
        assert!(entry.next_restart.is_none());
        std::fs::remove_dir_all(store.dir()).unwrap();
    }

    #[test]
    fn log_ring_is_bounded() {
        let ring = LogRing::default();
        let chunk = vec![b'x'; 100 * 1024];
        for _ in 0..5 {
            ring.push(&chunk);
        }
        let state = ring.state.lock().unwrap();
        assert_eq!(state.bytes.len(), LOG_RING_BYTES);
        assert_eq!(state.end_offset, 500 * 1024);
    }

    #[test]
    fn remote_access_patch_emits_existing_updated_event() {
        let store = temp_store().with_port_probe(|_| true);
        store.register(RegisterRequest { slug:"remote".into(), ..Default::default() }, &Caller::Owner).unwrap();
        let (supervisor, _) = recording_supervisor(store.clone());
        let mut inner = supervisor.inner.lock().unwrap();
        supervisor.reload_locked(&mut inner, &mut Vec::new(), true);
        store.update("remote", super::super::store::UpdateRequest { remote_access:Some(true), ..Default::default() }, &Caller::Owner).unwrap();
        let mut pending = Vec::new();
        supervisor.reload_locked(&mut inner, &mut pending, false);
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].reason, "updated");
        assert_eq!(pending[0].slug.as_deref(), Some("remote"));
        assert_eq!(pending[0].service.as_ref().unwrap()["remoteAccess"], true);
        drop(inner);
        std::fs::remove_dir_all(store.dir()).unwrap();
    }

    #[test]
    fn external_service_health_flips_and_emits_events() {
        let store = temp_store();
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        store
            .register(
                RegisterRequest {
                    slug: "ext".into(),
                    port: Some(port),
                    ..Default::default()
                },
                &Caller::Owner,
            )
            .unwrap();
        let (supervisor, events) = recording_supervisor(store.clone());
        {
            let mut inner = supervisor.inner.lock().unwrap();
            let mut pending = Vec::new();
            supervisor.reload_locked(&mut inner, &mut pending, true);
        }
        supervisor.probe_all();
        assert_eq!(
            supervisor.snapshots()["ext"].health,
            ServiceHealth::Reachable
        );
        assert!(supervisor.snapshots()["ext"].last_seen_at.is_some());
        stop_listening(listener);
        supervisor.probe_all();
        assert_eq!(
            supervisor.snapshots()["ext"].health,
            ServiceHealth::Unreachable
        );
        let reasons: Vec<_> = events.lock().unwrap().iter().map(|e| e.reason).collect();
        assert_eq!(reasons, vec!["health", "health"]);
        // A registration from another process (Agent Bus) is picked up.
        store
            .register(
                RegisterRequest {
                    slug: "second".into(),
                    port: Some(port.wrapping_add(1).max(1)),
                    ..Default::default()
                },
                &Caller::Owner,
            )
            .unwrap();
        supervisor.sync();
        assert!(events
            .lock()
            .unwrap()
            .iter()
            .any(|e| e.reason == "registered"));
        store.remove("second", &Caller::Owner).unwrap();
        supervisor.sync();
        assert!(events.lock().unwrap().iter().any(|e| e.reason == "removed"));
        supervisor.tick();
        assert!(store.load_state().contains_key("ext"));
        let _ = std::fs::remove_dir_all(store.dir());
    }

    #[cfg(unix)]
    #[test]
    fn login_link_runs_only_while_the_service_runs() {
        let store = temp_store();
        let (record, _) = store
            .register(
                RegisterRequest {
                    slug: "login".into(),
                    runtime: Some("managed".into()),
                    command: Some(ServiceCommand::Shell("sleep 30".into())),
                    login_link_command: Some(ServiceCommand::Shell(
                        "echo \"http://localhost:$PORT/?nonce=n1\"".into(),
                    )),
                    port: Some(45991),
                    ..Default::default()
                },
                &Caller::Owner,
            )
            .unwrap();
        let (supervisor, _) = recording_supervisor(store.clone());
        assert!(supervisor.login_link(&record).is_none(), "not running yet");
        supervisor.start_service("login").unwrap();
        assert_eq!(
            supervisor.login_link(&record).unwrap().as_deref(),
            Ok("/?nonce=n1")
        );
        supervisor.stop_service("login").unwrap();
        assert!(supervisor.login_link(&record).is_none());
        let _ = std::fs::remove_dir_all(store.dir());
    }

    fn server_command() -> ServiceCommand {
        // A tiny HTTP server that prints a line; node is not guaranteed on CI
        // boxes, so the test skips when it is missing.
        ServiceCommand::Argv(vec![
            "node".into(),
            "-e".into(),
            "console.log('svc-up');require('http').createServer((q,s)=>s.end('ok')).listen(+process.env.PORT,'127.0.0.1')".into(),
        ])
    }

    fn node_available() -> bool {
        std::process::Command::new("node")
            .arg("--version")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .is_ok_and(|status| status.success())
    }

    #[test]
    fn managed_lifecycle_and_explicit_start_after_manual_stop() {
        if !node_available() {
            eprintln!("node not found; skipping");
            return;
        }
        let store = temp_store();
        let (managed, _) = store
            .register(
                RegisterRequest {
                    slug: "managed".into(),
                    runtime: Some("managed".into()),
                    command: Some(server_command()),
                    path: Some("/".into()),
                    port: Some(
                        crate::services::store::allocate_port(
                            &ServicesSettings {
                                port_range_start: 45100,
                                port_range_end: 45900,
                                ..Default::default()
                            },
                            &Default::default(),
                            crate::services::store::os_port_free,
                        )
                        .unwrap(),
                    ),
                    ..Default::default()
                },
                &Caller::Owner,
            )
            .unwrap();
        let (supervisor, events) = recording_supervisor(store.clone());
        supervisor.start().unwrap();
        assert!(
            wait_until(Duration::from_secs(20), || {
                supervisor.probe_all();
                supervisor.snapshots()["managed"].health == ServiceHealth::Reachable
            }),
            "managed service becomes reachable"
        );
        assert!(wait_until(Duration::from_secs(5), || supervisor
            .logs("managed", 50)
            .unwrap()["text"]
            .as_str()
            .unwrap()
            .contains("svc-up")));
        assert!(store.log_path("managed").is_file());
        // Stop persists `stopped` and keeps it down.
        let view = supervisor.stop_service("managed").unwrap();
        assert_eq!(view["health"], "stopped");
        assert!(store.get("managed").unwrap().stopped);
        assert!(wait_until(Duration::from_secs(10), || {
            !crate::services::health::probe(managed.port, None)
        }));
        supervisor.tick();
        assert_eq!(
            supervisor.snapshots()["managed"].health,
            ServiceHealth::Stopped
        );
        // Start again, then a crash (kill the tree behind its back) restarts it.
        supervisor.start_service("managed").unwrap();
        assert!(wait_until(Duration::from_secs(20), || {
            supervisor.probe_all();
            supervisor.snapshots()["managed"].health == ServiceHealth::Reachable
        }));
        let tree = supervisor.inner.lock().unwrap().entries["managed"]
            .running
            .as_ref()
            .unwrap()
            .tree
            .clone();
        tree.kill();
        assert!(wait_until(Duration::from_secs(20), || {
            supervisor.tick();
            supervisor.snapshots()["managed"].restarts >= 1
                && supervisor.snapshots()["managed"].pid.is_some()
        }));
        assert!(events.lock().unwrap().iter().any(|e| e.reason == "exited"));
        supervisor.stop_service("managed").unwrap();
        assert!(wait_until(Duration::from_secs(10), || {
            !crate::services::health::probe(managed.port, None)
        }));

        // Persistent manual stop requires an explicit start, including view-ticket opens.
        assert_eq!(supervisor.view("managed").unwrap()["health"], "stopped");
        assert_eq!(supervisor.open_service("managed").unwrap_err().code, "service_manually_stopped");
        supervisor.start_service("managed").unwrap();
        let opened = supervisor.open_service("managed").unwrap();
        assert_eq!(opened["health"], "reachable");
        assert_eq!(
            opened["localUrl"],
            format!("http://127.0.0.1:{}/", managed.port)
        );
        assert!(!store.get("managed").unwrap().stopped);
        // The previous ephemeral open behavior remains unchanged.
        store.update("managed", super::super::store::UpdateRequest { lifetime: Some("ephemeral".into()), ..Default::default() }, &Caller::Owner).unwrap();
        supervisor.stop_service("managed").unwrap();
        assert_eq!(supervisor.open_service("managed").unwrap()["health"], "reachable");
        // Unregistering a running service stops it.
        store.remove("managed", &Caller::Owner).unwrap();
        supervisor.sync();
        assert!(wait_until(Duration::from_secs(10), || {
            !crate::services::health::probe(managed.port, None)
        }));
        supervisor.shutdown();
        let _ = std::fs::remove_dir_all(store.dir());
    }

    /// `service_restart`: a new `restartRequestedAt` written by another
    /// process (the Agent Bus) restarts the running process once through
    /// `restart_service`; a request the owner overrode with a stop is dropped.
    #[test]
    fn agent_restart_request_restarts_once_and_respects_owner_stop() {
        if !node_available() {
            eprintln!("node not found; skipping");
            return;
        }
        let store = temp_store();
        let agent = Caller::Agent {
            cutex_session_id: "cutex.00000000-0000-0000-0000-0000000000a1".into(),
            project_id: None,
        };
        let (managed, _) = store
            .register(
                RegisterRequest {
                    slug: "own".into(),
                    runtime: Some("managed".into()),
                    // The fixture session does not exist: keep an ephemeral
                    // service from being reclaimed as owner-archived.
                    lifetime: Some("persistent".into()),
                    command: Some(server_command()),
                    path: Some("/".into()),
                    port: Some(
                        crate::services::store::allocate_port(
                            &ServicesSettings {
                                port_range_start: 45100,
                                port_range_end: 45900,
                                ..Default::default()
                            },
                            &Default::default(),
                            crate::services::store::os_port_free,
                        )
                        .unwrap(),
                    ),
                    ..Default::default()
                },
                &agent,
            )
            .unwrap();
        let (supervisor, _) = recording_supervisor(store.clone());
        supervisor.start().unwrap();
        let reachable = |supervisor: &Arc<Supervisor>| {
            wait_until(Duration::from_secs(20), || {
                supervisor.probe_all();
                supervisor.snapshots()["own"].health == ServiceHealth::Reachable
            })
        };
        assert!(reachable(&supervisor), "managed service becomes reachable");
        let first_pid = supervisor.snapshots()["own"].pid.unwrap();

        store.request_restart("own", &agent).unwrap();
        supervisor.tick();
        assert!(reachable(&supervisor), "reachable again after the restart");
        let second_pid = supervisor.snapshots()["own"].pid.unwrap();
        assert_ne!(first_pid, second_pid, "a new process runs");
        assert!(store.load().unwrap().pending_service_notices.is_empty(), "the registrant's restart stays silent");
        // The same request is not replayed by later passes.
        supervisor.tick();
        supervisor.tick();
        assert_eq!(supervisor.snapshots()["own"].pid, Some(second_pid));
        assert!(supervisor.logs("own", 200).unwrap()["text"]
            .as_str()
            .unwrap()
            .contains("restart requested by an agent"));

        let director_id = "cutex.00000000-0000-0000-0000-0000000000d1";
        let project = "service-notice-test";
        store.update("own", crate::services::UpdateRequest {
            project_id: Some(Some(project.into())), owner_scope: Some("project".into()), ..Default::default()
        }, &Caller::Owner).unwrap();
        // Isolate the restart group from the preceding owner scope change.
        store.mutate(|registry| {
            registry.pending_service_notices.clear();
            Ok(())
        }).unwrap();
        let mut authority = crate::agent_management::AgentManagementSnapshot::empty();
        authority.projects.insert(crate::agent_management::ProjectId::new(project).unwrap(),
            serde_json::from_value(serde_json::json!({"project_id":project,"authorized_director_session":director_id,
                "authority_epoch":1,"updated_at":"2026-11-29T00:00:00Z"})).unwrap());
        crate::director_address::with_authority_snapshot(&authority, || {
            store.request_restart_with_reason("own", &Caller::Agent {
                cutex_session_id: director_id.into(), project_id: Some(project.into())
            }, Some("refresh fixture")).unwrap();
        });
        supervisor.tick();
        assert!(reachable(&supervisor));
        assert_ne!(supervisor.snapshots()["own"].pid, Some(second_pid));
        supervisor.tick();
        let notices = store.load().unwrap().pending_service_notices;
        assert_eq!(notices.len(), 1);
        let notice = notices[0].payload();
        assert_eq!(notice["actor"]["kind"], "agent");
        assert_eq!(notice["actor"]["id"], director_id);
        assert_eq!(notice["changes"].as_array().unwrap().len(), 1);
        assert_eq!(notice["changes"][0]["reason"], "refresh fixture");

        // Stopped by the owner after the request: it stays down.
        store.request_restart("own", &Caller::Agent {
            cutex_session_id: match agent { Caller::Agent { cutex_session_id, .. } => cutex_session_id, _ => unreachable!() },
            project_id: Some(project.into()),
        }).unwrap();
        store.set_stopped("own", true).unwrap();
        supervisor.tick();
        assert!(wait_until(Duration::from_secs(10), || {
            !crate::services::health::probe(managed.port, None)
        }));
        assert!(store.get("own").unwrap().stopped);
        assert_eq!(supervisor.snapshots()["own"].pid, None);
        supervisor.shutdown();
        let _ = std::fs::remove_dir_all(store.dir());
    }
}

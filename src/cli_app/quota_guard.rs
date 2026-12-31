//! Management glue of the quota guard (`cutex::management::v2::quota_guard`,
//! capability `quota-guard`): observes the 5-hour usage Claude runtimes
//! report, pauses guarded agents at their threshold, resumes them after the
//! reset and keeps their prompt cache warm meanwhile.
use cutex::platform::lock_accounting::checked_operation;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound::{Excluded, Included, Unbounded};
use std::time::{Duration, Instant};

use chrono::Utc;
use serde_json::{json, Value};

use cutex::app_server::client::AppServerEvent;
use cutex::app_server::manager::AppServerRuntimeEventContext;
use cutex::management::v2::quota_guard::{self as qg, KeepaliveStep, ResumeDecision};
use cutex::runtime::claude_accounts;
use cutex::session::model::CutexSessionRecord;

/// Longest sleep of the worker between checks (the stored account reading
/// refreshes every few minutes; runtime reports wake the guard directly).
const MAX_SLEEP: Duration = Duration::from_secs(20);
/// With nothing guarded, how often a pass still looks for guard pauses left
/// behind (a state file lost or rolled back, a trip dropped by a release).
const IDLE_SWEEP_SECS: i64 = 5 * 60;
/// When the last sweep for orphan guard pauses completed (0: none yet).
static LAST_SWEEP: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);
pub(crate) const KEEPALIVE_METHOD: &str = "thread/cacheKeepalive";
/// How often the guard reads a working agent's account windows through its
/// runtime, or asks a watching adapter to push them.
const PULL_SECS: i64 = 60;
/// The plan-usage read must not hold the guard worker for long.
const PULL_TIMEOUT: Duration = Duration::from_secs(15);
/// The adapter request that pushes the 5-hour window (capability `fiveHourRateLimits`).
const WATCH_METHOD: &str = "account/rateLimits/watch";
/// How often a watch is renewed; the adapter lets one lapse after 900 s.
const WATCH_RENEW_SECS: i64 = 5 * 60;
/// A capability lookup the guard waits for (the cached answer costs nothing).
const CAPABILITY_TIMEOUT: Duration = Duration::from_secs(5);
/// Stop starting new probes after this much work. A probe already under way
/// has at most one capability lookup and one bounded request left.
const PULL_START_BUDGET: Duration = Duration::from_secs(5);
/// Keepalive checks have their own budget and timeout. Only one at a time
/// can hold a maintenance dispatch permit.
const KEEPALIVE_START_BUDGET: Duration = Duration::from_secs(5);
const KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(15);

pub(super) struct RuntimeReading {
    used_percent: f64,
    reset_at: Option<i64>,
    observed_at: i64,
}

impl RuntimeReading {
    /// Capture the observation before the runtime journal can defer its callback.
    pub(super) fn receive(event: &AppServerEvent) -> Option<Self> {
        let AppServerEvent::Notification(notification) = event else {
            return None;
        };
        if notification.method != "account/rateLimits/updated" {
            return None;
        }
        Self::from_params(notification.params.as_ref()?, Utc::now().timestamp())
    }

    fn from_params(params: &Value, received_at: i64) -> Option<Self> {
        let (used_percent, reset_at) = qg::five_hour_window(params)?;
        let observed_at = qg::five_hour_observed_at(params).map_or(received_at, |at| at.min(received_at));
        Some(Self { used_percent, reset_at, observed_at })
    }

    fn apply(&self, state: &mut qg::StateFile, account: &str, now: i64) -> bool {
        if self.reset_at.is_some_and(|reset| reset <= now) {
            return false;
        }
        state.observe(account, self.used_percent, self.reset_at, self.observed_at, "runtime")
    }
}

fn current_push_account<'a>(
    context: &'a AppServerRuntimeEventContext,
    record: &CutexSessionRecord,
    current_account: Option<&str>,
) -> Option<&'a str> {
    let source = context.claude_account_id.as_deref()?;
    (record.runtime_pid.is_some()
        && !record.is_retired()
        && record.runtime_generation == context.runtime_generation
        && record.app_server_thread_id() == Some(context.thread_id.as_str())
        && current_account == Some(source))
        .then_some(source)
}

pub(super) fn observe_runtime(context: &AppServerRuntimeEventContext, reading: RuntimeReading) {
    if context.claude_account_id.is_none() {
        return;
    }
    // Cheap when nothing is guarded: the small state file is only read.
    let guarded = qg::Store::open_default().and_then(|store| store.snapshot())
        .is_ok_and(|state| !state.agents.is_empty());
    if !guarded {
        return;
    }
    let context = context.clone();
    // The account lookup and a pause write must not hold the event observer.
    let _ = std::thread::Builder::new().name("cutex-quota-guard-observe".into()).spawn(move || {
        let Some(record) = cutex::session::store::shared_session_row(&context.cutex_session_id).ok().flatten() else {
            return;
        };
        let current_account = claude_accounts::session_account_id(&claude_accounts::load_cached(), &record);
        // A switch can retain the generation and thread while the agent is offline.
        // Keep the connection's account even if the binding changes after this check.
        let Some(account) = current_push_account(&context, &record, current_account.as_deref()) else {
            return;
        };
        let Ok(store) = qg::Store::open_default() else {
            return;
        };
        let observed = store.with_state(|state| reading.apply(state, account, Utc::now().timestamp()));
        if matches!(observed, Ok(true)) {
            evaluate(&store, Some(account));
        }
    });
}

/// The account of each guarded or tripped agent, read once per pass.
fn accounts(state: &qg::StateFile) -> BTreeMap<String, String> {
    state.agents.keys().chain(state.trips.keys()).collect::<BTreeSet<_>>().into_iter()
        .filter_map(|session| {
            let account = qg::account_of(session).or_else(|| state.trips.get(session).map(|trip| trip.account.clone()))?;
            Some((session.clone(), account))
        })
        .collect()
}

/// Merge the stored account readings (no network) in one state write.
fn merge_stored_readings(store: &qg::Store, accounts: &BTreeMap<String, String>) {
    let unique: BTreeSet<&String> = accounts.values().collect();
    // Read the usage files before taking the state lock: the lock only
    // guards the merge, not file IO.
    let readings: Vec<_> = match cutex::management::v2::profile_quota_native::store_dir() {
        Ok(dir) => unique
            .into_iter()
            .filter_map(|account| {
                cutex::management::v2::profile_quota_claude::load_at(&dir, account)
                    .as_ref()
                    .and_then(qg::five_hour_from_snapshot)
                    .map(|reading| (account, reading))
            })
            .collect(),
        Err(_) => Vec::new(),
    };
    if readings.is_empty() {
        return;
    }
    let _ = store.with_state(|state| {
        for (account, (used, reset, fetched)) in &readings {
            state.observe(account, *used, *reset, *fetched, "usage");
        }
    });
}

/// Keep the 5-hour window of each guarded account current while its agents
/// work, at most every [`PULL_SECS`].
///
/// The rate-limit event Claude Code sends describes only the representative
/// window, which is the weekly one while it is the closer limit (a team
/// account in the 2026-12-29 live test), so the 5-hour window could otherwise
/// arrive only with the slow stored usage reading.
/// - An adapter with `fiveHourRateLimits` (claude-r83) is asked to watch the
///   agent's thread: it pushes the window (`account/rateLimits/updated`) as the
///   agent's main requests start. The watch is renewed every
///   [`WATCH_RENEW_SECS`] and lapses by itself after the guard ends.
/// - Older adapters: the window is read through a guarded agent's runtime
///   (`account/rateLimits/read`: the adapter asks Claude Code for its plan
///   usage, no model request) while that agent is in a turn, once per account.
fn pull_runtime_readings(store: &qg::Store, state: &qg::StateFile, memory: &mut PullMemory) -> anyhow::Result<bool> {
    let pulled = pull_with(&LiveRuntimes, memory, state, &accounts(state), || (Instant::now(), Utc::now().timestamp()));
    if pulled.is_empty() {
        return Ok(false);
    }
    Ok(store.with_state(|state| {
        let mut changed = false;
        for (account, used, reset, at) in pulled {
            changed |= state.observe(&account, used, reset, at, "runtime");
        }
        changed
    })?)
}

/// A guarded agent's live runtime, as far as the 5-hour pulls need it.
#[derive(Clone, Debug)]
struct RuntimeView {
    generation: u64,
    in_turn: bool,
    thread_id: Option<String>,
}

/// The runtimes [`pull_with`] talks to (the live manager, or a test double).
trait PullRuntimes {
    /// The connected runtime of `session` at its recorded generation.
    fn view(&self, session: &str) -> Option<RuntimeView>;
    /// The adapter's capabilities: cached, or a lookup bounded by
    /// [`CAPABILITY_TIMEOUT`]; None when the lookup failed.
    fn capabilities(&self, session: &str, generation: u64) -> Option<Value>;
    fn request(&self, session: &str, generation: u64, method: &str, params: Value) -> Result<Value, String>;
}

struct LiveRuntimes;

impl PullRuntimes for LiveRuntimes {
    fn view(&self, session: &str) -> Option<RuntimeView> {
        let record = super::asks_runtime::record(session)?;
        let generation = record.runtime_generation;
        match super::claude_runtime::manager().status(session) {
            Ok(Some(status)) if status.connected && status.runtime_generation == generation => Some(RuntimeView {
                generation,
                in_turn: status.active_turn_id.is_some(),
                thread_id: record.app_server_thread_id().map(str::to_string),
            }),
            _ => None,
        }
    }

    fn capabilities(&self, session: &str, generation: u64) -> Option<Value> {
        super::asks_claude::adapter_capabilities_within(session, generation, CAPABILITY_TIMEOUT)
    }

    fn request(&self, session: &str, generation: u64, method: &str, params: Value) -> Result<Value, String> {
        super::claude_runtime::manager().handle_for_generation(session, generation)
            .map_err(|error| format!("{error:#}"))
            .and_then(|handle| handle.request_with_timeout(method, params, PULL_TIMEOUT).map_err(|error| format!("{error:#}")))
    }
}

/// Last read per account, next watch per runtime (session, generation),
/// and last capability failure per runtime.
#[derive(Debug, Default)]
struct PullMemory {
    pulls: BTreeMap<String, i64>,
    watches: BTreeMap<(String, u64), i64>,
    capability_failures: BTreeMap<(String, u64), i64>,
    last_probed: Option<String>,
}

impl PullMemory {
    /// Forget agents and accounts the guard no longer follows.
    fn retain(&mut self, accounts: &BTreeMap<String, String>) {
        self.pulls.retain(|account, _| accounts.values().any(|other| other == account));
        self.watches.retain(|(session, _), _| accounts.contains_key(session));
        self.capability_failures.retain(|(session, _), _| accounts.contains_key(session));
    }

    /// Schedule the next watch of `key`, dropping older generations.
    fn retry_watch_at(&mut self, key: (String, u64), at: i64) {
        self.watches.retain(|(session, _), _| *session != key.0);
        self.watches.insert(key, at);
    }
}

/// One pass of the 5-hour pulls (see [`pull_runtime_readings`]). Every
/// throttle is checked before the capability lookup, a failed lookup is
/// remembered for [`PULL_SECS`], and a failed watch or read is retried after
/// [`PULL_SECS`], so an unresponsive runtime costs at most one bounded wait
/// per interval instead of one per pass (review P3-1).
fn pull_with(
    runtimes: &impl PullRuntimes,
    memory: &mut PullMemory,
    state: &qg::StateFile,
    accounts: &BTreeMap<String, String>,
    clock: impl Fn() -> (Instant, i64),
) -> Vec<(String, f64, Option<i64>, i64)> {
    memory.retain(accounts);
    let (started, _) = clock();
    let last = memory.last_probed.clone();
    let sessions = accounts.range::<String, _>((last.as_ref().map_or(Unbounded, Excluded), Unbounded))
        .chain(last.as_ref().into_iter().flat_map(|last| accounts.range::<String, _>((Unbounded, Included(last)))));
    let mut pulled = Vec::new();
    let mut asked = BTreeSet::new();
    for (session, account) in sessions {
        let (instant, now) = clock();
        if instant.duration_since(started) >= PULL_START_BUDGET {
            break;
        }
        if !state.agents.contains_key(session) || state.trips.get(session).is_some_and(|trip| trip.holds()) {
            continue;
        }
        let Some(view) = runtimes.view(session) else {
            continue;
        };
        let key = (session.clone(), view.generation);
        // A watch asked for (or tried) recently: nothing to do until renewal.
        if memory.watches.get(&key).is_some_and(|at| now < *at) {
            continue;
        }
        if memory.capability_failures.get(&key).is_some_and(|at| now - at < PULL_SECS) {
            continue;
        }
        memory.last_probed = Some(session.clone());
        let Some(capabilities) = runtimes.capabilities(session, view.generation) else {
            memory.capability_failures.insert(key, clock().1);
            continue;
        };
        memory.capability_failures.remove(&key);
        if capabilities.get("fiveHourRateLimits").and_then(Value::as_str) == Some(WATCH_METHOD) {
            let Some(thread_id) = view.thread_id else {
                continue;
            };
            let params = json!({"threadId": thread_id, "intervalSeconds": PULL_SECS});
            // A failed request is tried again after PULL_SECS, not every pass.
            let delay = match runtimes.request(session, view.generation, WATCH_METHOD, params) {
                Ok(_) => WATCH_RENEW_SECS,
                Err(error) => {
                    eprintln!("quota guard: {session}: could not watch the account's 5-hour window: {error}");
                    PULL_SECS
                }
            };
            memory.retry_watch_at(key, clock().1 + delay);
            continue;
        }
        if !view.in_turn || asked.contains(account) {
            continue;
        }
        let requested_at = clock().1;
        if state.accounts.get(account).is_some_and(|reading| reading.source == "runtime" && requested_at - reading.observed_at < PULL_SECS) {
            continue;
        }
        if memory.pulls.get(account).is_some_and(|at| requested_at - at < PULL_SECS) {
            continue;
        }
        asked.insert(account.clone());
        let result = runtimes.request(session, view.generation, "account/rateLimits/read", json!({}));
        memory.pulls.insert(account.clone(), clock().1);
        match result {
            Ok(result) => {
                if let Some((used, reset)) = qg::five_hour_window(&result) {
                    // An old answer cannot replace a reading received while
                    // the request was in flight (review P3-2).
                    let observed = qg::five_hour_observed_at(&result).map_or(requested_at, |at| at.min(requested_at));
                    pulled.push((account.clone(), used, reset, observed));
                }
            }
            Err(error) => eprintln!("quota guard: {session}: could not read the account's windows: {error}"),
        }
    }
    pulled
}

/// Trip every guarded agent (of `only`, if given) whose window reached its
/// threshold and that no other pause holds.
fn evaluate(store: &qg::Store, only: Option<&str>) {
    let Ok(state) = store.snapshot() else {
        return;
    };
    let Ok(asks) = cutex::asks::store::AskStore::open_default() else {
        return;
    };
    let now = Utc::now();
    for session in state.agents.keys() {
        let Some(account) = qg::account_of(session) else {
            continue;
        };
        if only.is_some_and(|only| only != account) {
            continue;
        }
        let Some(observation) = state.should_trip(session, &account, now.timestamp()) else {
            continue;
        };
        let Some(record) = super::asks_runtime::record(session) else {
            continue;
        };
        if cutex::agent_management::agent_execution_blocked(&record) {
            continue;
        }
        match qg::current_pause_id(&asks, session) {
            Ok(None) => {}
            // Someone else holds it; the guard decides again when that ends.
            Ok(Some(_)) | Err(_) => continue,
        }
        trip(store, &asks, session, &account, &observation);
    }
}

/// Record the trip ([`qg::TripState::Placing`]), place the guard pause and
/// settle the trip, all under [`qg::pause_ops`] so no reconcile sees it half
/// done; a restart in between is settled by the next reconcile.
fn trip(store: &qg::Store, asks: &cutex::asks::store::AskStore, session: &str, account: &str, observation: &qg::Observation) {
    let _ops = qg::pause_ops();
    let now = Utc::now();
    let pause_id = qg::new_pause_id();
    let jitter = cutex::management::v2::quota_continue::jitter_secs(session);
    // Record the trip first: the tool gate push that the pause triggers reads
    // it (stopSubagents).
    let recorded = store.with_state(|state| {
        if state.should_trip(session, account, now.timestamp()).is_none() {
            return false;
        }
        state.trip(session, account, &pause_id, observation, jitter, now);
        true
    });
    if !matches!(recorded, Ok(true)) {
        return;
    }
    let placed = match qg::place_pause(asks, session, &pause_id, now) {
        Ok(placed) => Some(placed),
        Err(error) => {
            eprintln!("quota guard: {session}: pause failed: {}: {}", error.code, error.detail);
            // The write may or may not have happened: look.
            qg::current_pause_id(asks, session).ok().map(|current| current.as_deref() == Some(pause_id.as_str()))
        }
    };
    // Unknown (the store is unreadable): the trip stays Placing and the next
    // reconcile settles it.
    let Some(placed) = placed else {
        return;
    };
    let result = store.with_state(|state| {
        if placed { state.placed(session, now) } else { state.not_placed(session) };
        state.clone()
    });
    // A Director clear / resumeNow recorded meanwhile is finished here.
    let result = result.map(|state| qg::finish_pending_release(store, asks, session, &state).unwrap_or(state));
    if placed {
        eprintln!("quota guard: {session} paused: account {account} 5h window at {:.0}%", observation.used_percent);
        if let Ok(state) = result {
            let reason = if state.trips.get(session).is_some_and(|trip| trip.holds()) { "tripped" } else { "resumed" };
            qg::publish(&state, session, reason);
        }
    }
}

/// Finish recorded releases (`clear` / `resumeNow` whose lift has not
/// happened yet). Caller holds [`qg::pause_ops`].
fn finish_releases(store: &qg::Store, asks: &cutex::asks::store::AskStore, state: &qg::StateFile) {
    for (session, pause_id) in state.pending_releases() {
        if let Err(error) = qg::finish_release(store, asks, &session, &pause_id) {
            eprintln!("quota guard: {session}: release failed ({}: {}); retrying", error.code, error.message);
        }
    }
}

fn publish_reconciled(changes: qg::TripChanges) {
    for session in changes.sessions {
        let reason = changes.state.trips.get(&session).map_or("ended", |trip| match trip.state {
            qg::TripState::Overridden => "overridden",
            qg::TripState::Paused | qg::TripState::Placing => "tripped",
        });
        qg::publish(&changes.state, &session, reason);
    }
}

/// Lift guard pauses no trip owns any more (a trip lost to a restart or an
/// old state file): the guard always removes the pauses it placed. Caller
/// holds [`qg::pause_ops`]. A completed sweep is recorded in [`LAST_SWEEP`].
fn sweep_orphans(store: &qg::Store, asks: &cutex::asks::store::AskStore) {
    let (Ok(state), Ok(pauses)) = (store.snapshot(), qg::current_guard_pauses(asks)) else {
        return;
    };
    for (session, pause_id) in pauses {
        if state.owns_pause(&session, &pause_id) || state.trips.get(&session).is_some_and(|trip| trip.pause_id == pause_id && trip.release.is_some()) {
            continue;
        }
        match qg::lift_pause(asks, &session, &pause_id) {
            Ok(qg::Lift::Lifted) => eprintln!("quota guard: {session}: lifted a guard pause no trip owned"),
            Ok(_) => {}
            Err(error) => eprintln!("quota guard: {session}: orphan lift failed: {}: {}", error.code, error.detail),
        }
    }
    LAST_SWEEP.store(Utc::now().timestamp(), std::sync::atomic::Ordering::Relaxed);
}

fn resume(store: &qg::Store, asks: &cutex::asks::store::AskStore, session: &str) {
    let Ok(state) = store.snapshot() else {
        return;
    };
    let Some(trip) = state.trips.get(session).cloned() else {
        return;
    };
    // A fresh account reading (at most one per account in a short interval).
    let reading = cutex::management::v2::profile_quota_claude::refresh(&trip.account).ok().flatten()
        .or_else(|| {
            let dir = cutex::management::v2::profile_quota_native::store_dir().ok()?;
            cutex::management::v2::profile_quota_claude::load_at(&dir, &trip.account)
        });
    let now = Utc::now();
    let jitter = cutex::management::v2::quota_continue::jitter_secs(session);
    let decision = store.with_state(|state| {
        if let Some((used, reset, fetched)) = reading.as_ref().and_then(qg::five_hour_from_snapshot) {
            state.observe(&trip.account, used, reset, fetched, "usage");
        }
        let decision = state.resume_decision(session, now.timestamp(), jitter);
        if let Some(ResumeDecision::Wait(until)) = decision {
            state.reschedule(session, until, now);
        }
        (decision, state.clone())
    });
    let Ok((decision, state)) = decision else {
        return;
    };
    match decision {
        Some(ResumeDecision::Wait(until)) => {
            eprintln!("quota guard: {session}: window not reset yet; resume moved to {until}");
            qg::publish(&state, session, "rescheduled");
        }
        Some(ResumeDecision::Resume) => {
            let _ops = qg::pause_ops();
            // The trip may have changed while the reading was fetched.
            let current = store.snapshot().ok().and_then(|state| state.trips.get(session).cloned());
            if current.as_ref().is_none_or(|current| current.pause_id != trip.pause_id
                || current.state != qg::TripState::Paused || current.release.is_some()) {
                return;
            }
            let reason = match qg::lift_pause(asks, session, &trip.pause_id) {
                Ok(qg::Lift::Lifted) => "windowReset".to_string(),
                Ok(qg::Lift::Gone) => "pauseChanged".to_string(),
                Ok(qg::Lift::Deferred) => {
                    // An incoming review holds the agent: the guard pause stays.
                    let _ = store.with_state(|state| state.retry_lift(session, Utc::now().timestamp()));
                    return;
                }
                Err(error) => {
                    let _ = store.with_state(|state| state.retry_lift(session, Utc::now().timestamp()));
                    eprintln!("quota guard: {session}: resume failed: {}: {}", error.code, error.detail);
                    return;
                }
            };
            eprintln!("quota guard: {session} resumed ({reason})");
            if let Ok(state) = store.with_state(|state| {
                state.resumed(session, &reason, now);
                state.clone()
            }) {
                qg::publish(&state, session, "resumed");
            }
        }
        None => {}
    }
}

fn keepalive_runtime(runtimes: &impl PullRuntimes, session: &str) -> Result<(u64, String), &'static str> {
    let Some(RuntimeView { generation, thread_id: Some(thread_id), .. }) = runtimes.view(session) else {
        return Err("no_runtime");
    };
    let capabilities = runtimes.capabilities(session, generation).ok_or("capabilities_unavailable")?;
    if capabilities.get("cacheKeepalive").and_then(Value::as_str) != Some(KEEPALIVE_METHOD) {
        return Err("unsupported");
    }
    Ok((generation, thread_id))
}

/// Recheck the scheduled pause under the pause lock. A failed lookup
/// postpones the check until the pause can be verified.
fn keepalive_target(
    store: &qg::Store,
    session: &str,
    expected_pause: Option<&str>,
    now: i64,
    current_pause: impl FnOnce() -> anyhow::Result<Option<String>>,
) -> anyhow::Result<Option<qg::Trip>> {
    let _ops = qg::pause_ops();
    let state = store.snapshot()?;
    let Some(trip) = state.trips.get(session).filter(|trip| {
        expected_pause.is_none_or(|pause_id| trip.pause_id == pause_id)
            && trip.keepalive_check_at.is_some_and(|at| at <= now)
    }) else {
        return Ok(None);
    };
    if !state.keepalive_allowed(session, Some(&trip.pause_id)) {
        return Ok(None);
    }
    let current = match current_pause() {
        Ok(current) => current,
        Err(error) => {
            eprintln!("quota guard: {session}: could not verify the keepalive pause: {error:#}");
            store.with_state(|state| state.retry_keepalive_check(session, &trip.pause_id, now))?;
            return Ok(None);
        }
    };
    if current.as_deref() != Some(trip.pause_id.as_str()) || state.keepalive_step(session) == Some(KeepaliveStep::Done) {
        store.with_state(|state| state.keepalive_done(session, &trip.pause_id))?;
        return Ok(None);
    }
    Ok(Some(trip.clone()))
}

/// Returns true if maintenance prevented dispatch.
fn keepalive(store: &qg::Store, asks: &cutex::asks::store::AskStore, session: &str) -> anyhow::Result<bool> {
    let Some(permit) = cutex::maintenance::reserve_background_dispatch()? else {
        return Ok(true);
    };
    let current_pause = || qg::current_pause_id(asks, session);
    let Some(trip) = keepalive_target(store, session, None, Utc::now().timestamp(), current_pause)? else {
        return Ok(false);
    };
    drop(permit);
    let result = match keepalive_runtime(&LiveRuntimes, session) {
        Ok((generation, thread_id)) => {
            // Capabilities are read before admission. Recheck both maintenance
            // and the pause after that potentially slow lookup.
            let Some(_permit) = cutex::maintenance::reserve_background_dispatch()? else {
                return Ok(true);
            };
            if keepalive_target(store, session, Some(&trip.pause_id), Utc::now().timestamp(), current_pause)?.is_none() {
                return Ok(false);
            }
            super::claude_runtime::manager().handle_for_generation(session, generation)
                .map_err(|error| format!("{error:#}"))
                .and_then(|handle| handle.request_with_timeout(
                    KEEPALIVE_METHOD,
                    json!({"threadId": thread_id, "minIdleSeconds": qg::KEEPALIVE_IDLE_SECS}),
                    KEEPALIVE_TIMEOUT,
                ).map_err(|error| format!("{error:#}")))
        }
        Err(reason) => Ok(json!({"sent": false, "reason": reason})),
    };
    let now = Utc::now().timestamp();
    let sent = result.as_ref().is_ok_and(|value| value.get("sent").and_then(Value::as_bool) == Some(true));
    match &result {
        Ok(value) if sent => {
            eprintln!("quota guard: {session}: cache keepalive sent (~{} cached tokens)",
                value.get("estimatedCacheReadTokens").and_then(Value::as_u64).unwrap_or(0));
        }
        Ok(value) => {
            let reason = value.get("reason").and_then(Value::as_str).unwrap_or("unknown");
            if reason != "not_idle_long_enough" {
                eprintln!("quota guard: {session}: cache keepalive not sent ({reason})");
            }
        }
        Err(error) => eprintln!("quota guard: {session}: cache keepalive failed: {error}"),
    }
    // Metered on the account even if the trip ended meanwhile.
    let changed = store.with_state(|state| {
        state.keepalive_result(session, &trip.pause_id, &trip.account, result.as_ref().map_err(String::as_str), now)
            .then(|| state.clone())
    })?;
    if let Some(state) = changed {
        if state.trips.get(session).is_some_and(|current| {
            current.pause_id == trip.pause_id
                && (sent || current.keepalive_off.as_deref().is_some_and(|off| off.starts_with("failed")))
        }) {
            qg::publish(&state, session, "keepalive");
        }
    }
    Ok(false)
}

/// One pass. Returns the state and whether an owner maintenance hold kept
/// due background work waiting.
fn tick() -> anyhow::Result<(qg::StateFile, bool)> {
    let store = qg::Store::open_default()?;
    let state = store.snapshot()?;
    let asks = cutex::asks::store::AskStore::open_default()?;
    // With nothing guarded, a pass still looks for guard pauses left behind
    // every few minutes (and first after a start); the sweep below records
    // when it completed, so a sweep a maintenance hold skipped is retried.
    let last = LAST_SWEEP.load(std::sync::atomic::Ordering::Relaxed);
    let sweep_due = Utc::now().timestamp() - last >= IDLE_SWEEP_SECS;
    if state.agents.is_empty() && state.trips.is_empty() && (!sweep_due || qg::current_guard_pauses(&asks)?.is_empty()) {
        if sweep_due {
            LAST_SWEEP.store(Utc::now().timestamp(), std::sync::atomic::Ordering::Relaxed);
        }
        return Ok((state, false));
    }
    let reconciled = {
        let _ops = qg::pause_ops();
        finish_releases(&store, &asks, &state);
        store.reconcile_trips(&asks)
    };
    if let Ok(Some(changes)) = reconciled {
        publish_reconciled(changes);
    }
    merge_stored_readings(&store, &accounts(&store.snapshot()?));
    // A newer reading corrects a trip's reset or shows a later window.
    if let Some(changes) = store.refresh_trips(Utc::now().timestamp())? {
        for session in changes.sessions {
            qg::publish(&changes.state, &session, "rescheduled");
        }
    }
    evaluate(&store, None);
    // Each lift takes its own permit, so a maintenance hold that starts
    // mid-pass stops the remaining lifts.
    let mut held = false;
    let permit = cutex::maintenance::reserve_background_dispatch;
    match permit()? {
        Some(_permit) => {
            let _ops = qg::pause_ops();
            sweep_orphans(&store, &asks);
        }
        None => held = true,
    }
    for session in store.snapshot()?.due_resumes(Utc::now().timestamp()) {
        let Some(_permit) = permit()? else {
            held = true;
            break;
        };
        resume(&store, &asks, &session);
    }
    Ok((store.snapshot()?, held))
}

/// Runtime work has its own thread so a slow adapter cannot delay a lift.
fn tick_runtime(memory: &mut PullMemory, guard: &std::thread::Thread) -> anyhow::Result<Duration> {
    let store = qg::Store::open_default()?;
    let state = store.snapshot()?;
    if state.agents.is_empty() {
        memory.retain(&BTreeMap::new());
        return Ok(MAX_SLEEP);
    }
    let mut held = false;
    let due = state.due_keepalives(Utc::now().timestamp());
    let started = Instant::now();
    for session in due {
        if started.elapsed() >= KEEPALIVE_START_BUDGET {
            break;
        }
        let asks = cutex::asks::store::AskStore::open_default()?;
        if keepalive(&store, &asks, &session)? {
            held = true;
            break;
        }
    }
    if pull_runtime_readings(&store, &store.snapshot()?, memory)? {
        guard.unpark();
    }
    Ok(if held { MAX_SLEEP } else { sleep_until(store.snapshot()?.next_keepalive_at()) })
}

fn sleep_until(next: Option<i64>) -> Duration {
    next.map(|at| Duration::from_secs(u64::try_from(at - Utc::now().timestamp()).unwrap_or(0)))
        .map_or(MAX_SLEEP, |until| until.min(MAX_SLEEP))
        .max(Duration::from_secs(1))
}

/// The worker (management process only).
pub(super) fn spawn_worker() -> anyhow::Result<()> {
    // The runtime worker exits if the guard could not start, allowing the
    // scheduler to retry this startup step without duplicating either worker.
    let (start_runtime, ready) = std::sync::mpsc::channel();
    std::thread::Builder::new().name("cutex-quota-guard-runtime".into()).spawn(move || {
        let Ok(guard) = checked_operation!(ThreadWait, ready.recv()) else {
            return;
        };
        let mut memory = PullMemory::default();
        loop {
            let sleep = tick_runtime(&mut memory, &guard).unwrap_or_else(|error| {
                eprintln!("quota guard: runtime pass failed: {error:#}");
                MAX_SLEEP
            });
            checked_operation!(RetrySleep, std::thread::sleep(sleep));
        }
    })?;
    let guard = std::thread::Builder::new().name("cutex-quota-guard".into()).spawn(|| loop {
        let sleep = match tick() {
            // Due work waits for the maintenance hold to end: no busy loop.
            Ok((_, true)) => MAX_SLEEP,
            Ok((state, false)) => sleep_until(state.next_resume_at()),
            Err(error) => {
                eprintln!("quota guard: pass failed: {error:#}");
                MAX_SLEEP
            }
        };
        checked_operation!(RetrySleep, std::thread::park_timeout(sleep));
    })?;
    start_runtime.send(guard.thread().clone())?;
    Ok(())
}

#[cfg(test)]
mod push_tests {
    use super::*;

    fn bound_runtime() -> (AppServerRuntimeEventContext, CutexSessionRecord) {
        let context = AppServerRuntimeEventContext {
            cutex_session_id: "cutex.quota-test".into(),
            thread_id: "thread-a".into(),
            runtime_generation: 1,
            runtime_backend: "claude_subscription".into(),
            claude_account_id: Some("account-a".into()),
            full_text_item_terminal: false,
            launched_profile: None,
            launched_profile_id: None,
            usage: Default::default(),
            schema: Default::default(),
        };
        let mut record = CutexSessionRecord::new_at(
            context.cutex_session_id.clone(), None, "test-host".into(), "/test".into(), None,
            "2026-12-30T00:00:00Z".into(),
        ).unwrap();
        record.runtime_backend = cutex::session::model::CutexSessionRuntimeBackend::ClaudeSubscription;
        record.runtime_generation = context.runtime_generation;
        record.runtime_pid = Some(100);
        record.claude_session = Some(serde_json::from_value(json!({
            "deployment": {
                "python": "/test/python", "adapter_source": "/test/adapter", "claude_cli": "/test/claude",
                "claude_home": "/test/account-a", "tui_binary": "/test/tui"
            },
            "thread_id": context.thread_id,
            "state_dir": "/test/state",
            "model": "sonnet"
        })).unwrap());
        (context, record)
    }

    fn params(used: f64) -> Value {
        json!({"rateLimits":{"primary":{"usedPercent":used,"windowDurationMins":300,"resetsAt":2000}}})
    }

    #[test]
    fn delayed_push_requires_the_original_account_and_online_occurrence() {
        let reading = RuntimeReading::from_params(&params(95.0), 900).unwrap();
        let (mut context, mut record) = bound_runtime();
        let mut state = qg::StateFile::default();
        assert!(state.observe("account-b", 25.0, Some(2000), 950, "usage"));
        let before = state.clone();
        let mut apply_if_current = |context: &AppServerRuntimeEventContext, record: &CutexSessionRecord, account: &str| {
            current_push_account(context, record, Some(account))
                .is_some_and(|account| reading.apply(&mut state, account, 1000))
        };

        // An offline switch keeps the thread and generation. Check the account
        // independently of online status as well as after the next launch.
        record.runtime_pid = None;
        assert!(!apply_if_current(&context, &record, "account-a"));
        record.runtime_pid = Some(101);
        record.claude_session.as_mut().unwrap().deployment.claude_home = "/test/account-b".into();
        assert!(!apply_if_current(&context, &record, "account-b"));
        record.runtime_generation += 1;
        assert!(!apply_if_current(&context, &record, "account-b"));
        assert!(!apply_if_current(&context, &record, "account-a"));
        record.runtime_generation = context.runtime_generation;
        record.claude_session.as_mut().unwrap().thread_id = "thread-b".into();
        assert!(!apply_if_current(&context, &record, "account-a"));
        record.claude_session.as_mut().unwrap().thread_id = context.thread_id.clone();
        context.claude_account_id = None;
        assert!(!apply_if_current(&context, &record, "account-a"));
        assert_eq!(state, before);
    }

    #[test]
    fn a_reordered_push_uses_observation_or_receipt_time() {
        let (context, record) = bound_runtime();
        let account = current_push_account(&context, &record, Some("account-a")).unwrap();
        let mut state = qg::StateFile::default();
        let old = RuntimeReading::from_params(&params(95.0), 950).unwrap();
        let new = RuntimeReading::from_params(&params(30.0), 960).unwrap();
        assert!(new.apply(&mut state, account, 970));
        assert!(!old.apply(&mut state, account, 980));

        let mut delayed = params(99.0);
        delayed["providerRateLimits"] = json!({"rows": [{"id":"five_hour","observedAt":955}]});
        assert!(!RuntimeReading::from_params(&delayed, 980).unwrap().apply(&mut state, account, 990));
        assert_eq!(state.accounts[account].used_percent, 30.0);
        assert_eq!(state.accounts[account].observed_at, 960);

        delayed["providerRateLimits"]["rows"][0]["observedAt"] = json!(5000);
        let reading = RuntimeReading::from_params(&delayed, 990).unwrap();
        assert_eq!(reading.observed_at, 990);
        assert!(!reading.apply(&mut state, account, 2000));
    }
}

#[cfg(test)]
mod pull_tests {
    //! The guard's runtime scheduling against doubles.
    use super::*;
    use std::cell::{Cell, RefCell};

    #[derive(Default)]
    struct Fake {
        views: RefCell<BTreeMap<String, RuntimeView>>,
        /// Capabilities by session; a missing entry fails the lookup.
        capabilities: RefCell<BTreeMap<String, Value>>,
        lookups: RefCell<Vec<String>>,
        requests: RefCell<Vec<(String, u64, String, Value)>>,
        /// A failing method, if any.
        fail: RefCell<Option<&'static str>>,
        read: RefCell<Value>,
        elapsed: Cell<Duration>,
        capability_delay: Cell<Duration>,
        request_delay: Cell<Duration>,
    }

    impl PullRuntimes for Fake {
        fn view(&self, session: &str) -> Option<RuntimeView> {
            self.views.borrow().get(session).cloned()
        }
        fn capabilities(&self, session: &str, _generation: u64) -> Option<Value> {
            self.elapsed.set(self.elapsed.get() + self.capability_delay.get());
            self.lookups.borrow_mut().push(session.to_string());
            self.capabilities.borrow().get(session).cloned()
        }
        fn request(&self, session: &str, generation: u64, method: &str, params: Value) -> Result<Value, String> {
            self.elapsed.set(self.elapsed.get() + self.request_delay.get());
            self.requests.borrow_mut().push((session.to_string(), generation, method.to_string(), params));
            if *self.fail.borrow() == Some(method) {
                return Err("timed out".into());
            }
            Ok(if method == WATCH_METHOD { json!({"watching": true}) } else { self.read.borrow().clone() })
        }
    }

    const WATCHING: &str = "watching";
    const OLDER: &str = "older";
    const PAUSE: &str = "quota-guard:test-pause";

    fn guard() -> qg::Guard {
        serde_json::from_value(json!({"usedPercent": 90, "keepalive": true, "stopSubagents": false, "setBy": "owner", "setAt": "t"})).unwrap()
    }

    fn guarded(sessions: &[&str]) -> qg::StateFile {
        let mut state = qg::StateFile::default();
        for session in sessions {
            state.agents.insert(session.to_string(), guard());
        }
        state
    }

    fn view(generation: u64, in_turn: bool) -> RuntimeView {
        RuntimeView { generation, in_turn, thread_id: Some(format!("thread-{generation}")) }
    }

    fn fake(sessions: &[(&str, bool, bool)]) -> Fake {
        let fake = Fake::default();
        for (session, watches, in_turn) in sessions {
            fake.views.borrow_mut().insert(session.to_string(), view(1, *in_turn));
            let capabilities = if *watches { json!({"fiveHourRateLimits": WATCH_METHOD}) } else { json!({}) };
            fake.capabilities.borrow_mut().insert(session.to_string(), capabilities);
        }
        *fake.read.borrow_mut() = json!({
            "rateLimits": {"primary": {"usedPercent": 40, "usedPercentExact": 40.5, "windowDurationMins": 300, "resetsAt": 99_999}},
            "providerRateLimits": {"version": 1, "rows": [{"id": "five_hour", "usedPercent": 40.5, "observedAt": 990, "windowMinutes": 300}]},
        });
        fake
    }

    fn accounts(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs.iter().map(|(session, account)| (session.to_string(), account.to_string())).collect()
    }

    fn methods(fake: &Fake) -> Vec<(String, String)> {
        fake.requests.borrow().iter().map(|(session, _, method, _)| (session.clone(), method.clone())).collect()
    }

    fn paused() -> qg::StateFile {
        let mut state = guarded(&[OLDER]);
        let now = chrono::DateTime::from_timestamp(1_000, 0).unwrap();
        state.observe("b", 99.0, Some(20_000), 1_000, "runtime");
        let observation = state.should_trip(OLDER, "b", 1_000).unwrap();
        state.trip(OLDER, "b", PAUSE, &observation, 60, now);
        assert!(state.placed(OLDER, now));
        state
    }

    #[test]
    fn an_unreadable_pause_is_checked_again_before_sending_keepalives() {
        let dir = std::env::temp_dir().join(format!("cutex-qg-pause-{}", uuid::Uuid::new_v4()));
        let store = qg::Store::at(dir.join("state.json"));
        store.with_state(|state| *state = paused()).unwrap();

        let lookup_failed = keepalive_target(&store, OLDER, None, 1_060, || anyhow::bail!("synthetic read error")).unwrap();
        assert!(lookup_failed.is_none());
        let state = store.snapshot().unwrap();
        let next = state.next_keepalive_at().unwrap();
        assert!(next > 1_060);
        assert_eq!(state.trips[OLDER].keepalive_failures, 0);
        assert!(state.trips[OLDER].keepalive_off.is_none());
        assert!(keepalive_target(&store, OLDER, None, next - 1, || panic!("not due")).unwrap().is_none());
        assert!(keepalive_target(&store, OLDER, None, next, || Ok(Some(PAUSE.into()))).unwrap().is_some());
        assert!(keepalive_target(&store, OLDER, None, next, || Ok(Some("owner-pause".into()))).unwrap().is_none());
        assert!(store.snapshot().unwrap().next_keepalive_at().is_none());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn unknown_keepalive_capability_can_recover_and_explicit_absence_stops_checks() {
        let fake = fake_without_capabilities();
        let mut state = paused();
        let mut now = 1_060;
        for _ in 0..=qg::KEEPALIVE_MAX_FAILURES {
            let reason = keepalive_runtime(&fake, OLDER).unwrap_err();
            assert_eq!(reason, "capabilities_unavailable");
            state.keepalive_result(OLDER, PAUSE, "b", Ok(&json!({"sent": false, "reason": reason})), now);
            let next = state.next_keepalive_at().unwrap();
            assert!(next > now);
            now = next;
        }
        assert!(fake.requests.borrow().is_empty());
        assert_eq!(state.trips[OLDER].keepalive_failures, 0);
        fake.capabilities.borrow_mut().insert(OLDER.into(), json!({"cacheKeepalive": KEEPALIVE_METHOD}));
        assert_eq!(keepalive_runtime(&fake, OLDER), Ok((1, "thread-1".into())));
        assert_eq!(state.due_keepalives(now), vec![OLDER.to_string()]);

        fake.capabilities.borrow_mut().insert(OLDER.into(), json!({}));
        let reason = keepalive_runtime(&fake, OLDER).unwrap_err();
        assert_eq!(reason, "unsupported");
        state.keepalive_result(OLDER, PAUSE, "b", Ok(&json!({"sent": false, "reason": reason})), now);
        assert!(state.next_keepalive_at().is_none());
        assert_eq!(state.trips[OLDER].keepalive_off.as_deref(), Some("unsupported"));
    }

    fn pull_with(
        fake: &Fake,
        memory: &mut PullMemory,
        state: &qg::StateFile,
        accounts: &BTreeMap<String, String>,
        now: i64,
    ) -> Vec<(String, f64, Option<i64>, i64)> {
        let started = Instant::now();
        fake.elapsed.set(Duration::ZERO);
        super::pull_with(fake, memory, state, accounts, || {
            let elapsed = fake.elapsed.get();
            (started + elapsed, now + elapsed.as_secs() as i64)
        })
    }

    #[test]
    fn slow_watches_rotate_and_retry_from_request_completion() {
        let sessions = ["a", "b", "c", "d"];
        let adapters = sessions.map(|session| (session, true, true));
        let fake = fake(&adapters);
        *fake.fail.borrow_mut() = Some(WATCH_METHOD);
        fake.request_delay.set(PULL_TIMEOUT);
        let state = guarded(&sessions);
        let accounts = accounts(&sessions.map(|session| (session, session)));
        let mut memory = PullMemory::default();

        for (index, now) in (1_000..1_060).step_by(15).enumerate() {
            pull_with(&fake, &mut memory, &state, &accounts, now);
            assert_eq!(fake.elapsed.get(), PULL_TIMEOUT);
            assert_eq!(fake.requests.borrow().len(), index + 1);
            assert_eq!(fake.requests.borrow()[index].0, sessions[index]);
        }
        pull_with(&fake, &mut memory, &state, &accounts, 1_074);
        assert_eq!(fake.requests.borrow().len(), 4);
        pull_with(&fake, &mut memory, &state, &accounts, 1_075);
        assert_eq!(fake.requests.borrow()[4].0, "a");
    }

    #[test]
    fn slow_capabilities_and_reads_back_off_from_completion() {
        let state = guarded(&[OLDER]);
        let accounts = accounts_one();
        let fake = fake_without_capabilities();
        fake.capability_delay.set(CAPABILITY_TIMEOUT);
        let mut memory = PullMemory::default();
        let first_pass_at = 1_000;
        let capability_secs = CAPABILITY_TIMEOUT.as_secs() as i64;
        let read_pass_at = first_pass_at + capability_secs + PULL_SECS;
        pull_with(&fake, &mut memory, &state, &accounts, first_pass_at);
        pull_with(&fake, &mut memory, &state, &accounts, read_pass_at - 1);
        assert_eq!(fake.lookups.borrow().len(), 1);
        fake.capabilities.borrow_mut().insert(OLDER.into(), json!({}));
        fake.request_delay.set(PULL_TIMEOUT);
        *fake.fail.borrow_mut() = Some("account/rateLimits/read");
        pull_with(&fake, &mut memory, &state, &accounts, read_pass_at);
        let read_completed_at = read_pass_at + (CAPABILITY_TIMEOUT + PULL_TIMEOUT).as_secs() as i64;
        // The next pass can enter the capability lookup before the retry is due.
        // It checks the read throttle again at the time it would send the RPC.
        let retry_pass_at = read_completed_at + PULL_SECS - capability_secs;
        pull_with(&fake, &mut memory, &state, &accounts, retry_pass_at - 1);
        assert_eq!(fake.elapsed.get(), CAPABILITY_TIMEOUT);
        assert_eq!(fake.requests.borrow().len(), 1);
        pull_with(&fake, &mut memory, &state, &accounts, retry_pass_at);
        assert_eq!(fake.requests.borrow().len(), 2);
    }

    #[test]
    fn a_watching_adapter_is_watched_and_an_older_one_is_read_in_a_turn() {
        let fake = fake(&[(WATCHING, true, false), (OLDER, false, true)]);
        let mut memory = PullMemory::default();
        let accounts = accounts(&[(WATCHING, "a"), (OLDER, "b")]);
        let pulled = pull_with(&fake, &mut memory, &guarded(&[WATCHING, OLDER]), &accounts, 1_000);
        assert_eq!(methods(&fake), vec![
            (OLDER.into(), "account/rateLimits/read".into()),
            (WATCHING.into(), WATCH_METHOD.into()),
        ]);
        let watch = &fake.requests.borrow()[1];
        assert_eq!(watch.3, json!({"threadId": "thread-1", "intervalSeconds": PULL_SECS}));
        // Dated by the adapter's reading, not the request (review P3-2).
        assert_eq!(pulled, vec![("b".to_string(), 40.5, Some(99_999), 990)]);
    }

    #[test]
    fn reads_are_dated_no_later_than_now_and_fall_back_to_now() {
        let fake = fake(&[(OLDER, false, true)]);
        fake.read.borrow_mut()["providerRateLimits"]["rows"][0]["observedAt"] = json!(5_000);
        let mut memory = PullMemory::default();
        let accounts = accounts(&[(OLDER, "b")]);
        assert_eq!(pull_with(&fake, &mut memory, &guarded(&[OLDER]), &accounts, 1_000)[0].3, 1_000);
        fake.read.borrow_mut().as_object_mut().unwrap().remove("providerRateLimits");
        assert_eq!(pull_with(&fake, &mut memory, &guarded(&[OLDER]), &accounts, 1_060)[0].3, 1_060);
    }

    #[test]
    fn a_watch_is_renewed_only_after_the_renewal_interval_without_a_capability_lookup() {
        let fake = fake(&[(WATCHING, true, true)]);
        let mut memory = PullMemory::default();
        let accounts = accounts(&[(WATCHING, "a")]);
        let state = guarded(&[WATCHING]);
        pull_with(&fake, &mut memory, &state, &accounts, 1_000);
        pull_with(&fake, &mut memory, &state, &accounts, 1_000 + WATCH_RENEW_SECS - 1);
        assert_eq!(fake.requests.borrow().len(), 1);
        // The throttle comes before the lookup (review P3-1).
        assert_eq!(fake.lookups.borrow().len(), 1);
        pull_with(&fake, &mut memory, &state, &accounts, 1_000 + WATCH_RENEW_SECS);
        assert_eq!(methods(&fake), vec![(WATCHING.into(), WATCH_METHOD.into()); 2]);
    }

    #[test]
    fn failed_watches_reads_and_lookups_are_retried_after_the_pull_interval() {
        let fake = fake(&[(WATCHING, true, true), (OLDER, false, true)]);
        *fake.fail.borrow_mut() = Some(WATCH_METHOD);
        let mut memory = PullMemory::default();
        let accounts = accounts(&[(WATCHING, "a"), (OLDER, "b")]);
        let state = guarded(&[WATCHING, OLDER]);
        pull_with(&fake, &mut memory, &state, &accounts, 1_000);
        pull_with(&fake, &mut memory, &state, &accounts, 1_000 + PULL_SECS - 1);
        assert_eq!(fake.requests.borrow().len(), 2, "one watch and one read, no retry within the interval");
        pull_with(&fake, &mut memory, &state, &accounts, 1_000 + PULL_SECS);
        assert_eq!(fake.requests.borrow().len(), 4);

        // A runtime that does not answer its capability lookup is asked again
        // only after the interval, not on every pass.
        let fake = fake_without_capabilities();
        let mut memory = PullMemory::default();
        let accounts = accounts_one();
        let state = guarded(&[OLDER]);
        pull_with(&fake, &mut memory, &state, &accounts, 1_000);
        pull_with(&fake, &mut memory, &state, &accounts, 1_020);
        assert_eq!(fake.lookups.borrow().len(), 1);
        assert!(fake.requests.borrow().is_empty());
        fake.capabilities.borrow_mut().insert(OLDER.into(), json!({}));
        pull_with(&fake, &mut memory, &state, &accounts, 1_000 + PULL_SECS);
        assert_eq!(fake.lookups.borrow().len(), 2);
        assert_eq!(methods(&fake), vec![(OLDER.into(), "account/rateLimits/read".into())]);
        assert!(memory.capability_failures.is_empty());
    }

    fn fake_without_capabilities() -> Fake {
        let fake = fake(&[(OLDER, false, true)]);
        fake.capabilities.borrow_mut().clear();
        fake
    }

    fn accounts_one() -> BTreeMap<String, String> {
        accounts(&[(OLDER, "b")])
    }

    #[test]
    fn an_account_is_read_once_per_interval_only_in_a_turn_and_not_after_a_fresh_runtime_reading() {
        let fake = fake(&[("one", false, true), ("two", false, true), ("idle", false, false)]);
        let mut memory = PullMemory::default();
        let accounts = accounts(&[("one", "a"), ("two", "a"), ("idle", "c")]);
        let mut state = guarded(&["one", "two", "idle"]);
        assert_eq!(pull_with(&fake, &mut memory, &state, &accounts, 1_000).len(), 1);
        assert_eq!(methods(&fake), vec![("one".into(), "account/rateLimits/read".into())]);
        pull_with(&fake, &mut memory, &state, &accounts, 1_000 + PULL_SECS - 1);
        assert_eq!(fake.requests.borrow().len(), 1);
        // A runtime reading newer than the interval (a push) makes the read unnecessary.
        state.accounts.insert("a".into(), qg::Observation {
            used_percent: 41.0, reset_at: Some(99_999), observed_at: 1_050, source: "runtime".into(),
        });
        pull_with(&fake, &mut memory, &state, &accounts, 1_000 + PULL_SECS);
        assert_eq!(fake.requests.borrow().len(), 1);
        pull_with(&fake, &mut memory, &state, &accounts, 1_050 + PULL_SECS);
        assert_eq!(fake.requests.borrow().len(), 2);
    }

    #[test]
    fn tripped_and_unguarded_agents_are_left_alone() {
        let fake = fake(&[(WATCHING, true, true), (OLDER, false, true), ("unguarded", true, true)]);
        let mut memory = PullMemory::default();
        let accounts = accounts(&[(WATCHING, "a"), (OLDER, "b"), ("unguarded", "c")]);
        let mut state = guarded(&[WATCHING, OLDER]);
        for session in [WATCHING, OLDER] {
            let trip: qg::Trip = serde_json::from_value(json!({
                "state": "paused", "pauseId": "p", "account": "a", "usedPercent": 95.0, "threshold": 90, "trippedAt": 900,
            })).unwrap();
            state.trips.insert(session.into(), trip);
        }
        pull_with(&fake, &mut memory, &state, &accounts, 1_000);
        assert!(fake.requests.borrow().is_empty() && fake.lookups.borrow().is_empty());
    }

    #[test]
    fn a_new_runtime_generation_is_watched_again_and_forgotten_agents_are_dropped() {
        let fake = fake(&[(WATCHING, true, false)]);
        let mut memory = PullMemory::default();
        let accounts_map = accounts(&[(WATCHING, "a")]);
        let state = guarded(&[WATCHING]);
        pull_with(&fake, &mut memory, &state, &accounts_map, 1_000);
        fake.views.borrow_mut().insert(WATCHING.into(), view(2, false));
        pull_with(&fake, &mut memory, &state, &accounts_map, 1_010);
        let generations: Vec<u64> = fake.requests.borrow().iter().map(|request| request.1).collect();
        assert_eq!(generations, vec![1, 2]);
        assert_eq!(fake.requests.borrow()[1].3["threadId"], json!("thread-2"));
        assert_eq!(memory.watches.keys().cloned().collect::<Vec<_>>(), vec![(WATCHING.to_string(), 2)]);
        pull_with(&fake, &mut memory, &state, &BTreeMap::new(), 1_020);
        assert!(memory.watches.is_empty());
    }
}

#[cfg(test)]
mod reviewer_push_tests {
    //! Reviewer (be-review-claude, batch 90 QG-02) cases.
    use super::*;

    fn context(account: &str) -> AppServerRuntimeEventContext {
        AppServerRuntimeEventContext {
            cutex_session_id: format!("cutex.rv-qg02-{}", uuid::Uuid::new_v4()),
            thread_id: "thread-a".into(),
            runtime_generation: 3,
            runtime_backend: "claude_subscription".into(),
            claude_account_id: Some(account.into()),
            full_text_item_terminal: false,
            launched_profile: None,
            launched_profile_id: None,
            usage: Default::default(),
            schema: Default::default(),
        }
    }

    fn record(context: &AppServerRuntimeEventContext, home: &str) -> CutexSessionRecord {
        let mut record = CutexSessionRecord::new_at(
            context.cutex_session_id.clone(), None, "test-host".into(), "/test".into(), None,
            "2026-12-30T00:00:00Z".into(),
        ).unwrap();
        record.runtime_backend = cutex::session::model::CutexSessionRuntimeBackend::ClaudeSubscription;
        record.runtime_generation = context.runtime_generation;
        record.runtime_pid = Some(std::process::id());
        record.claude_session = Some(serde_json::from_value(json!({
            "deployment": {
                "python": "/test/python", "adapter_source": "/test/adapter", "claude_cli": "/test/claude",
                "claude_home": home, "tui_binary": "/test/tui"
            },
            "thread_id": context.thread_id,
            "state_dir": "/test/state",
            "model": "sonnet"
        })).unwrap());
        record
    }

    fn params(used: f64, reset: i64) -> Value {
        json!({"rateLimits":{"primary":{"usedPercent":used,"windowDurationMins":300,"resetsAt":reset}}})
    }

    /// Steady state applies; A→B→A (same generation/thread after switching back)
    /// still credits A, never B.
    #[test]
    fn rv_steady_push_applies_and_switch_back_credits_original_account() {
        let context = context("account-a");
        let mut rec = record(&context, "/test/account-a");
        let mut state = qg::StateFile::default();
        let reading = RuntimeReading::from_params(&params(40.0, 5000), 1000).unwrap();
        let account = current_push_account(&context, &rec, Some("account-a")).expect("steady push");
        assert!(reading.apply(&mut state, account, 1001));
        assert_eq!(state.accounts["account-a"].used_percent, 40.0);
        assert_eq!(state.accounts["account-a"].observed_at, 1000);
        assert_eq!(state.accounts["account-a"].source, "runtime");

        // Switched to B and back to A (same generation/thread retained).
        rec.claude_session.as_mut().unwrap().deployment.claude_home = "/test/account-b".into();
        let late = RuntimeReading::from_params(&params(60.0, 5000), 1100).unwrap();
        assert!(current_push_account(&context, &rec, Some("account-b")).is_none());
        rec.claude_session.as_mut().unwrap().deployment.claude_home = "/test/account-a".into();
        let account = current_push_account(&context, &rec, Some("account-a")).unwrap();
        assert!(late.apply(&mut state, account, 1200));
        assert!(!state.accounts.contains_key("account-b"));
        // Retired records never accept pushes.
        rec.retired_at = Some("2026-12-30T01:00:00Z".into());
        if rec.is_retired() {
            assert!(current_push_account(&context, &rec, Some("account-a")).is_none());
        }
    }

    /// A deferred callback keeps its receipt time: a pull reading taken after the
    /// push was received (but before the callback ran) is never overwritten.
    #[test]
    fn rv_deferred_push_does_not_override_newer_pull() {
        let mut state = qg::StateFile::default();
        let push = RuntimeReading::from_params(&params(95.0, 5000), 990).unwrap();
        // Base recorded a push at processing time (1010) and would replace the pull.
        assert!(state.observe("account-a", 20.0, Some(5000), 1000, "usage"));
        assert!(!push.apply(&mut state, "account-a", 1010));
        assert_eq!(state.accounts["account-a"].used_percent, 20.0);
        assert_eq!(state.accounts["account-a"].source, "usage");
        // A push received after the pull still applies.
        let fresh = RuntimeReading::from_params(&params(25.0, 5000), 1005).unwrap();
        assert!(fresh.apply(&mut state, "account-a", 1010));
        assert_eq!(state.accounts["account-a"].used_percent, 25.0);
    }

    /// No reset time keeps working; a window that reset between receipt and
    /// processing is not recorded; usedPercentExact wins; non-300 windows ignored.
    #[test]
    fn rv_reading_edges() {
        let mut state = qg::StateFile::default();
        let none = RuntimeReading::from_params(
            &json!({"rateLimits":{"primary":{"usedPercent":10.0,"windowDurationMins":300}}}), 100).unwrap();
        assert!(none.apply(&mut state, "a", 110));
        let stale = RuntimeReading::from_params(&params(50.0, 1000), 900).unwrap();
        assert!(!stale.apply(&mut state, "b", 1000));
        let exact = RuntimeReading::from_params(
            &json!({"rateLimits":{"primary":{"usedPercent":91,"usedPercentExact":90.6,"windowDurationMins":300,"resetsAt":5000}}}), 100).unwrap();
        assert_eq!(exact.used_percent, 90.6);
        assert!(RuntimeReading::from_params(
            &json!({"rateLimits":{"primary":{"usedPercent":10,"windowDurationMins":10080}}}), 100).is_none());
        // Non rate-limit notifications produce no reading.
        let other = AppServerEvent::Notification(cutex::app_server::protocol::RpcNotification {
            method: "turn/started".into(), params: Some(json!({})), raw: json!({}) });
        assert!(RuntimeReading::receive(&other).is_none());
    }

    fn wait_for(store: &qg::Store, account: &str, used: f64) -> bool {
        for _ in 0..100 {
            if store.snapshot().ok().and_then(|s| s.accounts.get(account).map(|o| o.used_percent)) == Some(used) {
                return true;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        false
    }

    /// End to end through the session store and the observe thread: a bound push
    /// lands on the connection's account; after the record moves to another
    /// account home, a late push from the old connection is not recorded anywhere.
    #[test]
    fn rv_observe_runtime_end_to_end() {
        let home = super::super::test_home::IsolatedTestHome::new_private("rv-qg02").unwrap();
        let claude_a = home.root().join("claude-a");
        std::fs::create_dir_all(&claude_a).unwrap();
        let mut ctx = context("placeholder");
        let rec = record(&ctx, claude_a.to_str().unwrap());
        let bound = claude_accounts::session_account_id(&claude_accounts::load_cached(), &rec)
            .filter(|id| id != "removed:unresolved").expect("connect-time account");
        ctx.claude_account_id = Some(bound.clone());
        let mut sessions = cutex::session::store::load_cutex_session_store().unwrap();
        sessions.sessions.insert(ctx.cutex_session_id.clone(), rec.clone());
        cutex::session::store::save_cutex_session_store(&sessions).unwrap();
        let store = qg::Store::open_default().unwrap();
        store.with_state(|state| {
            state.agents.insert(ctx.cutex_session_id.clone(), serde_json::from_value(json!(
                {"usedPercent": 90, "keepalive": false, "stopSubagents": false, "setBy": "owner", "setAt": "t"})).unwrap());
        }).unwrap();
        let now = Utc::now().timestamp();
        let reset = now + 3600;

        let first = RuntimeReading::from_params(&params(10.0, reset), now).unwrap();
        observe_runtime(&ctx, first);
        assert!(wait_for(&store, &bound, 10.0), "bound push was not recorded");

        // The record now names another account home (offline switch + relaunch).
        let mut switched = rec.clone();
        switched.claude_session.as_mut().unwrap().deployment.claude_home =
            claude_accounts::homes_root().unwrap().join("ca-rvother");
        let mut sessions = cutex::session::store::load_cutex_session_store().unwrap();
        sessions.sessions.insert(ctx.cutex_session_id.clone(), switched.clone());
        cutex::session::store::save_cutex_session_store(&sessions).unwrap();
        let other = claude_accounts::session_account_id(&claude_accounts::load_cached(), &switched).unwrap();
        assert_ne!(other, bound);
        let late = RuntimeReading::from_params(&params(70.0, reset), now + 1).unwrap();
        observe_runtime(&ctx, late);
        std::thread::sleep(Duration::from_millis(1500));
        let state = store.snapshot().unwrap();
        assert_eq!(state.accounts[&bound].used_percent, 10.0);
        assert!(!state.accounts.contains_key(&other), "late push credited to the new account");
        drop(home);
    }
}

//! Agent pause at the next tool boundary (r276, docs/agent-pause.md).
//!
//! The pause itself stays the durable admission gate in AskState
//! (`asks::agent_pause`). This module tells the live runtime about it: a
//! runtime that offers a tool gate (claude-r37 `claude/toolGate/set`;
//! cute-codex `toolGateVersion` >= 1, bound `thread/toolGate/set`) holds the
//! agent's next tool call until resume,
//! inside the running turn. Level-triggered on the scheduler tick: every
//! online session's wanted state (paused or not) is pushed once per runtime
//! generation, so pause, resume, a reconnect and a daemon restart all
//! converge without per-route plumbing. Held calls come back as
//! `claude/toolGate/changed` / `thread/toolGate/changed` and are kept on the
//! pause (`held`). DSH/Kimi have no gate: they pause at the end of the turn.
//! V2 also holds new goal and mailbox turns, independently of the tool
//! boundary. A project pause lets the current turn finish using its tools.

mod ack;
mod schedule;
mod resume;

pub(super) fn start_resume_workers() { resume::start(); }

pub(crate) use schedule::Push;
use schedule::{Decision, Demand, Schedule};
#[cfg(test)]
use schedule::RETRY;
use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use chrono::Utc;
use cutex::platform::lock_accounting::checked_operation;
use cutex::asks::store::{AskStore, HeldToolCall};
use cutex::asks::automatic_gate::{self, Status};
use serde_json::Value;
#[cfg(test)]
use serde_json::json;

pub(crate) const CLAUDE_SET: &str = "claude/toolGate/set";
pub(crate) const CLAUDE_CHANGED: &str = "claude/toolGate/changed";
pub(crate) const CODEX_CHANGED: &str = "thread/toolGate/changed";


#[derive(Default)]
struct Pushed {
    /// session -> (runtime generation, tools held, automatic turns held).
    confirmed: HashMap<String, (Option<u64>, bool, bool)>,
    stamps: HashMap<String, uuid::Uuid>,
    last_resume: HashMap<String, Instant>,
    // A lost RPC or deferred receipt invalidates confirmed, but the runtime
    // can already be reporting held calls for this same occurrence.
    occurrences: HashMap<String, Occurrence>,
    /// A connection published during an RPC invalidates its acknowledgement.
    revision: u64,
    schedule: Schedule,
}

#[derive(Default)]
struct Occurrence {
    generation: Option<u64>,
    // Only the calls present at replacement can belong to the old runtime.
    stale: Vec<HeldToolCall>,
}

fn pushed() -> &'static Mutex<Pushed> {
    static PUSHED: OnceLock<Mutex<Pushed>> = OnceLock::new();
    PUSHED.get_or_init(Default::default)
}

// r290 P9: another observer/CLI process can set the shared native gate. Keep
// notifications separate from the push mutex: its owner may be waiting for
// precisely this connection's RPC response. No IO occurs under this lock.
fn observed_gates() -> &'static Mutex<HashMap<String, bool>> {
    static OBSERVED: OnceLock<Mutex<HashMap<String, bool>>> = OnceLock::new();
    OBSERVED.get_or_init(Default::default)
}

fn observe_gate(session: &str, held: bool) {
    if let Ok(mut observed) = observed_gates().lock() {
        observed.insert(session.into(), held);
    }
}

// r290 P9: every new control connection starts with its capable runtime's
// tool gate closed, before bridge/observer publication. The scheduler then
// applies current owner intent; this also covers a pause racing readiness.
pub(crate) fn prepare_before_publish(
    session: &str,
    thread: &str,
    generation: u64,
    handle: &cutex::app_server::client::AppServerHandle,
    claude: bool,
) -> anyhow::Result<()> {
    let version = handle.initialize_response().and_then(|value| value.get("toolGateVersion"))
        .and_then(Value::as_u64).unwrap_or(0);
    let supported = if claude {
        handle.request_with_timeout("claude/capabilities", serde_json::json!({}), Duration::from_secs(10))?
            .get("toolGate").and_then(Value::as_str) == Some(CLAUDE_SET)
    } else {
        if version < 2 {
            eprintln!("automatic_turn_gate_unsupported: {session} generation {generation}, Native toolGateVersion={version}; goal and child-message wakes retain legacy behavior");
        }
        version >= 1
    };
    prepare_before_publish_with(session, supported, || {
        let method = if claude { CLAUDE_SET } else { "thread/toolGate/set" };
        let mut params = if claude {
            serde_json::json!({"threadId":thread,"held":true})
        } else {
            serde_json::json!({"version":1,"ownerId":session,"threadId":thread,
                               "runtimeGeneration":generation,"held":true})
        };
        if !claude && version >= 2 {
            params["automaticTurnsHeld"] = Value::Bool(true);
        }
        let reply = handle.request_with_timeout(method, params, Duration::from_secs(10))?;
        if !claude && version >= 2 {
            anyhow::ensure!(reply["threadId"] == thread && reply["held"] == true
                && reply["automaticTurnsHeld"] == true
                && reply["gateRevision"].as_str().is_some_and(|s| uuid::Uuid::parse_str(s).is_ok()),
                "invalid Native startup gate acknowledgement");
        }
        Ok(())
    })
}

// r290 P9: failures never publish a successfully prepared connection, and
// an old cached open state must not suppress reconciliation of this gate.
fn prepare_before_publish_with(
    session: &str, supported: bool, close: impl FnOnce() -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    if !supported { return Ok(()); } // Historical pins without a tool gate stay on their turn-end contract.
    close()?;
    let mut state = pushed().lock().map_err(|_| anyhow::anyhow!("tool gate state poisoned"))?;
    state.revision = state.revision.wrapping_add(1);
    state.confirmed.remove(session);
    state.occurrences.insert(session.to_owned(), Occurrence::default());
    state.schedule.forget(session);
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Pass { Regular, Recovery }

// Only a miss before the first batch can authorize a recovery. No rows,
// intents, authority or file guards survive the scheduler's sleep.
pub(super) struct DeferredProjection(AskStore);

pub(super) fn reconcile(
    store: &AskStore,
    runtime: &super::asks_runtime::ManagementAskRuntime,
    pass: Pass,
) -> anyhow::Result<Option<DeferredProjection>> {
    reconcile_pass(store, &mut |session, held, automatic, generation, workflow, stamp| {
        push(runtime, session, held, automatic, generation, workflow, stamp)
    }, Instant::now, pass)
}

/// Use part of the existing scheduler sleep for one fresh projection.
/// Never start a second batch, repeat the retry loop or move the next
/// drive later by the time spent on a short recovery.
pub(super) fn finish_tick(
    interval: Duration,
    deferred: Option<DeferredProjection>,
    recover: impl FnOnce(&AskStore),
) {
    let mut remaining = interval;
    if let Some(DeferredProjection(store)) = deferred {
        let start = Instant::now();
        checked_operation!(RetrySleep, std::thread::sleep(interval / 4));
        recover(&store);
        remaining = interval.saturating_sub(start.elapsed());
    }
    if !remaining.is_zero() {
        checked_operation!(RetrySleep, std::thread::sleep(remaining));
    }
}

#[cfg(test)]
fn reconcile_with(
    store: &AskStore,
    push: &mut dyn FnMut(&str, bool) -> anyhow::Result<Push>,
    now: Instant,
) -> anyhow::Result<()> {
    reconcile_bound(store, &mut |session, held, _, _, _| push(session, held), || now)
}

// A lost projection otherwise costs a whole scheduler tick, including
// delegation and presence work. Retry only before selecting any session.
// Every probe has dropped its snapshot, file locks and authority fence.
fn project_with_retry<T>(
    mut probe: impl FnMut() -> anyhow::Result<Option<T>>,
    clock: impl Fn() -> Instant,
) -> anyhow::Result<Option<T>> {
    let deadline = clock() + Duration::from_millis(125);
    let first = probe()?;
    if first.is_some() || pushed().lock().map_err(|_| anyhow::anyhow!("tool gate state poisoned"))?
        .occurrences.is_empty() {
        return Ok(first);
    }
    // An idle scheduler with no known runtime never polls an empty store.
    for delay in [8, 16, 32, 48] {
        let wait = Duration::from_millis(delay);
        if clock() + wait >= deadline { break; }
        checked_operation!(RetrySleep, std::thread::sleep(wait));
        if clock() >= deadline { break; }
        if let Some(rows) = probe()? {
            return Ok(Some(rows));
        }
    }
    Ok(None)
}

// A deferred Native admission sent no set. Before spending another slot
// require the same online generation, receipt and unpaused project. The
// adapter must still inspect a new token and perform final admission.
fn same_reopen(store: &AskStore, id: &str, demand: &Demand) -> anyhow::Result<bool> {
    let Some(generation) = demand.generation else { return Ok(false) };
    let Some(row) = cutex::session::store::shared_session_row(id)? else { return Ok(false) };
    if row.runtime_generation != generation || row.workspace_migration_id.is_some()
        || row.claude_session.is_some() || row.dsh_session.is_some() {
        return Ok(false);
    }
    Ok(automatic_gate::try_inspect(store, |state, roster| {
        state.presence.get(id).is_some_and(|p| p.online && p.runtime_generation == Some(generation)
            && automatic_gate::stamp(p) == Some(demand.stamp))
            && !cutex::asks::pause_admission::is_paused_in(state, roster, id)
    })? == Some(true))
}

#[cfg(test)]
fn reconcile_bound(
    store: &AskStore,
    push: &mut dyn FnMut(&str, bool, bool, Option<u64>, Option<u64>) -> anyhow::Result<Push>,
    clock: impl Fn() -> Instant,
) -> anyhow::Result<()> {
    reconcile_stamped(store, &mut |id, held, automatic, generation, workflow, _|
        push(id, held, automatic, generation, workflow), clock)
}

#[cfg(test)]
fn reconcile_stamped(
    store: &AskStore,
    push: &mut dyn FnMut(&str, bool, bool, Option<u64>, Option<u64>, Option<uuid::Uuid>) -> anyhow::Result<Push>,
    clock: impl Fn() -> Instant,
) -> anyhow::Result<()> {
    reconcile_pass(store, push, clock, Pass::Regular).map(drop)
}

fn reconcile_pass(
    store: &AskStore,
    push: &mut dyn FnMut(&str, bool, bool, Option<u64>, Option<u64>, Option<uuid::Uuid>) -> anyhow::Result<Push>,
    clock: impl Fn() -> Instant,
    pass: Pass,
) -> anyhow::Result<Option<DeferredProjection>> {
    let projected_at = Instant::now();
    // r290 P9: include current project membership once its running turn ends.
    // Project afterTurn must still let that turn finish; an individual pause
    // remains a tool-boundary hold. A busy authority fence sends no open IO.
    let probe = || automatic_gate::try_inspect(store, |state, roster| {
        let mut rows: Vec<_> = state.presence.iter()
            .filter(|(id, presence)| presence.online || (automatic_gate::needs_barrier(presence)
                && cutex::asks::pause_admission::is_paused_in(state,roster,id)))
            .map(|(session, presence)| {
                let paused = cutex::asks::pause_admission::is_paused_in(state, roster, session);
                (session.clone(), presence.runtime_generation,
                    presence.agent_pause.is_some() || (!presence.busy && paused), paused, None,
                    paused.then(|| automatic_gate::pending(state, session, roster)).flatten(),
                    automatic_gate::stamp(presence),
                    presence.agent_pause.as_ref().map(|a| a.held.clone()).unwrap_or_default())
            })
            .collect();
        // Hidden steps never enter agent_list. A bound Ask lease gives the
        // scheduler a generation fence without making the session routable.
        for (session, lease) in &state.leases {
            if state.presence.get(session).is_some_and(|p| p.online || (automatic_gate::needs_barrier(p)
                && cutex::asks::pause_admission::is_paused_in(state,roster,session))) {
                continue;
            }
            let Some(held) = cutex::workflows::asks_bridge::workflow_gate(state, session, lease) else {
                continue;
            };
            let generation = Some(lease.runtime_generation);
            let paused = cutex::asks::pause_admission::is_paused_in(state, roster, session);
            rows.push((session.clone(), generation, held || paused, held || paused, generation, None, None, Vec::new()));
        }
        rows
    });
    let rows = match pass {
        Pass::Regular => project_with_retry(probe, &clock)?,
        Pass::Recovery => probe()?,
    };
    let Some(mut rows) = rows else {
        let retry = pass == Pass::Regular && !pushed().lock()
            .map_err(|_| anyhow::anyhow!("tool gate state poisoned"))?.occurrences.is_empty();
        return Ok(retry.then(|| DeferredProjection(store.clone())));
    };
    // Read each store once, outside the roster and pause fences. Unknown
    // maintenance state must never be interpreted as permission to open.
    let maintenance = cutex::maintenance::automatic_turn_holds(rows.iter().map(|r| r.0.as_str()));
    let migrating = cutex::session::store::with_cutex_session_store(|sessions| {
        rows.iter().filter(|r| sessions.sessions.get(&r.0)
            .is_some_and(|s| s.workspace_migration_id.is_some()))
            .map(|r| r.0.clone()).collect::<std::collections::HashSet<_>>()
    })?;
    // r290 P9: a newly closed gate from another process invalidates our old
    // open confirmation. A matching acknowledgement causes no retry loop.
    // Release the notification mutex before taking the push mutex or doing IO.
    let observed = {
        let mut notifications = observed_gates().lock()
            .map_err(|_| anyhow::anyhow!("observed tool gate state poisoned"))?;
        std::mem::take(&mut *notifications)
    };
    let mut pushed = pushed().lock().map_err(|_| anyhow::anyhow!("tool gate state poisoned"))?;
    for (session, held) in observed {
        if pushed.confirmed.get(&session).is_some_and(|(_, known, _)| *known != held)
            || pushed.schedule.reply_conflicts(&session, held) {
            pushed.confirmed.remove(&session);
            pushed.schedule.forget(&session);
        }
    }
    // Offline or gone: forget, the next runtime occurrence is pushed afresh.
    {
        let live: std::collections::HashSet<_> = rows.iter().map(|row| row.0.as_str()).collect();
        pushed.confirmed.retain(|session, _| live.contains(session.as_str()));
        pushed.occurrences.retain(|session, _| live.contains(session.as_str()));
        pushed.stamps.retain(|session, _| live.contains(session.as_str()));
        pushed.schedule.retain(|session| live.contains(session));
        pushed.last_resume.retain(|_, at| *at >= projected_at);
    }
    let now = clock();
    // Projection retries have their own deadline. A slow read must not
    // reduce an otherwise fast batch to its first unconditional attempt.
    let mut batch = pushed.schedule.begin(&mut rows, |row| row.0.as_str(), now);
    // A pause may still need a close or its acknowledgement. Share the
    // existing priority slot with resumed sessions, never add a new slot.
    let priority = rows.iter().position(|(id, generation, want, paused, workflow, pending, stamp, _)| {
        let automatic = *paused || migrating.contains(id) || maintenance.as_ref().map_or(true, |m| m.contains(id));
        let reopening = !automatic && stamp.is_some_and(|stamp| {
            pushed.confirmed.get(id) != Some(&(*generation, *want, false))
                || pushed.stamps.get(id).copied().unwrap_or_default() != stamp
        });
        (pending.is_some() || reopening) && !pushed.schedule.cooling_down(id, &Demand {
            generation: *generation, tools: *want, automatic,
            workflow_generation: *workflow, pending: pending.clone(), stamp: stamp.unwrap_or_default(),
        }, now)
    }).filter(|i| *i > 0);
    if pushed.schedule.promote_control(&mut batch, priority.map(|i| rows[i].0.as_str())) {
        rows[..=priority.expect("promoted session")].rotate_right(1);
    }
    drop(pushed);
    let mut local_replies = Vec::new();
    for (session, generation, want, paused, workflow_generation, pending, stamp, held) in rows {
        let automatic = paused || migrating.contains(&session) || maintenance.as_ref().map_or(true, |m| m.contains(&session));
        let mut state = self::pushed().lock().map_err(|_| anyhow::anyhow!("tool gate state poisoned"))?;
        if state.last_resume.contains_key(&session) { continue; }
        let Some(_flight) = resume::Flight::claim(&session) else { continue };
        let previous = state.confirmed.get(&session).copied();
        let clearing_receipt = !automatic && stamp.is_some();
        let open_stamp = stamp.filter(|_| !automatic && !want);
        let stamp = stamp.unwrap_or_default();
        let dirty = pending.is_some() || state.stamps.get(&session).copied().unwrap_or_default() != stamp;
        if !dirty && previous == Some((generation, want, automatic)) {
            continue;
        }
        let demand = Demand { generation, tools: want, automatic, workflow_generation, pending, stamp };
        match state.schedule.attempt(&mut batch, &session, &demand, clock()) {
            Decision::Backoff => continue,
            Decision::Yield => break,
            Decision::Push => {}
        }
        let pending = &demand.pending;
        let revision = state.revision;
        // attempt has discarded acknowledgements for a different demand.
        let reply = state.schedule.reply(&session);
        // A cold cache after management restart does not prove replacement.
        // Track generation changes independently of the success cache.
        let occurrence = state.occurrences.entry(session.clone())
            .or_insert_with(|| Occurrence { generation, stale: Vec::new() });
        if occurrence.generation != generation {
            occurrence.generation = generation;
            occurrence.stale = held;
        }
        let stale = occurrence.stale.clone();
        // A superseded intent or a failed durable write cannot leave an
        // earlier open in the cache once this RPC might have closed it.
        state.confirmed.remove(&session);
        drop(state);
        let mut send = || push(&session, want, automatic, generation, workflow_generation, open_stamp);
        let mut result = reply.map_or_else(&mut send, Ok);
        if clearing_receipt && !want && workflow_generation.is_none()
            && result.as_ref().is_err_and(cutex::asks::pause_admission::is_deferred)
            && batch.can_retry_open(clock())
        {
            checked_operation!(RetrySleep, std::thread::sleep(Duration::from_millis(12)));
            if batch.can_retry_open(clock()) && same_reopen(store, &session, &demand).unwrap_or_else(|e| {
                eprintln!("agent pause: deferred gate recheck of {session} failed: {e:#}");
                false
            }) {
                let mut state = self::pushed().lock().map_err(|_| anyhow::anyhow!("tool gate state poisoned"))?;
                if state.revision == revision
                    && state.schedule.attempt(&mut batch, &session, &demand, clock()) == Decision::Push {
                    drop(state);
                    result = send();
                }
            }
        }
        let mut pushed = self::pushed().lock().map_err(|_| anyhow::anyhow!("tool gate state poisoned"))?;
        if revision != pushed.revision {
            pushed.confirmed.remove(&session);
            continue;
        }
        match result {
            Ok(outcome) => {
                drop(pushed);
                if want || !stale.is_empty() || pending.is_some() || previous.is_none_or(|(old, _, _)| old != generation) {
                    let current = ack::record(store, &session, &demand, &stale, outcome);
                    if !matches!(current, Ok(Some(true))) {
                        let finished = clock();
                        let mut attempts = 0;
                        let mut cache = self::pushed().lock().map_err(|_| anyhow::anyhow!("tool gate state poisoned"))?;
                        if cache.revision == revision {
                            match current {
                                Ok(None) => {
                                    if reply.is_none() && pending.is_some() && outcome == Push::Set {
                                        local_replies.push(ack::LocalReply {
                                            session: session.clone(), demand: demand.clone(), revision,
                                        });
                                    }
                                    attempts = cache.schedule.defer_reply(&session, demand, outcome, finished);
                                }
                                Ok(Some(_)) => cache.schedule.forget(&session),
                                Err(_) => cache.schedule.failed(session.clone(), demand, dirty || clearing_receipt, finished),
                            }
                        }
                        // A blocked stderr must not keep a gate reservation or the shared cache.
                        drop(cache);
                        drop(_flight);
                        if let Err(error) = current {
                            eprintln!("agent pause: tool gate reply of {session} not recorded: {error:#}");
                        } else if attempts == 3 || (attempts != 0 && attempts % 64 == 0) {
                            eprintln!("agent pause: gate acknowledgement of {session} still busy after {attempts} attempts");
                        }
                        continue;
                    }
                }
                let mut pushed = self::pushed().lock().map_err(|_| anyhow::anyhow!("tool gate state poisoned"))?;
                if pushed.revision == revision {
                    pushed.confirm(session, &demand, outcome);
                }
            }
            Err(error) if cutex::asks::pause_admission::is_deferred(&error) => {
                // No set was sent. Keep the gate unconfirmed and retry on
                // a future scheduler pass with a new token and new checks.
                // Never enter the transport failure cooldown for contention.
                pushed.confirmed.remove(&session);
            }
            Err(error) => {
                // A lost reply may have changed either gate. Never trust the
                // previous value, even if the next desired state matches it.
                pushed.confirmed.remove(&session);
                pushed.schedule.failed(session.clone(), demand, dirty || clearing_receipt, clock());
                drop(pushed);
                drop(_flight);
                eprintln!("agent pause: tool gate of {session} not set: {error:#}");
            }
        }
    }
    ack::finish(store, local_replies);
    Ok(None)
}

fn push(runtime: &super::asks_runtime::ManagementAskRuntime, session: &str, held: bool, automatic: bool, generation: Option<u64>, workflow_generation: Option<u64>, open_stamp: Option<uuid::Uuid>) -> anyhow::Result<Push> {
    let record = require_record(cutex::session::store::shared_session_row(session))?;
    anyhow::ensure!(generation == Some(record.runtime_generation), "gate generation changed");
    if let Some(expected) = workflow_generation {
        anyhow::ensure!(record.created_by == Some(cutex::session::model::SessionCreatedBy::System)
            && !record.agent_enabled && record.is_active() && record.runtime_generation == expected
            && !cutex::agent_management::agent_execution_blocked(&record), "workflow runtime changed");
    }
    if record.claude_session.is_some() {
        return super::asks_claude::set_tool_gate(session, held, generation)
            .map(|outcome| if outcome == Push::Set {Push::Legacy} else {outcome});
    }
    if record.dsh_session.is_some() {
        // DSH / Kimi: no tool gate; the pause takes effect at the end of the turn.
        return Ok(Push::Unsupported);
    }
    runtime.set_native_tool_gate(session, held, automatic, record.runtime_generation, open_stamp, None)
}

fn require_record<T>(record:anyhow::Result<Option<T>>)->anyhow::Result<T> {
    record?.ok_or_else(|| anyhow::anyhow!("online gate runtime record missing"))
}

/// The held calls of a `claude/toolGate/changed` / `thread/toolGate/changed` for this session's
/// bound thread. A Codex sub-agent thread's call (its own `threadId`) keeps that id as `agentId`.
pub(crate) fn held_from(thread_id: &str, params: &Value) -> Option<Vec<HeldToolCall>> {
    if params.get("threadId").and_then(Value::as_str) != Some(thread_id) {
        return None;
    }
    let rows = params.get("waiting")?.as_array()?;
    Some(rows.iter().filter_map(|row| {
        let text = |key: &str| row.get(key).and_then(Value::as_str).filter(|v| !v.is_empty() && v.len() <= 256).map(str::to_string);
        let since = row.get("sinceMs").and_then(Value::as_i64)
            .and_then(chrono::DateTime::from_timestamp_millis)
            .unwrap_or_else(Utc::now);
        Some(HeldToolCall {
            call_id: text("callId")?,
            tool: text("tool")?,
            turn_id: text("turnId"),
            agent_id: text("agentId").or_else(|| text("threadId").filter(|id| id != thread_id)),
            since: since.to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        })
    }).take(cutex::asks::agent_pause::MAX_HELD).collect())
}

/// Runtime event: keep the held calls on the pause.
pub(crate) fn note_changed(session: &str, thread_id: &str, params: Option<&Value>) {
    let Some(held) = params.and_then(|params| held_from(thread_id, params)) else {
        return;
    };
    // r290 P9: a valid bound notification also reconciles cross-process gate
    // changes when no individual pause exists (there is no held list to save).
    if let Some(held) = params.and_then(|params| params.get("held")).and_then(Value::as_bool) {
        observe_gate(session, held);
    }
    let result = AskStore::open_default().and_then(|store| store.with_state(|state| {
        cutex::asks::agent_pause::note_held(state, session, held, Utc::now())
    }));
    if let Err(error) = result {
        eprintln!("agent pause: held tool calls of {session} not recorded: {error:#}");
    }
}


#[cfg(test)]
mod tests {
    // Fixtures that replace HOME enter a private process before serial().
    // The gate cache lock does not protect other modules' default SQLite reads.
    mod ack_tests;
    mod projection_tests;
    mod resume_tests;
    mod resume_signal_tests;
    use super::*;
    use cutex::asks::store::{AgentPausePhase, Presence};

    const S: &str = "cutex.gate";

    fn store(name: &str) -> AskStore {
        AskStore::at(std::env::temp_dir().join(format!("cutex-{name}-{}", uuid::Uuid::new_v4())))
    }

    fn online(store: &AskStore, generation: u64, busy: bool) {
        store.with_state(|state| {
            let presence = state.presence.entry(S.into()).or_insert_with(Presence::default);
            presence.online = true;
            presence.busy = busy;
            presence.runtime_generation = Some(generation);
        }).unwrap();
    }

    fn pause(store: &AskStore) -> serde_json::Value {
        store.with_state(|state| cutex::asks::agent_pause::pause(state, S, "owner", None, Utc::now())).unwrap()
    }

    fn agent_pause(store: &AskStore) -> Option<cutex::asks::store::AgentPause> {
        store.inspect(|state| state.presence.get(S).and_then(|p| p.agent_pause.clone())).unwrap()
    }

    fn reset() {
        observed_gates().lock().unwrap().clear();
        *pushed().lock().unwrap() = Pushed::default();
    }

    #[test]
    fn timed_gate_reconciliation_defers_busy_read_and_ack_without_caching() {
        let _serial = serial();
        reset();
        let store = store("gate-busy");
        online(&store, 7, false);
        pause(&store);
        let lock = || {
            let file = std::fs::OpenOptions::new().read(true).write(true)
                .open(store.dir().join("asks-v1.lock")).unwrap();
            fs2::FileExt::lock_exclusive(&file).unwrap();
            file
        };
        let now = Instant::now();
        let writer = lock();
        let (tx, rx) = std::sync::mpsc::channel();
        let reader = store.clone();
        let worker = std::thread::spawn(move || {
            reconcile_with(&reader, &mut |_, _| panic!("read deferred"), now).unwrap();
            tx.send(()).unwrap();
        });
        rx.recv_timeout(Duration::from_secs(5)).unwrap();
        drop(writer);
        worker.join().unwrap();
        // A shared Ask lock permits every projection but prevents an
        // exclusive receipt update. Three busy writes cost just one RPC.
        let blocker = std::fs::OpenOptions::new().read(true).write(true)
            .open(store.dir().join("asks-v1.lock")).unwrap();
        fs2::FileExt::lock_shared(&blocker).unwrap();
        let calls = std::cell::Cell::new(0);
        let tick = |ms| reconcile_with(&store, &mut |_, held| {
            assert!(held);
            calls.set(calls.get() + 1);
            Ok(Push::Set)
        }, now + Duration::from_millis(ms)).unwrap();
        for ms in [0, 250, 500] {
            tick(ms);
            assert_eq!(calls.get(), 1);
            assert!(!pushed().lock().unwrap().confirmed.contains_key(S));
            assert_eq!(agent_pause(&store).unwrap().automatic_turn_gate, Some(Status::Pending));
        }
        drop(blocker);
        tick(749);
        assert_eq!(agent_pause(&store).unwrap().phase, AgentPausePhase::Pausing);
        tick(750);
        assert_eq!(agent_pause(&store).unwrap().phase, AgentPausePhase::Paused);
        assert_eq!(agent_pause(&store).unwrap().automatic_turn_gate, Some(Status::Confirmed));
        assert_eq!(calls.get(), 1);
    }

    #[test]
    fn deferred_gate_ack_is_discarded_on_resume_replacement_or_reconnect() {
        if crate::cli_app::test_home::runs_in_private_process(
            "cli_app::tool_gate::tests::deferred_gate_ack_is_discarded_on_resume_replacement_or_reconnect",
        ) { return; }
        let _serial = serial();
        for change in ["resume", "replace", "reconnect"] {
            reset();
            let store = store("gate-deferred-ack");
            online(&store, 7, false);
            pause(&store);
            let now = Instant::now();
            let mut writer = None;
            reconcile_with(&store, &mut |_, held| {
                assert!(held);
                let file = std::fs::OpenOptions::new().read(true).write(true)
                    .open(store.dir().join("asks-v1.lock")).unwrap();
                fs2::FileExt::lock_exclusive(&file).unwrap();
                writer = Some(file);
                Ok(Push::Set)
            }, now).unwrap();
            drop(writer);
            assert_eq!(pushed().lock().unwrap().schedule.reply(S), Some(Push::Set));
            if change == "reconnect" {
                prepare_before_publish_with(S, true, || Ok(())).unwrap();
            } else {
                store.with_state(|s| cutex::asks::agent_pause::resume(s, S)).unwrap();
                if change == "replace" { pause(&store); }
            }
            let mut calls = vec![];
            reconcile_with(&store, &mut |_, held| {
                calls.push(held);
                anyhow::bail!("new demand has no reply")
            }, now + Duration::from_millis(250)).unwrap();
            assert_eq!(calls, [change != "resume"]);
            assert!(pushed().lock().unwrap().schedule.reply(S).is_none());
            if change == "resume" {
                assert!(agent_pause(&store).is_none());
            } else {
                assert_eq!(agent_pause(&store).unwrap().phase, AgentPausePhase::Pausing);
            }
        }
    }

    #[test]
    fn gate_ack_errors_back_off_from_return_and_allow_the_next_session() {
        let _serial = serial();
        reset();
        let store = store("gate-ack-error");
        let next = "cutex.next";
        online(&store, 7, false);
        pause(&store);
        store.with_state(|s| {
            let p = s.presence.entry(next.into()).or_default();
            p.online = true;
            p.runtime_generation = Some(7);
            cutex::asks::agent_pause::pause(s, next, "owner", None, Utc::now());
        }).unwrap();
        let db = rusqlite::Connection::open(store.dir().join("management-state.sqlite3")).unwrap();
        db.execute_batch("CREATE TRIGGER fail_gate BEFORE UPDATE ON hot_store_rows
            WHEN NEW.store='asks' AND NEW.collection='presence' AND NEW.row_key='cutex.gate'
            BEGIN SELECT RAISE(ABORT, 'gate confirmation failure'); END").unwrap();
        let time = std::cell::Cell::new(Instant::now());
        let tick = |delay| {
            let mut seen = vec![];
            reconcile_bound(&store, &mut |id, held, automatic, _, _| {
                assert!(held && automatic);
                seen.push(id.to_owned());
                time.set(time.get() + delay);
                Ok(Push::Set)
            }, || time.get()).unwrap();
            seen
        };
        assert_eq!(tick(Duration::ZERO), [S, next]);
        assert_eq!(store.inspect(|s| s.presence[next].agent_pause.as_ref().unwrap()
            .automatic_turn_gate).unwrap(), Some(Status::Confirmed));
        assert_eq!(tick(Duration::from_secs(12)), [S]);
        assert!(!pushed().lock().unwrap().confirmed.contains_key(S));
        assert_eq!(agent_pause(&store).unwrap().automatic_turn_gate, Some(Status::Pending));
        db.execute_batch("DROP TRIGGER fail_gate").unwrap();
        time.set(time.get() + RETRY - Duration::from_millis(1));
        assert!(tick(Duration::ZERO).is_empty());
        time.set(time.get() + Duration::from_millis(1));
        assert_eq!(tick(Duration::ZERO), [S]);
        assert_eq!(agent_pause(&store).unwrap().automatic_turn_gate, Some(Status::Confirmed));
    }

    #[test]
    fn local_gate_contention_does_not_cool_down_a_resume_or_skip_a_new_pause() {
        let _serial = serial();
        reset();
        let store = store("gate-reopen-contention");
        online(&store, 7, false);
        pause(&store);
        let now = Instant::now();
        reconcile_with(&store, &mut |_, _| Ok(Push::Set), now).unwrap();
        store.with_state(|s| cutex::asks::agent_pause::resume(s, S)).unwrap();
        let mut attempts = 0;
        for _ in 0..3 {
            reconcile_with(&store, &mut |_, held| {
                assert!(!held);
                attempts += 1;
                Err(cutex::asks::pause_admission::Deferred.into())
            }, now).unwrap();
        }
        assert_eq!(attempts, 3);
        assert!(store.inspect(|s| s.presence[S].automatic_gate.is_some()).unwrap());
        assert!(!pushed().lock().unwrap().confirmed.contains_key(S));
        pause(&store);
        let mut closed = false;
        reconcile_with(&store, &mut |_, held| {
            assert!(held);
            closed = true;
            Ok(Push::Set)
        }, now).unwrap();
        assert!(closed);
        reset();
    }

    #[test]
    fn gate_resume_precedes_startup_backlog_without_resetting_ordinary_rotation() {
        let _serial = serial();
        reset();
        let store = store("gate-reopen-rotation");
        online(&store, 7, false);
        pause(&store);
        let time = std::cell::Cell::new(Instant::now());
        reconcile_with(&store, &mut |_, _| Ok(Push::Set), time.get()).unwrap();
        store.with_state(|s| {
            cutex::asks::agent_pause::resume(s, S);
            for i in 0..80 {
                let p = s.presence.entry(format!("cutex.a{i:02}")).or_default();
                p.online = true;
                p.runtime_generation = Some(7);
            }
        }).unwrap();
        let mut seen = Vec::new();
        for _ in 0..4 {
            reconcile_bound(&store, &mut |id, held, _, _, _| {
                assert!(!held);
                seen.push(id.to_owned());
                time.set(time.get() + Duration::from_millis(300));
                if id == S { return Err(cutex::asks::pause_admission::Deferred.into()); }
                Ok(Push::Set)
            }, || time.get()).unwrap();
        }
        assert_eq!(seen, [S, "cutex.a00", S, "cutex.a01"]);
        reset();
    }

    #[test]
    fn pending_close_uses_the_same_bounded_slot_ahead_of_startup_gates() {
        let _serial = serial();
        reset();
        let store = store("gate-close-rotation");
        online(&store, 7, false);
        pause(&store);
        store.with_state(|s| {
            for i in 0..80 {
                let p = s.presence.entry(format!("cutex.a{i:02}")).or_default();
                p.online = true;
                p.runtime_generation = Some(7);
            }
        }).unwrap();
        let mut first = Vec::new();
        reconcile_bound(&store, &mut |id, held, automatic, _, _| {
            assert_eq!((held, automatic), (id == S, id == S));
            first.push(id.to_owned());
            Ok(Push::Set)
        }, Instant::now).unwrap();
        assert_eq!(first.first().map(String::as_str), Some(S));
        assert!(first.len() <= 8);
        assert_eq!(agent_pause(&store).unwrap().automatic_turn_gate, Some(Status::Confirmed));
        reset();
    }

    #[test]
    fn cooling_reopen_cannot_delay_a_ready_member_behind_eighty_startup_gates() {
        let _serial = serial();
        reset();
        let store = store("gate-reopen-cooling");
        let (a, b) = ("cutex.z1", "cutex.z2");
        let now = Instant::now();
        store.with_state(|s| {
            for id in [a, b] {
                let p = s.presence.entry(id.into()).or_default();
                p.online = true;
                p.runtime_generation = Some(7);
                cutex::asks::agent_pause::pause(s, id, "owner", None, Utc::now());
            }
        }).unwrap();
        reconcile_with(&store, &mut |_, held| { assert!(held); Ok(Push::Set) }, now).unwrap();
        let ordinary: Vec<_> = (0..80).map(|i| format!("cutex.a{i:02}")).collect();
        let stamp = store.with_state(|s| {
            for id in [a, b] { cutex::asks::agent_pause::resume(s, id); }
            for id in &ordinary {
                let p = s.presence.entry(id.clone()).or_default();
                p.online = true;
                p.runtime_generation = Some(7);
            }
            automatic_gate::stamp(&s.presence[a]).unwrap()
        }).unwrap();
        {
            let mut state = pushed().lock().unwrap();
            state.confirmed.remove(a);
            for _ in 0..2 {
                state.schedule.failed(a.into(), Demand {
                    generation: Some(7), tools: false, automatic: false,
                    workflow_generation: None, pending: None, stamp,
                }, true, now);
            }
        }
        let mut seen = Vec::new();
        for pass in 0..11 {
            let start = seen.len();
            reconcile_with(&store, &mut |id, held| {
                assert!(!held);
                assert_ne!(id, a);
                seen.push(id.to_owned());
                Ok(Push::Set)
            }, now).unwrap();
            assert!(seen.len() - start <= 8);
            if pass == 1 { assert_eq!(seen.first().map(String::as_str), Some(b)); }
        }
        assert_eq!(seen[1..], ordinary);
        reconcile_with(&store, &mut |id, _| { seen.push(id.to_owned()); Ok(Push::Set) }, now + RETRY).unwrap();
        assert_eq!(seen[81..], [a]);
        reset();
    }

    #[test]
    fn resume_with_an_old_receipt_gets_one_fast_retry() {
        let _serial = serial();
        reset();
        let store = store("gate-clear-retry");
        online(&store, 7, false);
        pause(&store);
        let now = Instant::now();
        reconcile_with(&store, &mut |_, _| Ok(Push::Set), now).unwrap();
        store.with_state(|s| cutex::asks::agent_pause::resume(s, S)).unwrap();
        let mut attempts = 0;
        for _ in 0..3 {
            reconcile_with(&store, &mut |_, held| {
                assert!(!held);
                attempts += 1;
                anyhow::bail!("old receipt still busy")
            }, now).unwrap();
        }
        assert_eq!(attempts, 2);
        assert!(store.inspect(|s| s.presence[S].automatic_gate.is_some()).unwrap());
    }

    #[test]
    fn pending_gate_failure_cools_from_return_without_delaying_new_pauses() {
        assert_eq!(RETRY, Duration::from_secs(10));
        let _serial = serial();
        reset();
        let store = store("gate-retry-clock");
        online(&store, 7, true);
        pause(&store);
        let time = std::cell::Cell::new(Instant::now());
        let calls = std::cell::Cell::new(0);
        let tick = || {
            reconcile_bound(&store, &mut |_, held, automatic, _, _| {
                assert!(held && automatic);
                calls.set(calls.get() + 1);
                time.set(time.get() + Duration::from_secs(12));
                anyhow::bail!("gate RPC timed out")
            }, || time.get()).unwrap();
        };
        tick();
        tick();
        tick();
        assert_eq!(calls.get(), 2);
        time.set(time.get() + RETRY - Duration::from_millis(1));
        tick();
        assert_eq!(calls.get(), 2);
        time.set(time.get() + Duration::from_millis(1));
        tick();
        tick();
        assert_eq!(calls.get(), 3);
        online(&store, 8, true);
        tick();
        tick();
        tick();
        assert_eq!(calls.get(), 5);
        store.with_state(|s| cutex::asks::agent_pause::resume(s, S)).unwrap();
        pause(&store);
        tick();
        assert_eq!(calls.get(), 6);
        assert_eq!(agent_pause(&store).unwrap().automatic_turn_gate, Some(Status::Pending));
    }

    #[test]
    fn slow_gate_pushes_yield_between_sessions_and_reach_the_last_pause() {
        let _serial = serial();
        reset();
        let store = store("gate-rotation");
        let ids = ["cutex.a", "cutex.b", "cutex.c", "cutex.d", "cutex.e"];
        store.with_state(|state| {
            for id in ids {
                let p = state.presence.entry(id.into()).or_default();
                p.online = true;
                p.runtime_generation = Some(7);
                cutex::asks::agent_pause::pause(state, id, "owner", None, Utc::now());
            }
        }).unwrap();
        let time = std::cell::Cell::new(Instant::now());
        let mut seen = Vec::new();
        for (i, id) in ids.iter().enumerate() {
            reconcile_bound(&store, &mut |session, held, automatic, _, _| {
                assert!(held && automatic);
                seen.push(session.to_owned());
                time.set(time.get() + Duration::from_secs(2));
                if session == ids[4] { Ok(Push::Set) } else { anyhow::bail!("timeout") }
            }, || time.get()).unwrap();
            assert_eq!(seen.len(), i + 1);
            assert_eq!(&seen[i], id);
        }
        store.inspect(|s| {
            for id in ids {
                let status = s.presence[id].agent_pause.as_ref().unwrap().automatic_turn_gate;
                assert_eq!(status, Some(if id == ids[4] { Status::Confirmed } else { Status::Pending }));
            }
        }).unwrap();
        reset();
    }

    #[test]
    fn failed_session_reads_retry_same_generation_for_open_and_close() {
        let _serial=serial();
        assert!(require_record::<()>(Ok(None)).is_err());
        for held in [false,true] {
            reset();
            let store=store("record-error");
            online(&store,7,false);
            if held { pause(&store); }
            let t=Instant::now();
            let mut attempts=0;
            let mut send=|_:&str,want:bool| {
                assert_eq!(want,held);
                attempts+=1;
                if attempts==1 {return require_record(Err(anyhow::anyhow!("session read failed")));}
                require_record(Ok(Some(Push::Set)))
            };
            reconcile_with(&store,&mut send,t).unwrap();
            assert!(!pushed().lock().unwrap().confirmed.contains_key(S));
            if held {assert_eq!(agent_pause(&store).unwrap().phase,AgentPausePhase::Pausing);}
            reconcile_with(&store,&mut send,t+RETRY).unwrap();
            reconcile_with(&store,&mut send,t+RETRY).unwrap();
            assert_eq!(attempts,2);
            if held {assert_eq!(agent_pause(&store).unwrap().phase,AgentPausePhase::Paused);}
        }
    }

    #[test]
    fn pause_bypasses_open_failure_backoff_and_rejects_replaced_intent() {
        let _serial=serial();
        reset();
        let store=store("pause-backoff");
        online(&store,7,false);
        let now=Instant::now();
        reconcile_with(&store,&mut |_,held| {
            assert!(!held);
            anyhow::bail!("lost open reply")
        },now).unwrap();
        let first=pause(&store);
        assert_eq!(first["agentPause"]["phase"],"pausing");
        assert_eq!(first["agentPause"]["automaticTurnGate"],"pending");
        let mut attempted=false;
        reconcile_with(&store,&mut |_,held| {
            attempted=true;
            assert!(held);
            store.with_state(|s|cutex::asks::agent_pause::resume(s,S)).unwrap();
            assert_ne!(pause(&store)["agentPause"]["pauseId"],first["agentPause"]["pauseId"]);
            Ok(Push::Set)
        },now).unwrap();
        assert!(attempted);
        assert_eq!(agent_pause(&store).unwrap().phase,AgentPausePhase::Pausing);
        reconcile_with(&store,&mut |_,_| {
            online(&store,8,false);
            Ok(Push::Set)
        },now).unwrap();
        assert_eq!(agent_pause(&store).unwrap().phase,AgentPausePhase::Pausing);
        reconcile_with(&store,&mut |_,_| Ok(Push::Set),now).unwrap();
        assert_eq!(agent_pause(&store).unwrap().automatic_turn_gate,Some(Status::Confirmed));
    }

    #[test]
    fn opening_ack_does_not_confirm_a_pause_created_during_the_rpc() {
        let _serial = serial();
        reset();
        let store = store("tool-gate-open-reply-race");
        online(&store, 7, true);
        reconcile_with(&store, &mut |session, held| {
            assert_eq!(session, S);
            assert!(!held);
            pause(&store);
            Ok(Push::Set)
        }, Instant::now()).unwrap();
        assert_eq!(agent_pause(&store).unwrap().tool_gate, None,
            "the first open reply must not acknowledge the newly created pause");
        reconcile_with(&store, &mut |session, held| {
            assert_eq!(session, S);
            assert!(held);
            Ok(Push::Set)
        }, Instant::now()).unwrap();
        assert_eq!(agent_pause(&store).unwrap().tool_gate, Some(true));
        reset();
    }

    // r290 P9: a second CLI observer closing the same generation cannot leave
    // an unpaused process held forever by our previously cached open state.
    #[test]
    fn another_observer_closing_a_cached_open_gate_is_reconciled_without_a_loop() {
        let _serial = serial();
        reset();
        let store = store("tool-gate-other-observer");
        online(&store, 7, false);
        let calls = std::cell::RefCell::new(Vec::new());
        let mut push = |_: &str, held: bool| { calls.borrow_mut().push(held); Ok(Push::Set) };
        let now = Instant::now();
        reconcile_with(&store, &mut push, now).unwrap();
        observe_gate(S, true);
        reconcile_with(&store, &mut push, now).unwrap();
        assert_eq!(*calls.borrow(), [false, false]);
        observe_gate(S, false); // acknowledgement of our own last push
        reconcile_with(&store, &mut push, now).unwrap();
        assert_eq!(*calls.borrow(), [false, false], "a matching ack must not create repeated RPCs");
    }

    // r290 P9: a newly closed connection must be reconciled even if this
    // process previously cached an open gate for the very same generation.
    #[test]
    fn prepared_connection_invalidates_open_cache_and_retry_backoff() {
        let _serial = serial();
        reset();
        {
            let mut state = pushed().lock().unwrap();
            state.confirmed.insert(S.into(), (Some(7), false, false));
            state.schedule.failed(S.into(), Demand {
                generation: Some(7), tools: false, automatic: false, workflow_generation: None,
                pending: None, stamp: uuid::Uuid::nil(),
            }, false, Instant::now());
        }
        let called = std::cell::Cell::new(false);
        prepare_before_publish_with(S, true, || { called.set(true); Ok(()) }).unwrap();
        assert!(called.get());
        assert!(!pushed().lock().unwrap().confirmed.contains_key(S));
        let store = store("prepared-connection");
        online(&store, 7, false);
        let mut attempts = 0;
        reconcile_with(&store, &mut |_, _| { attempts += 1; Ok(Push::Set) }, Instant::now()).unwrap();
        assert_eq!(attempts, 1);
    }

    // r290 P9: no fake success on timeout, and historical pins keep their
    // explicit unsupported contract instead of receiving an unknown RPC.
    #[test]
    fn prepare_failure_does_not_clear_cache_or_hide_the_error() {
        let _serial = serial();
        reset();
        pushed().lock().unwrap().confirmed.insert(S.into(), (Some(7), false, false));
        assert!(prepare_before_publish_with(S, true, || anyhow::bail!("gate timed out")).is_err());
        assert!(pushed().lock().unwrap().confirmed.contains_key(S));
        prepare_before_publish_with(S, false, || panic!("unsupported runtime was contacted")).unwrap();
    }

    // r290 P9: project afterTurn lets the current turn finish, then retains
    // the project hold on the new/idle runtime without an individual pause.
    #[test]
    fn project_after_turn_stays_open_until_idle_then_holds_new_generation() {
        let _serial = serial();
        reset();
        let store = store("project-tool-gate");
        online(&store, 7, true);
        store.with_state(|state| {
            state.project_control.projects.insert("alpha".into(), serde_json::from_value(json!({
                "projectId":"alpha", "epoch":1, "pauseId":"project-pause-1",
                "requestedBy":null, "requestedAt":null, "mode":"afterTurn", "scope":"all",
                "membershipRevision":0, "excludedSessionIds":[], "members":[S]
            })).unwrap());
        }).unwrap();
        let calls = std::cell::RefCell::new(Vec::new());
        let mut push = |_: &str, held: bool, automatic: bool, generation, _| {
            calls.borrow_mut().push((held, automatic, generation));
            Ok(Push::Set)
        };
        let now = Instant::now();
        reconcile_bound(&store, &mut push, || now).unwrap();
        assert_eq!(*calls.borrow(), [(false, true, Some(7))], "afterTurn must allow existing tools, but no new automatic turns");
        online(&store, 8, false);
        reconcile_bound(&store, &mut push, || now).unwrap();
        assert_eq!(calls.borrow()[1], (true, true, Some(8)), "idle replacement remains project-paused");
        store.with_state(|state| state.project_control.projects.clear()).unwrap();
        reconcile_bound(&store, &mut push, || now).unwrap();
        assert_eq!(calls.borrow()[2], (false, false, Some(8)));
        assert!(agent_pause(&store).is_none(), "no individual pause was synthesized");
    }

    // r290 P9: exercise the actual RPC handle, bound wire fields and failures.
    // The owned loopback peer accepts control only; no model/tool input RPC.
    #[test]
    fn prepare_wire_is_bound_closed_and_propagates_refusal() {
        let _serial = serial();
        reset();
        use cutex::app_server::client::{AppServerClient, AppServerClientOptions, AppServerEndpoint};
        for (claude, refuse, version) in [(false, false, 1), (true, false, 1), (false, true, 1), (true, true, 1),
            (false, false, 2), (false, true, 2)] {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let address = listener.local_addr().unwrap();
            let requests = std::sync::Arc::new(Mutex::new(Vec::<Value>::new()));
            let observed = requests.clone();
            let peer = std::thread::spawn(move || {
                let (stream, _) = listener.accept().unwrap();
                stream.set_nonblocking(false).unwrap();
                stream.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
                let mut ws = tungstenite::accept(stream).unwrap();
                while let Ok(message) = ws.read() {
                    let tungstenite::Message::Text(text) = message else { continue; };
                    let request: Value = serde_json::from_str(text.as_ref()).unwrap();
                    observed.lock().unwrap().push(request.clone());
                    if request.get("id").is_none() { continue; }
                    let method = request["method"].as_str().unwrap();
                    let reply = match method {
                        "initialize" => json!({"id":request["id"],"result":{"toolGateVersion":version}}),
                        "claude/capabilities" => json!({"id":request["id"],"result":{"toolGate":CLAUDE_SET}}),
                        "thread/toolGate/set" | CLAUDE_SET if refuse =>
                            json!({"id":request["id"],"error":{"code":-32001,"message":"fixture gate refused"}}),
                        "thread/toolGate/set" | CLAUDE_SET => json!({"id":request["id"],"result":{"threadId":"bound-thread","held":true,
                            "gateRevision":uuid::Uuid::new_v4().to_string(),"automaticTurnsHeld":true}}),
                        _ => panic!("unexpected input/control RPC {method}"),
                    };
                    if ws.send(tungstenite::Message::Text(reply.to_string().into())).is_err() { break; }
                }
            });
            let options = AppServerClientOptions::new(AppServerEndpoint::LoopbackWebSocket {
                url:format!("ws://{address}/"), bearer_token:None,
            });
            let client = AppServerClient::connect(options).unwrap();
            let outcome = prepare_before_publish(S, "bound-thread", 17, &client.handle(), claude);
            assert_eq!(outcome.is_err(), refuse);
            drop(client);
            peer.join().unwrap();
            let requests = requests.lock().unwrap();
            let gate = requests.iter().find(|request|
                matches!(request["method"].as_str(), Some("thread/toolGate/set" | CLAUDE_SET))).unwrap();
            assert_eq!(gate["params"]["held"], true);
            assert_eq!(gate["params"].get("automaticTurnsHeld"), (version == 2).then_some(&Value::Bool(true)));
            assert_eq!(gate["params"]["threadId"], "bound-thread");
            if !claude {
                assert_eq!(gate["params"]["ownerId"], S);
                assert_eq!(gate["params"]["runtimeGeneration"], 17);
                assert_eq!(gate["params"]["version"], 1);
            }
            assert_eq!(requests.iter().filter(|request|
                request["method"] == "thread/toolGate/set" || request["method"] == CLAUDE_SET).count(), 1,
                "refused/unknown gate requests are not replayed during publication");
        }
    }

    #[test]
    fn migration_and_individual_pause_release_only_when_both_clear() {
        // The Ask store is private, but the migration below writes the
        // default session database used by concurrent owner admission probes.
        if crate::cli_app::test_home::runs_in_private_process(
            "cli_app::tool_gate::tests::migration_and_individual_pause_release_only_when_both_clear",
        ) { return; }
        use cutex::session::store::{cutex_sessions_path, with_locked_session_rows};
        let _serial = serial();
        let store = store("tool-gate-migration");
        let id = format!("cutex.migrate-{}", uuid::Uuid::new_v4());
        let path = cutex_sessions_path().unwrap();
        let mut row = cutex::session::model::CutexSessionRecord::new(
            id.clone(), Some("gate-test-thread".into()), cutex::platform::host::current_host_name(),
            std::env::var("CUTEX_TEST_PRIVATE_HOME").unwrap(), None,
        ).unwrap();
        row.workspace_migration_id = Some(uuid::Uuid::new_v4());
        with_locked_session_rows(&path, |rows| {
            rows.insert_session(&id, row);
            rows.commit()
        }).unwrap();
        store.with_state(|state| {
            let p = state.presence.entry(id.clone()).or_default();
            p.online = true;
            p.runtime_generation = Some(3);
        }).unwrap();
        let mut seen = Vec::new();
        let mut push = |_: &str, tools: bool, automatic: bool, _, _| {
            seen.push((tools, automatic));
            Ok(Push::Set)
        };
        let now = Instant::now();
        reconcile_bound(&store, &mut push, || now).unwrap();
        store.with_state(|s| cutex::asks::agent_pause::pause(s, &id, "owner", None, Utc::now())).unwrap();
        reconcile_bound(&store, &mut push, || now).unwrap();
        store.with_state(|s| cutex::asks::agent_pause::resume(s, &id)).unwrap();
        reconcile_bound(&store, &mut push, || now).unwrap();
        with_locked_session_rows(&path, |rows| {
            rows.session_mut(&id).unwrap().workspace_migration_id = None;
            rows.commit()
        }).unwrap();
        reconcile_bound(&store, &mut push, || now).unwrap();
        assert_eq!(seen, [(false, true), (true, true), (false, true), (false, false)]);
        with_locked_session_rows(&path, |rows| {
            rows.remove_session(&id);
            rows.commit()
        }).unwrap();
    }

    #[test]
    fn reconnect_during_gate_rpc_discards_stale_ack_without_holding_cache_lock() {
        let _serial = serial();
        reset();
        let store = store("gate-reconnect");
        online(&store, 3, true);
        reconcile_with(&store, &mut |_, _| {
            prepare_before_publish_with(S, true, || Ok(()))?;
            Ok(Push::Set)
        }, Instant::now()).unwrap();
        assert!(!pushed().lock().unwrap().confirmed.contains_key(S));
    }

    #[test]
    fn pause_resume_and_reconnect_push_once_per_state_and_generation() {
        let _serial = serial();
        reset();
        let store = store("tool-gate-push");
        online(&store, 1, true);
        let calls = std::cell::RefCell::new(Vec::new());
        let mut push = |session: &str, held: bool| { calls.borrow_mut().push((session.to_string(), held)); Ok(Push::Set) };
        let t = Instant::now();
        // Daemon start: the not-paused state is pushed once (opens a gate a
        // resume might have missed while cutex was down).
        reconcile_with(&store, &mut push, t).unwrap();
        reconcile_with(&store, &mut push, t).unwrap();
        assert_eq!(*calls.borrow(), vec![(S.to_string(), false)]);
        pause(&store);
        reconcile_with(&store, &mut push, t).unwrap();
        reconcile_with(&store, &mut push, t).unwrap();
        assert_eq!(calls.borrow().last().unwrap(), &(S.to_string(), true));
        assert_eq!(calls.borrow().len(), 2);
        let state = agent_pause(&store).unwrap();
        assert_eq!((state.tool_gate, state.at), (Some(true), Some(cutex::asks::store::AgentPauseAt::ToolBoundary)));
        assert_eq!(state.phase, AgentPausePhase::Pausing, "a running turn pauses at its next tool call");
        // Reconnect: a new runtime generation gets the state again.
        online(&store, 2, true);
        reconcile_with(&store, &mut push, t).unwrap();
        assert_eq!(calls.borrow().len(), 3);
        store.with_state(|state| cutex::asks::agent_pause::resume(state, S)).unwrap();
        reconcile_with(&store, &mut push, t).unwrap();
        assert_eq!(calls.borrow().last().unwrap(), &(S.to_string(), false));
        assert_eq!(calls.borrow().len(), 4);
    }

    #[test]
    fn runtime_without_gate_pauses_at_turn_end_and_failures_retry_later() {
        let _serial = serial();
        reset();
        let store = store("tool-gate-unsupported");
        online(&store, 7, true);
        pause(&store);
        let t = Instant::now();
        let mut failing = |_: &str, _: bool| -> anyhow::Result<Push> { anyhow::bail!("transport") };
        reconcile_with(&store, &mut failing, t).unwrap();
        assert_eq!(agent_pause(&store).unwrap().tool_gate, None);
        let count = std::cell::Cell::new(0);
        let mut unsupported = |_: &str, _: bool| { count.set(count.get() + 1); Ok(Push::Unsupported) };
        reconcile_with(&store, &mut unsupported, t + Duration::from_secs(1)).unwrap();
        assert_eq!(count.get(), 1, "unconfirmed pauses bypass stale transport backoff");
        reconcile_with(&store, &mut unsupported, t + RETRY + Duration::from_secs(1)).unwrap();
        assert_eq!(count.get(), 1);
        let state = agent_pause(&store).unwrap();
        assert_eq!(state.automatic_turn_gate,Some(Status::Unsupported));
        assert_eq!((state.tool_gate, state.at), (Some(false), Some(cutex::asks::store::AgentPauseAt::TurnEnd)));
        assert_eq!(state.phase, AgentPausePhase::Pausing);
    }

    const HELD_THREAD: &str = "thread";

    fn held_runtime(id: &str, thread: &str) -> cutex::app_server::manager::AppServerManagedRuntimeStatus {
        cutex::app_server::manager::AppServerManagedRuntimeStatus {
            cutex_session_id: id.into(), thread_id: thread.into(), connected: true,
            runtime_generation: 7, active_turn_id: Some("busy-turn".into()),
            claude_diagnostics: None, background_work: None, active_turn_observed_at: None,
            thread_status: None, thread_status_observed_at: None, thread_settings: None,
            thread_settings_source: None, thread_settings_complete: false,
            thread_settings_observed_at: None, runtime_workspace_roots: None,
            instruction_sources: None, resume_snapshot_observed_at: None,
            work: Default::default(),
            event_method_counts: Default::default(), same_service_context_v1: false,
            initialized_user_agent: None, last_event_at: None, last_error: None,
        }
    }

    #[test]
    fn held_notification_survives_ambiguous_close_and_projects_paused_at_tool() {
        if crate::cli_app::test_home::runs_in_private_process(
            "cli_app::tool_gate::tests::held_notification_survives_ambiguous_close_and_projects_paused_at_tool",
        ) {
            return;
        }
        check_held_notification(
            &[(false, false), (false, true), (true, false), (true, true)],
            |id| Ok(Some(held_runtime(id, HELD_THREAD))),
            |resource| {
                assert_eq!(resource["runtime"]["activeTurnId"], "busy-turn");
                assert_eq!(resource["runtime"]["pausedAtTool"], true);
            },
        );
    }

    #[test]
    fn held_notification_rejects_another_thread_even_with_the_same_turn_and_generation() {
        if crate::cli_app::test_home::runs_in_private_process(
            "cli_app::tool_gate::tests::held_notification_rejects_another_thread_even_with_the_same_turn_and_generation",
        ) {
            return;
        }
        check_held_notification(
            &[(true, true)],
            |id| Ok(Some(held_runtime(id, "other-thread"))),
            |resource| {
                let runtime = &resource["runtime"];
                assert_eq!(runtime["connectionReason"], "runtime_binding_mismatch");
                assert_eq!(runtime["appServerConnected"], false);
                assert!(runtime["activeTurnId"].is_null());
                assert_eq!(runtime["pausedAtTool"], false);
            },
        );
    }

    fn check_held_notification(
        cases: &[(bool, bool)],
        loader: cutex::management::v2::session::RuntimeStatusLoader,
        check: impl Fn(&Value),
    ) {
        use cutex::management::v2::{repository::EventRepository, session::session_resource_including_hidden};
        use cutex::session::model::CutexSessionRuntimeBackend;
        let _serial = serial();
        for &(cold, lost) in cases {
            reset();
            let home = crate::cli_app::test_home::IsolatedTestHome::new_private("gate-held-retry").unwrap();
            home.register_active_session(S, CutexSessionRuntimeBackend::Host, 7);
            let path = cutex::session::store::cutex_sessions_path().unwrap();
            cutex::session::store::update_session_row(&path, S, |record| {
                record.codex_session_id = Some(HELD_THREAD.into());
                Ok(())
            }).unwrap().expect("registered Host session");
            let store = AskStore::open_default().unwrap();
            online(&store, 7, true);
            let t = Instant::now();
            if !cold {
                reconcile_with(&store, &mut |_, held| {
                    assert!(!held);
                    Ok(Push::Set)
                }, t).unwrap();
                assert!(pushed().lock().unwrap().confirmed.contains_key(S));
            }
            pause(&store);
            let mut lock = None;
            let mut attempts = 0;
            reconcile_with(&store, &mut |_, held| {
                attempts += 1;
                assert!(held);
                if lost { anyhow::bail!("lost close reply"); }
                let file = std::fs::OpenOptions::new().read(true).write(true)
                    .open(store.dir().join("asks-v1.lock")).unwrap();
                fs2::FileExt::lock_exclusive(&file).unwrap();
                lock = Some(file);
                Ok(Push::Set)
            }, t).unwrap();
            drop(lock);
            assert!(!pushed().lock().unwrap().confirmed.contains_key(S));
            assert_eq!(agent_pause(&store).unwrap().automatic_turn_gate, Some(Status::Pending));
            let changed = json!({"threadId":HELD_THREAD,"held":true,"waiting":[
                {"callId":"waiting","tool":"Read","turnId":"busy-turn","sinceMs":1}]});
            note_changed(S, HELD_THREAD, Some(&changed));
            let waiting = agent_pause(&store).unwrap().held;
            assert_eq!(waiting.len(), 1);
            let retry_at = if lost {
                t
            } else {
                reconcile_with(&store, &mut |_, _| panic!("must not resend a successful close"),
                    t + Duration::from_millis(249)).unwrap();
                assert_eq!(agent_pause(&store).unwrap().automatic_turn_gate, Some(Status::Pending));
                t + Duration::from_millis(250)
            };
            reconcile_with(&store, &mut |_, held| {
                attempts += 1;
                assert!(held);
                Ok(Push::Set)
            }, retry_at).unwrap();
            // A lost RPC reply requires another push. A successful close
            // blocked only on local acknowledgement must reuse its reply.
            assert_eq!(attempts, if lost { 2 } else { 1 }, "cold={cold}, lost={lost}");
            let pause = agent_pause(&store).unwrap();
            assert_eq!(pause.automatic_turn_gate, Some(Status::Confirmed));
            assert_eq!(pause.phase, AgentPausePhase::Paused);
            assert_eq!(pause.held, waiting);
            let repo = EventRepository::open(home.root().join("events"), "gate-test").unwrap();
            let resource = session_resource_including_hidden(S, &Default::default(), loader, &repo)
                .unwrap().unwrap();
            check(&resource);
        }
        reset();
    }

    #[test]
    fn replacement_discards_only_the_old_list_even_when_the_first_reply_is_lost() {
        let _serial = serial();
        for changed in [false, true] {
            reset();
            let store = store("gate-replaced");
            online(&store, 7, true);
            pause(&store);
            let t = Instant::now();
            reconcile_with(&store, &mut |_, _| Ok(Push::Set), t).unwrap();
            let report = |id| {
                let calls = held_from("thread", &json!({"threadId":"thread","waiting":[
                    {"callId":id,"tool":"Read","turnId":"busy-turn","sinceMs":1}]})).unwrap();
                store.with_state(|s| cutex::asks::agent_pause::note_held(s, S, calls, Utc::now())).unwrap();
            };
            report("old");
            online(&store, 8, true);
            // Refresh pending like merge_presence, but deliberately leave the
            // old waiting list in place to exercise the fallback cleanup.
            store.with_state(|s| automatic_gate::refresh(s.presence.get_mut(S).unwrap())).unwrap();
            reconcile_with(&store, &mut |_, _| anyhow::bail!("lost reply"), t).unwrap();
            if changed { report("new"); }
            reconcile_with(&store, &mut |_, _| Ok(Push::Set), t).unwrap();
            let pause = agent_pause(&store).unwrap();
            assert_eq!(pause.held.first().map(|call| call.call_id.as_str()), changed.then_some("new"));
            assert_eq!(pause.phase, if changed { AgentPausePhase::Paused } else { AgentPausePhase::Pausing });
        }
        reset();
    }

    #[test]
    fn held_calls_complete_the_pause_and_are_cleared_by_a_new_runtime() {
        let _serial = serial();
        reset();
        let store = store("tool-gate-held");
        online(&store, 3, true);
        pause(&store);
        let t = Instant::now();
        reconcile_with(&store, &mut |_, _| Ok(Push::Set), t).unwrap();
        let params = json!({"threadId":"thread-1","held":true,"waitingCount":2,"waiting":[
            {"callId":"toolu_1","tool":"Bash","turnId":"turn-1","agentId":null,"sinceMs":1_762_000_000_000_i64},
            {"callId":"toolu_2","tool":"Read","turnId":"turn-1","agentId":"a1","sinceMs":1_762_000_000_500_i64},
            {"callId":"","tool":"Bad"}]});
        assert_eq!(held_from("other-thread", &params), None);
        let held = held_from("thread-1", &params).unwrap();
        assert_eq!(held.len(), 2);
        assert_eq!((held[1].agent_id.as_deref(), held[0].since.as_str()), (Some("a1"), "2025-11-01T12:26:40.000Z"));
        // Codex: a sub-agent thread's call waits at the root's gate under its own thread id.
        let codex = json!({"threadId":"thread-1","held":true,"waiting":[
            {"callId":"call_1","tool":"shell","turnId":"turn-1","threadId":"thread-1","sinceMs":1},
            {"callId":"call_2","tool":"apply_patch","turnId":"sub-turn","threadId":"thread-sub","sinceMs":2}]});
        let rows = held_from("thread-1", &codex).unwrap();
        assert_eq!(rows.iter().map(|row| row.agent_id.as_deref()).collect::<Vec<_>>(), [None, Some("thread-sub")]);
        store.with_state(|state| cutex::asks::agent_pause::note_held(state, S, held.clone(), Utc::now())).unwrap();
        let state = agent_pause(&store).unwrap();
        assert_eq!(state.phase, AgentPausePhase::Paused);
        assert!(state.paused_at.is_some());
        assert_eq!(state.held, held);
        let view = cutex::asks::agent_pause::view(Some(&state));
        assert_eq!(view["held"][0], json!({"callId":"toolu_1","tool":"Bash","turnId":"turn-1","since":"2025-11-01T12:26:40.000Z"}));
        assert_eq!((view["at"].as_str(), view["toolGate"].as_bool()), (Some("toolBoundary"), Some(true)));
        // A replacement runtime holds nothing: the stale list is dropped.
        online(&store, 4, true);
        reconcile_with(&store, &mut |_, _| Ok(Push::Set), t).unwrap();
        assert!(agent_pause(&store).unwrap().held.is_empty());
        // After resume a late report changes nothing.
        store.with_state(|state| cutex::asks::agent_pause::resume(state, S)).unwrap();
        assert!(!store.with_state(|state| cutex::asks::agent_pause::note_held(state, S, held, Utc::now())).unwrap());
    }

    fn serial() -> std::sync::MutexGuard<'static, ()> {
        static LOCK: Mutex<()> = Mutex::new(());
        LOCK.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

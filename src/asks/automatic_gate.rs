//! A durable pause closes host admission immediately. Only a reply for the
//! exact runtime and pause identities may settle its automatic-turn barrier.
use super::store::{AgentPausePhase, AskState, AskStore, HeldToolCall, Presence};
use super::{agent_pause, pause_admission, project_control};
use crate::app_server::external_input::ExternalInputClient;
use crate::session::store::{cutex_sessions_path, shared_session_row};
use anyhow::{ensure, Context};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeSet;
use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Status {
    Pending,
    Confirmed,
    Unsupported,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Intent {
    pub generation: u64,
    individual: Option<String>,
    projects: BTreeSet<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Receipt {
    #[serde(flatten)]
    pub intent: Intent,
    status: Status,
    // Changed before out-of-band RPCs, even if the reply is lost and the
    // pause is resumed between two ticks of a different scheduler process.
    stamp: uuid::Uuid,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reopening_at_ms: Option<i64>,
}

pub mod resume;

pub fn stamp(p: &Presence) -> Option<uuid::Uuid> {
    p.automatic_gate.as_ref().map(|r| r.stamp)
}

pub fn needs_barrier(p: &Presence) -> bool {
    p.online
        || (p.disconnected_gate_generation.is_some()
            && p.disconnected_gate_generation == p.runtime_generation)
}

fn individual(p: &Presence) -> Option<String> {
    p.agent_pause
        .as_ref()
        .map(|a| a.pause_id.clone().unwrap_or_else(|| a.requested_at.clone()))
}

fn receipt(p: &Presence) -> Option<&Receipt> {
    p.automatic_gate
        .as_ref()
        .filter(|r| Some(r.intent.generation) == p.runtime_generation)
}

/// Change the displayed identity of an uninterrupted whole-agent hold.
/// Only an already acknowledged close on this exact occurrence can be
/// carried forward. A late reply still has to match the new identity.
pub(super) fn replace_individual(p: &mut Presence, replacement: super::store::AgentPause) {
    let old = individual(p);
    p.agent_pause = Some(replacement);
    let new = individual(p);
    if let Some(r) = p.automatic_gate.as_mut() {
        if old.is_some() && r.intent.individual == old
            && Some(r.intent.generation) == p.runtime_generation
            && r.status == Status::Confirmed && r.reopening_at_ms.is_none() {
            r.intent.individual = new;
        }
    }
    refresh(p);
}

pub fn refresh(p: &mut Presence) {
    if !needs_barrier(p) || receipt(p).is_none() {
        p.automatic_gate = None;
    }
    if p.agent_pause.is_none() {
        return;
    }
    let status = needs_barrier(p).then(|| {
        receipt(p)
            .filter(|r| r.intent.individual == individual(p))
            .map_or(Status::Pending, |r| r.status)
    });
    let pause = p.agent_pause.as_mut().unwrap();
    pause.automatic_turn_gate = status;
    if status == Some(Status::Pending) {
        pause.phase = AgentPausePhase::Pausing;
        pause.paused_at = None;
    }
}

pub(super) fn project_status(
    state: &AskState,
    id: &str,
    control: &project_control::RunControl,
) -> Option<Status> {
    let p = state.presence.get(id).filter(|p| needs_barrier(p))?;
    let pause = control.pause_id.as_ref()?;
    Some(
        receipt(p)
            .filter(|r| r.intent.projects.contains(pause))
            .map_or(Status::Pending, |r| r.status),
    )
}

pub fn pending(
    state: &AskState,
    id: &str,
    roster: &crate::agent_management::AgentManagementSnapshot,
) -> Option<Intent> {
    let p = state.presence.get(id).filter(|p| needs_barrier(p))?;
    let individual = individual(p);
    let projects: BTreeSet<_> = project_control::current_reasons(state, id, roster)
        .filter_map(|c| c.pause_id.clone())
        .collect();
    if individual.is_none() && projects.is_empty() {
        return None;
    }
    if receipt(p).is_some_and(|r| {
        r.status != Status::Pending
            && (individual.is_none() || r.intent.individual == individual)
            && projects.is_subset(&r.intent.projects)
    }) {
        return None;
    }
    Some(Intent {
        generation: p.runtime_generation?,
        individual,
        projects,
    })
}

pub fn acknowledge(state: &mut AskState, id: &str, expected: &Intent, status: Status) -> bool {
    acknowledge_reply(state, id, expected, status, &[])
}

fn acknowledge_reply(
    state: &mut AskState, id: &str, expected: &Intent, status: Status, stale: &[HeldToolCall],
) -> bool {
    let Some(p) = state.presence.get(id) else {
        return false;
    };
    if !needs_barrier(p)
        || p.runtime_generation != Some(expected.generation)
        || individual(p) != expected.individual
        || !expected.projects.iter().all(|pause| {
            state
                .project_control
                .projects
                .values()
                .any(|c| c.pause_id.as_ref() == Some(pause))
        })
    {
        return false;
    }
    discard_replaced_calls(state, id, stale);
    let p = state.presence.get_mut(id).unwrap();
    let stamp = stamp(p).unwrap_or_default();
    p.automatic_gate = Some(Receipt {
        intent: expected.clone(),
        status,
        stamp,
        reopening_at_ms: None,
    });
    refresh(p);
    let busy = p.busy && p.agent_pause.as_ref().is_none_or(|a| a.held.is_empty());
    if p.agent_pause.is_some() && !agent_pause::settle(state, id, busy, chrono::Utc::now()) {
        agent_pause::emit(state, id);
    }
    if !expected.projects.is_empty() {
        let projects: Vec<_> = state
            .project_control
            .projects
            .values()
            .filter(|c| {
                c.pause_id
                    .as_ref()
                    .is_some_and(|pause| expected.projects.contains(pause))
            })
            .map(|c| (c.project_id.clone(), c.epoch))
            .collect();
        for (project, epoch) in projects {
            state.notice(
                "cutex/project/runControlChanged",
                vec![
                    id.to_owned(),
                    crate::management::v2::services::HOST_EVENT_SESSION_ID.to_owned(),
                ],
                serde_json::json!({"projectId":project,"epoch":epoch}),
            );
        }
    }
    true
}

/// Project one timed gate pass under the host fence. Initialization and
/// materialization happen outside authority. A cold start defers this tick.
pub fn try_inspect<T>(
    store: &AskStore,
    read: impl FnOnce(&AskState, &crate::agent_management::AgentManagementSnapshot) -> T,
) -> anyhow::Result<Option<T>> {
    store.try_gate_projection(true, read)
}

/// A successful scheduler RPC. Only this occurrence's telemetry may change.
pub struct PushReply<'a> {
    pub stamp: uuid::Uuid,
    pub generation: Option<u64>,
    pub pending: Option<&'a Intent>,
    pub status: Status,
    pub stale_held: &'a [HeldToolCall],
    pub closing_tools: bool,
    pub tool_supported: bool,
}

// A changed notification can arrive before the RPC reply or between
// retries. Never clear a list that differs from the one being replaced.
fn discard_replaced_calls(state: &mut AskState, id: &str, stale: &[HeldToolCall]) {
    if !stale.is_empty() && state.presence.get(id).and_then(|p| p.agent_pause.as_ref())
        .is_some_and(|a| a.held == stale) {
        agent_pause::note_held(state, id, Vec::new(), chrono::Utc::now());
    }
}

/// None defers, false discards an obsolete reply, true permits caching.
pub fn try_record_push(store: &AskStore, id: &str, reply: PushReply<'_>) -> anyhow::Result<Option<bool>> {
    let record = |state: &mut AskState| {
        if state.presence.get(id).is_some_and(|p| p.runtime_generation != reply.generation) {
            return false;
        }
        if let Some(intent) = reply.pending {
            if !acknowledge_reply(state, id, intent, reply.status, reply.stale_held) {
                return false;
            }
        } else {
            discard_replaced_calls(state, id, reply.stale_held);
        }
        // A late open reply cannot acknowledge an intervening pause.
        if reply.closing_tools && (reply.pending.is_some() || state.presence.get(id)
            .and_then(|p| p.agent_pause.as_ref())
            .is_some_and(|a| a.automatic_turn_gate != Some(Status::Pending))) {
            agent_pause::note_gate(state, id, reply.tool_supported);
        }
        true
    };
    if let Some(intent) = reply.pending {
        // A later tick may be retrying just the local write. Match the
        // original occurrence, exact active reasons and out-of-band stamp.
        store.try_authorized_gate_edit(id, |state, roster| {
            state.presence.get(id).and_then(stamp).unwrap_or_default() == reply.stamp
                && pending(state, id, roster).as_ref() == Some(intent)
                && record(state)
        })
    } else {
        store.try_edit_gate_receipt(id, record)
    }
}

// Token must be acquired before the final permission check. An earlier open
// then loses its token to a later close, even across daemon processes.
pub fn validate_update(
    store: &AskStore,
    id: &str,
    generation: u64,
    held: bool,
    automatic: bool,
) -> anyhow::Result<()> {
    if held && automatic {
        return Ok(());
    }
    let row = shared_session_row(id)?.context("gate owner missing")?;
    ensure!(
        row.runtime_generation == generation && (automatic || row.workspace_migration_id.is_none()),
        "gate owner or workspace migration changed"
    );
    validate_admission(store, id, held, automatic)
}

/// The scheduler and commit worker can run in different processes. Only
/// one can consume a given stamp. A worker must invalidate even a remote
/// scheduler's cached open until the native acknowledgement is known.
pub fn validate_stamped_open(
    store: &AskStore, id: &str, generation: u64, stamp: uuid::Uuid,
    signal: Option<&resume::Reopen>,
) -> anyhow::Result<()> {
    let row = shared_session_row(id)?.context("gate owner missing")?;
    ensure!(row.runtime_generation == generation && row.workspace_migration_id.is_none(),
        "gate owner or workspace migration changed");
    let mut claim = signal.map(|_| (uuid::Uuid::new_v4(), 0));
    let allowed = store.try_authorized_gate_edit(id, |state, roster| {
        if pause_admission::is_paused_in(state, roster, id)
            || signal.is_some_and(|r| r.session() != id || r.generation() != generation || !r.matches(state)) {
            return Some(false);
        }
        let Some(p) = state.presence.get_mut(id) else { return Some(false) };
        if !p.online || p.runtime_generation != Some(generation)
            || self::stamp(p) != Some(stamp) {
            return Some(false);
        }
        let receipt = p.automatic_gate.as_mut()?;
        if resume::in_flight(receipt) {
            return None;
        }
        if let Some((stamp, started)) = claim.as_mut() {
            // A previously excluded pause may apply again during this RPC.
            // Its pre-open acknowledgement no longer proves a closed gate.
            *started = chrono::Utc::now().timestamp_millis();
            receipt.stamp = *stamp;
            receipt.status = Status::Pending;
            receipt.reopening_at_ms = Some(*started);
        } else {
            p.automatic_gate = None;
        }
        Some(true)
    })?.flatten().ok_or(pause_admission::Deferred)?;
    ensure!(allowed, "gate admission changed");
    if let (Some(signal), Some(claim)) = (signal, claim) {
        signal.claim.set(claim).map_err(|_| anyhow::anyhow!("resume already dispatched"))?;
    }
    Ok(())
}

fn validate_admission(store: &AskStore, id: &str, held: bool, automatic: bool) -> anyhow::Result<()> {
    let check = |state: &AskState, roster: &crate::agent_management::AgentManagementSnapshot| {
        let paused = pause_admission::is_paused_in(state, roster, id);
        let p = state.presence.get(id);
        let tools = p.is_some_and(|p| p.agent_pause.is_some() || (paused && !p.busy));
        (automatic || !paused) && (held || !tools)
    };
    let allowed = store.try_authorized_gate_controls(id, |state, roster| {
        let stale = state.presence.get(id).and_then(|p| {
            p.automatic_gate.as_ref().map(|receipt| (p.runtime_generation, receipt.clone()))
        });
        (check(state, roster), stale)
    })?;
    let open = match allowed {
        Some((true, Some((generation, expected)))) if !automatic => {
            if resume::in_flight(&expected) {
                return Err(pause_admission::Deferred.into());
            }
            // Release authority before preparing a writer. A new pause,
            // roster change or replacement receipt can win that gap.
            store.try_authorized_gate_edit(id, |state, roster| {
                if !check(state, roster) {
                    return false;
                }
                let Some(p) = state.presence.get_mut(id) else { return false };
                if p.runtime_generation != generation || p.automatic_gate.as_ref() != Some(&expected) {
                    return false;
                }
                p.automatic_gate = None;
                true
            })?.ok_or(pause_admission::Deferred)?
        }
        Some((ok, _)) => ok,
        None => return Err(pause_admission::Deferred.into()),
    };
    ensure!(open, "gate admission changed");
    Ok(())
}

fn immediate(store: &AskStore, id: &str, request: &str, deadline: Instant) -> anyhow::Result<()> {
    let row = shared_session_row(id)?.context("pause runtime record missing")?;
    // Other adapters and older pins retain their normal tool/turn-end path.
    if row.claude_session.is_some() || row.dsh_session.is_some() {
        return Ok(());
    }
    let client =
        ExternalInputClient::connect_rpc_only(&cutex_sessions_path()?, id, row.runtime_generation)?;
    if !client.supports_automatic_turn_gate() {
        return Ok(());
    }
    close_bound(store, id, request, row.runtime_generation, &client, deadline)
}

fn close_bound(
    store: &AskStore,
    id: &str,
    request: &str,
    generation: u64,
    client: &ExternalInputClient,
    deadline: Instant,
) -> anyhow::Result<()> {
    let (revision, already_held) = client.inspect_bound_gates()?;
    let Some((expected, held)) = prepare_close(store, id, request, generation, already_held, deadline)? else {
        return Ok(());
    };
    // The Native compare-and-set is never part of a local retry. A lost
    // reply leaves the durable pause pending for normal reconciliation.
    client.set_bound_gates(held, true, &revision)?;
    confirm_close(store, id, &expected, deadline)
}

// Only the bounded pause-gate worker uses this. On None the attempt has
// already dropped authority, its connection and all AskStore locks. A
// stale request is Some(None), a terminal answer, not writer contention.
fn close_write<T>(
    stage: &str, deadline: Instant, mut write: impl FnMut() -> anyhow::Result<Option<T>>,
) -> anyhow::Result<Option<T>> {
    let end = deadline.min(Instant::now() + Duration::from_secs(1));
    let mut attempts = 0;
    loop {
        attempts += 1;
        if let Some(value) = write()? { return Ok(Some(value)); }
        let delay = Duration::from_millis((attempts * 10).min(50));
        if Instant::now() + delay >= end
            || crate::management::v2::control_timing::admission::under_authority()
        {
            break;
        }
        std::thread::sleep(delay);
        if Instant::now() >= end { break; }
    }
    use std::sync::atomic::{AtomicU64, Ordering};
    static EXHAUSTED: AtomicU64 = AtomicU64::new(0);
    if EXHAUSTED.fetch_add(1, Ordering::Relaxed) % 64 == 0 {
        eprintln!("automatic turn gate {stage} still busy after {attempts} attempts");
    }
    Ok(None)
}

fn prepare_close(
    store: &AskStore,
    id: &str,
    request: &str,
    generation: u64,
    already_held: bool,
    deadline: Instant,
) -> anyhow::Result<Option<(Receipt, bool)>> {
    close_write("prepare", deadline, || store.try_authorized_gate_edit(id, |state, roster| {
        let expected = pending(state, id, roster)?;
        if expected.generation != generation
            || !(expected.individual.as_deref() == Some(request)
                || expected.projects.contains(request))
        {
            return None;
        }
        let p = state.presence.get_mut(id)?;
        let held = already_held || expected.individual.is_some() || !p.busy;
        let receipt = Receipt {
            intent: expected,
            status: Status::Pending,
            stamp: uuid::Uuid::new_v4(),
            reopening_at_ms: None,
        };
        p.automatic_gate = Some(receipt.clone());
        refresh(p);
        Some((receipt, held))
    })).map(Option::flatten)
}

fn confirm_close(store: &AskStore, id: &str, expected: &Receipt, deadline: Instant) -> anyhow::Result<()> {
    let _ = close_write("confirm", deadline, || store.try_authorized_gate_edit(id, |state, roster| {
        // A different worker may have replaced the stamp or the same
        // runtime may have resumed or acquired a different set of holds.
        if state.presence.get(id).and_then(receipt) != Some(expected)
            || pending(state, id, roster).as_ref() != Some(&expected.intent)
        {
            return;
        }
        if acknowledge(state, id, &expected.intent, Status::Confirmed) && expected.intent.individual.is_some() {
            agent_pause::note_gate(state, id, true);
        }
    }))?;
    Ok(())
}

/// Close before the final idle observation. Preserve tools for any turn
/// already in flight. The caller must still check idle and the occurrence.
pub fn hold_for_quiescence(
    id: &str,
    generation: u64,
    migration: Option<uuid::Uuid>,
) -> anyhow::Result<Status> {
    let client = ExternalInputClient::connect_rpc_only(&cutex_sessions_path()?, id, generation)?;
    if !client.supports_automatic_turn_gate() {
        eprintln!("automatic_turn_gate_unsupported: {id} generation {generation}; relying on legacy idle checks");
        return Ok(Status::Unsupported);
    }
    let (revision, tools) = client.inspect_bound_gates()?;
    if let Some(job) = migration {
        let row = shared_session_row(id)?.context("migration owner missing")?;
        ensure!(
            row.runtime_generation == generation && row.workspace_migration_id == Some(job),
            "migration hold changed"
        );
    } else {
        ensure!(
            crate::maintenance::automatic_turn_holds(std::iter::once(id))?.contains(id),
            "maintenance hold changed"
        );
    }
    AskStore::open_default()?.edit_gate_receipt(id, |s| {
        if let Some(p) = s
            .presence
            .get_mut(id)
            .filter(|p| p.runtime_generation == Some(generation))
        {
            p.automatic_gate
                .get_or_insert_with(|| Receipt {
                    intent: Intent {
                        generation,
                        individual: None,
                        projects: BTreeSet::new(),
                    },
                    status: Status::Pending,
                    stamp: uuid::Uuid::nil(),
                    reopening_at_ms: None,
                })
                .stamp = uuid::Uuid::new_v4();
        }
    })?;
    client.set_bound_gates(tools, true, &revision)?;
    Ok(Status::Confirmed)
}

fn close_batch(store: &AskStore, request: &str, ids: Vec<String>) {
    let n = ids.len().min(4);
    if n == 0 {
        return;
    }
    let deadline = Instant::now() + Duration::from_secs(3);
    let queue = Arc::new(Mutex::new(ids));
    let (tx, rx) = mpsc::channel();
    for _ in 0..n {
        let (queue, store, request, done) =
            (queue.clone(), store.clone(), request.to_owned(), tx.clone());
        let _ = std::thread::Builder::new()
            .name("pause-gate".into())
            .spawn(move || {
                while Instant::now() < deadline {
                    let Some(id) = queue.lock().ok().and_then(|mut q| q.pop()) else {
                        break;
                    };
                    if let Err(err) = immediate(&store, &id, &request, deadline) {
                        eprintln!("automatic turn gate of {id} pending: {err:#}");
                    }
                }
                let _ = done.send(());
            });
    }
    drop(tx);
    while rx
        .recv_timeout(deadline.saturating_duration_since(Instant::now()))
        .is_ok()
    {}
}

/// An HTTP reply acknowledges only the durable intent. Bound immediate
/// attempts globally and let the normal scheduler retry pending receipts.
pub(crate) fn schedule_agent(store: &AskStore, id: &str, result: &Value) {
    use std::sync::atomic::{AtomicUsize,Ordering};
    static ACTIVE: AtomicUsize = AtomicUsize::new(0);
    struct Slot;
    impl Drop for Slot {
        fn drop(&mut self) { ACTIVE.fetch_sub(1, Ordering::Relaxed); }
    }
    if result["changed"] != true || result["agentPause"]["automaticTurnGate"] != "pending" { return; }
    let Some(request) = result["agentPause"]["pauseId"].as_str() else { return };
    if ACTIVE.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| (n < 4).then_some(n+1)).is_err() {
        return;
    }
    let slot = Slot;
    let (store, id, request) = (store.clone(), id.to_owned(), request.to_owned());
    let _ = std::thread::Builder::new().name("pause-agent".into()).spawn(move || {
        let _slot = slot;
        if let Err(error) = immediate(&store, &id, &request, Instant::now()+Duration::from_secs(3)) {
            eprintln!("automatic turn gate of {id} pending: {error:#}");
        }
    });
}

pub(crate) fn finish_agent(store: &AskStore, id: &str, result: &mut Value) {
    let pause = &result["agentPause"];
    if pause["automaticTurnGate"] != "pending" {
        return;
    }
    let Some(request) = pause["pauseId"].as_str() else {
        return;
    };
    close_batch(store, request, vec![id.into()]);
    if let Ok(Some(Some(current))) = store.try_gate_controls(id, |s| {
        s.presence
            .get(id)
            .and_then(|p| p.agent_pause.as_ref())
            .filter(|p| p.pause_id.as_deref() == Some(request))
            .cloned()
    }) {
        result["agentPause"] = agent_pause::view(Some(&current));
    }
}

pub(crate) fn finish_project(store: &AskStore, result: &mut Value) {
    let Some(request) = result["runControl"]["pauseId"].as_str() else {
        return;
    };
    let Some(rows) = result["memberOutcomes"].as_array() else {
        return;
    };
    let ids = rows
        .iter()
        .filter(|r| r["reasonCode"] == "automatic_turn_gate_pending" || r["phase"] == "unknown")
        .filter_map(|r| r["sessionId"].as_str().map(str::to_owned))
        .collect();
    close_batch(store, request, ids);
    // The operation ledger records the partial state at commit. Only return
    // a newer projection of this same pause, never a subsequent operation.
    if let Ok(state) = store.overview(super::overview::Scope::Controls) {
        project_control::refresh_result(&state, result);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app_server::client::{AppServerClient, AppServerClientOptions, AppServerEndpoint};
    use crate::asks::store::tests::{private_authority, temp_store};
    use serde_json::json;
    use tungstenite::Message;
    const ID: &str = "cutex.gate-reply";

    // Hold the real OS lock until both the gate worker and an unrelated
    // authority callback have returned. The timeout only bounds a regression.
    fn competing_lock(store: &AskStore, exclusive: bool, work: impl FnOnce(AskStore) + Send + 'static) {
        let file = std::fs::OpenOptions::new().read(true).write(true).create(true)
            .truncate(false).open(store.dir().join("asks-v1.lock")).unwrap();
        if exclusive {
            fs2::FileExt::lock_exclusive(&file).unwrap();
        } else {
            fs2::FileExt::lock_shared(&file).unwrap();
        }
        let (done, finished) = mpsc::channel();
        let other = store.clone();
        let worker = std::thread::spawn(move || {
            let _instance = private_authority(other.dir());
            work(other);
            done.send(()).unwrap();
        });
        finished.recv_timeout(Duration::from_secs(5)).expect("gate waited behind AskStore");
        assert_eq!(
            pause_admission::try_with_authority(|_| Ok(())).unwrap(),
            pause_admission::Admission::Ready(())
        );
        drop(file);
        worker.join().unwrap();
    }

    #[test]
    fn gate_preparation_releases_authority_and_rechecks_each_permission() {
        use crate::asks::store::tests::{after_gate_prepare, run_with_private_hot_cache};
        if run_with_private_hot_cache() {
            return;
        }
        let (store, dir) = temp_store("gate-preparation");
        let _instance = private_authority(&dir);
        store.with_state(|s| {
            let p = s.presence.entry(ID.into()).or_default();
            p.online = true;
            p.runtime_generation = Some(7);
        }).unwrap();

        // A writer wins after the materialization, before the first try-lock.
        // Wait for its authority check and write before the gate may proceed.
        let other = store.clone();
        after_gate_prepare(false, move || {
            let worker = std::thread::spawn(move || {
                let _instance = private_authority(other.dir());
                assert_eq!(pause_admission::try_with_authority(|_| Ok(())).unwrap(),
                    pause_admission::Admission::Ready(()));
                other.with_state(|s| {
                    agent_pause::pause(s, ID, "owner", None, chrono::Utc::now());
                }).unwrap();
            });
            worker.join().unwrap();
        });
        let request = try_inspect(&store, |s, _| {
            individual(&s.presence[ID]).expect("the fresh projection must see the new pause")
        }).unwrap().expect("one position change should not cost a scheduler tick");

        let other = store.clone();
        after_gate_prepare(false, move || {
            other.with_state(|s| s.next_seq += 1).unwrap();
            after_gate_prepare(false, move || { other.with_state(|s| s.next_seq += 1).unwrap(); });
        });
        assert_eq!(try_inspect(&store, |_, _| panic!("unstable projection ran")).unwrap(), None::<()>);

        // Opening a connection cannot pin a pre-pause read transaction.
        let other = store.clone();
        after_gate_prepare(false, move || {
            other.with_state(|s| { agent_pause::resume(s, ID); }).unwrap();
        });
        validate_admission(&store, ID, false, false).unwrap();
        assert!(prepare_close(&store, ID, &request, 7, false, Instant::now()).unwrap().is_none());

        let request = store.with_state(|s| {
            agent_pause::pause(s, ID, "owner", None, chrono::Utc::now());
            individual(&s.presence[ID]).unwrap()
        }).unwrap();
        assert!(prepare_close(&store, ID, &request, 7, false, Instant::now()).unwrap().is_some());
        store.with_state(|s| agent_pause::resume(s, ID)).unwrap();

        // Even if admission is still open, a competing observation can
        // replace the receipt while this worker is preparing the writer.
        let replacement = uuid::Uuid::new_v4();
        let other = store.clone();
        after_gate_prepare(true, move || {
            assert_eq!(pause_admission::try_with_authority(|_| Ok(())).unwrap(),
                pause_admission::Admission::Ready(()));
            other.with_state(|s| {
                s.presence.get_mut(ID).unwrap().automatic_gate.as_mut().unwrap().stamp = replacement;
            }).unwrap();
        });
        assert!(validate_admission(&store, ID, false, false).is_err());
        assert_eq!(stamp(&store.snapshot().unwrap().presence[ID]), Some(replacement));
        validate_admission(&store, ID, false, false).unwrap();
        assert!(stamp(&store.snapshot().unwrap().presence[ID]).is_none());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn busy_gate_writes_leave_pending_and_release_authority_hot_and_legacy() {
        for legacy in [false, true] {
            let (store, dir) = temp_store("gate-contention");
            let _instance = private_authority(&dir);
            let mut seed = AskState::default();
            let p = seed.presence.entry(ID.into()).or_default();
            p.online = true;
            p.runtime_generation = Some(7);
            let pause = agent_pause::pause(&mut seed, ID, "owner", None, chrono::Utc::now());
            let request = pause["agentPause"]["pauseId"].as_str().unwrap().to_owned();
            if legacy {
                std::fs::create_dir_all(&dir).unwrap();
                std::fs::write(dir.join("asks-v1.json"), serde_json::to_vec(&seed).unwrap()).unwrap();
            } else {
                store.with_state(|s| *s = seed).unwrap();
            }
            let pending_id = request.clone();
            competing_lock(&store, true, move |other| {
                assert_eq!(try_inspect(&other, |_, _| panic!("busy timed read ran")).unwrap(), None::<()>);
                assert_eq!(prepare_close(&other, ID, &pending_id, 7, false, Instant::now()).unwrap(), None);
            });
            if legacy { assert!(!store.database_path().exists()); }
            let state = store.snapshot().unwrap();
            let p = &state.presence[ID];
            assert!(p.automatic_gate.is_none());
            assert_eq!(p.agent_pause.as_ref().unwrap().automatic_turn_gate, Some(Status::Pending));
            assert!(validate_admission(&store, ID, false, false).is_err());
            let (prepared, held) = prepare_close(&store, ID, &request, 7, false, Instant::now()).unwrap().unwrap();
            assert!(held);
            competing_lock(&store, true, move |other| {
                assert_eq!(other.try_edit_gate_receipt(ID, |s| {
                    acknowledge(s, ID, &prepared.intent, Status::Confirmed)
                }).unwrap(), None);
            });
            let state = store.snapshot().unwrap();
            assert_eq!(state.presence[ID].agent_pause.as_ref().unwrap().phase, AgentPausePhase::Pausing);
            assert_eq!(receipt(&state.presence[ID]).unwrap().status, Status::Pending);
            store.with_state(|s| agent_pause::resume(s, ID)).unwrap();
            // A shared reader allows the preflight but prevents stale-receipt removal.
            competing_lock(&store, false, |other| {
                let busy = validate_admission(&other, ID, false, false).unwrap_err();
                assert!(pause_admission::is_deferred(&busy));
            });
            assert!(store.snapshot().unwrap().presence[ID].automatic_gate.is_some());
            validate_admission(&store, ID, false, false).unwrap();
            assert!(store.snapshot().unwrap().presence[ID].automatic_gate.is_none());
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    // The hook runs after pre-opening SQLite, before reacquiring authority.
    fn contend(store: &AskStore, sql: bool, n: usize, released: impl FnOnce() + 'static) {
        use crate::asks::store::tests::after_gate_prepare;
        fn block(other: AskStore, sql: bool, n: usize, released: Box<dyn FnOnce()>) {
            assert_eq!(pause_admission::try_with_authority(|_| Ok(())).unwrap(),
                pause_admission::Admission::Ready(()));
            if n == 0 { return released(); }
            let blocker: Box<dyn FnOnce()> = if sql {
                let db = crate::management::v2::hot_store::open_selected_ask_writer(&other.database_path()).unwrap();
                db.execute_batch("BEGIN IMMEDIATE").unwrap();
                Box::new(move || db.execute_batch("ROLLBACK").unwrap())
            } else {
                let file = std::fs::OpenOptions::new().read(true).write(true)
                    .open(other.dir().join("asks-v1.lock")).unwrap();
                fs2::FileExt::try_lock_exclusive(&file).unwrap();
                Box::new(move || drop(file))
            };
            after_gate_prepare(true, move || {
                blocker();
                block(other, sql, n - 1, released);
            });
        }
        let other = store.clone();
        after_gate_prepare(true, move || block(other, sql, n, Box::new(released)));
    }

    #[test]
    fn immediate_gate_retries_local_writes_but_not_replaced_or_resumed_intents() {
        let (store, dir) = temp_store("gate-close-contention");
        let _instance = private_authority(&dir);
        let pause = || store.with_state(|s| {
            let p = s.presence.entry(ID.into()).or_default();
            p.online = true;
            p.runtime_generation = Some(7);
            agent_pause::pause(s, ID, "owner", None, chrono::Utc::now());
            individual(&s.presence[ID]).unwrap()
        }).unwrap();
        let deadline = || Instant::now() + Duration::from_secs(3);
        let request = pause();
        let other = store.clone();
        contend(&store, false, 1, move || {
            other.with_state(|s| { agent_pause::resume(s, ID); }).unwrap();
        });
        assert!(prepare_close(&store, ID, &request, 7, false, deadline()).unwrap().is_none());
        assert!(store.snapshot().unwrap().presence[ID].agent_pause.is_none());

        let request = pause();
        let other = store.clone();
        contend(&store, false, 1, move || {
            other.with_state(|s| {
                agent_pause::resume(s, ID);
                agent_pause::pause(s, ID, "owner", None, chrono::Utc::now());
            }).unwrap();
        });
        assert!(prepare_close(&store, ID, &request, 7, false, deadline()).unwrap().is_none());
        let state = store.snapshot().unwrap();
        let replacement = individual(&state.presence[ID]).unwrap();
        assert_ne!(request, replacement);
        assert!(receipt(&state.presence[ID]).is_none());

        let request = replacement;
        contend(&store, false, 1, || {});
        let (old, held) = prepare_close(&store, ID, &request, 7, false, deadline()).unwrap().unwrap();
        assert!(held);
        let other = store.clone();
        let same_request = request.clone();
        contend(&store, true, 1, move || {
            prepare_close(&other, ID, &same_request, 7, false, Instant::now()).unwrap().unwrap();
        });
        confirm_close(&store, ID, &old, deadline()).unwrap();
        let current = store.snapshot().unwrap().presence[ID].automatic_gate.clone().unwrap();
        assert_ne!(current.stamp, old.stamp);
        assert_eq!(current.status, Status::Pending);
        contend(&store, true, 1, || {});
        confirm_close(&store, ID, &current, deadline()).unwrap();
        let final_state = store.snapshot().unwrap();
        let p = &final_state.presence[ID];
        assert_eq!(p.automatic_gate.as_ref().unwrap().status, Status::Confirmed);
        assert_eq!(p.agent_pause.as_ref().unwrap().phase, AgentPausePhase::Paused);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn blocked_reply_does_not_publish_paused_or_hold_store_locks() {
        // The peer holds its reply while the main thread checks the store.
        // An unrelated cache refresh must not consume that RPC's deadline.
        if crate::asks::store::tests::run_with_private_hot_cache() {
            return;
        }
        // The successful case also covers two busy prepares and three
        // busy confirmations around exactly one native set request.
        for lost in [false, true] {
            let (store, dir) = temp_store("blocked-gate");
            let _instance = private_authority(&dir);
            store
                .with_state(|s| {
                    let p = s.presence.entry(ID.into()).or_default();
                    p.online = true;
                    p.runtime_generation = Some(7);
                })
                .unwrap();
            let pause =
                agent_pause::pause_intent(&store, ID, "owner", None, chrono::Utc::now(), None)
                    .unwrap();
            let request = pause["agentPause"]["pauseId"].as_str().unwrap().to_owned();
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let address = listener.local_addr().unwrap();
            let (ready, seen) = mpsc::channel();
            let (release, released) = mpsc::channel();
            let peer = std::thread::spawn(move || {
                let (socket, _) = listener.accept().unwrap();
                socket
                    .set_read_timeout(Some(Duration::from_secs(7)))
                    .unwrap();
                let mut ws = tungstenite::accept(socket).unwrap();
                let mut sets = 0;
                let revision = uuid::Uuid::new_v4().to_string();
                while let Ok(Message::Text(text)) = ws.read() {
                    let req: Value = serde_json::from_str(text.as_ref()).unwrap();
                    if req.get("id").is_none() {
                        continue;
                    }
                    let params = &req["params"];
                    let response = match req["method"].as_str().unwrap() {
                        "initialize" => json!({"toolGateVersion":2}),
                        "thread/toolGate/set" if params["inspectOnly"] == true => {
                            json!({"held":false,"threadId":"thread","automaticTurnsHeld":false,"gateRevision":revision})
                        }
                        "thread/toolGate/set" => {
                            assert_eq!(params["expectedGateRevision"], revision);
                            assert_eq!(params["automaticTurnsHeld"], true);
                            assert_eq!(params["held"], true);
                            sets += 1;
                            assert_eq!(sets, 1);
                            ready.send(()).unwrap();
                            released.recv_timeout(Duration::from_secs(6)).unwrap();
                            if lost {
                                break;
                            }
                            json!({"held":true,"threadId":"thread","automaticTurnsHeld":true,"gateRevision":uuid::Uuid::new_v4()})
                        }
                        _ => json!({}),
                    };
                    ws.send(Message::Text(
                        json!({"id":req["id"],"result":response}).to_string().into(),
                    ))
                    .unwrap();
                }
                assert_eq!(sets, 1);
            });
            let worker_store = store.clone();
            let worker = std::thread::spawn(move || {
                let _instance = private_authority(worker_store.dir());
                let client = AppServerClient::connect(AppServerClientOptions::new(
                    AppServerEndpoint::LoopbackWebSocket {
                        url: format!("ws://{address}/"),
                        bearer_token: None,
                    },
                ))
                .unwrap();
                let client = ExternalInputClient::disposal_loopback(
                    crate::launch::stock::ExternalInputBinding {
                        version: 1,
                        owner_id: ID.into(),
                        thread_id: "thread".into(),
                        runtime_generation: 7,
                        canonical_byte_limit: Default::default(),
                    },
                    client,
                );
                if !lost {
                    let other = worker_store.clone();
                    contend(&worker_store, false, 2, move || contend(&other, true, 3, || {}));
                }
                let start = Instant::now();
                let result = close_bound(&worker_store, ID, &request, 7, &client, start + Duration::from_secs(3));
                assert!(start.elapsed() < Duration::from_secs(8));
                result
            });
            seen.recv_timeout(Duration::from_secs(8)).unwrap();
            assert!(matches!(
                pause_admission::try_with_authority(|_| store.with_state(|s| {
                    assert!(!agent_pause::settle(s, ID, false, chrono::Utc::now()));
                    let pause = s.presence[ID].agent_pause.as_ref().unwrap();
                    assert_eq!(pause.phase, AgentPausePhase::Pausing);
                    assert_eq!(pause.automatic_turn_gate, Some(Status::Pending));
                    assert!(pause.paused_at.is_none());
                }))
                .unwrap(),
                pause_admission::Admission::Ready(_)
            ));
            release.send(()).unwrap();
            let outcome = worker.join().unwrap();
            assert_eq!(outcome.is_err(), lost, "{outcome:?}");
            peer.join().unwrap();
            store
                .inspect(|s| {
                    let pause = s.presence[ID].agent_pause.as_ref().unwrap();
                    assert_eq!(
                        pause.phase,
                        if lost {
                            AgentPausePhase::Pausing
                        } else {
                            AgentPausePhase::Paused
                        }
                    );
                    assert_eq!(
                        pause.automatic_turn_gate,
                        Some(if lost {
                            Status::Pending
                        } else {
                            Status::Confirmed
                        })
                    );
                })
                .unwrap();
            drop(store);
            let _ = std::fs::remove_dir_all(dir);
        }
    }
}

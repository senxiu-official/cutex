//! Human recovery of interrupted runtime actions, independent of migration plans.
use super::*;
use crate::config::atomic::write_private_pretty_json_atomic;
use crate::management::control_plane::HumanManagementPrincipal;
use crate::role_revision::CutexSessionId;
use crate::session::store::{
    load_cutex_session_store_from_path, save_locked_session_store, with_locked_session_store,
};
use anyhow::{ensure, Context};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct HumanRuntimeRecovery {
    pub action_id: AgentActionId,
    pub cutex_session_id: CutexSessionId,
    pub original_action_id: AgentActionId,
    pub claim_id: String,
    pub completed: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RuntimeActionStatus {
    pub action_id: AgentActionId,
    pub state: String,
    pub receipt: Option<StockRuntimeReceipt>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recovery: Option<HumanRuntimeRecovery>,
}

fn recovery_path(path: &Path, action: &AgentActionId) -> anyhow::Result<PathBuf> {
    Ok(path
        .parent()
        .context("session store parent missing")?
        .join("runtime/human-actions")
        .join(format!(
            "{}.json",
            super::store::request_sha256(action)?.as_str()
        )))
}

impl AgentManagementProvider {
    pub fn runtime_action_status(
        &self,
        path: &Path,
        action: &AgentActionId,
    ) -> anyhow::Result<RuntimeActionStatus> {
        match std::fs::read(recovery_path(path, action)?) {
            Ok(bytes) => {
                let recovery: HumanRuntimeRecovery = serde_json::from_slice(&bytes)?;
                return Ok(RuntimeActionStatus {
                    action_id: action.clone(),
                    state: if recovery.completed {
                        "succeeded"
                    } else {
                        "in_progress"
                    }
                    .into(),
                    receipt: None,
                    recovery: Some(recovery),
                });
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        let sessions = load_cutex_session_store_from_path(path)?;
        let receipt = match crate::session::receipt_retention::explicit_launch_receipt(&sessions, action.as_str())? {
            Some(ExplicitLaunchActionReceipt::Runtime(r)) => Some(r.clone()),
            Some(_) => anyhow::bail!("action is not a runtime start; use its specific status"),
            None => None,
        };
        let state = match &receipt {
            None => "not_started",
            Some(r) if r.stage == StockRuntimeStage::Ready => "succeeded",
            Some(r) if r.error.is_some() => "failed",
            Some(_) => "in_progress",
        };
        Ok(RuntimeActionStatus {
            action_id: action.clone(),
            state: state.into(),
            receipt,
            recovery: None,
        })
    }

    pub fn recover_failed_runtime(
        &self,
        _principal: &HumanManagementPrincipal,
        path: &Path,
        id: &CutexSessionId,
        action: &AgentActionId,
        runtime: &mut dyn StockRuntimeExecutor,
    ) -> anyhow::Result<HumanRuntimeRecovery> {
        // r271 (051 §2): fence-first when the owner route opted in.
        let lane = super::fence_first::fence_first_session_lane(Some(id.as_str()))?;
        let _locks = self.entry_locks(lane.as_deref(), false, "runtime recovery")?;
        let journal = recovery_path(path, action)?;
        let previous: Option<HumanRuntimeRecovery> = match std::fs::read(&journal) {
            Ok(bytes) => Some(serde_json::from_slice(&bytes)?),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => return Err(e.into()),
        };
        if let Some(previous) = &previous {
            ensure!(
                &previous.cutex_session_id == id && &previous.action_id == action,
                "recovery action conflicts with another request"
            );
            if previous.completed {
                return Ok(previous.clone());
            }
        }
        with_locked_session_store(path, |sessions| {
            let record = sessions
                .sessions
                .get(id.as_str())
                .context("agent not found")?;
            // A crash after the atomic session update leaves a prepared journal.
            // Finishing that journal must never affect a subsequent runtime.
            if let Some(previous) = &previous {
                if record.app_server_launch_claim_id.as_deref() != Some(&previous.claim_id) {
                    let mut done = previous.clone();
                    done.completed = true;
                    write_private_pretty_json_atomic(&journal, &done, "human runtime recovery")?;
                    return Ok(done);
                }
            }
            let claim = record
                .app_server_launch_claim_id
                .as_deref()
                .context("no interrupted start claim; refresh status or attach")?;
            let receipt = sessions
                .explicit_launch_receipts
                .values()
                .find_map(|r| match r {
                    ExplicitLaunchActionReceipt::Runtime(r)
                        if r.claim_id == claim && &r.review.subject.cutex_session_id == id =>
                    {
                        Some(r.clone())
                    }
                    _ => None,
                })
                .context("interrupted start receipt missing; inspect before repair")?;
            ensure!(
                receipt.stage != StockRuntimeStage::Ready,
                "runtime reached Ready; attach or stop it instead"
            );
            ensure!(
                record.runtime_pid.is_none()
                    && record.app_server_runtime.is_none()
                    && record.current_runtime_agent_id.is_none(),
                "agent has a recorded runtime; stop or reconcile that runtime first"
            );
            ensure!(
                receipt.publication.is_some(),
                "publication evidence missing; cannot determine child absence"
            );
            // Keep the original creator/child lease until the state update is durable.
            runtime.publication(&receipt)?;
            if receipt.binding.is_some() {
                ensure!(
                    runtime.published_owner_absent(&receipt)?,
                    "original runtime still exists; attach or stop it instead"
                );
            }
            let mut recovery = HumanRuntimeRecovery {
                action_id: action.clone(),
                cutex_session_id: id.clone(),
                original_action_id: receipt.action_id.clone(),
                claim_id: claim.into(),
                completed: false,
            };
            write_private_pretty_json_atomic(&journal, &recovery, "human runtime recovery")?;
            let record = sessions.sessions.get_mut(id.as_str()).unwrap();
            record.app_server_launch_claim_id = None;
            record.updated_at = chrono::Utc::now().to_rfc3339();
            // Keep the original failure receipt, generation, identity and history intact.
            save_locked_session_store(path, sessions)?;
            recovery.completed = true;
            write_private_pretty_json_atomic(&journal, &recovery, "human runtime recovery")?;
            Ok(recovery)
        })
    }
}

/// Liveness probe for an unresolved launch claim. Returns `Ok(true)` when the
/// claimed creator or child may still be running (the claim then protects a
/// real launch), `Ok(false)` when both are proven gone, and an error when the
/// evidence is ambiguous.
pub type LaunchClaimOwnerProbe<'a> = dyn FnMut(&crate::session::model::CutexSessionRecord, Option<&StockRuntimeReceipt>) -> anyhow::Result<bool>
    + 'a;

/// Stops one recorded runtime occurrence (the executor's exact stop: PID +
/// start time verified, then the runtime fields are cleared) for a launch
/// whose readiness already failed. Production: `native_stop::stop_and_commit`.
pub type WedgedLaunchStop<'a> = dyn FnMut(&crate::session::model::CutexSessionRecord) -> anyhow::Result<()> + 'a;

/// For a Spawned launch without a recorded failure whose child still runs:
/// `Ok(true)` only when its creator is proven gone, so nothing will finish
/// it (production: the Windows publication lease is free again,
/// `stock_lifecycle::published_creator_gone`). `Ok(false)` keeps the claim;
/// an error is ambiguous evidence and keeps it too.
pub type LaunchCreatorProbe<'a> = dyn FnMut(&crate::session::model::CutexSessionRecord, &StockRuntimeReceipt) -> anyhow::Result<bool>
    + 'a;

/// A launch whose creator already gave up: its child was spawned and
/// committed (stage Spawned), readiness failed (the receipt carries the
/// error) and nothing will ever finish it. With the provider execution lock
/// held no launch can be running, so a live child is abandoned, not in
/// progress (2026-10-13: such a child blocked every later start forever).
fn wedged_after_readiness(
    record: &crate::session::model::CutexSessionRecord,
    receipt: &StockRuntimeReceipt,
) -> bool {
    receipt.stage == StockRuntimeStage::Spawned
        && receipt.error.is_some()
        && receipt.binding.is_some()
        && record.app_server_runtime == receipt.binding
}

/// A published occurrence whose creator may have exited before its Ready
/// commit (no failure recorded): only the creator probe can tell.
fn spawned_without_outcome(
    record: &crate::session::model::CutexSessionRecord,
    receipt: &StockRuntimeReceipt,
) -> bool {
    receipt.stage == StockRuntimeStage::Spawned
        && receipt.error.is_none()
        && receipt.binding.is_some()
        && receipt.publication.is_some()
        && record.app_server_runtime == receipt.binding
}

#[derive(Clone, Copy)]
enum Wedge {
    ReadinessFailed,
    CreatorGone,
}

impl Wedge {
    fn label(self) -> &'static str {
        match self {
            Self::ReadinessFailed => "failed launch",
            Self::CreatorGone => "orphaned launch",
        }
    }

    fn note(self) -> &'static str {
        match self {
            Self::ReadinessFailed => {
                "readiness had failed; its live runtime was stopped and the claim cleared automatically"
            }
            Self::CreatorGone => {
                "no live launch creator held this launch before readiness was recorded (it exited or gave up); its orphaned runtime (receipt PID and start time verified) was stopped and the claim cleared automatically"
            }
        }
    }
}

enum ClaimCleanup {
    Nothing,
    Cleared,
    StopWedged(crate::session::model::CutexSessionRecord, Box<StockRuntimeReceipt>, Wedge),
}

/// The host authority fence (or the stock execution lock) was busy while the
/// caller held a session lane: nothing was read or cleared. Wraps
/// [`crate::asks::pause_admission::Deferred`], so `is_deferred` recognizes it
/// and clients get `admission_busy` / `hostBusy` (desktop design 050 §5).
thread_local! {
    static WEDGED_STOP_OUTSIDE_FENCE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Run `clear` so that a wedged launch's runtime is stopped after the host
/// fence is released (holding only the session lane) and the fence is taken
/// again only for the claim change (r271 launch-claim sweep, 051 §2).
pub fn with_wedged_stop_outside_fence<T>(clear: impl FnOnce() -> T) -> T {
    let previous = WEDGED_STOP_OUTSIDE_FENCE.with(|flag| flag.replace(true));
    let result = clear();
    WEDGED_STOP_OUTSIDE_FENCE.with(|flag| flag.set(previous));
    result
}

pub fn launch_claim_host_busy() -> anyhow::Error {
    anyhow::Error::new(crate::asks::pause_admission::Deferred)
        .context("host_busy: the launch claim check waits for the host authority fence; retry shortly")
}

/// A lane holder found a launch whose live runtime must be stopped (audit3
/// P2-2): stopping waits for process exit, so it never runs under the
/// session lane together with the execution lock and the host fence. Nothing
/// was stopped or written; the registration stays. Deferred (retryable
/// hostBusy), so `auto_clear_dead_launch_claim` queues the lane-free sweep,
/// which re-validates and stops outside the global locks.
pub fn launch_claim_stop_deferred() -> anyhow::Error {
    anyhow::Error::new(crate::asks::pause_admission::Deferred).context(
        "host_busy: a failed launch's runtime is stopped by the background launch-claim sweep; retry shortly",
    )
}

/// A failed launch's runtime could not be stopped (audit3 P2-2 M2). Not
/// [`crate::asks::pause_admission::Deferred`]: entries report the stop failure
/// and its reason (`runtime_stop_failed`), never an endless hostBusy, and
/// still queue the lane-free sweep to try again.
#[derive(Debug)]
pub struct LaunchStopFailed {
    pub cutex_session_id: String,
    pub claim_id: String,
    pub reason: String,
}

impl std::fmt::Display for LaunchStopFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "runtime_stop_failed: the runtime of agent {}'s failed launch (claim {}) could not be stopped: {}; the background launch-claim sweep tries again",
            self.cutex_session_id, self.claim_id, self.reason
        )
    }
}

impl std::error::Error for LaunchStopFailed {}

/// Whether `error` is (or wraps) a [`LaunchStopFailed`].
pub fn launch_stop_failed(error: &anyhow::Error) -> Option<&LaunchStopFailed> {
    error.chain().find_map(|cause| cause.downcast_ref::<LaunchStopFailed>())
}

/// The last stop failure per session, for the claim it was decided on
/// (audit3 P2-2 M2). Process-local: the sweep that stops runs in this
/// process, and a restart re-decides from the store. A new claim replaces
/// the entry; a successful stop or a changed launch removes it.
fn stop_failures() -> &'static std::sync::Mutex<std::collections::HashMap<String, (String, String)>> {
    static FAILURES: std::sync::OnceLock<std::sync::Mutex<std::collections::HashMap<String, (String, String)>>> =
        std::sync::OnceLock::new();
    FAILURES.get_or_init(Default::default)
}

fn record_stop_failure(id: &CutexSessionId, claim: &str, reason: &str) {
    if let Ok(mut failures) = stop_failures().lock() {
        failures.insert(id.as_str().to_string(), (claim.to_string(), reason.to_string()));
    }
}

fn last_stop_failure(id: &CutexSessionId, claim: &str) -> Option<String> {
    let failures = stop_failures().lock().ok()?;
    failures
        .get(id.as_str())
        .filter(|(failed_claim, _)| failed_claim == claim)
        .map(|(_, reason)| reason.clone())
}

fn forget_stop_failure(id: &CutexSessionId) {
    if let Ok(mut failures) = stop_failures().lock() {
        failures.remove(id.as_str());
    }
}

fn stop_failed_error(id: &CutexSessionId, claim: &str, reason: String) -> anyhow::Error {
    anyhow::Error::new(LaunchStopFailed {
        cutex_session_id: id.as_str().to_string(),
        claim_id: claim.to_string(),
        reason,
    })
}

#[cfg(test)]
thread_local! {
    /// Runs after the global locks were released and before the session lane
    /// is taken for the pre-stop check: where a replay can slip in (M1).
    static AFTER_RELEASE_HOOK: std::cell::RefCell<Option<Box<dyn FnMut()>>> = const { std::cell::RefCell::new(None) };
}

/// Pre-stop check under the session lane (audit3 P2-2 M1): the record still
/// carries the decided claim, binding, native id and generation, and the
/// receipt is still that claim's Spawned launch with the same failure (none
/// for an orphan whose creator is gone), binding, expected generation and
/// runtime agent. A receipt that became
/// Ready (an exact replay reused the child) is never stopped, even though
/// the generation and the binding did not change.
fn still_wedged_before_stop(
    current_record: &crate::session::model::CutexSessionRecord,
    current_receipt: &ExplicitLaunchActionReceipt,
    id: &CutexSessionId,
    record: &crate::session::model::CutexSessionRecord,
    receipt: &StockRuntimeReceipt,
) -> bool {
    let receipt_same = matches!(
        current_receipt,
        ExplicitLaunchActionReceipt::Runtime(current)
            if current.claim_id == receipt.claim_id
                && current.stage == StockRuntimeStage::Spawned
                && current.error == receipt.error
                && current.binding == receipt.binding
                && current.expected_generation == receipt.expected_generation
                && current.runtime_agent_id == receipt.runtime_agent_id
                && &current.review.subject.cutex_session_id == id
    );
    let current = current_record;
    let record_same = current.app_server_launch_claim_id.is_some()
        && current.app_server_launch_claim_id == record.app_server_launch_claim_id
        && current.app_server_launch_claim_id.as_deref() == Some(receipt.claim_id.as_str())
        && current.app_server_runtime.is_some()
        && current.app_server_runtime == record.app_server_runtime
        && current.codex_session_id == record.codex_session_id
        && current.runtime_generation == record.runtime_generation;
    receipt_same && record_same
}

/// The registration a wedged stop was decided on is still the one to clear
/// after the stop (audit3 P2-2): same receipt (claim, stage Spawned with the
/// decided failure or none, binding, expected generation) and the same occurrence on the
/// record (native id, runtime generation), whose claim and binding are either
/// unchanged or exactly what the stop cleared. A new claim or a new binding is
/// another launch: it is never cleared.
fn still_the_wedged_launch(
    sessions: &crate::session::model::CutexSessionStore,
    id: &CutexSessionId,
    record: &crate::session::model::CutexSessionRecord,
    receipt: &StockRuntimeReceipt,
) -> bool {
    let receipt_same = matches!(
        sessions.explicit_launch_receipts.get(receipt.action_id.as_str()),
        Some(ExplicitLaunchActionReceipt::Runtime(current))
            if current.claim_id == receipt.claim_id
                && current.stage == StockRuntimeStage::Spawned
                && current.error == receipt.error
                && current.binding == receipt.binding
                && current.expected_generation == receipt.expected_generation
                && current.runtime_agent_id == receipt.runtime_agent_id
    );
    let occurrence_same = sessions.sessions.get(id.as_str()).is_some_and(|current| {
        current.codex_session_id == record.codex_session_id
            && current.runtime_generation == record.runtime_generation
            && (current.app_server_launch_claim_id.is_none()
                || current.app_server_launch_claim_id == record.app_server_launch_claim_id)
            && (current.app_server_runtime.is_none() || current.app_server_runtime == record.app_server_runtime)
    });
    receipt_same && occurrence_same
}

impl AgentManagementProvider {
    /// Clear a launch claim (and stale `Prepared` start intents) left behind
    /// by a crashed launch, so the owner never has to replay or repair it by
    /// hand. Holds the provider execution and mutation locks, so no launch in
    /// this process can be in flight; `owner_alive` covers a spawned child or a
    /// creator elsewhere. A live owner keeps its claim (`launch_in_progress`),
    /// except a child whose launch already failed readiness: `stop_wedged`
    /// stops it, then the claim is released and the action Abandoned.
    /// Returns whether anything was cleared.
    pub fn clear_dead_launch_claim(
        &self,
        path: &Path,
        id: &CutexSessionId,
        owner_alive: &mut LaunchClaimOwnerProbe<'_>,
        stop_wedged: &mut WedgedLaunchStop<'_>,
    ) -> anyhow::Result<bool> {
        self.clear_dead_launch_claim_with_creator(path, id, owner_alive, &mut |_, _| Ok(false), stop_wedged)
    }

    /// [`Self::clear_dead_launch_claim`], which also stops the live child of a
    /// Spawned launch without a recorded failure once `creator_gone` proves
    /// that its creator exited (startup, restart and every later start run
    /// this check). The stop is the executor's exact stop: receipt PID and
    /// start time verified, the published job only.
    pub fn clear_dead_launch_claim_with_creator(
        &self,
        path: &Path,
        id: &CutexSessionId,
        owner_alive: &mut LaunchClaimOwnerProbe<'_>,
        creator_gone: &mut LaunchCreatorProbe<'_>,
        stop_wedged: &mut WedgedLaunchStop<'_>,
    ) -> anyhow::Result<bool> {
        // r271 lock protocol (051 §2, decision A): a caller holding a session
        // lane never waits for the execution lock or the host fence; lifecycle
        // takes lanes after both (native stop). It only tries, and a busy host
        // is a typed, retryable hostBusy (`launch_claim_host_busy`). Lane-free
        // callers keep the blocking path.
        let lane_held = crate::management::v2::session_coordination::thread_holds_lane();
        let execution = if lane_held {
            match super::provider::provider_execution_lock().try_lock() {
                Ok(guard) => guard,
                Err(std::sync::TryLockError::WouldBlock) => return Err(launch_claim_host_busy()),
                Err(std::sync::TryLockError::Poisoned(_)) => anyhow::bail!("stock execution lock unavailable"),
            }
        } else {
            super::provider::provider_execution_lock()
                .lock()
                .map_err(|_| anyhow::anyhow!("stock execution lock unavailable"))?
        };
        let mutation = if lane_held {
            self.store().try_lock_delivery_mutations()?.ok_or_else(launch_claim_host_busy)?
        } else {
            self.store().lock_mutations()?
        };
        let mut locks = Some((execution, mutation));
        let outcome = with_locked_session_store(path, |sessions| {
            let Some(record) = sessions.sessions.get(id.as_str()).cloned() else {
                return Ok(ClaimCleanup::Nothing);
            };
            let claim = record.app_server_launch_claim_id.clone();
            let claimed = claim.as_deref().and_then(|claim| {
                sessions
                    .explicit_launch_receipts
                    .values()
                    .find_map(|r| match r {
                        ExplicitLaunchActionReceipt::Runtime(r)
                            if r.claim_id == claim && &r.review.subject.cutex_session_id == id =>
                        {
                            Some(r.clone())
                        }
                        _ => None,
                    })
            });
            // A Prepared intent without a claim never spawned anything; with
            // the execution lock held it cannot be in progress.
            let stale_prepared: Vec<String> = sessions
                .explicit_launch_receipts
                .iter()
                .filter_map(|(action, r)| match r {
                    ExplicitLaunchActionReceipt::Runtime(r)
                        if r.stage == StockRuntimeStage::Prepared
                            && &r.review.subject.cutex_session_id == id
                            && claim.as_deref() != Some(r.claim_id.as_str()) =>
                    {
                        Some(action.clone())
                    }
                    _ => None,
                })
                .collect();
            if claim.is_none() && stale_prepared.is_empty() {
                return Ok(ClaimCleanup::Nothing);
            }
            if let Some(claim) = &claim {
                if owner_alive(&record, claimed.as_ref())? {
                    if let Some(receipt) = claimed.as_ref().filter(|r| wedged_after_readiness(&record, r)) {
                        // Stopped outside this store lock (the stop commits
                        // through the store itself) and outside the global
                        // locks (below).
                        return Ok(ClaimCleanup::StopWedged(record.clone(), Box::new(receipt.clone()), Wedge::ReadinessFailed));
                    }
                    let mut inconclusive = String::new();
                    if let Some(receipt) = claimed.as_ref().filter(|r| spawned_without_outcome(&record, r)) {
                        match creator_gone(&record, receipt) {
                            Ok(true) => {
                                return Ok(ClaimCleanup::StopWedged(record.clone(), Box::new(receipt.clone()), Wedge::CreatorGone));
                            }
                            Ok(false) => {}
                            Err(error) => inconclusive = format!(" (creator check inconclusive: {error:#})"),
                        }
                    }
                    anyhow::bail!(
                        "launch_in_progress: agent {} has a live launch (claim {claim}); wait for it or stop that runtime{inconclusive}",
                        id.as_str()
                    );
                }
            }
            let note = "launch owner absent; claim cleared automatically".to_string();
            let now = chrono::Utc::now().to_rfc3339();
            let current = sessions.sessions.get_mut(id.as_str()).unwrap();
            if claim.is_some() {
                current.app_server_launch_claim_id = None;
                // A spawned-but-never-registered child of this claim is dead:
                // drop its binding so the next start sees an offline agent.
                if let Some(binding) = claimed.as_ref().and_then(|r| r.binding.as_ref()) {
                    if current.app_server_runtime.as_ref() == Some(binding) {
                        current.app_server_runtime = None;
                        current.runtime_pid = None;
                        if let Some(receipt) = &claimed {
                            if current.current_runtime_agent_id.as_deref() == Some(receipt.runtime_agent_id.as_str()) {
                                current.current_runtime_agent_id = None;
                            }
                        }
                    }
                }
                current.updated_at = now.clone();
            }
            let mut abandoned = stale_prepared;
            if let Some(receipt) = &claimed {
                abandoned.push(receipt.action_id.to_string());
            }
            mark_abandoned(sessions, &abandoned, &note, &now);
            save_locked_session_store(path, sessions)?;
            Ok(ClaimCleanup::Cleared)
        })?;
        let (record, receipt, wedge) = match outcome {
            ClaimCleanup::Nothing => return Ok(false),
            ClaimCleanup::Cleared => return Ok(true),
            ClaimCleanup::StopWedged(record, receipt, wedge) => (record, receipt, wedge),
        };
        let action = receipt.action_id.clone();
        // audit3 P2-2: a stop waits for the process to exit (on Windows up to
        // the job and process budgets) and must never run under the execution
        // lock and the host fence, which every other session's start and
        // admission need. The launch-claim sweep (r271, 051 §2) and every other
        // lane-free caller release them, stop, and take them again only for
        // the claim change. A lane holder (start, exit reconciliation) never
        // blocks on the fence again, so it does not stop at all: it leaves the
        // registration untouched and hands the stop to the sweep.
        let outside = WEDGED_STOP_OUTSIDE_FENCE.with(std::cell::Cell::get) || !lane_held;
        let claim = receipt.claim_id.clone();
        drop(locks.take());
        if !outside {
            // M2: a stop the sweep already tried for this very claim failed:
            // say so (and why) instead of hostBusy; the caller re-queues.
            if let Some(reason) = last_stop_failure(id, &claim) {
                return Err(stop_failed_error(id, &claim, reason));
            }
            return Err(launch_claim_stop_deferred());
        }
        #[cfg(test)]
        {
            let hook = AFTER_RELEASE_HOOK.with(|hook| hook.borrow_mut().take());
            if let Some(mut hook) = hook {
                hook();
                AFTER_RELEASE_HOOK.with(|slot| *slot.borrow_mut() = Some(hook));
            }
        }
        // M1: check again and stop within one reservation of the session
        // lane (Management-process starts and lifecycle hold it; the
        // production native stop nests on it) and while holding the
        // per-session launch lock (every stock start/replay, any process).
        // Lock order: lane (awaited, no global lock held) -> launch lock
        // (tried) -> stop -> lane released -> execution lock -> host fence
        // (awaited while the launch lock is held: no holder of those ever
        // waits for the launch lock) -> commit -> launch lock released.
        let lane = crate::management::v2::user_input::session_input_lock(id.as_str())?;
        let reservation = if crate::management::v2::session_coordination::thread_lane_try_only()
            && !lane.held_by_current_thread()
        {
            lane.try_lock().map_err(|_| launch_claim_host_busy())?
        } else {
            lane.reserve()?
        };
        // Review 2: lanes are process-local, and a start or exact replay in
        // the Agent Bus process takes none (and waits for readiness with the
        // global locks released). The per-session kernel launch lock is held
        // by every stock start/replay until Ready or its failure is settled;
        // held here from the check until the stop is committed. Busy: a
        // launch is in progress somewhere, nothing is stopped (hostBusy, the
        // sweep keeps it queued and tries again).
        let Some(launch_lock) = super::launch_lock::try_session_launch_lock(path, id)? else {
            drop(reservation);
            return Err(super::launch_lock::session_launch_busy(id));
        };
        let current = crate::session::store::wedged_launch_at(path, id.as_str(), receipt.action_id.as_str())?;
        if !current.as_ref().is_some_and(|(session, launch)| {
            still_wedged_before_stop(session, launch, id, &record, &receipt)
        }) {
            drop(reservation);
            forget_stop_failure(id);
            anyhow::bail!(
                "launch_changed: agent {} no longer has {} {} (claim {claim}) as it was decided; nothing was stopped",
                id.as_str(),
                wedge.label(),
                action.as_str()
            );
        }
        let stopped = stop_wedged(&record);
        drop(reservation);
        if let Err(error) = stopped {
            let reason = format!("{:#}", error.context(format!("stopping the runtime of {} {}", wedge.label(), action.as_str())));
            record_stop_failure(id, &claim, &reason);
            return Err(stop_failed_error(id, &claim, reason));
        }
        forget_stop_failure(id);
        let execution = super::provider::provider_execution_lock()
            .lock()
            .map_err(|_| anyhow::anyhow!("stock execution lock unavailable"))?;
        let _locks = (execution, self.store().lock_mutations()?);
        let committed = with_locked_session_store(path, |sessions| {
            // Compare again before committing: the locks were released.
            anyhow::ensure!(
                still_the_wedged_launch(sessions, id, &record, &receipt),
                "launch_changed: the runtime of {} {} was stopped, but agent {} has another launch or occurrence now; its registration is left as it is",
                wedge.label(),
                action.as_str(),
                id.as_str()
            );
            let now = chrono::Utc::now().to_rfc3339();
            if let Some(current) = sessions.sessions.get_mut(id.as_str()) {
                if current.app_server_launch_claim_id == record.app_server_launch_claim_id {
                    current.app_server_launch_claim_id = None;
                    current.updated_at = now.clone();
                }
            }
            mark_abandoned(sessions, &[action.to_string()], wedge.note(), &now);
            save_locked_session_store(path, sessions)?;
            Ok(true)
        });
        // Held from the pre-stop check through this commit.
        drop(launch_lock);
        committed
    }
}

fn mark_abandoned(
    sessions: &mut crate::session::model::CutexSessionStore,
    actions: &[String],
    note: &str,
    now: &str,
) {
    for action in actions {
        if let Some(ExplicitLaunchActionReceipt::Runtime(r)) =
            sessions.explicit_launch_receipts.get_mut(action)
        {
            if r.stage != StockRuntimeStage::Ready {
                r.stage = StockRuntimeStage::Abandoned;
                // Keep the original failure visible next to the cleanup note.
                r.error = Some(match r.error.take() {
                    Some(previous) if previous != note => format!("{note} (was: {previous})"),
                    _ => note.to_string(),
                });
                r.updated_at = now.to_string();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::launch::stock::StockBundle;
    use crate::session::model::{CutexAppServerRuntimeBinding, CutexSessionRecord};
    use serde_json::json;

    struct Executor {
        busy: bool,
    }
    impl StockRuntimeExecutor for Executor {
        fn publication(&mut self, r: &StockRuntimeReceipt) -> anyhow::Result<StockPublication> {
            ensure!(!self.busy, "publication lease busy");
            Ok(r.publication.clone().unwrap())
        }
        fn published_owner_absent(&mut self, _: &StockRuntimeReceipt) -> anyhow::Result<bool> {
            Ok(false)
        }
        fn stop(&mut self, _: &CutexSessionRecord) -> anyhow::Result<()> {
            panic!("recovery must not stop")
        }
        fn spawn(
            &mut self,
            _: &CutexSessionRecord,
            _: &StockBundle,
            _: &StockRuntimeReceipt,
        ) -> anyhow::Result<CutexAppServerRuntimeBinding> {
            panic!("recovery must not spawn")
        }
        fn connect(
            &mut self,
            _: &CutexSessionRecord,
            _: &StockRuntimeReceipt,
        ) -> anyhow::Result<()> {
            panic!("recovery must not connect")
        }
        fn cleanup_owned(&mut self) -> anyhow::Result<()> {
            panic!("recovery must not signal")
        }
        fn retain_owner(&mut self) {
            panic!("no owner")
        }
    }
    struct Fixture {
        root: PathBuf,
        path: PathBuf,
        provider: AgentManagementProvider,
        id: CutexSessionId,
        original: StockRuntimeReceipt,
    }
    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }
    fn fixture() -> Fixture {
        let root = std::env::temp_dir().join(format!("cutex-recovery-{}", uuid::Uuid::new_v4()));
        let path = root.join("cutex-sessions.json");
        let provider = AgentManagementProvider::open(root.join("provider")).unwrap();
        let mut record = CutexSessionRecord::new(
            // Unique: lanes and remembered stop failures are process-wide.
            format!("cutex.recovery-test-{}", &uuid::Uuid::new_v4().simple().to_string()[..12]),
            Some(uuid::Uuid::new_v4().to_string()),
            "private".into(),
            "/private".into(),
            None,
        )
        .unwrap();
        let id = CutexSessionId::new(record.cutex_session_id.clone()).unwrap();
        record.app_server_launch_claim_id = Some("claim-original".into());
        let original: StockRuntimeReceipt = serde_json::from_value(json!({
            "action_id":"original-start", "stage":"claimed", "claim_id":"claim-original", "runtime_agent_id":"runtime-original", "expected_generation":1,
            "binding":null,"publication":{"path":"/private/claim","device":1,"inode":2},"error":"spawn failed: TMPDIR missing","updated_at":"2026-09-13T00:00:00Z",
            "review":{
                "subject":{"cutex_session_id":record.cutex_session_id,"formal_name":"Recovery test","durable_sha256":"a".repeat(64),"authority_sha256":"b".repeat(64),"current_project_id":null,"revision":0,"runtime_generation":0},
                "contract":{"version":2,"native_id":record.codex_session_id,"native_home":"/private","bundle_manifest":"/private/manifest","bundle_sha256":"c".repeat(64)},
                "configuration":{"profile_name":"alpha","profile_id":"private-profile","inherited":false,"profile_sha256":"c".repeat(64),"account_sha256":"d".repeat(64),"model":"private-model","reasoning":null,"model_provider":"private","provider":{"name":"private","base_url":"http://127.0.0.1:1/v1","wire_api":"responses","requires_openai_auth":false,"supports_websockets":false},"sandbox":"read-only","approval":"on-request"},"restart":false
            }
        })).unwrap();
        with_locked_session_store(&path, |s| {
            s.sessions.insert(id.as_str().into(), record);
            s.explicit_launch_receipts.insert(
                original.action_id.as_str().into(),
                ExplicitLaunchActionReceipt::Runtime(original.clone()),
            );
            save_locked_session_store(&path, s)
        })
        .unwrap();
        Fixture {
            root,
            path,
            provider,
            id,
            original,
        }
    }
    #[test]
    fn recovery_clears_only_absent_owner_claim_and_is_idempotent() {
        let f = fixture();
        let action = AgentActionId::new("human-recovery-test").unwrap();
        let before = load_cutex_session_store_from_path(&f.path).unwrap();
        let done = f
            .provider
            .recover_failed_runtime(
                &HumanManagementPrincipal::authenticated(),
                &f.path,
                &f.id,
                &action,
                &mut Executor { busy: false },
            )
            .unwrap();
        assert!(done.completed);
        let recovery_status = f.provider.runtime_action_status(&f.path, &action).unwrap();
        assert_eq!(recovery_status.state, "succeeded");
        assert_eq!(recovery_status.recovery, Some(done.clone()));
        let after = load_cutex_session_store_from_path(&f.path).unwrap();
        let r = &after.sessions[f.id.as_str()];
        assert!(r.app_server_launch_claim_id.is_none());
        assert_eq!(
            r.codex_session_id,
            before.sessions[f.id.as_str()].codex_session_id
        );
        assert_eq!(
            r.runtime_generation,
            before.sessions[f.id.as_str()].runtime_generation
        );
        assert_eq!(
            serde_json::to_value(&after.explicit_launch_receipts).unwrap(),
            serde_json::to_value(&before.explicit_launch_receipts).unwrap()
        );
        assert_eq!(
            done,
            f.provider
                .recover_failed_runtime(
                    &HumanManagementPrincipal::authenticated(),
                    &f.path,
                    &f.id,
                    &action,
                    &mut Executor { busy: true }
                )
                .unwrap()
        );
        let state = f
            .provider
            .runtime_action_status(&f.path, &f.original.action_id)
            .unwrap();
        assert_eq!(state.state, "failed");
    }
    /// r271 (051 §2 decision A): a lane holder never waits for the host
    /// fence or the execution lock. With either busy it gets a typed hostBusy
    /// within milliseconds (no deadlock, no lock-order panic) and nothing is
    /// cleared; the lane-free path then clears the dead claim.
    #[test]
    fn lane_holder_gets_host_busy_instead_of_waiting_for_the_fence() {
        let f = fixture();
        let lane = crate::management::v2::session_coordination::session_lane(&uuid::Uuid::new_v4().to_string()).unwrap();
        let probe_never = &mut |_: &crate::session::model::CutexSessionRecord, _: Option<&StockRuntimeReceipt>| -> anyhow::Result<bool> {
            panic!("a busy host never reaches the claim probe")
        };
        // Host fence held elsewhere (a lifecycle action).
        let (held_tx, held_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let root = f.root.join("provider");
        let holder = std::thread::spawn(move || {
            let store = AgentManagementStore::open(&root).unwrap();
            let _fence = store.lock_mutations().unwrap();
            held_tx.send(()).unwrap();
            let _ = release_rx.recv();
        });
        held_rx.recv().unwrap();
        {
            let _lane = lane.reserve().unwrap();
            let started = std::time::Instant::now();
            let error = f.provider.clear_dead_launch_claim(&f.path, &f.id, probe_never, &mut |_| panic!("nothing to stop")).unwrap_err();
            assert!(started.elapsed() < std::time::Duration::from_millis(500), "{:?}", started.elapsed());
            assert!(crate::asks::pause_admission::is_deferred(&error), "{error:#}");
            assert!(format!("{error:#}").starts_with("host_busy"), "{error:#}");
        }
        assert!(load_cutex_session_store_from_path(&f.path).unwrap().sessions[f.id.as_str()].app_server_launch_claim_id.is_some());
        release_tx.send(()).unwrap();
        holder.join().unwrap();
        // Execution lock busy (a launch in this process): same answer.
        {
            let (held_tx, held_rx) = std::sync::mpsc::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
            let holder = std::thread::spawn(move || {
                let _execution = super::super::provider::provider_execution_lock().lock().unwrap();
                held_tx.send(()).unwrap();
                let _ = release_rx.recv();
            });
            held_rx.recv().unwrap();
            let _lane = lane.reserve().unwrap();
            let error = f.provider.clear_dead_launch_claim(&f.path, &f.id, probe_never, &mut |_| panic!("nothing to stop")).unwrap_err();
            assert!(crate::asks::pause_admission::is_deferred(&error), "{error:#}");
            release_tx.send(()).unwrap();
            holder.join().unwrap();
        }
        // Lane free and fence free: the dead claim is cleared as before.
        assert!(f.provider.clear_dead_launch_claim(&f.path, &f.id, &mut |_, _| Ok(false), &mut |_| panic!("nothing to stop")).unwrap());
        assert!(load_cutex_session_store_from_path(&f.path).unwrap().sessions[f.id.as_str()].app_server_launch_claim_id.is_none());
    }

    #[test]
    fn dead_launch_claim_is_cleared_automatically_and_action_is_abandoned() {
        let f = fixture();
        let before = load_cutex_session_store_from_path(&f.path).unwrap();
        let mut probed = 0;
        let cleared = f
            .provider
            .clear_dead_launch_claim(
                &f.path,
                &f.id,
                &mut |record, receipt| {
                    probed += 1;
                    assert_eq!(record.app_server_launch_claim_id.as_deref(), Some("claim-original"));
                    assert_eq!(receipt.map(|r| r.action_id.as_str()), Some("original-start"));
                    Ok(false)
                },
                &mut |_| panic!("dead owner: nothing to stop"),
            )
            .unwrap();
        assert!(cleared);
        assert_eq!(probed, 1);
        let after = load_cutex_session_store_from_path(&f.path).unwrap();
        let record = &after.sessions[f.id.as_str()];
        assert!(record.app_server_launch_claim_id.is_none());
        assert_eq!(
            record.runtime_generation,
            before.sessions[f.id.as_str()].runtime_generation
        );
        let ExplicitLaunchActionReceipt::Runtime(receipt) =
            &after.explicit_launch_receipts[f.original.action_id.as_str()]
        else {
            panic!("runtime receipt expected")
        };
        assert_eq!(receipt.stage, StockRuntimeStage::Abandoned);
        assert_eq!(
            f.provider
                .runtime_action_status(&f.path, &f.original.action_id)
                .unwrap()
                .state,
            "failed"
        );
        // Nothing left to clear: no probe, no write.
        let bytes = crate::session::store::session_store_json_bytes(&f.path).unwrap();
        assert!(!f
            .provider
            .clear_dead_launch_claim(&f.path, &f.id, &mut |_, _| panic!("no claim to probe"), &mut |_| panic!("nothing to stop"))
            .unwrap());
        assert_eq!(bytes, crate::session::store::session_store_json_bytes(&f.path).unwrap());
    }

    fn binding(pid: u32) -> CutexAppServerRuntimeBinding {
        serde_json::from_value(json!({
            "transport":"unix_socket","endpoint":"unix:///private/native.sock","pid":pid,
            "runtime_dir":"/private/runtime","diagnostic_journal_path":"/private/journal",
            "schema_version":"stock","schema_sha256":"e".repeat(64),"started_at":"2026-10-13T00:00:00Z"
        }))
        .unwrap()
    }

    /// The store as a failed-readiness launch leaves it (2026-10-13): claim,
    /// committed binding of a live child, receipt Spawned with the error.
    fn wedge(f: &Fixture) -> StockRuntimeReceipt {
        let mut receipt = f.original.clone();
        receipt.stage = StockRuntimeStage::Spawned;
        receipt.binding = Some(binding(4242));
        receipt.error = Some("readiness incomplete: app-server request failed with -32600: unreadable external input history; replay exact action".into());
        with_locked_session_store(&f.path, |s| {
            let record = s.sessions.get_mut(f.id.as_str()).unwrap();
            record.app_server_runtime = receipt.binding.clone();
            record.runtime_pid = Some(4242);
            s.explicit_launch_receipts.insert(
                receipt.action_id.to_string(),
                ExplicitLaunchActionReceipt::Runtime(receipt.clone()),
            );
            save_locked_session_store(&f.path, s)
        })
        .unwrap();
        receipt
    }

    fn receipt_of(f: &Fixture) -> StockRuntimeReceipt {
        let store = load_cutex_session_store_from_path(&f.path).unwrap();
        let ExplicitLaunchActionReceipt::Runtime(receipt) =
            &store.explicit_launch_receipts[f.original.action_id.as_str()]
        else {
            panic!("runtime receipt expected")
        };
        receipt.clone()
    }

    #[test]
    fn wedged_launch_reads_only_the_exact_session_and_action_together() {
        use crate::session::store::wedged_launch_at;
        let f = fixture();
        let expected = wedge(&f);
        let session = f.id.as_str();
        let action = expected.action_id.as_str();
        let (result, counts) = crate::store::metrics::measure(|| wedged_launch_at(&f.path, session, action));
        let (current, receipt) = result.unwrap().unwrap();
        assert_eq!(counts.whole_state_copies, 0);
        assert_eq!(counts.rows_materialized, 2);
        assert!(still_wedged_before_stop(&current, &receipt, &f.id, &current, &expected));
        assert!(wedged_launch_at(&f.path, session, "unrelated-action").unwrap().is_none());
        assert!(wedged_launch_at(&f.path, "cutex.other", action).unwrap().is_none());
    }

    #[test]
    fn live_child_of_failed_readiness_is_stopped_and_claim_cleared() {
        let f = fixture();
        wedge(&f);
        let mut stopped = Vec::new();
        let path = f.path.clone();
        let cleared = f
            .provider
            .clear_dead_launch_claim(&f.path, &f.id, &mut |_, _| Ok(true), &mut |record| {
                stopped.push(record.app_server_runtime.as_ref().map(|b| b.pid));
                // What the production stop commits after its exact stop.
                commit_stock_runtime_stop(&path, record)
            })
            .unwrap();
        assert!(cleared);
        assert_eq!(stopped, vec![Some(4242)]);
        let store = load_cutex_session_store_from_path(&f.path).unwrap();
        let record = &store.sessions[f.id.as_str()];
        assert!(record.app_server_launch_claim_id.is_none());
        assert!(record.app_server_runtime.is_none() && record.runtime_pid.is_none());
        let receipt = receipt_of(&f);
        assert_eq!(receipt.stage, StockRuntimeStage::Abandoned);
        assert!(receipt.error.as_deref().unwrap().contains("unreadable external input history"));
        // Healed: the next attempt has nothing to probe or stop.
        assert!(!f
            .provider
            .clear_dead_launch_claim(&f.path, &f.id, &mut |_, _| panic!("no claim"), &mut |_| panic!("nothing to stop"))
            .unwrap());
    }

    #[test]
    fn failed_stop_of_wedged_child_keeps_the_claim() {
        let f = fixture();
        wedge(&f);
        let before = crate::session::store::session_store_json_bytes(&f.path).unwrap();
        let error = f
            .provider
            .clear_dead_launch_claim(&f.path, &f.id, &mut |_, _| Ok(true), &mut |_| {
                anyhow::bail!("process identity mismatch")
            })
            .unwrap_err();
        assert!(format!("{error:#}").contains("process identity mismatch"), "{error:#}");
        assert_eq!(before, crate::session::store::session_store_json_bytes(&f.path).unwrap());
    }

    #[test]
    fn live_spawned_child_without_error_is_still_in_progress() {
        let f = fixture();
        let mut receipt = wedge(&f);
        receipt.error = None;
        crate::session::store::update_receipt_row::<crate::session::store::ExplicitLaunchReceipts>(
            &f.path,
            &receipt.action_id.to_string(),
            Some(ExplicitLaunchActionReceipt::Runtime(receipt.clone())),
        )
        .unwrap();
        let error = f
            .provider
            .clear_dead_launch_claim(&f.path, &f.id, &mut |_, _| Ok(true), &mut |_| panic!("must not stop"))
            .unwrap_err();
        assert!(error.to_string().contains("launch_in_progress"), "{error:#}");
    }

    /// audit3 P2-2: a session-lane holder (start, exit reconciliation) never
    /// stops a wedged launch under the global locks: nothing is stopped or
    /// written, the answer is a retryable hostBusy (the caller queues the
    /// lane-free sweep).
    #[test]
    fn lane_holder_defers_the_wedged_stop_to_the_sweep() {
        // Test this lane's deferral, independent of the process-wide mutex
        // deliberately held by other launch-claim tests.
        if crate::test_support::test_runs_in_private_home(
            "agent_management::human_runtime::tests::lane_holder_defers_the_wedged_stop_to_the_sweep",
        ) {
            return;
        }
        let f = fixture();
        wedge(&f);
        let before = crate::session::store::session_store_json_bytes(&f.path).unwrap();
        let lane = crate::management::v2::session_coordination::session_lane(&uuid::Uuid::new_v4().to_string()).unwrap();
        let reservation = lane.reserve().unwrap();
        assert!(crate::management::v2::session_coordination::thread_holds_lane());
        let error = f
            .provider
            .clear_dead_launch_claim(&f.path, &f.id, &mut |_, _| Ok(true), &mut |_| panic!("a lane holder must not stop"))
            .unwrap_err();
        assert!(crate::asks::pause_admission::is_deferred(&error), "{error:#}");
        assert!(format!("{error:#}").contains("background launch-claim sweep"), "{error:#}");
        assert_eq!(before, crate::session::store::session_store_json_bytes(&f.path).unwrap());
        drop(reservation);
        // The sweep (lane-free, stop outside the fence) then clears it.
        let path = f.path.clone();
        let cleared = with_wedged_stop_outside_fence(|| {
            f.provider.clear_dead_launch_claim(&f.path, &f.id, &mut |_, _| Ok(true), &mut |record| commit_stock_runtime_stop(&path, record))
        })
        .unwrap();
        assert!(cleared);
        assert_eq!(receipt_of(&f).stage, StockRuntimeStage::Abandoned);
    }

    /// audit3 P2-2: while `stop_wedged` waits (a stuck process), another
    /// thread gets the execution lock and the host fence: the stop holds
    /// neither. Simulated stop only, nothing is terminated.
    #[test]
    fn wedged_stop_runs_with_the_execution_lock_and_host_fence_free() {
        let f = fixture();
        wedge(&f);
        let path = f.path.clone();
        let store_root = f.path.parent().unwrap().join("provider");
        let mut observed = None;
        let cleared = f
            .provider
            .clear_dead_launch_claim(&f.path, &f.id, &mut |_, _| Ok(true), &mut |record| {
                let free = std::thread::scope(|scope| {
                    scope
                        .spawn(|| {
                            // Another provider handle on the same store, as another request would have.
                            let other = AgentManagementProvider::open(store_root.clone()).unwrap();
                            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
                            loop {
                                // Other tests may hold the process-wide execution lock briefly.
                                if let Ok(execution) = super::super::provider::provider_execution_lock().try_lock() {
                                    let fence = other.store().try_lock_delivery_mutations().unwrap().is_some();
                                    drop(execution);
                                    break fence;
                                }
                                assert!(std::time::Instant::now() < deadline, "execution lock held during the stop");
                                std::thread::sleep(std::time::Duration::from_millis(5));
                            }
                        })
                        .join()
                        .unwrap()
                });
                observed = Some(free);
                commit_stock_runtime_stop(&path, record)
            })
            .unwrap();
        assert!(cleared);
        assert_eq!(observed, Some(true), "host fence held during the stop");
        assert_eq!(receipt_of(&f).stage, StockRuntimeStage::Abandoned);
    }

    /// audit3 P2-2: the locks are released for the stop, so the registration
    /// is compared again before the commit. Another launch (new claim, new
    /// binding) that appeared meanwhile is never cleared, nor is the old
    /// receipt marked; a new runtime generation counts as another occurrence.
    #[test]
    fn a_launch_that_changed_during_the_stop_is_left_alone() {
        for change in ["new launch", "new generation"] {
            let f = fixture();
            wedge(&f);
            let path = f.path.clone();
            let error = f
                .provider
                .clear_dead_launch_claim(&f.path, &f.id, &mut |_, _| Ok(true), &mut |record| {
                    commit_stock_runtime_stop(&path, record)?;
                    with_locked_session_store(&path, |s| {
                        let current = s.sessions.get_mut(record.cutex_session_id.as_str()).unwrap();
                        match change {
                            "new launch" => {
                                current.app_server_launch_claim_id = Some("claim-new".into());
                                current.app_server_runtime = Some(binding(5151));
                                current.runtime_pid = Some(5151);
                            }
                            _ => current.runtime_generation += 1,
                        }
                        save_locked_session_store(&path, s)
                    })
                })
                .unwrap_err();
            assert!(format!("{error:#}").contains("launch_changed"), "{change}: {error:#}");
            let store = load_cutex_session_store_from_path(&f.path).unwrap();
            let record = &store.sessions[f.id.as_str()];
            if change == "new launch" {
                assert_eq!(record.app_server_launch_claim_id.as_deref(), Some("claim-new"));
                assert_eq!(record.app_server_runtime.as_ref().map(|b| b.pid), Some(5151));
            }
            assert_eq!(receipt_of(&f).stage, StockRuntimeStage::Spawned, "{change}");
        }
    }

    /// audit3 P2-2 M1: between the release of the global locks and the stop,
    /// an exact replay (holding the session lane) reused the child and made
    /// the receipt Ready, with the same generation and binding. The pre-stop
    /// check under the lane sees it: nothing is stopped or written.
    #[test]
    fn a_launch_that_became_ready_before_the_stop_is_not_stopped() {
        for change in ["ready", "new claim", "other error"] {
            let f = fixture();
            wedge(&f);
            let path = f.path.clone();
            let id = f.id.clone();
            AFTER_RELEASE_HOOK.with(|hook| {
                *hook.borrow_mut() = Some(Box::new(move || {
                    // The replay runs on its own thread under the session lane.
                    let path = path.clone();
                    let id = id.clone();
                    std::thread::spawn(move || {
                        let lane = crate::management::v2::user_input::session_input_lock(id.as_str()).unwrap();
                        let _replay = lane.reserve().unwrap();
                        with_locked_session_store(&path, |s| {
                            match change {
                                "ready" | "other error" => {
                                    let Some(ExplicitLaunchActionReceipt::Runtime(r)) =
                                        s.explicit_launch_receipts.get_mut("original-start")
                                    else {
                                        panic!("runtime receipt")
                                    };
                                    if change == "ready" {
                                        r.stage = StockRuntimeStage::Ready;
                                        r.error = None;
                                    } else {
                                        r.error = Some("readiness incomplete: a later attempt".into());
                                    }
                                }
                                _ => {
                                    s.sessions.get_mut(id.as_str()).unwrap().app_server_launch_claim_id =
                                        Some("claim-replayed".into());
                                }
                            }
                            save_locked_session_store(&path, s)
                        })
                        .unwrap();
                    })
                    .join()
                    .unwrap();
                }));
            });
            let before_generation = load_cutex_session_store_from_path(&f.path).unwrap().sessions[f.id.as_str()].runtime_generation;
            let error = with_wedged_stop_outside_fence(|| {
                f.provider
                    .clear_dead_launch_claim(&f.path, &f.id, &mut |_, _| Ok(true), &mut |_| panic!("{change}: must not stop"))
            })
            .unwrap_err();
            AFTER_RELEASE_HOOK.with(|hook| *hook.borrow_mut() = None);
            assert!(format!("{error:#}").contains("nothing was stopped"), "{change}: {error:#}");
            assert!(!crate::asks::pause_admission::is_deferred(&error) && launch_stop_failed(&error).is_none());
            let store = load_cutex_session_store_from_path(&f.path).unwrap();
            let record = &store.sessions[f.id.as_str()];
            assert_eq!(record.runtime_generation, before_generation, "{change}");
            assert_eq!(record.app_server_runtime.as_ref().map(|b| b.pid), Some(4242), "{change}");
            assert!(record.app_server_launch_claim_id.is_some(), "{change}");
            let receipt = receipt_of(&f);
            match change {
                "ready" => assert_eq!(receipt.stage, StockRuntimeStage::Ready),
                _ => assert_eq!(receipt.stage, StockRuntimeStage::Spawned, "{change}"),
            }
        }
    }

    /// audit3 P2-2 M2: a stop that keeps failing is reported with its reason
    /// on every later entry of the same claim (a lane holder no longer sees
    /// hostBusy), while each entry can still hand it to the sweep; once the
    /// stop succeeds the claim clears and the failure is forgotten. A new
    /// claim never inherits an old failure. Simulated stop only.
    #[test]
    fn a_failing_wedged_stop_is_visible_to_later_entries_until_it_succeeds() {
        // A lane holder needs to reach the remembered failure lookup before
        // an unrelated holder can turn the result into a host-busy deferral.
        if crate::test_support::test_runs_in_private_home(
            "agent_management::human_runtime::tests::a_failing_wedged_stop_is_visible_to_later_entries_until_it_succeeds",
        ) {
            return;
        }
        let f = fixture();
        wedge(&f);
        let before = crate::session::store::session_store_json_bytes(&f.path).unwrap();
        let other_lane = || crate::management::v2::session_coordination::session_lane(&uuid::Uuid::new_v4().to_string()).unwrap();
        // 1. A lane holder (start, archive, delete): deferred, not yet failed.
        let lane = other_lane();
        let held = lane.reserve().unwrap();
        let error = f.provider
            .clear_dead_launch_claim(&f.path, &f.id, &mut |_, _| Ok(true), &mut |_| panic!("lane holder"))
            .unwrap_err();
        assert!(crate::asks::pause_admission::is_deferred(&error), "{error:#}");
        drop(held);
        // 2. The sweep stops and fails: the reason is kept for this claim.
        let mut attempts = 0;
        for _ in 0..2 {
            let error = with_wedged_stop_outside_fence(|| {
                f.provider.clear_dead_launch_claim(&f.path, &f.id, &mut |_, _| Ok(true), &mut |_| {
                    attempts += 1;
                    anyhow::bail!("process identity unverifiable: start time differs")
                })
            })
            .unwrap_err();
            let failed = launch_stop_failed(&error).expect("typed stop failure");
            assert_eq!(failed.claim_id, "claim-original");
            assert!(!crate::asks::pause_admission::is_deferred(&error));
        }
        assert_eq!(attempts, 2, "each sweep run tries again");
        assert_eq!(before, crate::session::store::session_store_json_bytes(&f.path).unwrap(), "nothing written");
        // 3. Later lane-holding entries see the real reason, not hostBusy.
        for _ in 0..3 {
            let lane = other_lane();
            let held = lane.reserve().unwrap();
            let error = f.provider
                .clear_dead_launch_claim(&f.path, &f.id, &mut |_, _| Ok(true), &mut |_| panic!("lane holder"))
                .unwrap_err();
            drop(held);
            assert!(!crate::asks::pause_admission::is_deferred(&error), "{error:#}");
            let text = format!("{error:#}");
            assert!(text.starts_with("runtime_stop_failed:") && text.contains("start time differs"), "{text}");
        }
        // 4. The failure clears: the sweep stops and commits, the entry is forgotten.
        let path = f.path.clone();
        assert!(with_wedged_stop_outside_fence(|| {
            f.provider.clear_dead_launch_claim(&f.path, &f.id, &mut |_, _| Ok(true), &mut |record| commit_stock_runtime_stop(&path, record))
        })
        .unwrap());
        assert!(last_stop_failure(&f.id, "claim-original").is_none());
        assert_eq!(receipt_of(&f).stage, StockRuntimeStage::Abandoned);
        // 5. A failure remembered for an older claim does not leak to a new one.
        record_stop_failure(&f.id, "claim-older", "stale");
        wedge(&f);
        with_locked_session_store(&f.path, |s| {
            s.sessions.get_mut(f.id.as_str()).unwrap().app_server_launch_claim_id = Some("claim-original".into());
            save_locked_session_store(&f.path, s)
        })
        .unwrap();
        let lane = other_lane();
        let held = lane.reserve().unwrap();
        let error = f.provider
            .clear_dead_launch_claim(&f.path, &f.id, &mut |_, _| Ok(true), &mut |_| panic!("lane holder"))
            .unwrap_err();
        drop(held);
        assert!(crate::asks::pause_admission::is_deferred(&error), "{error:#}");
        forget_stop_failure(&f.id);
    }

    /// Review 2: a start or exact replay in another process (the Agent Bus)
    /// holds the per-session launch lock while it waits for readiness, with
    /// the receipt still Spawned and the old error. The sweep's pre-stop
    /// check would pass, but it cannot take the lock: hostBusy, nothing
    /// stopped or written. After the replay commits Ready the sweep has
    /// nothing to stop; if the replay process dies unsettled the kernel
    /// releases the lock and the sweep proceeds. The replay is an
    /// independently opened lock handle (flock is per open file, as across
    /// processes).
    #[test]
    fn a_replay_holding_the_launch_lock_elsewhere_is_never_stopped() {
        let f = fixture();
        wedge(&f);
        let before = crate::session::store::session_store_json_bytes(&f.path).unwrap();
        let replay = super::super::launch_lock::try_session_launch_lock(&f.path, &f.id).unwrap().expect("free");
        let error = with_wedged_stop_outside_fence(|| {
            f.provider
                .clear_dead_launch_claim(&f.path, &f.id, &mut |_, _| Ok(true), &mut |_| panic!("a replay holds the launch"))
        })
        .unwrap_err();
        assert!(crate::asks::pause_admission::is_deferred(&error), "{error:#}");
        assert!(format!("{error:#}").contains("launch of agent"), "{error:#}");
        assert_eq!(before, crate::session::store::session_store_json_bytes(&f.path).unwrap(), "nothing written");
        // The replay comes up: Ready is committed (claim released), then the lock.
        with_locked_session_store(&f.path, |s| {
            let Some(ExplicitLaunchActionReceipt::Runtime(r)) = s.explicit_launch_receipts.get_mut("original-start") else {
                panic!("runtime receipt")
            };
            r.stage = StockRuntimeStage::Ready;
            r.error = None;
            s.sessions.get_mut(f.id.as_str()).unwrap().app_server_launch_claim_id = None;
            save_locked_session_store(&f.path, s)
        })
        .unwrap();
        drop(replay);
        assert!(!with_wedged_stop_outside_fence(|| {
            f.provider
                .clear_dead_launch_claim(&f.path, &f.id, &mut |_, _| Ok(true), &mut |_| panic!("Ready is never stopped"))
        })
        .unwrap());
        assert_eq!(receipt_of(&f).stage, StockRuntimeStage::Ready);
        let store = load_cutex_session_store_from_path(&f.path).unwrap();
        assert_eq!(store.sessions[f.id.as_str()].app_server_runtime.as_ref().map(|b| b.pid), Some(4242));

        // A replay whose process exited unsettled: its lock is gone.
        let g = fixture();
        wedge(&g);
        drop(super::super::launch_lock::try_session_launch_lock(&g.path, &g.id).unwrap().expect("free"));
        let path = g.path.clone();
        assert!(with_wedged_stop_outside_fence(|| {
            g.provider.clear_dead_launch_claim(&g.path, &g.id, &mut |_, _| Ok(true), &mut |record| commit_stock_runtime_stop(&path, record))
        })
        .unwrap());
        assert_eq!(receipt_of(&g).stage, StockRuntimeStage::Abandoned);
    }

    /// Review 2: the sweep holds the launch lock from its check through the
    /// stop; meanwhile a start or exact replay of this agent (any process)
    /// is a retryable hostBusy that touches nothing, and the lock is free
    /// again once the stop is committed.
    #[test]
    fn starts_are_host_busy_while_the_sweep_stops_a_failed_launch() {
        let f = fixture();
        wedge(&f);
        let path = f.path.clone();
        let id = f.id.clone();
        let mut observed = None;
        let cleared = with_wedged_stop_outside_fence(|| {
            f.provider.clear_dead_launch_claim(&f.path, &f.id, &mut |_, _| Ok(true), &mut |record| {
                let other_handle_busy = super::super::launch_lock::try_session_launch_lock(&path, &id).unwrap().is_none();
                let mut runtime = StoppingExecutor { path: path.clone(), fail_stop: false, stopped: 0, retained: 0, cleaned: 0 };
                let replay = f.provider.execute_stock_runtime_locked(&path, &f.original.action_id, &f.original.review, &mut runtime);
                let replay_busy = matches!(&replay, Err(error) if crate::asks::pause_admission::is_deferred(error));
                observed = Some((other_handle_busy, replay_busy, runtime.stopped + runtime.cleaned + runtime.retained));
                commit_stock_runtime_stop(&path, record)
            })
        })
        .unwrap();
        assert!(cleared);
        assert_eq!(observed, Some((true, true, 0)), "lock held during the stop; the replay did nothing");
        assert!(super::super::launch_lock::try_session_launch_lock(&f.path, &f.id).unwrap().is_some(), "released after the commit");
        assert_eq!(receipt_of(&f).stage, StockRuntimeStage::Abandoned);
    }

    /// The store a creator leaves when it exits after releasing its child and
    /// before the Ready commit (r349 EVA blackeye-tts): claim, committed binding
    /// of a live child, receipt Spawned without a recorded failure.
    fn orphan(f: &Fixture) -> StockRuntimeReceipt {
        let mut receipt = wedge(f);
        receipt.error = None;
        crate::session::store::update_receipt_row::<crate::session::store::ExplicitLaunchReceipts>(
            &f.path,
            &receipt.action_id.to_string(),
            Some(ExplicitLaunchActionReceipt::Runtime(receipt.clone())),
        )
        .unwrap();
        receipt
    }

    #[test]
    fn orphaned_child_is_stopped_once_its_creator_is_proven_gone() {
        let f = fixture();
        let orphaned = orphan(&f);
        let mut probed = Vec::new();
        let mut stopped = Vec::new();
        let path = f.path.clone();
        let cleared = f
            .provider
            .clear_dead_launch_claim_with_creator(
                &f.path,
                &f.id,
                &mut |_, _| Ok(true),
                &mut |record, receipt| {
                    probed.push((record.app_server_runtime.clone(), receipt.action_id.clone()));
                    Ok(true)
                },
                &mut |record| {
                    stopped.push(record.app_server_runtime.as_ref().map(|b| b.pid));
                    commit_stock_runtime_stop(&path, record)
                },
            )
            .unwrap();
        assert!(cleared);
        assert_eq!(probed, vec![(orphaned.binding.clone(), orphaned.action_id.clone())]);
        assert_eq!(stopped, vec![Some(4242)]);
        let store = load_cutex_session_store_from_path(&f.path).unwrap();
        let record = &store.sessions[f.id.as_str()];
        assert!(record.app_server_launch_claim_id.is_none());
        assert!(record.app_server_runtime.is_none() && record.runtime_pid.is_none());
        let receipt = receipt_of(&f);
        assert_eq!(receipt.stage, StockRuntimeStage::Abandoned);
        assert!(receipt.error.as_deref().unwrap().contains("no live launch creator"), "{:?}", receipt.error);
        assert!(!f
            .provider
            .clear_dead_launch_claim_with_creator(
                &f.path,
                &f.id,
                &mut |_, _| panic!("no claim"),
                &mut |_, _| panic!("no claim"),
                &mut |_| panic!("nothing to stop"),
            )
            .unwrap());
    }

    #[test]
    fn orphan_check_keeps_the_claim_without_proof_or_a_completed_stop() {
        let f = fixture();
        orphan(&f);
        let before = crate::session::store::session_store_json_bytes(&f.path).unwrap();
        // A live creator, or evidence that cannot tell: still in progress.
        let error = f
            .provider
            .clear_dead_launch_claim_with_creator(&f.path, &f.id, &mut |_, _| Ok(true), &mut |_, _| Ok(false),
                &mut |_| panic!("must not stop"))
            .unwrap_err();
        assert!(error.to_string().contains("launch_in_progress"), "{error:#}");
        let error = f
            .provider
            .clear_dead_launch_claim_with_creator(&f.path, &f.id, &mut |_, _| Ok(true),
                &mut |_, _| anyhow::bail!("lease identity replaced"), &mut |_| panic!("must not stop"))
            .unwrap_err();
        let text = error.to_string();
        assert!(text.contains("launch_in_progress") && text.contains("creator check inconclusive: lease identity replaced"), "{text}");
        // The exact stop refused (PID reused, outside its job): claim kept.
        let error = f
            .provider
            .clear_dead_launch_claim_with_creator(&f.path, &f.id, &mut |_, _| Ok(true), &mut |_, _| Ok(true),
                &mut |_| anyhow::bail!("runtime PID was reused"))
            .unwrap_err();
        let text = format!("{error:#}");
        assert!(text.contains("orphaned launch") && text.contains("runtime PID was reused"), "{text}");
        assert_eq!(before, crate::session::store::session_store_json_bytes(&f.path).unwrap());
    }

    #[test]
    fn orphan_check_needs_publication_evidence_and_the_recorded_binding() {
        let f = fixture();
        let mut receipt = orphan(&f);
        receipt.publication = None;
        crate::session::store::update_receipt_row::<crate::session::store::ExplicitLaunchReceipts>(
            &f.path,
            &receipt.action_id.to_string(),
            Some(ExplicitLaunchActionReceipt::Runtime(receipt.clone())),
        )
        .unwrap();
        let error = f
            .provider
            .clear_dead_launch_claim_with_creator(&f.path, &f.id, &mut |_, _| Ok(true),
                &mut |_, _| panic!("no publication: nothing to prove"), &mut |_| panic!("must not stop"))
            .unwrap_err();
        assert!(error.to_string().contains("launch_in_progress"), "{error:#}");
        // A record bound to another occurrence is never this receipt's orphan.
        let f = fixture();
        orphan(&f);
        with_locked_session_store(&f.path, |s| {
            let record = s.sessions.get_mut(f.id.as_str()).unwrap();
            record.app_server_runtime = Some(binding(5151));
            record.runtime_pid = Some(5151);
            save_locked_session_store(&f.path, s)
        })
        .unwrap();
        let error = f
            .provider
            .clear_dead_launch_claim_with_creator(&f.path, &f.id, &mut |_, _| Ok(true),
                &mut |_, _| panic!("another occurrence"), &mut |_| panic!("must not stop"))
            .unwrap_err();
        assert!(error.to_string().contains("launch_in_progress"), "{error:#}");
    }

    struct StoppingExecutor {
        path: PathBuf,
        fail_stop: bool,
        stopped: u32,
        retained: u32,
        cleaned: u32,
    }
    impl StockRuntimeExecutor for StoppingExecutor {
        fn publication(&mut self, r: &StockRuntimeReceipt) -> anyhow::Result<StockPublication> {
            Ok(r.publication.clone().unwrap())
        }
        fn published_owner_absent(&mut self, _: &StockRuntimeReceipt) -> anyhow::Result<bool> {
            Ok(false)
        }
        fn stop(&mut self, record: &CutexSessionRecord) -> anyhow::Result<()> {
            self.stopped += 1;
            anyhow::ensure!(!self.fail_stop, "stop scope unproven");
            commit_stock_runtime_stop(&self.path, record)
        }
        fn spawn(
            &mut self,
            _: &CutexSessionRecord,
            _: &StockBundle,
            _: &StockRuntimeReceipt,
        ) -> anyhow::Result<CutexAppServerRuntimeBinding> {
            panic!("no spawn")
        }
        fn connect(&mut self, _: &CutexSessionRecord, _: &StockRuntimeReceipt) -> anyhow::Result<()> {
            panic!("no connect")
        }
        fn cleanup_owned(&mut self) -> anyhow::Result<()> {
            self.cleaned += 1;
            Ok(())
        }
        fn retain_owner(&mut self) {
            self.retained += 1;
        }
    }

    #[test]
    fn readiness_failure_stops_the_spawned_child_and_releases_the_claim() {
        let f = fixture();
        let receipt = wedge(&f);
        let mut runtime = StoppingExecutor { path: f.path.clone(), fail_stop: false, stopped: 0, retained: 0, cleaned: 0 };
        let receipt = super::super::stock_runtime::abandon_unready_spawn(
            &f.path,
            &f.id,
            receipt,
            &mut runtime,
            anyhow::anyhow!("app-server request failed with -32600: unreadable external input history"),
        )
        .unwrap();
        assert_eq!((runtime.stopped, runtime.cleaned, runtime.retained), (1, 1, 0));
        assert_eq!(receipt.stage, StockRuntimeStage::Abandoned);
        assert!(receipt.error.as_deref().unwrap().starts_with("readiness failed: app-server request failed"));
        assert_eq!(receipt_of(&f), receipt);
        let store = load_cutex_session_store_from_path(&f.path).unwrap();
        let record = &store.sessions[f.id.as_str()];
        assert!(!crate::session::archive::record_has_runtime_claim(record), "{record:?}");
        // The next start's cleanup has nothing left to do.
        assert!(!f
            .provider
            .clear_dead_launch_claim(&f.path, &f.id, &mut |_, _| panic!("no claim"), &mut |_| panic!("nothing to stop"))
            .unwrap());
    }

    #[test]
    fn readiness_failure_with_failed_stop_retains_child_and_records_both_errors() {
        let f = fixture();
        let receipt = wedge(&f);
        let mut runtime = StoppingExecutor { path: f.path.clone(), fail_stop: true, stopped: 0, retained: 0, cleaned: 0 };
        let receipt = super::super::stock_runtime::abandon_unready_spawn(
            &f.path,
            &f.id,
            receipt,
            &mut runtime,
            anyhow::anyhow!("published stock owner not ready"),
        )
        .unwrap();
        assert_eq!((runtime.stopped, runtime.cleaned, runtime.retained), (1, 0, 1));
        assert_eq!(receipt.stage, StockRuntimeStage::Spawned);
        let error = receipt.error.clone().unwrap();
        assert!(error.contains("published stock owner not ready") && error.contains("stop scope unproven"), "{error}");
        let store = load_cutex_session_store_from_path(&f.path).unwrap();
        assert_eq!(store.sessions[f.id.as_str()].app_server_launch_claim_id.as_deref(), Some("claim-original"));
        // ... and the next start's cleanup treats it as wedged.
        assert!(f
            .provider
            .clear_dead_launch_claim(&f.path, &f.id, &mut |_, _| Ok(true), &mut |record| {
                commit_stock_runtime_stop(&f.path, record)
            })
            .unwrap());
    }

    #[test]
    fn live_launch_claim_is_kept() {
        let f = fixture();
        let before = crate::session::store::session_store_json_bytes(&f.path).unwrap();
        let error = f
            .provider
            .clear_dead_launch_claim(&f.path, &f.id, &mut |_, _| Ok(true), &mut |_| panic!("nothing to stop"))
            .unwrap_err();
        assert!(error.to_string().contains("launch_in_progress"), "{error:#}");
        assert_eq!(before, crate::session::store::session_store_json_bytes(&f.path).unwrap());
        // Ambiguous evidence also keeps the claim.
        assert!(f
            .provider
            .clear_dead_launch_claim(&f.path, &f.id, &mut |_, _| anyhow::bail!("ambiguous"), &mut |_| panic!("nothing to stop"))
            .is_err());
        assert_eq!(before, crate::session::store::session_store_json_bytes(&f.path).unwrap());
    }

    #[test]
    fn stale_prepared_intent_no_longer_defers_delivery() {
        let f = fixture();
        with_locked_session_store(&f.path, |s| {
            let record = s.sessions.get_mut(f.id.as_str()).unwrap();
            record.app_server_launch_claim_id = None;
            record.explicit_launch = Some(f.original.review.contract.clone());
            let mut prepared = f.original.clone();
            prepared.action_id = AgentActionId::new("crashed-prepare").unwrap();
            prepared.claim_id = "claim-never-written".into();
            prepared.stage = StockRuntimeStage::Prepared;
            prepared.publication = None;
            prepared.error = None;
            s.explicit_launch_receipts.insert(
                prepared.action_id.to_string(),
                ExplicitLaunchActionReceipt::Runtime(prepared),
            );
            save_locked_session_store(&f.path, s)
        })
        .unwrap();
        let store = load_cutex_session_store_from_path(&f.path).unwrap();
        assert!(native_runtime_transition_pending(
            &store,
            &store.sessions[f.id.as_str()]
        ));
        assert!(f
            .provider
            .clear_dead_launch_claim(&f.path, &f.id, &mut |_, _| panic!("no claim to probe"), &mut |_| panic!("nothing to stop"))
            .unwrap());
        let store = load_cutex_session_store_from_path(&f.path).unwrap();
        assert!(!native_runtime_transition_pending(
            &store,
            &store.sessions[f.id.as_str()]
        ));
    }

    #[test]
    fn busy_publication_or_recorded_process_cannot_be_recovered() {
        let f = fixture();
        let action = AgentActionId::new("blocked-recovery").unwrap();
        let before = crate::session::store::session_store_json_bytes(&f.path).unwrap();
        assert!(f
            .provider
            .recover_failed_runtime(
                &HumanManagementPrincipal::authenticated(),
                &f.path,
                &f.id,
                &action,
                &mut Executor { busy: true }
            )
            .is_err());
        assert_eq!(before, crate::session::store::session_store_json_bytes(&f.path).unwrap());
        assert!(!recovery_path(&f.path, &action).unwrap().exists());
        with_locked_session_store(&f.path, |s| {
            s.sessions.get_mut(f.id.as_str()).unwrap().runtime_pid = Some(1234);
            save_locked_session_store(&f.path, s)
        })
        .unwrap();
        assert!(f
            .provider
            .recover_failed_runtime(
                &HumanManagementPrincipal::authenticated(),
                &f.path,
                &f.id,
                &action,
                &mut Executor { busy: false }
            )
            .is_err());
    }
    #[test]
    fn prepared_recovery_replay_does_not_clear_a_later_claim() {
        let f = fixture();
        let action = AgentActionId::new("interrupted-human-recovery").unwrap();
        let prepared = HumanRuntimeRecovery {
            action_id: action.clone(),
            cutex_session_id: f.id.clone(),
            original_action_id: f.original.action_id.clone(),
            claim_id: f.original.claim_id.clone(),
            completed: false,
        };
        write_private_pretty_json_atomic(
            &recovery_path(&f.path, &action).unwrap(),
            &prepared,
            "test",
        )
        .unwrap();
        with_locked_session_store(&f.path, |s| {
            let r = s.sessions.get_mut(f.id.as_str()).unwrap();
            r.app_server_launch_claim_id = Some("new-claim".into());
            r.runtime_pid = Some(5678);
            save_locked_session_store(&f.path, s)
        })
        .unwrap();
        let before = crate::session::store::session_store_json_bytes(&f.path).unwrap();
        assert!(
            f.provider
                .recover_failed_runtime(
                    &HumanManagementPrincipal::authenticated(),
                    &f.path,
                    &f.id,
                    &action,
                    &mut Executor { busy: true }
                )
                .unwrap()
                .completed
        );
        assert_eq!(before, crate::session::store::session_store_json_bytes(&f.path).unwrap());
    }
}

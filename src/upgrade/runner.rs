//! The apply / rollback state machine (RFC §4.2, §4.5), pure over [`Host`].
//!
//! ```text
//! apply: wait-idle (≤ maxWait, else deferred; cancel possible)
//!        → [packageRun=during: quiescing] → stopping → backing-up → swapping
//!        → starting → waiting-ready → [during: package-run → restoring-online]
//!        → verifying ──ok──► committed
//!                    └─fail─► rolling-back → rolled-back | needs-owner
//! ```
//!
//! The commit point is a passed verify; nothing after it rolls back by
//! itself. A one-way release never rolls back automatically (needs-owner).
//! A rollback never restores session data: only the binaries, the
//! selection files and moving the interval's new stores aside.
//! Executed by the NEW binary (`<releases/r>/cutex upgrade run <id>`),
//! outside the service tree.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use super::control::{writers::ContinuityFailure, SwitchPosition};
use super::manifest::{Migration, MigrationClass, Mode};
use super::state::{Busy, NeedsOwner, PackageRun, Phase, Run, RunKind};

const IDLE_POLL: Duration = Duration::from_secs(5);
const MAX_QUIESCE_ATTEMPTS: usize = 3;
/// How long verify waits for the runtimes that were online before to come
/// back (only when that is the sole remaining problem). Measured on real
/// deploys (r224 – r227, one Windows and one Linux host): 78 – 88 s for 20 – 22 runtimes,
/// i.e. ~4 s each after the daemons are ready. So: a 60 s base plus 6 s per
/// expected runtime (1.5x the observed per-runtime time), at least 180 s
/// (2x the slowest observed full recovery) and at most 15 min, so a deploy
/// whose runtimes never return still rolls back in bounded time.
const ONLINE_CONVERGE_BASE: Duration = Duration::from_secs(60);
const ONLINE_CONVERGE_PER_RUNTIME: Duration = Duration::from_secs(6);
const ONLINE_CONVERGE_MIN: Duration = Duration::from_secs(180);
const ONLINE_CONVERGE_MAX: Duration = Duration::from_secs(900);

fn online_converge(runtimes: usize) -> Duration {
    let per = ONLINE_CONVERGE_PER_RUNTIME.saturating_mul(u32::try_from(runtimes).unwrap_or(u32::MAX));
    ONLINE_CONVERGE_BASE.saturating_add(per).clamp(ONLINE_CONVERGE_MIN, ONLINE_CONVERGE_MAX)
}

/// What the runner observes through the Management API.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Snapshot {
    pub release: Option<String>,
    pub commit: Option<String>,
    pub features: BTreeSet<String>,
    /// Codes of `error`-severity health findings.
    pub health_errors: BTreeSet<String>,
    /// Sessions whose runtime is online.
    pub online: BTreeSet<String>,
}

impl Snapshot {
    /// The daemon runs release `label`. A source build reports no release label, only its commit:
    /// it matches the managed install's `dev-<commit7>` label by commit prefix.
    pub fn runs_release(&self, label: &str) -> bool {
        match (self.release.as_deref(), label.strip_prefix("dev-"), self.commit.as_deref()) {
            (Some(release), _, _) => release == label,
            (None, Some(short), Some(commit)) => !short.is_empty() && commit.starts_with(short),
            _ => false,
        }
    }
}

pub trait Host {
    fn busy(&self) -> anyhow::Result<Vec<Busy>>;
    fn snapshot(&self) -> anyhow::Result<Snapshot>;
    fn set_offline(&self, cutex_session_id: &str) -> anyhow::Result<()>;
    fn set_online(&self, cutex_session_id: &str) -> anyhow::Result<()>;
    /// Start a runtime-package run for every outdated agent and wait for it;
    /// `None` when nothing was outdated.
    fn package_run_all(&self) -> anyhow::Result<Option<String>>;
    fn revert_package_run(&self, run_id: &str) -> anyhow::Result<()>;
    fn wait_ready(&self, timeout: Duration) -> anyhow::Result<()>;
    fn preflight_continuity(&self) -> anyhow::Result<()>;
    fn stop_services(&self) -> anyhow::Result<()>;
    /// Only after a confirmed stop and before a selector or store change.
    fn restore_unswitched(&self, from: &str) -> anyhow::Result<()>;
    /// Restore only login rights withdrawn by this stop, before any start attempt.
    fn restore_withdrawn_login(&self, run: &Run) -> anyhow::Result<()>;
    fn start_services(&self) -> anyhow::Result<()>;
    fn backup(&self, dir: &Path) -> anyhow::Result<()>;
    /// Switch the services' executable; returns the previous release.
    fn activate(&self, release: &str) -> anyhow::Result<String>;
    /// Full mode: select the release's runtime package for new agents.
    fn select_runtime(&self, release: &str) -> anyhow::Result<bool>;
    fn restore_selection(&self, backup: &Path, displaced: &Path) -> anyhow::Result<Vec<String>>;
    fn move_aside(&self, store: &str, displaced: &Path) -> anyhow::Result<bool>;
    /// Rollback preparation of these migrations (run by the newer binary
    /// while it still runs): hazards that would lose data (empty = safe).
    fn rollback_prep(&self, target: &str, migrations: &[Migration]) -> anyhow::Result<Vec<String>>;
    fn cancel_requested(&self, run_id: &str) -> bool;
    /// A failed checkpoint stops the runner before its next side effect.
    fn record(&self, run: &Run) -> anyhow::Result<()>;
    /// Confirm the live endpoint before a package operation or online request.
    fn verify_binding(&self, release: &str) -> anyhow::Result<()>;
    fn sleep(&self, duration: Duration);
    fn now(&self) -> Instant;
    /// Swap phase (services stopped, upgrade.lock held): select the
    /// component versions the now-active release names for installed
    /// components (crate::components::select_for_release). Notes for the run;
    /// a component failure never fails the run.
    fn select_components(&self, _run_dir: &Path) -> Vec<String> {
        Vec::new()
    }
    /// Rollback: reselect the component versions selected before the swap.
    fn restore_components(&self, _run_dir: &Path) -> Vec<String> {
        Vec::new()
    }
    /// Rollback swap (services stopped): rewrite records release `target`
    /// cannot parse or would read with more rights (`super::older_stores`);
    /// notes of what changed.
    fn prepare_older_stores(&self, _displaced: &Path, _target: &str) -> anyhow::Result<Vec<String>> {
        Ok(Vec::new())
    }
}

#[derive(Clone, Debug)]
pub struct Plan {
    pub to_release: String,
    pub to_commit: Option<String>,
    pub mode: Mode,
    pub class: MigrationClass,
    /// Migrations in (from, to] (apply) or (to, from] (rollback).
    pub migrations: Vec<Migration>,
    pub capabilities_added: Vec<String>,
    pub capabilities_removed: Vec<String>,
    pub package_run: PackageRun,
    pub max_wait: Duration,
    pub ready_timeout: Duration,
    pub run_dir: PathBuf,
    /// Rollback: the backup whose selection files come back.
    pub selection_backup: Option<PathBuf>,
}

fn quiesce_needed(plan: &Plan, bootstrap: bool) -> bool {
    plan.mode == Mode::Full && (bootstrap || plan.package_run == PackageRun::During)
}

enum Wait {
    Idle,
    Stop,
}

/// wait-idle; `Stop` = the run reached a terminal phase (caller records after restoring online state).
fn wait_idle(run: &mut Run, plan: &Plan, host: &dyn Host, deadline: Instant) -> anyhow::Result<Wait> {
    if run.phase != Phase::WaitingIdle {
        run.enter(Phase::WaitingIdle, None);
        host.record(run)?;
    }
    loop {
        if host.cancel_requested(&run.run_id) {
            run.enter(Phase::Cancelled, Some("cancelled by the owner".into()));
            return Ok(Wait::Stop);
        }
        match host.busy() {
            Ok(busy) if busy.is_empty() => {
                if !run.waiting_for.is_empty() {
                    run.waiting_for.clear();
                    host.record(run)?;
                }
                // Read the inventory while the original endpoint is still
                // available, before taking any sessions offline.
                if let Err(error) = host.preflight_continuity() {
                    run.fail(Phase::Failed, "continuity_preflight", format!("{error:#}"));
                    return Ok(Wait::Stop);
                }
                return Ok(Wait::Idle);
            }
            Ok(busy) => {
                if run.waiting_for != busy {
                    run.waiting_for = busy;
                    host.record(run)?;
                }
            }
            Err(error) => {
                run.fail(Phase::Failed, "management_unreachable", format!("cannot tell whether agents are idle: {error:#}"));
                return Ok(Wait::Stop);
            }
        }
        if host.now() >= deadline {
            let detail = format!("not idle within {}s; nothing changed, retry later", plan.max_wait.as_secs());
            run.error = Some(super::state::RunError {
                code: "not_idle".into(),
                message: detail.clone(),
            });
            run.enter(Phase::Deferred, Some(detail));
            return Ok(Wait::Stop);
        }
        host.sleep(IDLE_POLL);
    }
}

// An RPC can fail after it reached the daemon. Persist that uncertainty
// separately from an explicit refusal and never repeat it as a retry.
#[derive(Debug)]
pub(super) struct UncertainRequest;
impl std::fmt::Display for UncertainRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("runtime request outcome is unknown")
    }
}
impl std::error::Error for UncertainRequest {}

fn pending(run: &mut Run, offlined: &BTreeSet<String>) {
    if offlined.is_empty() {
        run.extra.remove("pendingOnlineRestoration");
    } else {
        run.extra.insert("pendingOnlineRestoration".into(), serde_json::json!(offlined));
    }
}

// Only an explicit precondition or RPC refusal is retryable. A checkpoint
// failure must escape the retry loop before another request is made.
fn quiesce(
    run: &mut Run,
    host: &dyn Host,
    online: &BTreeSet<String>,
    offlined: &mut BTreeSet<String>,
    deadline: Instant,
) -> anyhow::Result<Option<anyhow::Error>> {
    for id in online {
        if host.now() >= deadline || host.cancel_requested(&run.run_id) {
            return Ok(Some(anyhow::anyhow!("quiescing interrupted")));
        }
        match host.busy() {
            Ok(busy) if busy.is_empty() => {}
            Ok(_) => return Ok(Some(anyhow::anyhow!("a turn started while quiescing"))),
            Err(e) => return Ok(Some(e)),
        }
        if host.now() >= deadline {
            return Ok(Some(anyhow::anyhow!("quiescing deadline reached")));
        }
        run.extra.insert("offlineIntent".into(), serde_json::json!(id));
        host.record(run)?;
        let result = host.set_offline(id);
        if result.as_ref().is_err_and(|e| e.is::<UncertainRequest>()) {
            return result.map(|_| None);
        }
        run.extra.remove("offlineIntent");
        if let Err(error) = result {
            host.record(run)?;
            return Ok(Some(anyhow::anyhow!("could not take {id} offline: {error:#}")));
        }
        offlined.insert(id.clone());
        pending(run, offlined);
        host.record(run)?;
    }
    Ok((host.now() >= deadline || host.cancel_requested(&run.run_id))
        .then(|| anyhow::anyhow!("quiescing interrupted")))
}

fn restore_quiesced(run: &mut Run, host: &dyn Host, offlined: &mut BTreeSet<String>) -> anyhow::Result<()> {
    // The caller may already have selected Cancelled or Deferred. Keep these
    // local until all compensation has finished; publish the terminal once.
    for id in offlined.clone() {
        run.extra.insert("onlineIntent".into(), serde_json::json!(id));
        if !run.phase.terminal() { host.record(run)?; }
        match host.set_online(&id) {
            Ok(()) => { offlined.remove(&id); }
            Err(error) if error.is::<UncertainRequest>() => return Err(error),
            Err(_) => {}
        }
        run.extra.remove("onlineIntent");
        pending(run, offlined);
        if !run.phase.terminal() { host.record(run)?; }
    }
    Ok(())
}

fn request_online_restoration(run: &mut Run, host: &dyn Host, offlined: &[String]) -> anyhow::Result<()> {
    restore_quiesced(run, host, &mut offlined.iter().cloned().collect())
}

/// Capabilities derived from a live probe of an optional component (the
/// Job Service), not from the cutex build: a component restart or failure
/// around the swap must not read as "capabilities lost" and roll cutex back
/// (components contract §0.3). Excluded from the before / after diff.
pub const HOST_DEPENDENT_CAPABILITIES: &[&str] = &["job-external", "job-source-nci"];

fn host_dependent(feature: &str) -> bool {
    HOST_DEPENDENT_CAPABILITIES.contains(&feature)
}

fn verify(plan: &Plan, before: &Snapshot, host: &dyn Host, expect_online: &BTreeSet<String>) -> Result<Snapshot, String> {
    let deadline = host.now() + online_converge(expect_online.len());
    loop {
        let after = host.snapshot().map_err(|e| format!("snapshot after start: {e:#}"))?;
        let mut problems = Vec::new();
        if after.release.as_deref() != Some(plan.to_release.as_str()) {
            problems.push(format!("cutexBuild.release is {:?}, expected {}", after.release, plan.to_release));
        }
        if let (Some(expected), Some(actual)) = (&plan.to_commit, &after.commit) {
            let n = expected.len().min(actual.len()).min(40);
            if n < 7 || !actual.bytes().all(|b| b.is_ascii_hexdigit()) || expected.as_bytes()[..n] != actual.as_bytes()[..n] {
                problems.push(format!("cutexBuild.commit is {actual}, expected {expected}"));
            }
        } else if plan.to_commit.is_some() {
            problems.push("cutexBuild.commit missing".into());
        }
        let removed: BTreeSet<&String> = plan.capabilities_removed.iter().collect();
        let lost: Vec<&String> = before.features.iter().filter(|f| !removed.contains(f) && !host_dependent(f) && !after.features.contains(*f)).collect();
        if !lost.is_empty() {
            problems.push(format!("capabilities lost: {lost:?}"));
        }
        let missing: Vec<&String> = plan.capabilities_added.iter().filter(|f| !host_dependent(f) && !after.features.contains(*f)).collect();
        if !missing.is_empty() {
            problems.push(format!("capabilities missing: {missing:?}"));
        }
        let new_errors: Vec<&String> = after.health_errors.difference(&before.health_errors).collect();
        if !new_errors.is_empty() {
            problems.push(format!("new error-level health findings: {new_errors:?}"));
        }
        let offline: Vec<&String> = expect_online.difference(&after.online).collect();
        let only_online = problems.is_empty() && !offline.is_empty();
        if problems.is_empty() && offline.is_empty() {
            return Ok(after);
        }
        if !only_online || host.now() >= deadline {
            if !offline.is_empty() {
                problems.push(format!("not back online: {offline:?}"));
            }
            return Err(problems.join("; "));
        }
        host.sleep(Duration::from_secs(3));
    }
}

fn needs_owner(run: &mut Run, host: &dyn Host, reason: String, commands: Vec<String>) -> anyhow::Result<()> {
    run.needs_owner = Some(NeedsOwner { reason: reason.clone(), commands });
    run.enter(Phase::NeedsOwner, Some(reason));
    host.record(run)
}

/// Steps back to `from` after a failure before the commit point. Every step
/// failure ends in needs-owner (never a second destructive attempt).
fn roll_back(run: &mut Run, plan: &Plan, host: &dyn Host, from: &str, backup: Option<&Path>, swapped: bool, offlined: &[String]) -> anyhow::Result<()> {
    let displaced = plan.run_dir.join("displaced");
    let interrupted = run.error.as_ref().is_some_and(|e| e.code == "switch_interrupted");
    run.enter(Phase::RollingBack, run.error.as_ref().map(|e| e.message.clone()));
    host.record(run)?;
    let manual = vec![
        "tethys-une-core upgrade status".to_string(),
        format!("tethys-une-core upgrade rollback --to {from}"),
        "tethys-une-core service status".to_string(),
    ];
    if plan.class == MigrationClass::OneWay && swapped {
        // The new binary may already have migrated state the old one cannot read.
        return needs_owner(
            run,
            host,
            format!(
                "{} is a one-way upgrade and failed before its commit point; no automatic rollback (fix forward or restore from {})",
                plan.to_release,
                backup.map_or("the run backup".into(), |b| b.display().to_string())
            ),
            manual,
        );
    }
    if let Some(id) = run.package_run_id.clone() {
        if let Err(error) = host.revert_package_run(&id) {
            return needs_owner(run, host, format!("could not revert runtime package run {id}: {error:#}"), manual);
        }
    }
    if swapped {
        match host.rollback_prep(from, &plan.migrations) {
            Ok(hazards) if hazards.is_empty() => {}
            Ok(hazards) => return needs_owner(run, host, format!("rollback would lose data: {}", hazards.join("; ")), manual),
            Err(error) => return needs_owner(run, host, format!("rollback preparation failed: {error:#}"), manual),
        }
        // A switch failure may leave the new service definition unbound.
        // Before Starting we already verified that the old group stopped.
        if interrupted || run.timeline.iter().any(|entry| entry.phase == Phase::Starting) {
            if let Err(error) = host.stop_services() {
                return needs_owner(run, host, format!("could not stop the services for the rollback: {error:#}"), manual);
            }
        }
        // Compatibility exports are part of the old release's input, so
        // finish them while the current binary is still selected. If this
        // fails, restarting below keeps the current release authoritative.
        match host.prepare_older_stores(&displaced, from) {
            Ok(notes) => run.displaced.extend(notes),
            Err(error) => {
                return needs_owner(
                    run,
                    host,
                    format!(
                        "could not prepare the stores for {from}: {error:#}; services remain stopped and the pre-rollback backup is {}",
                        backup.map_or_else(|| "the run backup".into(), |path| path.display().to_string())
                    ),
                    manual,
                );
            }
        }
        if let Err(error) = host.activate(from) {
            return needs_owner(run, host, format!("could not switch back to {from}: {error:#}"), manual);
        }
        if plan.mode == Mode::Full {
            if let Some(backup) = backup {
                match host.restore_selection(backup, &displaced) {
                    Ok(items) => run.displaced.extend(items),
                    Err(error) => return needs_owner(run, host, format!("could not restore the runtime selection: {error:#}"), manual),
                }
            }
        }
        for store in plan.migrations.iter().flat_map(|m| m.new_stores.iter()) {
            match host.move_aside(store, &displaced) {
                Ok(true) => run.displaced.push(store.clone()),
                Ok(false) => {}
                Err(error) => return needs_owner(run, host, format!("could not move {store} aside: {error:#}"), manual),
            }
        }
        let _ = host.restore_components(&plan.run_dir);
    }
    if let Err(error) = host.start_services().and_then(|_| host.wait_ready(plan.ready_timeout)) {
        return needs_owner(run, host, format!("{from} did not come back: {error:#}"), manual);
    }
    if let Err(error) = host.verify_binding(from) {
        return needs_owner(run, host, format!("rollback endpoint mismatch: {error:#}"), manual);
    }
    request_online_restoration(run, host, offlined)?;
    match host.snapshot() {
        Ok(snapshot) if (!swapped && !interrupted) || snapshot.runs_release(from) || from == "unknown" => {
            run.enter(Phase::RolledBack, Some(format!("back on {from}")));
            host.record(run)
        }
        Ok(snapshot) => needs_owner(run, host, format!("after the rollback the daemon reports {:?}, expected {from}", snapshot.release), manual),
        Err(error) => needs_owner(run, host, format!("cannot read the daemon after the rollback: {error:#}"), manual),
    }
}

/// Manual recovery has reacquired the original operation and checked the
/// withdrawal and backup. No live writer fence survives a process crash.
pub(super) fn rollback_interrupted(
    run: &mut Run,
    plan: &Plan,
    host: &dyn Host,
    position: SwitchPosition,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        run.kind == RunKind::Apply
            && (position == SwitchPosition::Target || run.phase == Phase::Swapping)
            && plan.to_release == run.to_release
            && matches!(run.phase, Phase::Swapping | Phase::Starting | Phase::WaitingReady)
            && run.class != MigrationClass::OneWay
            && plan.class == run.class
            && run.package_run_id.is_none()
            && run.error.is_none()
            && !run.extra.contains_key("offlineIntent")
            && !run.extra.contains_key("onlineIntent"),
        "not a reversible interrupted service switch"
    );
    let backup = plan.run_dir.join("backup");
    anyhow::ensure!(
        run.backup_dir.as_deref().map(Path::new) == Some(backup.as_path()),
        "interrupted upgrade backup changed"
    );
    let offlined: Vec<String> = run
        .extra
        .get("pendingOnlineRestoration")
        .cloned()
        .map(serde_json::from_value)
        .transpose()?
        .unwrap_or_default();
    let from = run.from_release.clone();
    run.error = Some(super::state::RunError {
        code: "switch_interrupted".into(),
        message: format!("manual rollback of interrupted {}", run.phase.as_str()),
    });
    // An untouched predecessor has already been fenced again. It needs
    // no export, selection restore, second stop or selector rewrite.
    let swapped = position == SwitchPosition::Target;
    roll_back(run, plan, host, &from, Some(&backup), swapped, &offlined)
}

/// Resume on the verified target without repeating a start, a package run
/// or an online request. The running host must itself prove restoration.
pub(super) fn verify_resumed(run: &mut Run, plan: &Plan, host: &dyn Host) -> anyhow::Result<()> {
    anyhow::ensure!(matches!(run.phase, Phase::Starting | Phase::WaitingReady | Phase::RestoringOnline | Phase::Verifying),
        "cannot verify an interrupted switch");
    anyhow::ensure!(!run.extra.contains_key("offlineIntent") && !run.extra.contains_key("onlineIntent"),
        "unresolved runtime request");
    anyhow::ensure!(plan.package_run != PackageRun::During || matches!(run.phase, Phase::RestoringOnline | Phase::Verifying),
        "unconfirmed runtime package run");
    host.verify_binding(&run.to_release)?;
    let read = |name: &str| -> anyhow::Result<BTreeSet<String>> {
        Ok(serde_json::from_value(run.extra.get(name).cloned().ok_or_else(|| anyhow::anyhow!("missing {name}"))?)?)
    };
    let after = if run.kind == RunKind::Apply {
        let before = Snapshot {
            features: read("fromCapabilities")?,
            health_errors: read("originalHealthErrors")?,
            online: read("originalOnline")?,
            ..Default::default()
        };
        verify(plan, &before, host, &before.online).map_err(anyhow::Error::msg)?
    } else {
        let snapshot = host.snapshot()?;
        anyhow::ensure!(snapshot.runs_release(&run.to_release), "wrong rollback target");
        snapshot
    };
    run.extra.remove("pendingOnlineRestoration");
    run.extra.insert("toCapabilities".into(), serde_json::json!(after.features));
    if run.phase != Phase::Verifying {
        run.enter(Phase::Verifying, Some("verified the already running target".into()));
        host.record(run)?;
    }
    run.enter(Phase::Committed, Some("confirmed the existing switch".into()));
    host.record(run)
}

// The first idle result predates endpoint discovery, quiescing and rollback
// compatibility checks. Re-evaluate just before crossing the stop boundary.
fn still_idle(run: &mut Run, host: &dyn Host, offlined: &[String]) -> anyhow::Result<bool> {
    let cancelled = host.cancel_requested(&run.run_id);
    let observed = host.busy();
    if !cancelled && observed.as_ref().is_ok_and(Vec::is_empty) { return Ok(true); }
    if !offlined.is_empty() {
        host.verify_binding(&run.from_release)?;
        request_online_restoration(run, host, offlined)?;
    }
    if cancelled {
        run.enter(Phase::Cancelled, Some("cancelled before service stop".into()));
    } else {
        match observed {
            Ok(busy) => {
                run.waiting_for = busy;
                run.fail(Phase::Deferred, "not_idle", "new work arrived before service stop");
            }
            Err(error) => run.fail(Phase::Deferred, "not_idle", format!("unable to verify idle writers: {error:#}")),
        }
    }
    host.record(run)?;
    Ok(false)
}

// Both service and login recovery require the same original stop. A plan
// mismatch rules out both, unlike an I/O error while checking the group.
#[derive(Debug)]
pub(super) struct UnverifiedOriginalStop;
impl std::fmt::Display for UnverifiedOriginalStop {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Cannot verify the original stop and source release. Automatic recovery is blocked.")
    }
}
impl std::error::Error for UnverifiedOriginalStop {}

// The control layer has already stopped the exact group and locked out
// independent workers. Only the runtime inventory failed. Record the intent
// before the single attempt to restore the same release and its saved state.
fn restore_after_continuity_failure(
    run: &mut Run,
    plan: &Plan,
    host: &dyn Host,
    offlined: &[String],
    error: anyhow::Error,
) -> anyhow::Result<()> {
    run.fail(
        Phase::RollingBack,
        "continuity_failed",
        format!("{error:#}"),
    );
    let from = run.from_release.clone();
    let result = host
        .record(run)
        .map_err(|checkpoint| checkpoint.context("Could not record recovery intent"))
        .and_then(|_| host.restore_unswitched(&from))
        .map_err(|restore| {
            if restore.is::<UnverifiedOriginalStop>() {
                return restore;
            }
            match host.restore_withdrawn_login(run) {
                Ok(()) => restore,
                Err(login) if login.is::<UnverifiedOriginalStop>() => restore.context(UnverifiedOriginalStop),
                Err(login) => restore.context(format!("Could not restore prior login authorization: {login:#}")),
            }
        })
        .and_then(|_| host.wait_ready(plan.ready_timeout))
        .and_then(|_| host.verify_binding(&from));
    if let Err(restore) = result {
        let reason = format!("{error:#}. Could not confirm restoration of {from}: {restore:#}");
        return needs_owner(
            run,
            host,
            reason.clone(),
            vec!["tethys-une-core service status".into()],
        )
        .map_err(|record| record.context(reason));
    }
    request_online_restoration(run, host, offlined).map_err(|restore| {
        restore.context(format!("{error:#}. Could not confirm online restoration"))
    })?;
    if run.extra.contains_key("pendingOnlineRestoration") {
        return needs_owner(
            run,
            host,
            format!("{error:#}. {from} is running but online restoration is incomplete"),
            vec!["tethys-une-core upgrade status".into()],
        );
    }
    run.enter(
        Phase::RolledBack,
        Some(format!("restored {from} without switching releases")),
    );
    host.record(run)
}

/// Apply `plan` (run.from_release → plan.to_release). `run` is recorded at
/// every transition.
pub fn apply(run: &mut Run, plan: &Plan, host: &dyn Host) -> anyhow::Result<()> {
    let started = host.now();
    let deadline = started + plan.max_wait;
    let from = run.from_release.clone();
    // The first snapshot remains the verification baseline, including runtimes
    // whose online request fails between quiesce attempts.
    let mut baseline = None;
    let mut offlined = BTreeSet::new();
    let mut attempts = 0;
    let bootstrap = run.requested_by.as_deref() == Some("bootstrap");
    let before = loop {
        if let Wait::Stop = wait_idle(run, plan, host, deadline)? {
            if !offlined.is_empty() {
                restore_quiesced(run, host, &mut offlined)?;
            }
            return host.record(run);
        }
        let snapshot = match host.snapshot() {
            Ok(snapshot) => snapshot,
            Err(error) => {
                restore_quiesced(run, host, &mut offlined)?;
                run.fail(Phase::Failed, "management_unreachable", format!("{error:#}"));
                host.record(run)?;
                return Ok(());
            }
        };
        if !snapshot.runs_release(&from) {
            restore_quiesced(run, host, &mut offlined)?;
            run.fail(Phase::Failed, "wrong_host", format!("expected active release {from}"));
            host.record(run)?;
            return Ok(());
        }
        if !quiesce_needed(plan, bootstrap) {
            break snapshot;
        }
        let original = baseline.get_or_insert_with(|| snapshot.clone());
        run.extra.insert("originalOnline".into(), serde_json::json!(original.online));
        attempts += 1;
        run.enter(Phase::Quiescing, Some(format!("{} runtimes", snapshot.online.len())));
        host.record(run)?;
        let Some(error) = quiesce(run, host, &snapshot.online, &mut offlined, deadline)? else {
            break original.clone();
        };
        restore_quiesced(run, host, &mut offlined)?;
        if host.cancel_requested(&run.run_id) {
            run.enter(Phase::Cancelled, Some("cancelled by the owner".into()));
            host.record(run)?;
            return Ok(());
        }
        if attempts >= MAX_QUIESCE_ATTEMPTS || host.now() >= deadline {
            run.fail(Phase::Deferred, "quiesce_deferred", format!("could not quiesce after {attempts} attempt(s): {error:#}"));
            host.record(run)?;
            return Ok(());
        }
        run.enter(Phase::WaitingIdle, Some(format!("retrying quiesce: {error:#}")));
        host.record(run)?;
        host.sleep(IDLE_POLL.min(deadline.saturating_duration_since(host.now())));
    };
    let offlined: Vec<String> = offlined.into_iter().collect();
    if before.runs_release(&from) {
        run.extra.insert("fromCapabilities".into(), serde_json::json!(before.features));
        run.extra.insert("originalHealthErrors".into(), serde_json::json!(before.health_errors));
    }
    let expect_online: BTreeSet<String> = before.online.clone();
    run.extra.insert("originalOnline".into(), serde_json::json!(expect_online));
    // stop
    if !still_idle(run, host, &offlined)? { return Ok(()); }
    run.enter(Phase::Stopping, None);
    host.record(run)?;
    let stopped_at = host.now();
    if let Err(error) = host.stop_services() {
        if error.is::<ContinuityFailure>() {
            return restore_after_continuity_failure(run, plan, host, &offlined, error);
        }
        run.error = Some(super::state::RunError { code: "stop_failed".into(), message: format!("{error:#}") });
        return needs_owner(run, host, "service stop was only partially confirmed".into(),
            vec!["tethys-une-core service status".into()]);
    }
    // backup (services stopped)
    run.enter(Phase::BackingUp, None);
    let backup = plan.run_dir.join("backup");
    run.backup_dir = Some(backup.display().to_string());
    host.record(run)?;
    if let Err(error) = host.backup(&backup) {
        if error.is::<ContinuityFailure>() {
            return restore_after_continuity_failure(run, plan, host, &offlined, error);
        }
        run.fail(Phase::RollingBack, "backup_failed", format!("{error:#}"));
        return roll_back(run, plan, host, &from, None, false, &offlined);
    }
    // swap
    run.enter(Phase::Swapping, None);
    host.record(run)?;
    if let Err(error) = host.activate(&plan.to_release) {
        // This typed error is raised only by the fence before activation.
        if error.is::<ContinuityFailure>() {
            return restore_after_continuity_failure(run, plan, host, &offlined, error);
        }
        run.error = Some(super::state::RunError {
            code: "swap_failed".into(),
            message: format!("{error:#}"),
        });
        // activate may have half-switched (Windows: one of two files).
        return roll_back(run, plan, host, &from, Some(&backup), true, &offlined);
    }
    if plan.mode == Mode::Full {
        if let Err(error) = host.select_runtime(&plan.to_release) {
            run.error = Some(super::state::RunError {
                code: "select_failed".into(),
                message: format!("{error:#}"),
            });
            return roll_back(run, plan, host, &from, Some(&backup), true, &offlined);
        }
    }
    // Components follow the new release before any package run (contract §0.2).
    let component_notes = host.select_components(&plan.run_dir);
    // start
    run.enter(Phase::Starting, None);
    host.record(run)?;
    if let Err(error) = host.start_services() {
        run.error = Some(super::state::RunError {
            code: "start_failed".into(),
            message: format!("{error:#}"),
        });
        return roll_back(run, plan, host, &from, Some(&backup), true, &offlined);
    }
    run.enter(Phase::WaitingReady, None);
    host.record(run)?;
    if let Err(error) = host.wait_ready(plan.ready_timeout) {
        run.error = Some(super::state::RunError {
            code: "not_ready".into(),
            message: format!("{error:#}"),
        });
        return roll_back(run, plan, host, &from, Some(&backup), true, &offlined);
    }
    run.downtime_ms = Some((host.now() - stopped_at).as_millis() as u64);
    if let Err(error) = host.verify_binding(&plan.to_release) {
        return needs_owner(run, host, format!("target endpoint mismatch: {error:#}"),
            vec!["tethys-une-core upgrade status".into()]);
    }
    // package run while runtimes are offline (owner-host style)
    if plan.mode == Mode::Full && plan.package_run == PackageRun::During {
        run.enter(Phase::PackageRun, None);
        host.record(run)?;
        match host.package_run_all() {
            Ok(id) => {
                run.package_run_id = id;
                host.record(run)?;
            }
            Err(error) if error.is::<UncertainRequest>() => {
                return needs_owner(run, host, "cannot confirm the runtime package request".into(),
                    vec!["tethys-une-core upgrade status".into()]);
            }
            Err(error) => {
                run.error = Some(super::state::RunError {
                    code: "package_run_failed".into(),
                    message: format!("{error:#}"),
                });
                return roll_back(run, plan, host, &from, Some(&backup), true, &offlined);
            }
        }
    }
    if quiesce_needed(plan, bootstrap) {
        run.enter(Phase::RestoringOnline, None);
        host.record(run)?;
        request_online_restoration(run, host, &offlined)?;
    }
    // verify (the commit point)
    run.enter(Phase::Verifying, None);
    host.record(run)?;
    match verify(plan, &before, host, &expect_online) {
        Ok(after) => {
            run.extra.remove("pendingOnlineRestoration");
            run.extra.insert("toCapabilities".into(), serde_json::json!(after.features));
            let mut detail = format!("{from} → {}", plan.to_release);
            for note in &component_notes {
                detail.push_str("; ");
                detail.push_str(note);
            }
            run.enter(Phase::Committed, Some(detail));
            host.record(run)
        }
        Err(problems) => {
            run.error = Some(super::state::RunError {
                code: "verify_failed".into(),
                message: problems,
            });
            roll_back(run, plan, host, &from, Some(&backup), true, &offlined)
        }
    }
}

/// Owner rollback to `plan.to_release` (the previous committed release),
/// driven by the running (newer) binary.
pub fn rollback(run: &mut Run, plan: &Plan, host: &dyn Host) -> anyhow::Result<()> {
    let deadline = host.now() + plan.max_wait;
    if let Wait::Stop = wait_idle(run, plan, host, deadline)? {
        return host.record(run);
    }
    let manual = vec!["tethys-une-core upgrade status".to_string(), "tethys-une-core service status".to_string()];
    if let Err(error) = host.verify_binding(&run.from_release) {
        run.fail(Phase::Failed, "wrong_host", format!("cannot confirm the active installation: {error:#}"));
        return host.record(run);
    }
    match host.rollback_prep(&plan.to_release, &plan.migrations) {
        Ok(hazards) if hazards.is_empty() => {}
        Ok(hazards) => {
            run.fail(Phase::Failed, "rollback_hazard", format!("rollback would lose data: {}", hazards.join("; ")));
            host.record(run)?;
            return Ok(());
        }
        Err(error) => {
            run.fail(Phase::Failed, "rollback_hazard", format!("rollback preparation failed: {error:#}"));
            host.record(run)?;
            return Ok(());
        }
    }
    if !still_idle(run, host, &[])? { return Ok(()); }
    run.enter(Phase::Stopping, None);
    host.record(run)?;
    let stopped_at = host.now();
    if let Err(error) = host.stop_services() {
        if error.is::<ContinuityFailure>() {
            return restore_after_continuity_failure(run, plan, host, &[], error);
        }
        return needs_owner(run, host, format!("service stop not confirmed: {error:#}"), manual);
    }
    run.enter(Phase::BackingUp, None);
    let backup = plan.run_dir.join("backup");
    run.backup_dir = Some(backup.display().to_string());
    host.record(run)?;
    if let Err(error) = host.backup(&backup) {
        if error.is::<ContinuityFailure>() {
            return restore_after_continuity_failure(run, plan, host, &[], error);
        }
        if let Err(start) = host.start_services().and_then(|_| host.wait_ready(plan.ready_timeout))
            .and_then(|_| host.verify_binding(&run.from_release)) {
            return needs_owner(run, host, format!("backup failed: {error:#}. Could not restore predecessor: {start:#}"), manual);
        }
        run.fail(Phase::Failed, "backup_failed", format!("{error:#}"));
        host.record(run)?;
        return Ok(());
    }
    run.enter(Phase::Swapping, None);
    host.record(run)?;
    let displaced = plan.run_dir.join("displaced");
    let result = (|| -> anyhow::Result<()> {
        // Export and validate every legacy view before selecting an older
        // executable. A failure leaves the current release selected and the
        // caller restarts it below.
        run.displaced.extend(host.prepare_older_stores(&displaced, &plan.to_release)?);
        host.activate(&plan.to_release)?;
        if let Some(selection) = &plan.selection_backup {
            run.displaced.extend(host.restore_selection(selection, &displaced)?);
        }
        for store in plan.migrations.iter().flat_map(|m| m.new_stores.iter()) {
            if host.move_aside(store, &displaced)? {
                run.displaced.push(store.clone());
            }
        }
        // The versions the rollback target names (a release without a
        // components section leaves them as they are).
        let _ = host.select_components(&plan.run_dir);
        Ok(())
    })();
    if let Err(error) = result {
        return needs_owner(
            run,
            host,
            format!("rollback switch failed: {error:#}; services remain stopped and the pre-rollback backup is {}", backup.display()),
            manual,
        );
    }
    run.enter(Phase::Starting, None);
    host.record(run)?;
    if let Err(error) = host.start_services().and_then(|_| host.wait_ready(plan.ready_timeout)) {
        return needs_owner(run, host, format!("{} did not start: {error:#}", plan.to_release), manual);
    }
    run.downtime_ms = Some((host.now() - stopped_at).as_millis() as u64);
    run.enter(Phase::Verifying, None);
    host.record(run)?;
    match host.snapshot() {
        Ok(snapshot) if snapshot.runs_release(&plan.to_release) => {
            run.extra.insert("toCapabilities".into(), serde_json::json!(snapshot.features));
            run.enter(Phase::Committed, Some(format!("rolled back to {}", plan.to_release)));
            host.record(run)
        }
        Ok(snapshot) => needs_owner(run, host, format!("the daemon reports {:?}, expected {}", snapshot.release, plan.to_release), manual),
        Err(error) => needs_owner(run, host, format!("cannot read the daemon: {error:#}"), manual),
    }
}

pub fn new_run(kind: RunKind, from: &str, plan: &Plan) -> Run {
    Run::new(kind, from, &plan.to_release, plan.mode, plan.class, plan.max_wait.as_secs(), plan.package_run)
}

#[cfg(test)]
pub(crate) mod fake {
    use super::*;
    use std::cell::{Cell, RefCell};

    /// Scriptable host: `fail` names steps that error; `busy_script` yields
    /// busy lists for successive polls.
    pub struct FakeHost {
        pub log: RefCell<Vec<String>>,
        pub fail: RefCell<BTreeSet<&'static str>>,
        pub fail_once: RefCell<BTreeSet<&'static str>>,
        pub fail_offline: RefCell<BTreeSet<String>>,
        pub busy_script: RefCell<Vec<Vec<Busy>>>,
        pub running: RefCell<String>,
        pub login_enabled: Cell<bool>,
        login_withdrawn: Cell<bool>,
        pub commit: RefCell<String>,
        pub features: RefCell<BTreeSet<String>>,
        pub health_errors: RefCell<BTreeSet<String>>,
        pub online: RefCell<BTreeSet<String>>,
        pub clock: Cell<Duration>,
        pub start: Instant,
        pub records: RefCell<Vec<Run>>,
        pub hazards: RefCell<Vec<String>>,
        pub cancel: Cell<bool>,
        pub new_release_commit: String,
        /// A runtime that comes back online only at this fake time.
        pub online_late: RefCell<Option<(Duration, String)>>,
        /// Features that disappear when the new release is activated.
        pub drop_on_swap: RefCell<Vec<String>>,
        /// Exercise production store preparation without controlling real services.
        pub prepare_stores: Option<Box<dyn Fn(&Path, &str) -> anyhow::Result<Vec<String>>>>,
        pub rollback_guard: Option<Box<dyn Fn(&str) -> anyhow::Result<()>>>,
        pub swap_layout: Option<crate::upgrade::layout::Layout>,
    }

    impl FakeHost {
        pub fn new(running: &str) -> Self {
            Self {
                log: RefCell::new(Vec::new()),
                fail: RefCell::new(BTreeSet::new()),
                fail_once: RefCell::new(BTreeSet::new()),
                fail_offline: RefCell::new(BTreeSet::new()),
                busy_script: RefCell::new(Vec::new()),
                running: RefCell::new(running.into()),
                login_enabled: Cell::new(true),
                login_withdrawn: Cell::new(false),
                commit: RefCell::new("1111111aaaa".into()),
                features: RefCell::new(["a", "b"].iter().map(|s| s.to_string()).collect()),
                health_errors: RefCell::new(BTreeSet::new()),
                online: RefCell::new(["cutex.x", "cutex.y"].iter().map(|s| s.to_string()).collect()),
                clock: Cell::new(Duration::ZERO),
                start: Instant::now(),
                records: RefCell::new(Vec::new()),
                hazards: RefCell::new(Vec::new()),
                cancel: Cell::new(false),
                new_release_commit: "5f30a7cad4dcd8435e797592a380349df509e35d".into(),
                online_late: RefCell::new(None),
                drop_on_swap: RefCell::new(Vec::new()),
                prepare_stores: None,
                rollback_guard: None,
                swap_layout: None,
            }
        }
        fn step(&self, name: &'static str) -> anyhow::Result<()> {
            self.log.borrow_mut().push(name.to_string());
            if self.fail.borrow().contains(name) || self.fail_once.borrow_mut().remove(name) {
                anyhow::bail!("{name} failed (fake)");
            }
            Ok(())
        }
        pub fn fail_features_after_swap(&self, features: &[&str]) {
            self.drop_on_swap.borrow_mut().extend(features.iter().map(|f| f.to_string()));
        }
        pub fn steps(&self) -> Vec<String> {
            self.log.borrow().clone()
        }
        pub fn phases(&self) -> Vec<Phase> {
            let mut phases: Vec<Phase> = Vec::new();
            for run in self.records.borrow().iter() {
                if phases.last() != Some(&run.phase) {
                    phases.push(run.phase);
                }
            }
            phases
        }
    }

    impl Host for FakeHost {
        fn busy(&self) -> anyhow::Result<Vec<Busy>> {
            self.step("busy")?;
            let mut script = self.busy_script.borrow_mut();
            Ok(if script.is_empty() { Vec::new() } else { script.remove(0) })
        }
        fn snapshot(&self) -> anyhow::Result<Snapshot> {
            self.step("snapshot")?;
            if let Some((at, id)) = self.online_late.borrow().clone() {
                if self.clock.get() >= at {
                    self.online.borrow_mut().insert(id);
                }
            }
            let running = self.running.borrow().clone();
            Ok(Snapshot {
                commit: Some(if running.starts_with("r240") {
                    self.new_release_commit.clone()
                } else {
                    self.commit.borrow().clone()
                }),
                release: Some(running),
                features: self.features.borrow().clone(),
                health_errors: self.health_errors.borrow().clone(),
                online: self.online.borrow().clone(),
            })
        }
        fn set_offline(&self, id: &str) -> anyhow::Result<()> {
            self.step("offline")?;
            anyhow::ensure!(!self.fail_offline.borrow().contains(id), "offline failed (fake) for {id}");
            self.online.borrow_mut().remove(id);
            Ok(())
        }
        fn set_online(&self, id: &str) -> anyhow::Result<()> {
            self.step("online")?;
            self.online.borrow_mut().insert(id.to_string());
            Ok(())
        }
        fn package_run_all(&self) -> anyhow::Result<Option<String>> {
            self.step("package_run")?;
            Ok(Some("rpu-1".into()))
        }
        fn revert_package_run(&self, _run_id: &str) -> anyhow::Result<()> {
            self.step("revert_package_run")
        }
        fn wait_ready(&self, _timeout: Duration) -> anyhow::Result<()> {
            self.step("wait_ready")
        }
        fn preflight_continuity(&self) -> anyhow::Result<()> {
            self.step("preflight")
        }
        fn stop_services(&self) -> anyhow::Result<()> {
            self.step("stop")?;
            self.login_withdrawn.set(self.login_enabled.replace(false));
            self.step("continuity")
                .map_err(|e| e.context(ContinuityFailure))
        }
        fn restore_unswitched(&self, from: &str) -> anyhow::Result<()> {
            anyhow::ensure!(!self.fail.borrow().contains("changed_stop"), UnverifiedOriginalStop);
            anyhow::ensure!(*self.running.borrow() == from, "selector changed");
            self.step("recheck_stopped")?;
            let login = self.login_withdrawn.replace(false);
            self.step("restore_unswitched")?;
            self.login_enabled.set(login);
            Ok(())
        }
        fn restore_withdrawn_login(&self, _: &Run) -> anyhow::Result<()> {
            if self.login_withdrawn.replace(false) {
                self.step("restore_login")?;
                self.login_enabled.set(true);
            }
            Ok(())
        }
        fn start_services(&self) -> anyhow::Result<()> {
            let login = self.login_withdrawn.replace(false);
            self.step("start")?;
            self.login_enabled.set(login);
            Ok(())
        }
        fn backup(&self, _dir: &Path) -> anyhow::Result<()> {
            self.step("fingerprint")
                .map_err(|e| e.context(ContinuityFailure))?;
            self.step("backup")?;
            self.step("after_backup")
                .map_err(|e| e.context(ContinuityFailure))
        }
        fn activate(&self, release: &str) -> anyhow::Result<String> {
            if self.fail.borrow().contains("switch_fence") {
                return Err(anyhow::anyhow!("switch fence").context(ContinuityFailure));
            }
            self.step(if release.starts_with("r240") { "activate_new" } else { "activate_old" })?;
            if release.starts_with("r240") {
                for f in self.drop_on_swap.borrow().iter() {
                    self.features.borrow_mut().remove(f);
                }
            }
            if let Some(layout) = &self.swap_layout {
                crate::upgrade::swap::activate(layout, release)?;
            }
            Ok(self.running.replace(release.to_string()))
        }
        fn select_runtime(&self, _release: &str) -> anyhow::Result<bool> {
            self.step("select")?;
            Ok(true)
        }
        fn restore_selection(&self, _backup: &Path, _displaced: &Path) -> anyhow::Result<Vec<String>> {
            self.step("restore_selection")?;
            Ok(vec!["runtime/light/deployment.json".into()])
        }
        fn move_aside(&self, _store: &str, _displaced: &Path) -> anyhow::Result<bool> {
            self.step("move_aside")?;
            Ok(true)
        }
        fn prepare_older_stores(&self, displaced: &Path, target: &str) -> anyhow::Result<Vec<String>> {
            self.step("prepare_older_stores")?;
            if let Some(prepare) = &self.prepare_stores { return prepare(displaced, target); }
            Ok(vec!["legacy views exported".into()])
        }
        fn rollback_prep(&self, target: &str, _migrations: &[Migration]) -> anyhow::Result<Vec<String>> {
            self.step("rollback_prep")?;
            if let Some(guard) = &self.rollback_guard {
                guard(target)?;
            }
            Ok(self.hazards.borrow().clone())
        }
        fn cancel_requested(&self, _run_id: &str) -> bool {
            self.cancel.get()
        }
        fn record(&self, run: &Run) -> anyhow::Result<()> {
            anyhow::ensure!(!self.fail.borrow().contains(run.phase.as_str()), "checkpoint failed");
            self.records.borrow_mut().push(run.clone());
            Ok(())
        }
        fn verify_binding(&self, release: &str) -> anyhow::Result<()> {
            anyhow::ensure!(!self.fail.borrow().contains("binding"), "instance changed");
            anyhow::ensure!(*self.running.borrow() == release, "wrong running release");
            Ok(())
        }
        fn sleep(&self, duration: Duration) {
            self.clock.set(self.clock.get() + duration);
        }
        fn now(&self) -> Instant {
            self.start + self.clock.get()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::fake::FakeHost;
    use super::*;
    use crate::upgrade::manifest::fixtures::migration;

    fn plan(mode: Mode, class: MigrationClass, package_run: PackageRun) -> Plan {
        Plan {
            to_release: "r240".into(),
            to_commit: Some("5f30a7cad4dcd8435e797592a380349df509e35d".into()),
            mode,
            class,
            migrations: vec![super::super::manifest::Migration {
                new_stores: vec!["runtime/new-store".into()],
                ..migration("m1", "r240", class)
            }],
            capabilities_added: vec!["c".into()],
            capabilities_removed: vec!["b".into()],
            package_run,
            max_wait: Duration::from_secs(60),
            ready_timeout: Duration::from_secs(120),
            run_dir: PathBuf::from("/nonexistent/run"),
            selection_backup: None,
        }
    }

    fn go(host: &FakeHost, plan: &Plan) -> Run {
        let mut run = new_run(RunKind::Apply, "r239", plan);
        // The new release advertises `c` and drops `b`.
        host.features.borrow_mut().insert("c".into());
        apply(&mut run, plan, host).unwrap();
        run
    }

    #[test]
    fn a_source_build_matches_its_dev_label_by_commit() {
        let snap = |release: Option<&str>, commit: Option<&str>| Snapshot {
            release: release.map(Into::into),
            commit: commit.map(Into::into),
            ..Snapshot::default()
        };
        assert!(snap(None, Some("656cd91aa")).runs_release("dev-656cd91"));
        assert!(!snap(None, Some("1234567")).runs_release("dev-656cd91"));
        assert!(!snap(None, None).runs_release("dev-656cd91"));
        assert!(!snap(None, Some("656cd91")).runs_release("dev-"));
        assert!(!snap(None, Some("656cd91")).runs_release("0.1.0"));
        assert!(snap(Some("0.1.0"), Some("x")).runs_release("0.1.0"));
        assert!(!snap(Some("0.1.1"), Some("656cd91")).runs_release("dev-656cd91"));
    }

    #[test]
    fn reload_upgrade_commits_without_touching_the_selection() {
        let host = FakeHost::new("r239");
        let plan = Plan {
            migrations: Vec::new(),
            class: MigrationClass::ReloadSafe,
            ..plan(Mode::Reload, MigrationClass::ReloadSafe, PackageRun::After)
        };
        let run = go(&host, &plan);
        assert_eq!(run.phase, Phase::Committed, "{:?}", run.error);
        assert_eq!(
            host.steps(),
            vec![
                "busy",
                "preflight",
                "snapshot",
                "busy",
                "stop",
                "continuity",
                "fingerprint",
                "backup",
                "after_backup",
                "activate_new",
                "start",
                "wait_ready",
                "snapshot"
            ]
        );
        assert!(run.downtime_ms.is_some());
        assert_eq!(
            host.phases(),
            vec![
                Phase::WaitingIdle,
                Phase::Stopping,
                Phase::BackingUp,
                Phase::Swapping,
                Phase::Starting,
                Phase::WaitingReady,
                Phase::Verifying,
                Phase::Committed
            ]
        );
    }

    #[test]
    fn full_upgrade_with_package_run_during_quiesces_and_restores() {
        let host = FakeHost::new("r239");
        let run = go(&host, &plan(Mode::Full, MigrationClass::RollbackSafe, PackageRun::During));
        assert_eq!(run.phase, Phase::Committed, "{:?}", run.error);
        let steps = host.steps();
        assert_eq!(steps.iter().filter(|s| *s == "offline").count(), 2);
        assert_eq!(steps.iter().filter(|s| *s == "online").count(), 2);
        assert!(steps.contains(&"select".to_string()) && steps.contains(&"package_run".to_string()));
        assert_eq!(run.package_run_id.as_deref(), Some("rpu-1"));
        let records = host.records.borrow();
        let stopped = records.iter().find(|run| run.phase == Phase::Stopping).unwrap();
        assert_eq!(stopped.extra["pendingOnlineRestoration"], serde_json::json!(["cutex.x", "cutex.y"]));
        assert!(records.iter().any(|r| r.extra.contains_key("offlineIntent")));
        assert!(records.iter().any(|r| r.extra.contains_key("onlineIntent")));
        assert!(!run.extra.contains_key("pendingOnlineRestoration"));
    }

    #[test]
    fn bootstrap_preserves_package_selection_and_checks_the_running_host() {
        let plan = plan(Mode::Full, MigrationClass::RollbackSafe, PackageRun::None);
        for release in ["r239", "r238"] {
            let host = FakeHost::new(release);
            host.features.borrow_mut().insert("c".into());
            let mut run = new_run(RunKind::Apply, "r239", &plan);
            run.requested_by = Some("bootstrap".into());
            apply(&mut run, &plan, &host).unwrap();
            let steps = host.steps();
            assert!(!steps.iter().any(|s| s == "package_run"));
            if release == "r239" {
                assert_eq!(run.phase, Phase::Committed, "{:?}", run.error);
                assert_eq!(steps.iter().filter(|s| *s == "offline").count(), 2);
                assert_eq!(steps.iter().filter(|s| *s == "online").count(), 2);
            } else {
                assert_eq!(run.error.unwrap().code, "wrong_host");
                assert!(!steps.iter().any(|s| s == "offline" || s == "stop"));
            }
        }
    }

    #[test]
    fn full_upgrade_with_package_run_after_keeps_runtimes_online() {
        let host = FakeHost::new("r239");
        let run = go(&host, &plan(Mode::Full, MigrationClass::RollbackSafe, PackageRun::After));
        assert_eq!(run.phase, Phase::Committed);
        assert!(!host.steps().iter().any(|s| s == "offline" || s == "package_run"));
        assert!(host.steps().contains(&"select".to_string()));
    }

    #[test]
    fn waits_for_idle_and_defers_without_changes() {
        let host = FakeHost::new("r239");
        let busy = Busy {
            reason: "activeTurn".into(),
            cutex_session_id: Some("cutex.x".into()),
            name: Some("X".into()),
            detail: None,
        };
        *host.busy_script.borrow_mut() = vec![vec![busy.clone()]; 1000];
        let run = go(&host, &plan(Mode::Reload, MigrationClass::ReloadSafe, PackageRun::After));
        assert_eq!(run.phase, Phase::Deferred);
        assert_eq!(run.error.as_ref().unwrap().code, "not_idle");
        assert!(!host.steps().iter().any(|s| s == "stop"), "nothing changed");
        assert!(host.records.borrow().iter().any(|r| r.waiting_for == vec![busy.clone()]));
        // Becomes idle after two polls.
        let host = FakeHost::new("r239");
        *host.busy_script.borrow_mut() = vec![vec![busy.clone()], vec![busy]];
        let run = go(
            &host,
            &Plan {
                migrations: Vec::new(),
                ..plan(Mode::Reload, MigrationClass::ReloadSafe, PackageRun::After)
            },
        );
        assert_eq!(run.phase, Phase::Committed);
        assert!(run.waiting_for.is_empty());
    }

    #[test]
    fn cancel_while_waiting() {
        let host = FakeHost::new("r239");
        host.cancel.set(true);
        let run = go(&host, &plan(Mode::Reload, MigrationClass::ReloadSafe, PackageRun::After));
        assert_eq!(run.phase, Phase::Cancelled);
        assert!(!host.steps().iter().any(|s| s == "stop"));
    }

    #[test]
    fn a_turn_starting_while_quiescing_brings_runtimes_back() {
        let host = FakeHost::new("r239");
        let busy = Busy {
            reason: "activeTurn".into(),
            cutex_session_id: Some("cutex.y".into()),
            name: None,
            detail: None,
        };
        // idle (wait), idle (before x), busy (before y) -> back to waiting, then idle.
        *host.busy_script.borrow_mut() = vec![vec![], vec![], vec![busy]];
        let run = go(&host, &plan(Mode::Full, MigrationClass::RollbackSafe, PackageRun::During));
        assert_eq!(run.phase, Phase::Committed);
        let steps = host.steps();
        let first_online = steps.iter().position(|s| s == "online").unwrap();
        let stop = steps.iter().position(|s| s == "stop").unwrap();
        assert!(first_online < stop, "cutex.x brought back before the retry: {steps:?}");
        assert!(host
            .records
            .borrow()
            .iter()
            .any(|r| r.timeline.iter().any(|t| t.detail.as_deref().is_some_and(|d| d.contains("quiescing")))));
    }

    #[test]
    fn work_after_the_last_offline_request_defers_before_stop() {
        let host = FakeHost::new("r239");
        let work = Busy { reason: "localJob".into(), cutex_session_id: None, name: None, detail: None };
        *host.busy_script.borrow_mut() = vec![vec![], vec![], vec![], vec![work]];
        let run = go(&host, &plan(Mode::Full, MigrationClass::RollbackSafe, PackageRun::During));
        assert_eq!(run.phase, Phase::Deferred);
        assert!(!host.steps().iter().any(|step| step == "stop"));
        assert_eq!(host.online.borrow().len(), 2);
        assert!(!run.extra.contains_key("pendingOnlineRestoration"));
    }

    #[test]
    fn repeated_offline_failures_defer_without_stopping_services() {
        let host = FakeHost::new("r239");
        host.fail_offline.borrow_mut().insert("cutex.y".into());
        host.fail.borrow_mut().insert("online");
        let run = go(&host, &plan(Mode::Full, MigrationClass::RollbackSafe, PackageRun::During));
        assert_eq!(run.phase, Phase::Deferred);
        assert_eq!(run.error.as_ref().unwrap().code, "quiesce_deferred");
        assert_eq!(run.timeline.iter().filter(|step| step.phase == Phase::Quiescing).count(), MAX_QUIESCE_ATTEMPTS);
        assert!(!host.steps().iter().any(|step| step == "stop"));
        assert_eq!(run.extra["pendingOnlineRestoration"], serde_json::json!(["cutex.x"]));
        assert!(host.online.borrow().contains("cutex.y"));
    }

    #[test]
    fn the_quiesce_deadline_applies_even_when_agents_are_idle() {
        let host = FakeHost::new("r239");
        host.fail_offline.borrow_mut().insert("cutex.x".into());
        let plan = Plan {
            max_wait: Duration::from_secs(2),
            ..plan(Mode::Full, MigrationClass::RollbackSafe, PackageRun::During)
        };
        let run = go(&host, &plan);
        assert_eq!(run.phase, Phase::Deferred);
        assert_eq!(host.clock.get(), plan.max_wait);
        assert_eq!(host.steps().iter().filter(|step| *step == "offline").count(), 1);
    }

    #[test]
    fn a_runtime_missing_on_retry_is_still_restored_after_upgrade() {
        let host = FakeHost::new("r239");
        host.fail_once.borrow_mut().insert("online");
        let busy = Busy {
            reason: "activeTurn".into(),
            cutex_session_id: Some("cutex.y".into()),
            name: None,
            detail: None,
        };
        *host.busy_script.borrow_mut() = vec![vec![], vec![], vec![busy]];
        let run = go(&host, &plan(Mode::Full, MigrationClass::RollbackSafe, PackageRun::During));
        assert_eq!(run.phase, Phase::Committed, "{:?}", run.error);
        assert!(host.online.borrow().contains("cutex.x"));
        assert!(run.extra.get("pendingOnlineRestoration").is_none());
    }

    #[test]
    fn a_job_service_down_after_the_swap_does_not_roll_back() {
        let host = FakeHost::new("r239");
        for f in HOST_DEPENDENT_CAPABILITIES {
            host.features.borrow_mut().insert(f.to_string());
        }
        let plan = Plan {
            capabilities_added: vec!["c".into(), "job-external".into()],
            ..plan(Mode::Full, MigrationClass::RollbackSafe, PackageRun::After)
        };
        let mut run = new_run(RunKind::Apply, "r239", &plan);
        host.features.borrow_mut().insert("c".into());
        // The swap restarts the Job Service and it does not come back.
        host.fail_features_after_swap(HOST_DEPENDENT_CAPABILITIES);
        apply(&mut run, &plan, &host).unwrap();
        assert_eq!(run.phase, Phase::Committed, "{:?}", run.error);
        assert!(!host.features.borrow().contains("job-external"), "the Job Service stayed down");
        // A cutex-built capability lost still fails.
        let before = Snapshot {
            features: host.features.borrow().clone(),
            ..host.snapshot().unwrap()
        };
        host.features.borrow_mut().remove("a");
        assert!(verify(&plan, &before, &host, &BTreeSet::new()).unwrap_err().contains("capabilities lost"));
    }

    #[test]
    fn verify_failure_rolls_back_binary_selection_and_new_stores() {
        let host = FakeHost::new("r239");
        host.health_errors.borrow_mut().clear();
        let plan = plan(Mode::Full, MigrationClass::RollbackSafe, PackageRun::After);
        let mut run = new_run(RunKind::Apply, "r239", &plan);
        // `c` never appears: verify fails.
        apply(&mut run, &plan, &host).unwrap();
        assert_eq!(run.phase, Phase::RolledBack, "{:?}", run.needs_owner);
        assert_eq!(run.error.as_ref().unwrap().code, "verify_failed");
        assert!(run.error.as_ref().unwrap().message.contains("capabilities missing"));
        let steps = host.steps();
        let tail: Vec<&str> = steps.iter().skip_while(|s| *s != "rollback_prep").map(String::as_str).collect();
        assert_eq!(
            tail,
            vec![
                "rollback_prep",
                "stop",
                "continuity",
                "prepare_older_stores",
                "activate_old",
                "restore_selection",
                "move_aside",
                "start",
                "wait_ready",
                "snapshot"
            ]
        );
        assert_eq!(*host.running.borrow(), "r239");
        assert!(run.displaced.contains(&"runtime/new-store".to_string()));
    }

    #[test]
    fn verify_waits_long_enough_for_runtimes_to_come_back() {
        assert_eq!(online_converge(0), Duration::from_secs(180));
        assert_eq!(online_converge(22), Duration::from_secs(192));
        assert_eq!(online_converge(100), Duration::from_secs(660));
        assert_eq!(online_converge(usize::MAX), Duration::from_secs(900));
        let plan = Plan {
            capabilities_added: Vec::new(),
            capabilities_removed: Vec::new(),
            ..plan(Mode::Reload, MigrationClass::ReloadSafe, PackageRun::After)
        };
        let expect: BTreeSet<String> = ["cutex.x", "cutex.y"].iter().map(|s| s.to_string()).collect();
        for (back_at, ok) in [(Some(120), true), (None, false)] {
            let host = FakeHost::new("r240");
            let before = host.snapshot().unwrap();
            host.online.borrow_mut().remove("cutex.y");
            *host.online_late.borrow_mut() = back_at.map(|s| (Duration::from_secs(s), "cutex.y".to_string()));
            let result = verify(&plan, &before, &host, &expect);
            assert_eq!(result.is_ok(), ok, "{result:?}");
            if !ok {
                assert!(result.unwrap_err().contains("not back online"));
                assert!(host.clock.get() >= Duration::from_secs(180) && host.clock.get() < Duration::from_secs(190));
            }
        }
    }

    #[test]
    fn start_failure_rolls_back_and_new_health_errors_fail_verify() {
        let host = FakeHost::new("r239");
        host.fail.borrow_mut().insert("wait_ready");
        let plan = Plan {
            migrations: Vec::new(),
            ..plan(Mode::Reload, MigrationClass::ReloadSafe, PackageRun::After)
        };
        let mut run = new_run(RunKind::Apply, "r239", &plan);
        apply(&mut run, &plan, &host).unwrap();
        // wait_ready also fails for the old release: needs-owner, no third attempt.
        assert_eq!(run.phase, Phase::NeedsOwner);
        assert_eq!(run.needs_owner.as_ref().unwrap().commands, [
            "tethys-une-core upgrade status",
            "tethys-une-core upgrade rollback --to r239",
            "tethys-une-core service status",
        ]);
        assert_eq!(host.steps().iter().filter(|s| *s == "activate_old").count(), 1);
    }

    #[test]
    fn one_way_failure_needs_the_owner() {
        let host = FakeHost::new("r239");
        let plan = plan(Mode::Full, MigrationClass::OneWay, PackageRun::After);
        let mut run = new_run(RunKind::Apply, "r239", &plan);
        apply(&mut run, &plan, &host).unwrap();
        assert_eq!(run.phase, Phase::NeedsOwner);
        assert!(!host.steps().iter().any(|s| s == "activate_old"));
        assert!(run.needs_owner.unwrap().reason.contains("one-way"));
    }

    #[test]
    fn rollback_hazards_stop_before_switching() {
        let host = FakeHost::new("r239");
        host.hazards.borrow_mut().push("2 non-owner tokens would stop working".into());
        let plan = plan(Mode::Full, MigrationClass::RollbackSafe, PackageRun::After);
        let mut run = new_run(RunKind::Apply, "r239", &plan);
        apply(&mut run, &plan, &host).unwrap();
        assert_eq!(run.phase, Phase::NeedsOwner);
        assert!(run.needs_owner.unwrap().reason.contains("non-owner tokens"));
        assert!(!host.steps().iter().any(|s| s == "activate_old"));
    }

    #[test]
    fn checkpoint_failure_stops_before_side_effects() {
        for (phase, forbidden) in [(Phase::Stopping, "stop"), (Phase::Swapping, "activate_new"),
                                    (Phase::Starting, "start")] {
            let host = FakeHost::new("r239");
            host.fail.borrow_mut().insert(phase.as_str());
            let plan = plan(Mode::Full, MigrationClass::RollbackSafe, PackageRun::After);
            let mut run = new_run(RunKind::Apply, "r239", &plan);
            assert!(apply(&mut run, &plan, &host).is_err());
            assert!(!host.steps().iter().any(|s| s == forbidden));
        }
    }

    #[test]
    fn wrong_endpoint_after_start_never_receives_online_or_package_requests() {
        let host = FakeHost::new("r239");
        host.fail.borrow_mut().insert("binding");
        let run = go(&host, &plan(Mode::Full, MigrationClass::RollbackSafe, PackageRun::During));
        assert_eq!(run.phase, Phase::NeedsOwner);
        assert!(!host.steps().iter().any(|s| matches!(s.as_str(), "package_run" | "online" | "activate_old")));
    }

    #[test]
    fn verified_reentry_never_restarts_or_replays_runtime_requests() {
        let host = FakeHost::new("r239");
        let plan = plan(Mode::Full, MigrationClass::RollbackSafe, PackageRun::During);
        assert_eq!(go(&host, &plan).phase, Phase::Committed);
        let mut resumed = host.records.borrow().iter().find(|r| r.phase == Phase::Verifying).unwrap().clone();
        host.log.borrow_mut().clear();
        let mut unresolved = resumed.clone();
        unresolved.extra.insert("onlineIntent".into(), serde_json::json!("cutex.x"));
        assert!(verify_resumed(&mut unresolved, &plan, &host).is_err());
        verify_resumed(&mut resumed, &plan, &host).unwrap();
        assert_eq!(resumed.phase, Phase::Committed);
        assert_eq!(host.steps(), vec!["snapshot"]);
    }

    fn continuity_run(kind: RunKind, host: &FakeHost) -> Run {
        let mut plan = plan(Mode::Full, MigrationClass::RollbackSafe, PackageRun::During);
        if kind == RunKind::Rollback {
            plan.to_release = "r238".into();
            plan.package_run = PackageRun::None;
        }
        let mut run = new_run(kind, "r239", &plan);
        match kind {
            RunKind::Apply => apply(&mut run, &plan, host),
            RunKind::Rollback => rollback(&mut run, &plan, host),
        }
        .unwrap();
        run
    }

    #[test]
    fn continuity_preflight_fails_before_quiesce_or_stop_in_both_directions() {
        for kind in [RunKind::Apply, RunKind::Rollback] {
            let host = FakeHost::new("r239");
            host.fail.borrow_mut().insert("preflight");
            let run = continuity_run(kind, &host);
            assert_eq!(run.phase, Phase::Failed);
            assert_eq!(run.error.unwrap().code, "continuity_preflight");
            assert_eq!(host.steps(), ["busy", "preflight"]);
            assert!(!host.phases().contains(&Phase::Stopping));
        }
    }

    #[test]
    fn continuity_failure_after_stop_restores_only_the_source_and_quiesced_sessions() {
        for kind in [RunKind::Apply, RunKind::Rollback] {
            for fault in ["continuity", "fingerprint", "after_backup", "switch_fence"] {
                if kind == RunKind::Rollback && fault == "switch_fence" {
                    continue;
                }
                let host = FakeHost::new("r239");
                let online = host.online.borrow().clone();
                host.fail.borrow_mut().insert(fault);
                let run = continuity_run(kind, &host);
                assert_eq!(run.phase, Phase::RolledBack, "{:?}", run.needs_owner);
                assert_eq!(run.error.unwrap().code, "continuity_failed");
                assert!(!run.extra.contains_key("pendingOnlineRestoration"));
                assert_eq!(*host.running.borrow(), "r239");
                assert_eq!(*host.online.borrow(), online);
                let steps = host.steps();
                assert_eq!(steps.iter().filter(|s| *s == "stop").count(), 1);
                assert_eq!(
                    steps.iter().filter(|s| *s == "restore_unswitched").count(),
                    1
                );
                assert_eq!(
                    steps.iter().filter(|s| *s == "online").count(),
                    if kind == RunKind::Apply { 2 } else { 0 }
                );
                let index = |s: &str| steps.iter().position(|x| x == s).unwrap();
                assert!(index("stop") < index("recheck_stopped"));
                assert!(index("recheck_stopped") < index("restore_unswitched"));
                assert!(index("restore_unswitched") < index("wait_ready"));
                if kind == RunKind::Apply {
                    assert!(index("wait_ready") < index("online"));
                }
                assert!(!steps.iter().any(|s| s.starts_with("activate")
                    || matches!(
                        s.as_str(),
                        "start" | "select" | "package_run" | "prepare_older_stores"
                    )));
                if matches!(fault, "continuity" | "fingerprint") {
                    assert!(!steps.iter().any(|s| s == "backup"));
                }
            }
        }
    }

    #[test]
    fn unconfirmed_stop_or_recovery_never_retries_or_rebinds_sessions() {
        for kind in [RunKind::Apply, RunKind::Rollback] {
            for fault in [
                "stop",
                "recheck_stopped",
                "restore_unswitched",
                "wait_ready",
                "binding",
            ] {
                let host = FakeHost::new("r239");
                host.fail.borrow_mut().extend(["continuity", fault]);
                let run = continuity_run(kind, &host);
                // Owner rollback checks the endpoint before touching services.
                if kind == RunKind::Rollback && fault == "binding" {
                    assert_eq!(run.phase, Phase::Failed);
                    assert!(!host.steps().iter().any(|s| s == "stop"));
                    continue;
                }
                assert_eq!(run.phase, Phase::NeedsOwner, "{fault}");
                let steps = host.steps();
                assert_eq!(
                    steps.iter().filter(|s| *s == "restore_login").count(),
                    usize::from(fault == "recheck_stopped"),
                    "{fault}"
                );
                let attempted = !matches!(fault, "stop" | "recheck_stopped");
                assert_eq!(
                    steps.iter().filter(|s| *s == "restore_unswitched").count(),
                    usize::from(attempted)
                );
                assert!(!steps.iter().any(|s| s.starts_with("activate")
                    || matches!(s.as_str(), "start" | "online" | "backup")));
                if fault != "stop" {
                    let reason = run.needs_owner.unwrap().reason;
                    assert!(
                        reason.contains("continuity failed")
                            && reason.contains("Could not confirm restoration"),
                        "{reason}"
                    );
                }
            }
        }
    }

    #[test]
    fn recovery_checkpoint_or_prestart_failure_restores_only_withdrawn_login() {
        for kind in [RunKind::Apply, RunKind::Rollback] {
            for fault in [Phase::RollingBack.as_str(), "recheck_stopped"] {
                for enabled in [true, false] {
                    let host = FakeHost::new("r239");
                    host.login_enabled.set(enabled);
                    host.fail.borrow_mut().extend(["continuity", fault]);
                    let run = continuity_run(kind, &host);
                    assert_eq!(run.phase, Phase::NeedsOwner);
                    assert_eq!(host.login_enabled.get(), enabled);
                    let steps = host.steps();
                    assert_eq!(steps.iter().filter(|s| *s == "restore_login").count(), usize::from(enabled));
                    assert!(!steps.iter().any(|s| matches!(
                        s.as_str(), "restore_unswitched" | "start" | "wait_ready" | "online"
                    )));
                    let reason = run.needs_owner.unwrap().reason;
                    assert!(reason.contains("continuity failed"));
                    assert!(reason.contains(if fault == "recheck_stopped" { fault } else { "checkpoint failed" }));
                }
            }
        }
    }

    #[test]
    fn failed_login_compensation_preserves_both_faults_even_if_owner_record_fails() {
        for fail_record in [false, true] {
            let host = FakeHost::new("r239");
            host.fail.borrow_mut().extend(["continuity", Phase::RollingBack.as_str(), "restore_login"]);
            if fail_record {
                host.fail.borrow_mut().insert(Phase::NeedsOwner.as_str());
            }
            let plan = plan(Mode::Reload, MigrationClass::ReloadSafe, PackageRun::After);
            let mut run = new_run(RunKind::Apply, "r239", &plan);
            let result = apply(&mut run, &plan, &host);
            assert_eq!(run.phase, Phase::NeedsOwner);
            let reason = run.needs_owner.unwrap().reason;
            assert!(reason.contains("continuity failed") && reason.contains("checkpoint failed")
                && reason.contains("restore_login failed"), "{reason}");
            if fail_record {
                assert!(format!("{:#}", result.unwrap_err()).contains(&reason));
            } else {
                result.unwrap();
            }
            assert!(!host.login_enabled.get());
            assert!(!host.steps().iter().any(|s| matches!(s.as_str(), "restore_unswitched" | "start")));
        }
    }

    #[test]
    fn unverified_stop_during_swap_reports_one_refusal_without_login_compensation() {
        let host = FakeHost::new("r239");
        host.fail.borrow_mut().extend(["switch_fence", "changed_stop"]);
        let run = continuity_run(RunKind::Apply, &host);
        assert_eq!(run.phase, Phase::NeedsOwner);
        let reason = run.needs_owner.unwrap().reason;
        assert!(reason.contains("switch fence"));
        assert_eq!(reason.matches("original stop").count(), 1);
        assert!(!reason.contains("Could not restore prior login authorization"));
        assert!(!host.login_enabled.get());
        assert!(!host.steps().iter().any(|step| matches!(
            step.as_str(), "restore_login" | "restore_unswitched" | "start" | "online"
        )));
    }

    #[test]
    fn completed_export_does_not_authorize_a_start_or_login_compensation() {
        let host = FakeHost::new("r239");
        host.fail.borrow_mut().insert("switch_fence");
        let run = continuity_run(RunKind::Rollback, &host);
        assert_eq!(run.phase, Phase::NeedsOwner);
        let reason = run.needs_owner.unwrap().reason;
        assert!(reason.contains("rollback switch failed"));
        assert!(!reason.contains("Could not restore prior login authorization"));
        let steps = host.steps();
        assert!(steps.iter().any(|s| s == "prepare_older_stores"));
        assert!(!steps
            .iter()
            .any(|s| matches!(s.as_str(), "restore_unswitched" | "start" | "restore_login")));
    }

    #[test]
    fn partial_stop_never_restarts_an_unverified_group() {
        let host = FakeHost::new("r239");
        host.fail.borrow_mut().insert("stop");
        let run = go(&host, &plan(Mode::Reload, MigrationClass::ReloadSafe, PackageRun::After));
        assert_eq!(run.phase, Phase::NeedsOwner);
        assert!(!host.steps().iter().any(|s| s.starts_with("activate") || s == "start"));
    }

    #[test]
    fn owner_rollback() {
        let host = FakeHost::new("r240");
        let plan = Plan {
            to_release: "r239".into(),
            to_commit: None,
            selection_backup: Some(PathBuf::from("/x/backup")),
            ..plan(Mode::Full, MigrationClass::RollbackSafe, PackageRun::After)
        };
        let mut run = new_run(RunKind::Rollback, "r240", &plan);
        rollback(&mut run, &plan, &host).unwrap();
        assert_eq!(run.phase, Phase::Committed, "{:?}", run.needs_owner);
        assert_eq!(*host.running.borrow(), "r239");
        assert!(host.steps().contains(&"restore_selection".to_string()));
        let host = FakeHost::new("r240");
        host.hazards.borrow_mut().push("loses data".into());
        let mut run = new_run(RunKind::Rollback, "r240", &plan);
        rollback(&mut run, &plan, &host).unwrap();
        assert_eq!(run.phase, Phase::Failed);
        assert_eq!(run.error.unwrap().code, "rollback_hazard");
    }

    #[test]
    fn rollback_export_failure_never_selects_or_starts_the_old_release() {
        let host = FakeHost::new("r240");
        host.fail.borrow_mut().insert("prepare_older_stores");
        let plan = Plan {
            to_release: "r239".into(),
            to_commit: None,
            ..plan(Mode::Full, MigrationClass::RollbackSafe, PackageRun::After)
        };
        let mut run = new_run(RunKind::Rollback, "r240", &plan);
        rollback(&mut run, &plan, &host).unwrap();
        assert_eq!(run.phase, Phase::NeedsOwner);
        assert_eq!(*host.running.borrow(), "r240");
        assert!(!host.steps().iter().any(|step| step == "activate_old"));
        assert!(!host.steps().iter().any(|step| step == "start"));
        assert!(run.needs_owner.as_ref().unwrap().reason.contains("services remain stopped"));
    }
}

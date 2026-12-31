//! Owner operations shared by the CLI and `/v2/upgrade*`: prepare an apply
//! or rollback run (every refusal happens here, before anything changes),
//! start its detached runner, cancel, and the runner's entry point
//! (`cutex upgrade run <runId>`, executed by the TARGET release's binary
//! for an apply and by the running release's for a rollback).

use crate::platform::lock_accounting::checked_operation;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::Context;
use serde_json::{json, Value};

use super::layout::Layout;
use super::identity::{self, Claim};
use super::service::{Exec, RealExec};
use crate::config::identity::{Intent, Request};
pub(super) mod transaction;
pub(super) mod writers;
use transaction::Transaction;

struct Authority<'a> {
    request: Option<Request>,
    exec: &'a dyn Exec,
}
const LIVE: Authority<'static> = Authority { request: None, exec: &RealExec };

impl Authority<'_> {
    fn request(&self, intent: Intent) -> anyhow::Result<Request> {
        if let Some(mut req) = self.request.clone() {
            req.intent = intent;
            return Ok(req);
        }
        Request::current(intent)
    }

    fn claim(&self, layout: &Layout, run: &Run, reserve: bool) -> anyhow::Result<Option<Transaction>> {
        let claim = if reserve {
            identity::reserve_runner_for(&self.request(Intent::Upgrade)?, layout, run, self.exec)?
        } else {
            identity::claim_runner_for(&self.request(Intent::Recover)?, layout, run, self.exec)?
        };
        match claim {
            Claim::Execute(lease) => Transaction::new(lease, layout, run).map(Some),
            Claim::Follow(_) => Ok(None),
            Claim::Blocked(reason) => Err(blocked("run_in_progress", format!("upgrade {} blocked: {reason:?}", run.run_id))),
        }
    }
}
use super::manifest::{self, Migration, MigrationClass, Mode, ReleaseManifest};
use super::minisign::PublicKey;
use super::runner::{self, Plan};
use super::stage::{self, blocked, upgrade_error, LocalRuntimes, MANIFEST_FILE};
use super::state::{self, OperationLock, PackageRun, Phase, Run, RunKind, Settings, State, MAX_MAX_WAIT_SECS};

const READY_TIMEOUT: Duration = Duration::from_secs(180);
/// Startup window shared by dispatch recovery and the CLI observer.
pub const RUNNER_START_GRACE_SECS: i64 = 120;
const SELECTION_BACKUP_KEY: &str = "selectionBackup";

#[derive(Clone, Debug, Default)]
pub struct ApplyRequest {
    /// Defaults to the staged release.
    pub release: Option<String>,
    /// Only raises the computed mode (`reload` → `full`).
    pub mode: Option<Mode>,
    pub max_wait_secs: Option<u64>,
    /// Must equal the release for a one-way upgrade.
    pub confirm_one_way: Option<String>,
    pub package_run: Option<PackageRun>,
    pub requested_by: Option<String>,
}

#[derive(Clone, Debug, Default)]
pub struct RollbackRequest {
    /// Defaults to the install record's previous release.
    pub to: Option<String>,
    pub max_wait_secs: Option<u64>,
    pub dry_run: bool,
    pub requested_by: Option<String>,
}

fn managed(layout: &Layout) -> anyhow::Result<()> {
    if !layout.is_managed() {
        return Err(blocked(
            "unmanaged_install",
            "this daemon does not run from a managed install (no install.json); upgrade it by hand",
        ));
    }
    Ok(())
}

fn age_secs(timestamp: &str) -> i64 {
    chrono::DateTime::parse_from_rfc3339(timestamp)
        .map(|at| (chrono::Utc::now() - at.with_timezone(&chrono::Utc)).num_seconds())
        .unwrap_or(i64::MAX)
}

/// A non-terminal run whose runner is gone (no operation lock): record it
/// as `failed` (nothing changed yet) or `needs-owner`. Returns the run.
pub fn reconcile_lost_run(layout: &Layout) -> Option<Run> {
    reconcile_lost_run_with(&LIVE, layout, None)
}

/// An old CLI follower must never reconcile a successor. Recheck the plan
/// on return too: a concurrent transition can replace the state pointer.
pub fn reconcile_followed_run(layout: &Layout, expected: &Run) -> Option<Run> {
    reconcile_lost_run_with(&LIVE, layout, Some(expected))
        .filter(|run| transaction::same_plan(expected, run))
}

fn reconcile_lost_run_with(authority: &Authority<'_>, layout: &Layout, expected: Option<&Run>) -> Option<Run> {
    let mut run = State::try_load(layout).ok()?.run?;
    if expected.is_some_and(|prior| !transaction::same_plan(prior, &run)) {
        return None;
    }
    if run.phase.terminal() || identity::pending_runner_for(&authority.request(Intent::Recover).ok()?, layout).ok()?.is_some() || OperationLock::held(layout) {
        return Some(run);
    }
    if run.runner_pid.is_some_and(|pid| crate::platform::process::process_liveness(pid) != Some(false))
        || (run.phase == Phase::Queued && age_secs(&run.created_at) < RUNNER_START_GRACE_SECS) {
        return Some(run);
    }
    // Recheck under the exclusive lock. A runner could have claimed the
    // operation after the last read, or a successor could already exist.
    let Some(_guard) = OperationLock::try_acquire(layout).ok()? else { return Some(run) };
    if active_run(layout, &run.run_id).ok().as_ref() != Some(&run) {
        return State::try_load(layout).ok()?.run;
    }
    if run.phase.cancellable() && run.phase != Phase::Quiescing && !run.extra.contains_key("pendingOnlineRestoration") {
        run.fail(Phase::Failed, "runner_lost", "the upgrade runner exited before changing anything");
    } else {
        run.error.get_or_insert(state::RunError { code: "runner_lost".into(), message: "the upgrade runner exited unexpectedly".into() });
        run.needs_owner = Some(state::NeedsOwner {
            reason: format!("the upgrade runner exited during {}", run.phase.as_str()),
            commands: vec![
                "tethys-une-core service status".into(),
                "tethys-une-core upgrade status".into(),
                "tethys-une-core upgrade rollback".into(),
            ],
        });
        run.enter(Phase::NeedsOwner, Some("runner lost".into()));
    }
    state::record_run(layout, &run).ok()?;
    Some(run)
}

fn busy_run(run: &Run) -> anyhow::Error {
    stage::UpgradeError::boxed(409, "upgrade_blocked", format!("run {} is {}", run.run_id, run.phase.as_str()), json!({
        "reason": "run_in_progress",
        "runId": run.run_id,
    }))
}

fn active_run(layout: &Layout, run_id: &str) -> anyhow::Result<Run> {
    let current = State::try_load(layout)?.run.context("missing active upgrade record")?;
    anyhow::ensure!(current.run_id == run_id, "not the active upgrade run");
    let follower = state::try_read_run(layout, run_id)?.context("missing upgrade follow record")?;
    anyhow::ensure!(current == follower, "inconsistent upgrade records; recovery required");
    Ok(current)
}

fn follow_existing(authority: &Authority<'_>, layout: &Layout, kind: RunKind, target: Option<&str>) -> anyhow::Result<Option<Run>> {
    let request = authority.request(Intent::Recover)?;
    let pending = identity::pending_runner_for(&request, layout)?;
    let current = State::try_load(layout)?.run;
    let run = if let Some(id) = pending {
        if current.as_ref().is_some_and(|r| r.run_id != id && r.blocks_upgrade()) {
            anyhow::bail!("upgrade reservation conflicts with legacy state");
        }
        if let Some(run) = current.filter(|run| run.run_id == id) {
            run
        } else {
            identity::reserved_runner_for(&request, layout)?.context("unfinished installation")?
        }
    } else if let Some(run) = current.filter(Run::blocks_upgrade) {
        run
    } else {
        return Ok(None);
    };
    if run.kind == kind && !(run.phase.terminal() && run.blocks_upgrade()) && target.is_none_or(|to| to == run.to_release) {
        check_source(layout, &run)?;
        return Ok(Some(run));
    }
    Err(busy_run(&run))
}

fn check_source(layout: &Layout, run: &Run) -> anyhow::Result<()> {
    let settings = Settings::for_run(layout, run)?;
    let source = manifest::sha256_hex(settings.source()?.display().as_bytes());
    let channel = manifest::sha256_hex(settings.channel(layout).as_bytes());
    for (name, digest) in [("runnerSourceSha256", source), ("runnerChannelSha256", channel)] {
        if let Some(bound) = run.extra.get(name) {
            anyhow::ensure!(bound.as_str() == Some(&digest), "upgrade source or channel changed");
        }
    }
    Ok(())
}

fn reserve(authority: &Authority<'_>, layout: &Layout, run: &mut Run) -> anyhow::Result<Run> {
    let settings = Settings::try_load(layout)?;
    let source = manifest::sha256_hex(settings.source()?.display().as_bytes());
    run.extra.insert("runnerSourceSha256".into(), json!(source));
    run.extra.insert("runnerChannelSha256".into(), json!(manifest::sha256_hex(settings.channel(layout).as_bytes())));
    if run.kind == RunKind::Apply {
        let state = State::try_load(layout)?;
        anyhow::ensure!(state.extra.get("stagedSourceSha256").is_none_or(|v| v.as_str() == Some(&source)),
            "update source changed; stage again");
        let digest = manifest::file_sha256_hex(&layout.release_dir(&run.to_release).join(MANIFEST_FILE))?;
        run.extra.insert("runnerManifestSha256".into(), json!(digest));
    }
    let Some(_lease) = authority.claim(layout, run, true)? else {
        if let Some(active) = follow_existing(authority, layout, run.kind, Some(&run.to_release))? {
            return Ok(active);
        }
        let saved = identity::reserved_runner_for(&authority.request(Intent::Recover)?, layout)?
            .context("concurrent reservation not yet visible")?;
        anyhow::ensure!(saved.to_release == run.to_release && saved.kind == run.kind, "different upgrade reserved");
        check_source(layout, &saved)?;
        return Ok(saved);
    };
    persist_reserved(layout, run)
}

fn persist_reserved(layout: &Layout, run: &Run) -> anyhow::Result<Run> {
    check_source(layout, run)?;
    anyhow::ensure!(layout.active_release()? == run.from_release, "upgrade predecessor changed");
    let settings = Settings::for_run(layout, run)?;
    let source = manifest::sha256_hex(settings.source()?.display().as_bytes());
    state::record_with(layout, run, |state| {
        if let Some(active) = state.run.as_ref().filter(|r| r.blocks_upgrade()) {
            return Err(busy_run(active));
        }
        if run.kind == RunKind::Apply {
            let staged = state.staged.as_ref().context("staged release disappeared")?;
            anyhow::ensure!(staged.preflight_ok && staged.release == run.to_release, "staged release changed");
            if let Some(bound) = state.extra.get("stagedSourceSha256") {
                anyhow::ensure!(bound.as_str() == Some(&source), "update source changed; stage again");
            }
            anyhow::ensure!(run.extra.get("runnerManifestSha256") == Some(&json!(staged.manifest_sha256)),
                "reserved manifest changed");
            state.extra.insert("runnerManifestSha256".into(), json!(staged.manifest_sha256));
        } else {
            state.extra.remove("runnerManifestSha256");
        }
        state.extra.insert("runnerSourceSha256".into(), json!(source));
        state.extra.insert("runnerChannel".into(), json!(settings.channel(layout)));
        state.extra.remove("runnerDispatch");
        Ok(())
    })?;
    Ok(run.clone())
}

fn verify_handoff(layout: &Layout, run: &Run) -> anyhow::Result<()> {
    check_source(layout, run)?;
    let state = State::try_load(layout)?;
    let settings = Settings::for_run(layout, run)?;
    // A legacy runner did not pin the source here. It must use its staged,
    // signed bytes without consulting a newly selected network source.
    if let Some(bound) = state.extra.get("runnerSourceSha256") {
        let source = manifest::sha256_hex(settings.source()?.display().as_bytes());
        anyhow::ensure!(bound.as_str() == Some(&source) && state.extra.get("runnerChannel").and_then(Value::as_str)
            == Some(settings.channel(layout)), "upgrade source or channel changed");
    }
    anyhow::ensure!(layout.active_release()? == run.from_release, "upgrade predecessor changed");
    if run.kind == RunKind::Apply {
        let staged = state.staged.context("missing staged release")?;
        let digest = manifest::file_sha256_hex(&layout.release_dir(&run.to_release).join(MANIFEST_FILE))?;
        anyhow::ensure!(staged.preflight_ok && staged.release == run.to_release && staged.manifest_sha256 == digest
            && run.extra.get("runnerManifestSha256").is_none_or(|v| v.as_str() == Some(digest.as_str()))
            && state.extra.get("runnerManifestSha256").is_none_or(|v| v.as_str() == Some(digest.as_str())), "staged manifest changed");
    }
    Ok(())
}

fn max_wait(requested: Option<u64>, settings: &Settings) -> anyhow::Result<u64> {
    let value = requested.unwrap_or(settings.max_wait_secs);
    if value > MAX_MAX_WAIT_SECS {
        return Err(upgrade_error(400, "invalid_request", format!("maxWaitSecs must be at most {MAX_MAX_WAIT_SECS}")));
    }
    Ok(value)
}

/// Validate an apply and record it as `queued`. Nothing else changes.
pub fn prepare_apply(layout: &Layout, keys: &[PublicKey], request: &ApplyRequest) -> anyhow::Result<Run> {
    prepare_apply_with(&LIVE, layout, keys, request)
}

fn prepare_apply_with(authority: &Authority<'_>, layout: &Layout, keys: &[PublicKey], request: &ApplyRequest) -> anyhow::Result<Run> {
    managed(layout)?;
    stage::require_public_upgrade(layout)?;
    if let Some(active) = follow_existing(authority, layout, RunKind::Apply, request.release.as_deref())? {
        return Ok(active);
    }
    let settings = Settings::try_load(layout)?;
    let state = State::try_load(layout)?;
    let Some(staged) = state.staged.clone() else {
        return Err(upgrade_error(409, "not_staged", "no release is staged; run check and stage first"));
    };
    if let Some(release) = &request.release {
        if *release != staged.release {
            return Err(upgrade_error(409, "not_staged", format!("{release} is not staged (staged: {})", staged.release)));
        }
    }
    if !staged.preflight_ok {
        let failed: Vec<&str> = staged.preflight.iter().filter(|c| !c.ok).map(|c| c.name.as_str()).collect();
        return Err(blocked("preflight_failed", format!("preflight failed: {}", failed.join(", "))));
    }
    let target = stage::staged_manifest(layout, keys, &staged.release)?;
    target.validate(settings.channel(layout))?;
    anyhow::ensure!(target.cutex.release == staged.release && target.sequence == staged.sequence
        && manifest::file_sha256_hex(&layout.release_dir(&staged.release).join(MANIFEST_FILE))? == staged.manifest_sha256,
        "signed release differs from the checked stage");
    let installed = stage::installed(layout);
    if target.sequence <= installed.sequence {
        return Err(upgrade_error(409, "downgrade_refused", format!("{} is not newer than {}", staged.release, installed.release)));
    }
    let local = LocalRuntimes::read();
    let classification = manifest::classify(&target, Some(&installed.release), stage::runtime_changes(&target, &local))?;
    if let Some(floor) = &classification.below_floor {
        return Err(blocked("below_floor", format!("{} cannot upgrade straight to {}; install {floor} first", installed.release, staged.release)));
    }
    if classification.class == MigrationClass::OneWay && request.confirm_one_way.as_deref() != Some(staged.release.as_str()) {
        return Err(stage::UpgradeError::boxed(
            409,
            "one_way_unconfirmed",
            format!("{} is one-way: no automatic rollback; confirm with confirmOneWay = \"{}\"", staged.release, staged.release),
            json!({ "migrations": classification.migrations }),
        ));
    }
    let mode = request.mode.map_or(classification.mode, |m| m.max(classification.mode));
    let mut run = Run::new(
        RunKind::Apply,
        &installed.release,
        &staged.release,
        mode,
        classification.class,
        max_wait(request.max_wait_secs, &settings)?,
        request.package_run.unwrap_or(settings.package_run),
    );
    run.confirm_one_way = request.confirm_one_way.clone();
    run.requested_by = request.requested_by.clone();
    run.set_runtime(target.native.as_ref().map(|n| n.version.clone()), local.native.clone());
    reserve(authority, layout, &mut run)
}

/// The native version in `releases/<release>/manifest.json`, if any.
fn release_native_version(layout: &Layout, release: &str) -> Option<String> {
    std::fs::read(layout.release_dir(release).join(MANIFEST_FILE))
        .ok()
        .and_then(|bytes| ReleaseManifest::parse(&bytes).ok())
        .and_then(|m| m.native.map(|n| n.version))
}

/// The sequence in `releases/<release>/manifest.json`; 0 without one (a
/// hand-installed build), like [`stage::installed`].
fn release_sequence(layout: &Layout, release: &str) -> u64 {
    std::fs::read(layout.release_dir(release).join(MANIFEST_FILE))
        .ok()
        .and_then(|bytes| ReleaseManifest::parse(&bytes).ok())
        .map_or(0, |m| m.sequence)
}

/// After a committed owner rollback `from` → `to`: the swap recorded `from`
/// as `previousRelease`, so a second default rollback would go FORWARD to
/// the release just rolled away from. Point it at `to`'s own predecessor
/// (the committed apply that installed `to`, if that release is still
/// installed and not newer), else clear it.
fn settle_rollback_target(layout: &Layout, run: &Run) -> anyhow::Result<()> {
    if run.kind != RunKind::Rollback || run.phase != Phase::Committed {
        return Ok(());
    }
    let mut record = layout.read_install()?;
    let to_sequence = release_sequence(layout, &run.to_release);
    let predecessor = state::history(layout, 200)
        .into_iter()
        .find(|r| r.kind == RunKind::Apply && r.phase == Phase::Committed && r.to_release == run.to_release)
        .map(|r| r.from_release)
        .filter(|p| *p != run.from_release && *p != run.to_release)
        .filter(|p| super::layout::valid_label(p) && layout.release_executable(p).is_file())
        .filter(|p| release_sequence(layout, p) <= to_sequence);
    if record.previous_release != predecessor {
        record.previous_release = predecessor;
        layout.write_install(&record)?;
    }
    Ok(())
}

/// The migrations a rollback from `from` to `to` undoes, from `from`'s manifest.
fn rollback_migrations(layout: &Layout, from: &str, to: &str) -> anyhow::Result<Vec<Migration>> {
    super::layout::ensure_label(from, "rollback predecessor")?;
    match std::fs::read(layout.release_dir(from).join(MANIFEST_FILE)) {
        Ok(bytes) => {
            let manifest = ReleaseManifest::parse(&bytes)?;
            anyhow::ensure!(manifest.cutex.release == from, "rollback manifest does not match the active release");
            Ok(manifest::classify(&manifest, Some(to), false)?.migrations)
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            stage::require_public_upgrade(layout)?;
            Ok(Vec::new())
        }
        Err(error) => Err(error.into()),
    }
}

/// The backup taken by the committed apply `to` → `from` (its selection files).
fn selection_backup(layout: &Layout, from: &str, to: &str) -> Option<PathBuf> {
    state::history(layout, 200)
        .into_iter()
        .find(|run| run.kind == RunKind::Apply && run.phase == Phase::Committed && run.to_release == from && run.from_release == to)
        .and_then(|run| run.backup_dir.map(PathBuf::from))
        .filter(|dir| dir.join("home-manifest.json").is_file())
}

/// Validate a rollback; `dry_run` returns the preview only.
pub fn prepare_rollback(layout: &Layout, request: &RollbackRequest) -> anyhow::Result<(Option<Run>, Value)> {
    prepare_rollback_with(&LIVE, layout, request)
}

fn prepare_rollback_with(authority: &Authority<'_>, layout: &Layout, request: &RollbackRequest) -> anyhow::Result<(Option<Run>, Value)> {
    managed(layout)?;
    if !request.dry_run {
        stage::require_public_upgrade(layout)?;
        if let Some(active) = follow_existing(authority, layout, RunKind::Rollback, request.to.as_deref())? {
            let preview = json!({"from": active.from_release, "to": active.to_release, "class": active.class});
            return Ok((Some(active), preview));
        }
    }
    let record = layout.read_install()?;
    let from = layout.active_release()?;
    anyhow::ensure!(from == record.active_release, "active selector and installation record disagree");
    let Some(to) = request.to.clone().or(record.previous_release.clone()) else {
        return Err(upgrade_error(409, "no_rollback_target", "there is no previous release to roll back to"));
    };
    manifest::check_release_label(&to).map_err(|e| upgrade_error(400, "invalid_request", format!("{e:#}")))?;
    if to == from {
        return Err(upgrade_error(409, "no_rollback_target", format!("{to} is already active")));
    }
    if !layout.release_executable(&to).is_file() {
        return Err(upgrade_error(409, "no_rollback_target", format!("release {to} is not installed")));
    }
    // A rollback only goes back: a newer release is applied (staged,
    // verified, with its migrations), never "rolled back" to.
    let installed = stage::installed(layout);
    let target_sequence = release_sequence(layout, &to);
    if target_sequence > installed.sequence {
        return Err(stage::UpgradeError::boxed(
            409,
            "no_rollback_target",
            format!("{to} (sequence {target_sequence}) is newer than the installed {from} (sequence {}); apply it instead", installed.sequence),
            json!({ "reason": "newer_than_installed" }),
        ));
    }
    let migrations = rollback_migrations(layout, &from, &to)?;
    let class = migrations.iter().map(|m| m.class).max().unwrap_or(MigrationClass::ReloadSafe);
    let selection = selection_backup(layout, &from, &to);
    let new_stores: Vec<&String> = migrations.iter().flat_map(|m| m.new_stores.iter()).collect();
    let preview = json!({
        "from": from,
        "to": to,
        "class": class,
        "migrations": migrations,
        "movedAside": new_stores,
        "selectionBackup": selection.as_ref().map(|p| p.display().to_string()),
        "sessionDataRestored": false,
    });
    if class == MigrationClass::OneWay {
        return Err(stage::UpgradeError::boxed(
            409,
            "upgrade_blocked",
            format!("{from} → {to} crosses a one-way migration; restore from a backup by hand"),
            json!({ "reason": "one_way", "preview": preview }),
        ));
    }
    if request.dry_run {
        return Ok((None, preview));
    }
    let settings = Settings::try_load(layout)?;
    let mode = if selection.is_some() { Mode::Full } else { Mode::Reload };
    let mut run = Run::new(RunKind::Rollback, &from, &to, mode, class, max_wait(request.max_wait_secs, &settings)?, PackageRun::None);
    run.requested_by = request.requested_by.clone();
    // Only a `full` rollback (selection backup restored) changes the runtime for new agents.
    run.set_runtime(release_native_version(layout, &to), release_native_version(layout, &from));
    if let Some(selection) = &selection {
        run.extra.insert(SELECTION_BACKUP_KEY.into(), json!(selection.display().to_string()));
    }
    Ok((Some(reserve(authority, layout, &mut run)?), preview))
}

fn cancel_marker(layout: &Layout, run_id: &str) -> PathBuf {
    layout.run_dir(run_id).join("cancel-requested")
}

/// Ask the runner to stop while it waits (`cancellable` phases only).
pub fn cancel(layout: &Layout) -> anyhow::Result<Run> {
    cancel_with(&LIVE, layout)
}

fn cancel_with(authority: &Authority<'_>, layout: &Layout) -> anyhow::Result<Run> {
    let Some(mut run) = State::try_load(layout)?.run else {
        return Err(upgrade_error(409, "no_run", "no upgrade run"));
    };
    if run.phase.terminal() {
        return Err(upgrade_error(409, "no_run", format!("run {} already finished ({})", run.run_id, run.phase.as_str())));
    }
    if !run.phase.cancellable() {
        return Err(upgrade_error(409, "not_cancellable", format!("run {} is {}; it can no longer be cancelled", run.run_id, run.phase.as_str())));
    }
    crate::config::atomic::write_private_bytes_atomic(&cancel_marker(layout, &run.run_id), b"")?;
    let lease = if run.phase == Phase::Queued { authority.claim(layout, &run, false)? } else { None };
    if let Some(mut tx) = lease {
        let current = active_run(layout, &run.run_id)?;
        if current.phase != Phase::Queued {
            return Ok(current);
        }
        // Queued and the runner has not started: cancel it here.
        run.cancel_requested = true;
        run.enter(Phase::Cancelled, Some("cancelled by the owner".into()));
        tx.record(layout, &run)?;
        tx.finish(layout, &run, &super::keys::trusted_keys())?;
    }
    run.cancel_requested = true;
    Ok(run)
}

/// Variables a runner started by `systemd-run --user` must inherit: it runs
/// in the user manager's environment, not the caller's, so without them it
/// would resolve another home (the default instance instead of a
/// `CUTEX_HOME` instance; debug builds: the real profile instead of a
/// private test home) and act on that home's daemon.
pub const RUNNER_ENV: &[&str] = &[
    "TETHYS_UNE_HOME",
    "CUTEX_HOME",
    "HOME",
    "CUTEX_TEST_PRIVATE_HOME",
    crate::config::paths::FORBID_REAL_HOME_ENV,
    super::keys::TEST_PUBLIC_KEY_ENV,
    super::service::TEST_SERVICE_NAME_ENV,
    crate::components::job_service::TEST_UNIT_DIR_ENV,
];

/// `--setenv=K=V` for every [`RUNNER_ENV`] variable set in `vars`.
pub fn runner_setenv_args(vars: impl Fn(&str) -> Option<std::ffi::OsString>) -> Vec<std::ffi::OsString> {
    // Set both spellings explicitly. The user manager may have a stale
    // override even when the caller selected the default (empty) home.
    let [new, old] = crate::config::env::names("CUTEX_HOME");
    let home = vars(&new).or_else(|| vars(&old)).unwrap_or_default();
    RUNNER_ENV
        .iter()
        .filter_map(|&key| {
            let value = if matches!(key, "TETHYS_UNE_HOME" | "CUTEX_HOME") {
                home.clone()
            } else {
                let [new, old] = crate::config::env::names(key);
                vars(&new).or_else(|| vars(&old)).filter(|v| !v.is_empty())?
            };
            let mut arg = std::ffi::OsString::from(format!("--setenv={key}="));
            arg.push(value);
            Some(arg)
        })
        .collect()
}

#[cfg(target_os = "linux")]
fn systemd_upgrade_runner(
    manager: Option<crate::runtime::process_scope::SystemdUserManager>,
) -> anyhow::Result<std::process::Command> {
    let manager = manager
        .context("cannot start the systemd upgrade runner: restore the service account's user manager and retry")?;
    let mut command = std::process::Command::new("systemd-run");
    manager.configure_command(&mut command);
    Ok(command)
}

/// Start `cutex upgrade run <runId>` with `exe`, outside the service tree.
pub fn spawn_runner(layout: &Layout, exe: &Path, run_id: &str) -> anyhow::Result<u32> {
    super::layout::ensure_label(run_id, "upgrade run ID")?;
    let dir = layout.run_dir(run_id);
    std::fs::create_dir_all(&dir)?;
    let log = std::fs::OpenOptions::new().create(true).append(true).open(dir.join("runner.log"))?;
    let systemd = layout.read_install()?.service_manager == super::service_manager::SYSTEMD;
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        #[cfg(target_os = "linux")]
        let skip = super::aliases::runner_skip(layout);
        let mut command = if systemd && which("systemd-run") {
            // Its own transient unit: stopping the management unit never reaches it.
            #[cfg(not(target_os = "linux"))]
            let mut command = std::process::Command::new("systemd-run");
            #[cfg(target_os = "linux")]
            let mut command = systemd_upgrade_runner(
                crate::runtime::process_scope::SystemdUserManager::detect(),
            )?;
            #[cfg(target_os = "linux")]
            command.arg(format!("--setenv={}={skip}", super::aliases::RUNNER_SKIP));
            command
                .args(["--user", "--collect", "--quiet", &format!("--unit=cutex-upgrade-{run_id}")])
                .args(["TETHYS_UNE_INSTALL_BASE", "CUTEX_INSTALL_BASE"].map(|key| {
                    let mut arg = std::ffi::OsString::from(format!("--setenv={key}="));
                    arg.push(&layout.base);
                    arg
                }))
                .args(runner_setenv_args(|key| std::env::var_os(key)))
                // The transient unit's output goes to the journal, not to
                // this process's stdio: send it to runner.log as documented.
                .arg(format!("--property=StandardOutput=append:{}", dir.join("runner.log").display()))
                .arg(format!("--property=StandardError=append:{}", dir.join("runner.log").display()))
                .arg(exe)
                .args(["upgrade", "run", run_id]);
            command
        } else {
            let mut command = std::process::Command::new(exe);
            #[cfg(target_os = "linux")]
            command.env(super::aliases::RUNNER_SKIP, &skip);
            command.args(["upgrade", "run", run_id]).env("TETHYS_UNE_INSTALL_BASE", &layout.base).env("CUTEX_INSTALL_BASE", &layout.base);
            unsafe {
                command.pre_exec(|| {
                    libc::setsid();
                    Ok(())
                });
            }
            command
        };
        command.env_remove("TETHYS_UNE_SERVICE_MANAGER").env_remove("CUTEX_SERVICE_MANAGER");
        command.stdin(std::process::Stdio::null()).stdout(log.try_clone()?).stderr(log);
        let child = checked_operation!(ProcessStart, command.spawn()).with_context(|| format!("start the upgrade runner {}", exe.display()))?;
        let pid = child.id();
        std::thread::spawn(move || {
            let mut child = child;
            let _ = checked_operation!(ProcessWait, child.wait());
        });
        Ok(pid)
    }
    #[cfg(windows)]
    {
        let _ = systemd;
        let mut command = std::process::Command::new(exe);
        command
            .args(["upgrade", "run", run_id])
            .env("TETHYS_UNE_INSTALL_BASE", &layout.base).env("CUTEX_INSTALL_BASE", &layout.base)
            .env_remove("TETHYS_UNE_SERVICE_MANAGER").env_remove("CUTEX_SERVICE_MANAGER");
        let child = crate::platform::windows_spawn::spawn_detached(&command, &log)?;
        Ok(child.id())
    }
}

#[cfg(unix)]
fn which(program: &str) -> bool {
    std::env::var_os("PATH")
        .map(|paths| std::env::split_paths(&paths).any(|dir| dir.join(program).is_file()))
        .unwrap_or(false)
}

/// The binary that runs a prepared run: the target release (apply) or the
/// running one (rollback).
pub fn runner_executable(layout: &Layout, run: &Run) -> PathBuf {
    match run.kind {
        RunKind::Apply => layout.release_executable(&run.to_release),
        RunKind::Rollback => layout.release_executable(&run.from_release),
    }
}

/// The releases whose executables a run starts: the runner's (apply: the
/// target; rollback: the running one) and, for a rollback, the target the
/// services are switched to.
fn releases_started(run: &Run) -> Vec<&str> {
    match run.kind {
        RunKind::Apply => vec![run.to_release.as_str()],
        RunKind::Rollback => vec![run.from_release.as_str(), run.to_release.as_str()],
    }
}

// A first idle wait has not sent any runtime request. Never treat a
// quiesce retry or an uncertain request as such a wait.
fn pristine_wait(run: &Run) -> bool {
    run.phase == Phase::WaitingIdle && run.timeline.len() == 2
        && run.timeline[0].phase == Phase::Queued && run.timeline[1].phase == Phase::WaitingIdle
        && !["pendingOnlineRestoration", "offlineIntent", "onlineIntent", "originalOnline"]
            .iter().any(|name| run.extra.contains_key(*name))
}

fn confirm_wait(layout: &Layout, run: &Run, tx: &mut Transaction) -> anyhow::Result<()> {
    anyhow::ensure!(pristine_wait(run) && tx.reattach(run)? && tx.in_progress(), "cannot prove an idle wait");
    verify_handoff(layout, run)
}

/// Prepare + spawn, recording a spawn failure on the run. Every release
/// executable the run starts must match its release file record
/// (integrity.rs) first.
fn claim_dispatch(layout: &Layout, run: &Run) -> anyhow::Result<bool> {
    // Only one caller may launch a queued runner. Do not rewrite the Run
    // with the launcher PID after spawn: the runner might already have advanced.
    State::update(layout, |state| {
        if state.run.as_ref() != Some(run) || (run.phase != Phase::Queued && !pristine_wait(run))
            || run.runner_pid.is_some_and(|pid| crate::platform::process::process_liveness(pid) != Some(false))
            || state.extra.get("runnerDispatch").and_then(Value::as_str) == Some(&run.run_id) {
            return false;
        }
        state.extra.insert("runnerDispatch".into(), json!(run.run_id));
        state.extra.insert("runnerDispatchAt".into(), json!(chrono::Utc::now().to_rfc3339()));
        true
    })
}

pub fn start(layout: &Layout, keys: &[PublicKey], run: Run) -> anyhow::Result<Run> {
    let state = State::try_load(layout)?;
    if run.phase != Phase::Queued || state.run.as_ref().is_none_or(|r| r.run_id != run.run_id)
        || state.extra.get("runnerDispatch").and_then(Value::as_str) == Some(&run.run_id)
        || state::try_read_run(layout, &run.run_id)?.is_none() {
        return resume(layout, keys, &run.run_id);
    }
    start_with(&LIVE, layout, keys, run)
}

fn start_with(authority: &Authority<'_>, layout: &Layout, keys: &[PublicKey], run: Run) -> anyhow::Result<Run> {
    let mut run = transaction::current(layout, &run.run_id)?;
    if run.phase != Phase::Queued && !pristine_wait(&run) {
        return Ok(run);
    }
    anyhow::ensure!(active_run(layout, &run.run_id)? == run, "upgrade changed before launch");
    if !claim_dispatch(layout, &run)? {
        return State::try_load(layout)?.run.filter(|r| r.run_id == run.run_id)
            .context("upgrade changed during dispatch");
    }
    let result = (|| {
        verify_handoff(layout, &run)?;
        let mut releases = releases_started(&run).into_iter();
        let program = super::integrity::verify_executable_path(layout, keys,
            releases.next().context("no upgrade runner selected")?)?;
        for release in releases {
            super::integrity::verify_executable(layout, keys, release)?;
        }
        spawn_runner(layout, &program, &run.run_id)
    })();
    match result {
        Ok(pid) => {
            run.runner_pid = Some(pid);
            Ok(run)
        }
        Err(error) => {
            if let Some(mut tx) = authority.claim(layout, &run, false)? {
                if active_run(layout, &run.run_id)? == run {
                    let code = if error.downcast_ref::<stage::UpgradeError>().is_some_and(|e| e.code == "release_unverified") {
                        "release_unverified"
                    } else { "runner_start_failed" };
                    run.fail(Phase::Failed, code, format!("{error:#}"));
                    tx.record(layout, &run)?;
                    tx.finish(layout, &run, keys)?;
                }
            }
            Err(error)
        }
    }
}

fn plan_for(layout: &Layout, keys: &[PublicKey], run: &Run) -> anyhow::Result<Plan> {
    let run_dir = layout.run_dir(&run.run_id);
    let max_wait = Duration::from_secs(run.max_wait_secs);
    match run.kind {
        RunKind::Apply => {
            stage::require_public_upgrade(layout)?;
            let target = stage::staged_manifest(layout, keys, &run.to_release)?;
            target.validate(Settings::try_load(layout)?.channel(layout))?;
            let local = LocalRuntimes::read();
            let classification = manifest::classify(&target, Some(&run.from_release), stage::runtime_changes(&target, &local))?;
            let installed = stage::installed(layout);
            let predecessor = installed.release == run.from_release && target.sequence > installed.sequence;
            let switched = run.phase != Phase::Queued && layout.verify_install()?.active_release == run.to_release
                && target.sequence > release_sequence(layout, &run.from_release);
            anyhow::ensure!(target.cutex.release == run.to_release && (predecessor || switched)
                && classification.below_floor.is_none() && classification.class == run.class
                && run.mode >= classification.mode && (run.class != MigrationClass::OneWay
                    || run.confirm_one_way.as_ref() == Some(&run.to_release)), "upgrade plan changed");
            Ok(Plan {
                to_release: run.to_release.clone(),
                to_commit: Some(target.cutex.commit.clone()),
                mode: run.mode,
                class: run.class,
                migrations: classification.migrations,
                capabilities_added: target.cutex.capabilities.added.clone(),
                capabilities_removed: target.cutex.capabilities.removed.clone(),
                package_run: if run.mode == Mode::Full { run.package_run } else { PackageRun::None },
                max_wait,
                ready_timeout: READY_TIMEOUT,
                run_dir,
                selection_backup: None,
            })
        }
        RunKind::Rollback => Ok(Plan {
            to_release: run.to_release.clone(),
            to_commit: None,
            mode: run.mode,
            class: run.class,
            migrations: rollback_migrations(layout, &run.from_release, &run.to_release)?,
            capabilities_added: Vec::new(),
            capabilities_removed: Vec::new(),
            package_run: PackageRun::None,
            max_wait,
            ready_timeout: READY_TIMEOUT,
            run_dir,
            selection_backup: run.extra.get(SELECTION_BACKUP_KEY).and_then(Value::as_str).map(PathBuf::from),
        }),
    }
}

/// After a committed apply: installed / previous, clear staged / available,
/// prune backups, start the package follow-up when due.
fn after_commit(layout: &Layout, run: &Run, keys: &[PublicKey]) -> anyhow::Result<()> {
    let installed = stage::installed(layout);
    State::update(layout, |state| {
        if state.extra.get("settledRunner").and_then(Value::as_str) == Some(&run.run_id) {
            return;
        }
        state.extra.insert("settledRunner".into(), json!(run.run_id));
        if run.kind == RunKind::Apply {
            state.previous = state.installed.take();
        } else {
            state.previous = None;
        }
        state.installed = Some(installed.clone());
        if state.staged.as_ref().is_some_and(|s| s.sequence <= installed.sequence) {
            state.staged = None;
            state.extra.remove("stagedSourceSha256");
        }
        if state.available.as_ref().is_some_and(|a| a.sequence <= installed.sequence) {
            state.available = None;
        }
        if run.kind == RunKind::Apply && run.mode == Mode::Full && run.package_run == PackageRun::After {
            state.follow_up = Some(state::FollowUp {
                upgrade_run_id: run.run_id.clone(),
                started_at: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
                last_batch_at: None,
                package_run_ids: Vec::new(),
                done: false,
            });
        } else if run.kind == RunKind::Rollback {
            state.follow_up = None;
        }
    })?;
    let _ = super::backup::prune(&layout.runs_dir(), state::BACKUPS_KEPT);
    let _ = keys;
    settle_rollback_target(layout, run)
}

/// After an apply that rolled itself back: the switch back to `from` made the
/// failed target the install's `previousRelease`, so a later owner
/// `rollback` (default target) would start the release that just failed
/// verification. Put back the rollback target from before the run.
pub fn restore_rollback_target(layout: &Layout, run: &Run, previous_before: Option<String>) -> anyhow::Result<()> {
    if run.kind != RunKind::Apply || run.phase != Phase::RolledBack {
        return Ok(());
    }
    let mut record = layout.read_install()?;
    let active = layout.active_release().unwrap_or_else(|_| record.active_release.clone());
    if active != run.from_release || record.previous_release == previous_before {
        return Ok(());
    }
    record.previous_release = previous_before;
    layout.write_install(&record)
}

/// `cutex upgrade run <runId>`: execute a prepared run. Returns the final run.
fn recoverable(authority: &Authority<'_>, layout: &Layout, run_id: &str) -> anyhow::Result<(Run, bool)> {
    let request = authority.request(Intent::Recover)?;
    let pending = identity::pending_runner_for(&request, layout)?;
    anyhow::ensure!(pending.as_deref().is_none_or(|id| id == run_id), "another upgrade is pending");
    let prepared = identity::reserved_runner_for(&request, layout)?;
    if let Some(current) = State::try_load(layout)?.run {
        if current.run_id == run_id {
            let run = transaction::current(layout, run_id)?;
            if let Some(saved) = prepared {
                anyhow::ensure!(transaction::same_plan(&saved, &run), "prepared plan changed");
            }
            return Ok((run, pending.is_some()));
        }
        anyhow::ensure!(!current.blocks_upgrade(), "another upgrade is active");
    }
    let saved = prepared.context("missing authorized upgrade reservation")?;
    anyhow::ensure!(saved.run_id == run_id && saved.phase == Phase::Queued, "wrong upgrade reservation");
    Ok((saved, true))
}

// Called only under the original runner lease. A crash between reservation,
// state.json and run.json may leave either of the legacy records missing.
fn fill_queued(layout: &Layout, keys: &[PublicKey], run: &Run) -> anyhow::Result<()> {
    if run.phase != Phase::Queued { return Ok(()); }
    check_source(layout, run)?;
    super::integrity::verify_executable(layout, keys, &run.from_release)?;
    plan_for(layout, keys, run)?;
    for release in releases_started(run) {
        super::integrity::verify_executable(layout, keys, release)?;
    }
    if State::try_load(layout)?.run.as_ref().is_none_or(|r| r.run_id != run.run_id) {
        persist_reserved(layout, run)?;
    }
    verify_handoff(layout, run)?;
    if state::try_read_run(layout, &run.run_id)?.is_none() {
        state::record_run(layout, run)?;
    }
    anyhow::ensure!(active_run(layout, &run.run_id)? == *run, "queued run changed");
    Ok(())
}

fn reversible_switch(run: &Run) -> anyhow::Result<bool> {
    Ok(
        matches!(run.phase, Phase::Swapping | Phase::Starting | Phase::WaitingReady)
            && run.class != MigrationClass::OneWay
            && transaction::crosses_program_names(run)?,
    )
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SwitchPosition {
    Predecessor,
    Target,
}

// Swapping records intent before the selector and install record change.
// Classify under the original lease, before plan_for reads the active release.
// Never repair a split selector or a partially installed Windows pair by guess.
fn with_interrupted_switch(
    layout: &Layout,
    run: Run,
    mut tx: Transaction,
    recover: impl FnOnce(Run, Transaction, SwitchPosition) -> anyhow::Result<Run>,
) -> anyhow::Result<Run> {
    anyhow::ensure!(tx.in_progress(), "interrupted switch already settled");
    let position = match layout.verify_install() {
        Ok(record) if record.active_release == run.to_release => {
            // The install record commits before the task's hard link. A
            // mixed publication cannot authorize rollback or another start.
            #[cfg(windows)]
            if run.phase == Phase::Swapping
                && !super::aliases::supervisor_matches(layout, &record.active_release)?
            {
                let notice = transaction::windows_switch_notice(&run.run_id, true);
                return tx.interrupted_with_notice(layout, run, notice);
            }
            SwitchPosition::Target
        }
        Ok(record) if run.phase == Phase::Swapping && record.active_release == run.from_release => {
            #[cfg(windows)]
            if super::swap::verify_pre_activation_bin(layout, &run.from_release, &run.to_release).is_err() {
                return tx.interrupted(layout, run);
            }
            SwitchPosition::Predecessor
        }
        _ if run.phase == Phase::Swapping => return tx.interrupted(layout, run),
        Err(error) => return Err(error),
        _ => anyhow::bail!("wrong interrupted target"),
    };
    recover(run, tx, position)
}

fn recover_phase(
    layout: &Layout,
    keys: &[PublicKey],
    mut run: Run,
    mut tx: Transaction,
    manual: bool,
) -> anyhow::Result<Run> {
    check_source(layout, &run)?;
    let attached = tx.reattach(&run)?;
    let rollback = manual && reversible_switch(&run)?;
    if !attached
        || !rollback
            && !matches!(
                run.phase,
                Phase::Starting | Phase::WaitingReady | Phase::RestoringOnline | Phase::Verifying
            )
    {
        return tx.interrupted(layout, run);
    }
    if rollback {
        return with_interrupted_switch(layout, run, tx, |mut run, tx, position| {
            let plan = plan_for(layout, keys, &run)?;
            super::integrity::verify_executable(layout, keys, &run.to_release)?;
            anyhow::ensure!(
                matches!(
                    crate::config::instance::selected()?,
                    crate::config::instance::Selection::Default
                ),
                "public upgrade requires the default instance"
            );
            let manifest = manifest::file_sha256_hex(&layout.release_dir(&run.to_release).join(MANIFEST_FILE))?;
            anyhow::ensure!(
                run.extra
                    .get("runnerManifestSha256")
                    .is_none_or(|v| v.as_str() == Some(manifest.as_str())),
                "interrupted target manifest changed"
            );
            super::integrity::verify_executable(layout, keys, &run.from_release)?;
            let mut host = super::host::RealHost::for_install(layout, cancel_marker(layout, &run.run_id))?;
            host.resume_switch(&run, tx, &RealExec, position)?;
            runner::rollback_interrupted(&mut run, &plan, &host, position)?;
            host.take_transaction()?.finish(layout, &run, keys)?;
            Ok(run)
        });
    }
    let plan = plan_for(layout, keys, &run)?;
    anyhow::ensure!(
        layout.verify_install()?.active_release == run.to_release,
        "wrong interrupted target"
    );
    super::integrity::verify_executable(layout, keys, &run.to_release)?;
    super::aliases::verify(layout)?;
    super::service_identity::verify(layout, &RealExec)?;
    let host = super::host::RealHost::for_install(layout, cancel_marker(layout, &run.run_id))?;
    host.attach_transaction(tx)?;
    runner::verify_resumed(&mut run, &plan, &host)?;
    host.take_transaction()?.finish(layout, &run, keys)?;
    Ok(run)
}

/// Resume only the authorized original operation, never prepare a replacement.
pub fn resume(layout: &Layout, keys: &[PublicKey], run_id: &str) -> anyhow::Result<Run> {
    resume_with(&LIVE, layout, keys, run_id, |run, tx| {
        recover_phase(layout, keys, run, tx, true)
    })
}

fn resume_with(
    authority: &Authority<'_>,
    layout: &Layout,
    keys: &[PublicKey],
    run_id: &str,
    recover: impl FnOnce(Run, Transaction) -> anyhow::Result<Run>,
) -> anyhow::Result<Run> {
    let (run, pending) = recoverable(authority, layout, run_id)?;
    if run.phase.terminal() && !pending {
        return Ok(run);
    }
    check_source(layout, &run)?;
    let state = State::try_load(layout)?;
    // A recorded switch and a confirmed dead runner are past the dispatch
    // race. A live or ambiguous PID and any held lock still prevent recovery.
    let dispatched = run.runner_pid.is_some() && reversible_switch(&run)?;
    if OperationLock::try_held(layout)?
        || run
            .runner_pid
            .is_some_and(|pid| crate::platform::process::process_liveness(pid) != Some(false))
        || (!dispatched
            && state.extra.get("runnerDispatch").and_then(Value::as_str) == Some(run_id)
            && age_secs(
                state
                    .extra
                    .get("runnerDispatchAt")
                    .and_then(Value::as_str)
                    .unwrap_or(&run.created_at),
            ) < RUNNER_START_GRACE_SECS)
    {
        return Ok(run);
    }
    let Some(mut tx) = authority.claim(layout, &run, false)? else {
        return Ok(run);
    };
    if let Some(receipt) = tx.repair_decision(layout, &run)? {
        tx.finish(layout, &receipt, keys)?;
        return Ok(receipt);
    }
    if pristine_wait(&run) {
        confirm_wait(layout, &run, &mut tx)?;
    } else if run.phase != Phase::Queued {
        return recover(run, tx);
    }
    fill_queued(layout, keys, &run)?;
    State::update(layout, |s| {
        s.extra.remove("runnerDispatch");
    })?;
    drop(tx);
    start_with(authority, layout, keys, run)
}

/// Drive bootstrap one real runner checkpoint per poll. Only service and
/// runtime actions use the simulator. Keep the signed stage, reservation,
/// transaction, selector, receipts and follow loop on disk in the test HOME.
#[cfg(all(test, target_os = "linux"))]
pub(super) fn bootstrap_online_test(
    request: Request,
    exec: &dyn Exec,
    layout: &Layout,
    keys: &[PublicKey],
    release: &str,
    follow: impl FnOnce(Run, &mut dyn FnMut() -> anyhow::Result<()>) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    let authority = Authority { request: Some(request), exec };
    let queued = prepare_apply_with(&authority, layout, keys, &ApplyRequest {
        release: Some(release.into()),
        mode: Some(Mode::Full),
        package_run: Some(PackageRun::None),
        requested_by: Some("bootstrap".into()),
        ..Default::default()
    })?;
    let mut tx = authority.claim(layout, &queued, false)?.context("runner not admitted")?;
    fill_queued(layout, keys, &queued)?;
    tx.remember_previous(layout, &queued)?;
    let plan = plan_for(layout, keys, &queued)?;
    let host = runner::fake::FakeHost::new(&queued.from_release);
    *host.commit.borrow_mut() = plan.to_commit.clone().unwrap();
    let online = host.online.borrow().clone();
    assert!(!online.is_empty());
    let mut run = queued.clone();
    run.runner_pid = Some(std::process::id());
    runner::apply(&mut run, &plan, &host)?;
    assert_eq!(run.phase, Phase::Committed, "{:?}", run.error);
    assert_eq!(*host.online.borrow(), online);
    for action in ["offline", "online"] {
        assert_eq!(host.steps().iter().filter(|step| *step == action).count(), online.len());
    }
    let mut records = host.records.into_inner().into_iter();
    let mut observed = false;
    follow(queued, &mut || {
        let next = records.next().context("bootstrap polled past the terminal receipt")?;
        if next.phase == Phase::Starting {
            super::swap::activate(layout, release)?;
        }
        tx.record_with_keys(layout, &next, keys)?;
        observed |= next.phase == Phase::Stopping && next.extra.contains_key("pendingOnlineRestoration");
        Ok(())
    })?;
    assert!(observed && records.next().is_none());
    tx.finish(layout, &run, keys)
}

#[cfg(all(test, windows))]
pub(super) mod windows_recovery;

#[cfg(all(test, any(windows, target_os = "linux")))]
pub(super) fn resume_service_test(
    request: &Request,
    exec: &dyn Exec,
    layout: &Layout,
    run_id: &str,
    recover: impl FnOnce(Run, Transaction, SwitchPosition) -> anyhow::Result<Run>,
) -> anyhow::Result<Run> {
    let authority = Authority {
        request: Some(request.clone()),
        exec,
    };
    let active = State::try_load(layout)?.run.context("missing test run")?;
    if active.run_id == run_id && !active.phase.terminal() {
        // The public repeated-apply path must follow the same reservation.
        let apply = |to: &str| {
            prepare_apply_with(
                &authority,
                layout,
                &[],
                &ApplyRequest {
                    release: Some(to.into()),
                    requested_by: Some("cli".into()),
                    ..Default::default()
                },
            )
        };
        anyhow::ensure!(
            apply(&active.to_release)? == active && apply("wrong-target").is_err(),
            "repeated apply did not select the interrupted run"
        );
    }
    resume_with(&authority, layout, &[], run_id, |run, mut tx| {
        anyhow::ensure!(
            reversible_switch(&run)? && tx.reattach(&run)? && tx.in_progress(),
            "missing phase intent"
        );
        with_interrupted_switch(layout, run, tx, recover)
    })
}

pub fn execute(layout: &Layout, run_id: &str) -> anyhow::Result<Run> {
    let keys = super::keys::trusted_keys();
    let (mut run, pending) = recoverable(&LIVE, layout, run_id)?;
    if run.phase.terminal() && !pending { return Ok(run); }
    let Some(mut tx) = LIVE.claim(layout, &run, false)? else { return Ok(run) };
    if let Some(receipt) = tx.repair_decision(layout, &run)? {
        tx.finish(layout, &receipt, &keys)?;
        return Ok(receipt);
    }
    if pristine_wait(&run) {
        confirm_wait(layout, &run, &mut tx)?;
    } else if run.phase != Phase::Queued {
        return recover_phase(layout, &keys, run, tx, false);
    }
    fill_queued(layout, &keys, &run)?;
    let mut plan = plan_for(layout, &keys, &run)?;
    run.runner_pid = Some(std::process::id());
    if pristine_wait(&run) {
        let elapsed = age_secs(&run.timeline[1].at).max(0) as u64;
        plan.max_wait = plan.max_wait.saturating_sub(Duration::from_secs(elapsed));
        tx.record(layout, &run)?;
    }
    tx.remember_previous(layout, &run)?;
    let host = super::host::RealHost::connect(layout, &run, cancel_marker(layout, run_id), tx)?;
    match run.kind {
        RunKind::Apply => runner::apply(&mut run, &plan, &host)?,
        RunKind::Rollback => runner::rollback(&mut run, &plan, &host)?,
    }
    host.take_transaction()?.finish(layout, &run, &keys)?;
    if run.phase == Phase::Committed && State::try_load(layout)?.follow_up.as_ref().is_some_and(|f| f.upgrade_run_id == run.run_id) {
        super::host::follow_up(layout, &host, &run.run_id);
    }
    Ok(run)
}

/// `cutex upgrade selftest --json` (run by preflight with the NEW binary
/// against the live home): read-only checks that this build can read the
/// stores it will open first. Never writes.
pub fn selftest() -> Value {
    let mut failures: Vec<Value> = Vec::new();
    let mut checks: Vec<&str> = Vec::new();
    let home = match crate::config::paths::config_dir() {
        Ok(home) => home,
        Err(error) => return json!({ "ok": false, "failures": [{ "check": "home", "error": format!("{error:#}") }] }),
    };
    let mut fail = |check: &str, error: String| failures.push(json!({ "check": check, "error": error }));
    for name in ["config.json", "accounts.json"] {
        checks.push(name);
        let path = home.join(name);
        if let Ok(bytes) = std::fs::read(&path) {
            if let Err(error) = serde_json::from_slice::<Value>(&bytes) {
                fail(name, format!("{error}"));
            }
        }
    }
    checks.push("codezConfig");
    if home.join("config.json").is_file() {
        if let Err(error) = crate::config::store::load_codez_config_checked() {
            fail("codezConfig", format!("{error:#}"));
        }
    }
    checks.push("sessionStore");
    let db = home.join("cutex-sessions.sqlite3");
    if db.is_file() {
        let opened = rusqlite::Connection::open_with_flags(&db, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX)
            .and_then(|c| c.query_row("SELECT count(*) FROM sqlite_master", [], |row| row.get::<_, i64>(0)));
        if let Err(error) = opened {
            fail("sessionStore", format!("{error}"));
        }
    }
    json!({
        "ok": failures.is_empty(),
        "failures": failures,
        "checks": checks,
        "build": crate::build_info::build_json(),
    })
}

/// `GET /v2/upgrade` / `cutex upgrade status` body for a daemon without a
/// managed install: nothing on disk is read.
pub fn unmanaged_status_view() -> Value {
    json!({
        "managed": false,
        "base": null,
        "serviceManager": super::service_manager::detect().kind,
        "build": crate::build_info::build_json(),
        "installed": null,
        "previousRelease": null,
        "installedReleases": [],
        "lastCheckAt": null,
        "lastCheckError": null,
        "available": null,
        "staged": null,
        "staging": null,
        "run": null,
        "followUp": null,
        "settings": Settings::default().unmanaged_view(),
        "trustedKeys": super::keys::trusted_keys().iter().map(|k| k.key_id_hex()).collect::<Vec<_>>(),
    })
}

/// `GET /v2/upgrade` / `cutex upgrade status` body.
pub fn status_view(layout: &Layout) -> Value {
    if !layout.is_managed() {
        return unmanaged_status_view();
    }
    let state = State::load(layout);
    let run = state.run.as_ref();
    let settings = Settings::load(layout);
    let record = layout.read_install().ok();
    json!({
        "managed": true,
        "base": layout.base.display().to_string(),
        "serviceManager": super::service_manager::detect().kind,
        "build": crate::build_info::build_json(),
        "installed": state.installed.clone().map_or_else(|| stage::installed(layout), |i| stage::with_manifest_details(layout, i)),
        "previousRelease": record.as_ref().and_then(|r| r.previous_release.clone()),
        "installedReleases": layout.installed_releases(),
        "lastCheckAt": state.last_check_at,
        "lastCheckError": state.last_check_error,
        "available": state.available,
        "staged": state.staged,
        // Background stage started through the API (`running` / `failed`).
        "staging": state.extra.get("staging").cloned(),
        "run": run,
        "followUp": state.follow_up,
        "settings": settings.view(layout),
        "trustedKeys": super::keys::trusted_keys().iter().map(|k| k.key_id_hex()).collect::<Vec<_>>(),
    })
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use crate::upgrade::manifest::fixtures::migration;
    use crate::upgrade::minisign::test_key::TestKey;
    use crate::upgrade::stage::fixtures::{installed_layout, publish, temp};

    #[cfg(target_os = "linux")]
    #[test]
    fn systemd_upgrade_runner_reports_missing_user_manager() {
        let error = systemd_upgrade_runner(None).unwrap_err();
        assert_eq!(
            error.to_string(),
            "cannot start the systemd upgrade runner: restore the service account's user manager and retry",
        );
    }

    // No environment overrides and no service subprocess. Each fixture gets
    // independent user/data/registry roots and the normal service templates.
    struct Offline;
    impl Exec for Offline {
        fn run(&self, program: &str, _: &[String]) -> anyhow::Result<String> {
            anyhow::bail!("unexpected service subprocess {program}")
        }
    }

    fn authority(layout: &Layout) -> Authority<'static> {
        let units = layout.read_install().ok().and_then(|r| r.unit_dir).map(PathBuf::from);
        let user_home = units.and_then(|p| p.parent().map(Path::to_owned)).unwrap_or_else(|| layout.base.clone());
        let request = Request { user_home, intent: Intent::Upgrade, base: [None, None], home: [None, None],
            explicit_base: Some(layout.base.clone()), explicit_home: None, expected_instance: None, run_id: None };
        Authority { request: Some(request), exec: &Offline }
    }

    fn controller(layout: &Layout, root: &Path) {
        use crate::upgrade::{service, service_identity, launchd};
        use std::os::unix::fs::PermissionsExt;
        let user = root.join("user");
        let data = user.join(".cutex");
        let units = user.join("units");
        std::fs::create_dir_all(&data).unwrap();
        std::fs::set_permissions(&user, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::write(data.join("instance-id"), "ci-control-test").unwrap();
        std::fs::create_dir(&units).unwrap();
        let names = service::ServiceNames::default();
        let home = Some(Path::new(""));
        let mut record = layout.read_install().unwrap();
        let (bus, management) = if cfg!(target_os = "macos") {
            record.service_manager = "launchd".into();
            (launchd::bus_agent(&layout.base, &names, home).plist(),
                launchd::management_agent(&layout.base, &names, home).plist())
        } else {
            (service::bus_unit_with(&layout.base, home),
                service::management_unit_with(&layout.base, &names.bus_unit, home))
        };
        std::fs::write(service_identity::path_for(&units, &names.bus_unit), bus).unwrap();
        std::fs::write(service_identity::path_for(&units, &names.management_unit), management).unwrap();
        record.unit_dir = Some(units.display().to_string());
        layout.write_install(&record).unwrap();
    }

    fn prepare_apply(layout: &Layout, keys: &[PublicKey], req: &ApplyRequest) -> anyhow::Result<Run> {
        prepare_apply_with(&authority(layout), layout, keys, req)
    }
    fn prepare_rollback(layout: &Layout, req: &RollbackRequest) -> anyhow::Result<(Option<Run>, Value)> {
        prepare_rollback_with(&authority(layout), layout, req)
    }
    fn cancel(layout: &Layout) -> anyhow::Result<Run> {
        cancel_with(&authority(layout), layout)
    }
    fn start(layout: &Layout, keys: &[PublicKey], run: Run) -> anyhow::Result<Run> {
        start_with(&authority(layout), layout, keys, run)
    }

    fn staged_setup(class: MigrationClass) -> (Layout, Vec<PublicKey>, PathBuf) {
        let key = TestKey::new(7);
        let keys = vec![PublicKey::parse(&key.public_text()).unwrap()];
        let layout = installed_layout("r239", 40);
        let root = temp("control-src");
        controller(&layout, &root);
        publish(&root, &key, "r240", 41, None, |m| {
            m.cutex.migrations.push(Migration { new_stores: vec!["runtime/x".into()], ..migration("m1", "r240", class) });
        });
        let source = super::super::source::Source::parse(&root.display().to_string()).unwrap();
        Settings { source: Some(source.display()), ..Settings::default() }.save(&layout).unwrap();
        stage::stage(&layout, &source, &keys, "release", "r240", &LocalRuntimes::default()).unwrap();
        (layout, keys, root)
    }

    #[test]
    fn apply_refusals_and_queueing() {
        let (layout, keys, root) = staged_setup(MigrationClass::OneWay);
        let error = prepare_apply(&layout, &keys, &ApplyRequest::default()).unwrap_err();
        assert_eq!(error.downcast_ref::<stage::UpgradeError>().unwrap().code, "one_way_unconfirmed");
        let wrong = ApplyRequest { release: Some("r241".into()), ..Default::default() };
        assert_eq!(prepare_apply(&layout, &keys, &wrong).unwrap_err().downcast_ref::<stage::UpgradeError>().unwrap().code, "not_staged");
        let request = ApplyRequest { confirm_one_way: Some("r240".into()), max_wait_secs: Some(5), ..Default::default() };
        let run = prepare_apply(&layout, &keys, &request).unwrap();
        assert_eq!((run.phase, run.mode, run.class), (Phase::Queued, Mode::Full, MigrationClass::OneWay));
        assert_eq!(run.from_release, "r239");
        // A repeated request follows the original run. A different target is blocked.
        let same = prepare_apply(&layout, &keys, &request).unwrap();
        assert_eq!(same.run_id, run.run_id);
        let error = prepare_apply(&layout, &keys, &wrong).unwrap_err();
        let error = error.downcast_ref::<stage::UpgradeError>().unwrap();
        assert_eq!((error.code, error.details["reason"].as_str()), ("upgrade_blocked", Some("run_in_progress")));
        // Cancel while queued and no runner: cancelled here.
        assert_eq!(cancel(&layout).unwrap().phase, Phase::Cancelled);
        assert_eq!(cancel(&layout).unwrap_err().downcast_ref::<stage::UpgradeError>().unwrap().code, "no_run");
        assert_eq!(state::history(&layout, 5).len(), 1);
        std::fs::remove_dir_all(&layout.base).unwrap();
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn dispatch_is_unique_and_a_changed_source_cannot_resume() {
        let (layout, keys, root) = staged_setup(MigrationClass::RollbackSafe);
        let run = prepare_apply(&layout, &keys, &ApplyRequest::default()).unwrap();
        verify_handoff(&layout, &run).unwrap();
        let launched = std::thread::scope(|scope| {
            (0..5).map(|_| scope.spawn(|| claim_dispatch(&layout, &run).unwrap()))
                .collect::<Vec<_>>().into_iter().map(|h| h.join().unwrap()).filter(|claimed| *claimed).count()
        });
        assert_eq!(launched, 1);
        // A failed launcher leaves its reservation in place. Observation
        // must not finish it or make a second dispatch possible.
        let mut initial = run.clone();
        initial.runner_pid = Some(42);
        let before = std::fs::read(layout.state_path()).unwrap();
        assert_eq!(reconcile_lost_run_with(&authority(&layout), &layout, Some(&initial)), Some(run.clone()));
        assert_eq!(std::fs::read(layout.state_path()).unwrap(), before);
        assert!(!claim_dispatch(&layout, &run).unwrap());
        Settings::default().save(&layout).unwrap();
        assert!(verify_handoff(&layout, &run).is_err());
        assert_eq!(active_run(&layout, &run.run_id).unwrap().phase, Phase::Queued);
        let mut different = run.clone();
        different.to_release = "r241".into();
        std::fs::write(layout.run_dir(&run.run_id).join("run.json"), serde_json::to_vec(&different).unwrap()).unwrap();
        assert!(active_run(&layout, &run.run_id).is_err());
        std::fs::remove_dir_all(&layout.base).unwrap();
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn only_the_first_idle_wait_may_resume_before_work() {
        let (layout, keys, root) = staged_setup(MigrationClass::RollbackSafe);
        let auth = authority(&layout);
        let mut run = prepare_apply(&layout, &keys, &ApplyRequest::default()).unwrap();
        let mut tx = auth.claim(&layout, &run, false).unwrap().unwrap();
        run.enter(Phase::WaitingIdle, None);
        tx.record(&layout, &run).unwrap();
        drop(tx);
        let mut tx = auth.claim(&layout, &run, false).unwrap().unwrap();
        confirm_wait(&layout, &run, &mut tx).unwrap();
        run.enter(Phase::Quiescing, None);
        run.enter(Phase::WaitingIdle, None);
        assert!(confirm_wait(&layout, &run, &mut tx).is_err());
        drop(tx);
        std::fs::remove_dir_all(&layout.base).unwrap();
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn reservation_survives_both_legacy_write_gaps() {
        let (layout, keys, root) = staged_setup(MigrationClass::RollbackSafe);
        let auth = authority(&layout);
        let request = ApplyRequest::default();
        let run = prepare_apply(&layout, &keys, &request).unwrap();
        let follow = layout.run_dir(&run.run_id).join("run.json");
        std::fs::remove_file(&follow).unwrap();
        State::update(&layout, |s| s.run = None).unwrap();
        assert!(recoverable(&auth, &layout, "upg-conflict").is_err());
        assert_eq!(prepare_apply(&layout, &keys, &request).unwrap(), run);
        let (queued, pending) = recoverable(&auth, &layout, &run.run_id).unwrap();
        assert!(pending);
        assert_eq!(queued, run);
        let tx = auth.claim(&layout, &run, false).unwrap().unwrap();
        fill_queued(&layout, &keys, &run).unwrap();
        drop(tx);
        assert_eq!(active_run(&layout, &run.run_id).unwrap(), run);
        std::fs::remove_file(&follow).unwrap();
        let tx = auth.claim(&layout, &run, false).unwrap().unwrap();
        fill_queued(&layout, &keys, &run).unwrap();
        drop(tx);
        assert_eq!(active_run(&layout, &run.run_id).unwrap(), run);
        assert_eq!(cancel(&layout).unwrap().phase, Phase::Cancelled);
        assert!(identity::pending_runner_for(&auth.request(Intent::Recover).unwrap(), &layout).unwrap().is_none());
        std::fs::remove_dir_all(&layout.base).unwrap();
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn runs_record_the_native_they_bring() {
        // No native in the release, reload-safe: nothing changes for new agents.
        let (layout, keys, root) = staged_setup(MigrationClass::ReloadSafe);
        let run = prepare_apply(&layout, &keys, &ApplyRequest::default()).unwrap();
        assert_eq!((run.mode, run.native_version.as_deref(), run.runtime_change), (Mode::Reload, None, Some(state::RuntimeChange::None)));
        assert_eq!(cancel(&layout).unwrap().phase, Phase::Cancelled);
        // Same release forced to full: only the runtime package changes.
        let run = prepare_apply(&layout, &keys, &ApplyRequest { mode: Some(Mode::Full), ..Default::default() }).unwrap();
        assert_eq!((run.mode, run.runtime_change), (Mode::Full, Some(state::RuntimeChange::Package)));
        cancel(&layout).unwrap();
        std::fs::remove_dir_all(&layout.base).unwrap();
        std::fs::remove_dir_all(&root).unwrap();

        // A release with a native this host has not selected: a new native runtime.
        let key = TestKey::new(7);
        let keys = vec![PublicKey::parse(&key.public_text()).unwrap()];
        let layout = installed_layout("r239", 40);
        let root = temp("control-native");
        controller(&layout, &root);
        publish(&root, &key, "r240", 41, Some("0.162.1-r53"), |_| {});
        let source = super::super::source::Source::parse(&root.display().to_string()).unwrap();
        Settings { source: Some(source.display()), ..Settings::default() }.save(&layout).unwrap();
        stage::stage(&layout, &source, &keys, "release", "r240", &LocalRuntimes::default()).unwrap();
        let run = prepare_apply(&layout, &keys, &ApplyRequest::default()).unwrap();
        assert_ne!(run.previous_native_version.as_deref(), Some("0.162.1-r53"));
        assert_eq!((run.mode, run.native_version.as_deref(), run.runtime_change), (Mode::Full, Some("0.162.1-r53"), Some(state::RuntimeChange::Native)));
        // Kept through the run record, the state and the history (the status view's `run`).
        assert_eq!(state::read_run(&layout, &run.run_id).unwrap().native_version.as_deref(), Some("0.162.1-r53"));
        let view = status_view(&layout);
        assert_eq!((&view["run"]["nativeVersion"], &view["run"]["runtimeChange"]), (&json!("0.162.1-r53"), &json!("native")));
        cancel(&layout).unwrap();
        let history = state::history(&layout, 5);
        assert_eq!(history[0].runtime_change, Some(state::RuntimeChange::Native));
        assert_eq!(history[0].native_version.as_deref(), Some("0.162.1-r53"));
        std::fs::remove_dir_all(&layout.base).unwrap();
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn lost_runner_recovery_commands_use_the_full_cli_name() {
        let (layout, _, root) = staged_setup(MigrationClass::RollbackSafe);
        // A legacy run without an identity reservation reaches reconciliation.
        let mut run = Run::new(
            RunKind::Apply, "0.3.0", "0.3.1", Mode::Full,
            MigrationClass::RollbackSafe, 60, PackageRun::None,
        );
        run.enter(Phase::Swapping, None);
        state::record_run(&layout, &run).unwrap();
        let auth = authority(&layout);
        let mut prior = run.clone();
        prior.run_id.push_str("-prior");
        assert!(reconcile_lost_run_with(&auth, &layout, Some(&prior)).is_none());
        let mut changed = run.clone();
        changed.to_release = "0.3.2".into();
        assert!(reconcile_lost_run_with(&auth, &layout, Some(&changed)).is_none());
        assert_eq!(active_run(&layout, &run.run_id).unwrap(), run);
        assert!(state::history(&layout, 1).is_empty());
        let lost = reconcile_lost_run_with(&auth, &layout, None).unwrap();
        assert_eq!(lost.phase, Phase::NeedsOwner);
        assert_eq!(lost.needs_owner.unwrap().commands, [
            "tethys-une-core service status",
            "tethys-une-core upgrade status",
            "tethys-une-core upgrade rollback",
        ]);
        std::fs::remove_dir_all(&layout.base).unwrap();
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn lost_runner_is_reconciled() {
        let (layout, keys, root) = staged_setup(MigrationClass::RollbackSafe);
        let mut run = prepare_apply(&layout, &keys, &ApplyRequest::default()).unwrap();
        run.enter(Phase::Swapping, None);
        state::record_run(&layout, &run).unwrap();
        let status = status_view(&layout);
        assert_eq!(status["run"]["phase"], "swapping");
        assert!(state::history(&layout, 1).is_empty());
        let auth = authority(&layout);
        assert_eq!(reconcile_lost_run_with(&auth, &layout, None).unwrap().phase, Phase::Swapping);
        let mut tx = auth.claim(&layout, &run, false).unwrap().unwrap();
        let run = tx.interrupted(&layout, run).unwrap();
        assert_eq!(run.phase, Phase::NeedsOwner);
        assert!(prepare_apply(&layout, &keys, &ApplyRequest::default()).is_err(), "unresolved recovery blocks a new upgrade");
        std::fs::remove_dir_all(&layout.base).unwrap();
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn a_rolled_back_apply_keeps_the_old_rollback_target() {
        let (layout, keys, root) = staged_setup(MigrationClass::RollbackSafe);
        let mut record = layout.read_install().unwrap();
        record.previous_release = Some("r238".into());
        layout.write_install(&record).unwrap();
        std::fs::create_dir_all(layout.release_dir("r238")).unwrap();
        for file in crate::upgrade::program_pair::ProgramPair::for_release("r238").unwrap().names() {
            std::fs::copy(layout.release_dir("r239").join(file), layout.release_dir("r238").join(file)).unwrap();
        }
        let mut run = prepare_apply(&layout, &keys, &ApplyRequest::default()).unwrap();
        // What the runner does on a failed verify: switch to r240, then back.
        crate::upgrade::swap::activate(&layout, "r240").unwrap();
        crate::upgrade::swap::activate(&layout, "r239").unwrap();
        assert_eq!(layout.read_install().unwrap().previous_release.as_deref(), Some("r240"));
        run.enter(Phase::RolledBack, None);
        restore_rollback_target(&layout, &run, Some("r238".into())).unwrap();
        assert_eq!(layout.read_install().unwrap().previous_release.as_deref(), Some("r238"));
        let (_, preview) = prepare_rollback(&layout, &RollbackRequest { dry_run: true, ..Default::default() }).unwrap();
        assert_eq!(preview["to"], "r238");
        // A committed apply keeps the swap's record.
        crate::upgrade::swap::activate(&layout, "r240").unwrap();
        run.enter(Phase::Committed, None);
        restore_rollback_target(&layout, &run, Some("r238".into())).unwrap();
        assert_eq!(layout.read_install().unwrap().previous_release.as_deref(), Some("r239"));
        std::fs::remove_dir_all(&layout.base).unwrap();
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn a_tampered_release_executable_is_never_started() {
        let (layout, keys, root) = staged_setup(MigrationClass::RollbackSafe);
        let run = prepare_apply(&layout, &keys, &ApplyRequest::default()).unwrap();
        // Replaced between staging and apply: refused before any spawn.
        let marker = layout.base.join("spawned");
        let original = std::fs::read(layout.release_executable("r240")).unwrap();
        std::fs::write(layout.release_executable("r240"), format!("#!/bin/sh\ntouch {}\n", marker.display())).unwrap();
        let error = start(&layout, &keys, run.clone()).unwrap_err();
        assert_eq!(error.downcast_ref::<stage::UpgradeError>().unwrap().code, "release_unverified");
        let recorded = state::read_run(&layout, &run.run_id).unwrap();
        assert_eq!((recorded.phase, recorded.error.unwrap().code.as_str()), (Phase::Failed, "release_unverified"));
        std::thread::sleep(Duration::from_millis(200));
        assert!(!marker.exists());
        // A rollback checks its target too (r239 here, recorded at install).
        std::fs::write(layout.release_executable("r240"), original).unwrap();
        crate::upgrade::swap::activate(&layout, "r240").unwrap();
        std::fs::write(layout.release_executable("r239"), b"#!/bin/sh\nexit 0\n").unwrap();
        let rollback = Run::new(RunKind::Rollback, "r240", "r239", Mode::Reload, MigrationClass::ReloadSafe, 0, PackageRun::None);
        assert_eq!(releases_started(&rollback), vec!["r240", "r239"]);
        state::record_run(&layout, &rollback).unwrap();
        let error = start(&layout, &keys, rollback).unwrap_err();
        assert!(format!("{error:#}").contains("release r239"), "{error:#}");
        std::fs::remove_dir_all(&layout.base).unwrap();
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn bridge_commit_preserves_queued_source_proof_and_signed_bytes() -> anyhow::Result<()> {
        use crate::upgrade::source::{DEFAULT_SOURCE, LEGACY_DEFAULT_SOURCE as OLD};
        let (layout, keys, root) = staged_setup(MigrationClass::RollbackSafe);
        let auth = authority(&layout);
        let manifest_path = layout.release_dir("r240").join(MANIFEST_FILE);
        let signed = std::fs::read(&manifest_path)?;
        // Model the durable handoff written by the previous binary. Only
        // unsigned source receipts differ from the local signed fixture.
        let settings = Settings { source: Some(OLD.into()), ..Default::default() };
        settings.save(&layout)?;
        let original = std::fs::read(layout.settings_path())?;
        let mut run = Run::new(RunKind::Apply, "r239", "r240", Mode::Full, MigrationClass::RollbackSafe, 60, PackageRun::None);
        let old_digest = json!(manifest::sha256_hex(OLD.as_bytes()));
        run.extra.insert("runnerSourceSha256".into(), old_digest.clone());
        state::record_with(&layout, &run, |s| {
            s.extra.insert("runnerSourceSha256".into(), old_digest.clone());
            s.extra.insert("stagedSourceSha256".into(), old_digest.clone());
            s.extra.insert("runnerChannel".into(), json!(settings.channel(&layout)));
            Ok(())
        })?;
        let mut tx = auth.claim(&layout, &run, false)?.unwrap();
        verify_handoff(&layout, &run)?;
        assert_eq!(Settings::try_load(&layout)?.source()?.display(), OLD);
        assert_eq!(active_run(&layout, &run.run_id)?, run);
        crate::upgrade::swap::activate(&layout, "r240")?;
        run.enter(Phase::Committed, None);
        tx.record_with_keys(&layout, &run, &keys)?;
        assert_eq!(std::fs::read(layout.settings_path())?, original);
        drop(tx);
        let mut tx = auth.claim(&layout, &run, false)?.unwrap();
        let receipt = tx.repair_decision(&layout, &run)?.unwrap();
        check_source(&layout, &receipt)?;
        tx.finish(&layout, &receipt, &keys)?;
        assert!(OperationLock::try_held(&layout)?);
        drop(tx);
        let raw: Value = serde_json::from_slice(&std::fs::read(layout.settings_path())?)?;
        assert!(raw.get("source").is_none());
        assert_eq!(Settings::try_load(&layout)?.source()?.display(), DEFAULT_SOURCE);
        assert_eq!(state::history(&layout, 10)[0].extra["runnerSourceSha256"], old_digest);
        assert_eq!(active_run(&layout, &run.run_id)?, run);
        assert_eq!(std::fs::read(manifest_path)?, signed);
        super::super::integrity::verify_executable(&layout, &keys, "r240")?;
        std::fs::remove_dir_all(layout.base)?;
        std::fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn a_second_rollback_never_goes_forward() {
        let (layout, keys, root) = staged_setup(MigrationClass::RollbackSafe);
        // r239 → r240 committed.
        let mut apply = prepare_apply(&layout, &keys, &ApplyRequest::default()).unwrap();
        let auth = authority(&layout);
        let mut tx = auth.claim(&layout, &apply, false).unwrap().unwrap();
        crate::upgrade::swap::activate(&layout, "r240").unwrap();
        apply.enter(Phase::Committed, None);
        tx.record_with_keys(&layout, &apply, &keys).unwrap();
        drop(tx); // process lost after decision, before settlement
        let mut tx = auth.claim(&layout, &apply, false).unwrap().unwrap();
        let receipt = tx.repair_decision(&layout, &apply).unwrap().unwrap();
        tx.finish(&layout, &receipt, &keys).unwrap();
        drop(tx);
        assert_eq!(state::history(&layout, 10).len(), 1);
        assert_eq!(layout.read_install().unwrap().previous_release.as_deref(), Some("r239"));
        // Owner rollback r240 → r239 committed.
        let (rollback, _) = prepare_rollback(&layout, &RollbackRequest::default()).unwrap();
        let mut rollback = rollback.unwrap();
        assert_eq!(rollback.to_release, "r239");
        let mut tx = auth.claim(&layout, &rollback, false).unwrap().unwrap();
        crate::upgrade::swap::activate(&layout, "r239").unwrap();
        assert_eq!(layout.read_install().unwrap().previous_release.as_deref(), Some("r240"), "what the swap records");
        rollback.enter(Phase::Committed, None);
        tx.record_with_keys(&layout, &rollback, &keys).unwrap();
        tx.finish(&layout, &rollback, &keys).unwrap();
        // r239 has no known predecessor: nothing to roll back to.
        assert_eq!(layout.read_install().unwrap().previous_release, None);
        let error = prepare_rollback(&layout, &RollbackRequest { dry_run: true, ..Default::default() }).unwrap_err();
        assert_eq!(error.downcast_ref::<stage::UpgradeError>().unwrap().code, "no_rollback_target");
        // An explicit target newer than the installed release is refused.
        let error = prepare_rollback(&layout, &RollbackRequest { to: Some("r240".into()), dry_run: true, ..Default::default() }).unwrap_err();
        let error = error.downcast_ref::<stage::UpgradeError>().unwrap();
        assert_eq!((error.code, &error.details["reason"]), ("no_rollback_target", &json!("newer_than_installed")));
        std::fs::remove_dir_all(&layout.base).unwrap();
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn a_committed_rollback_points_at_the_targets_own_predecessor() {
        let (layout, keys, root) = staged_setup(MigrationClass::RollbackSafe);
        // r238 (older, installed) → r239 was applied earlier.
        std::fs::create_dir_all(layout.release_dir("r238")).unwrap();
        for file in crate::upgrade::program_pair::ProgramPair::for_release("r238").unwrap().names() {
            std::fs::copy(layout.release_dir("r239").join(file), layout.release_dir("r238").join(file)).unwrap();
        }
        let mut older = Run::new(RunKind::Apply, "r238", "r239", Mode::Reload, MigrationClass::ReloadSafe, 0, PackageRun::None);
        older.enter(Phase::Committed, None);
        state::record_run(&layout, &older).unwrap();
        crate::upgrade::swap::activate(&layout, "r240").unwrap();
        let mut rollback = prepare_rollback(&layout, &RollbackRequest::default()).unwrap().0.unwrap();
        let mut tx = authority(&layout).claim(&layout, &rollback, false).unwrap().unwrap();
        crate::upgrade::swap::activate(&layout, "r239").unwrap();
        rollback.enter(Phase::Committed, None);
        tx.record_with_keys(&layout, &rollback, &keys).unwrap();
        tx.finish(&layout, &rollback, &keys).unwrap();
        assert_eq!(layout.read_install().unwrap().previous_release.as_deref(), Some("r238"));
        std::fs::remove_dir_all(&layout.base).unwrap();
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn systemd_runner_inherits_the_home_selection() {
        let vars = |key: &str| match key {
            "CUTEX_HOME" => Some("/srv/inst".into()),
            "HOME" => Some("/tmp/h".into()),
            "CUTEX_TEST_PRIVATE_HOME" => Some("".into()),
            _ => None,
        };
        let args: Vec<String> = runner_setenv_args(vars).into_iter().map(|a| a.into_string().unwrap()).collect();
        assert_eq!(args, vec!["--setenv=TETHYS_UNE_HOME=/srv/inst", "--setenv=CUTEX_HOME=/srv/inst", "--setenv=HOME=/tmp/h"]);
    }

    #[test]
    fn systemd_runner_clears_stale_home_when_default_was_selected() {
        for new in [None, Some(""), Some("/new home")] {
            let args = runner_setenv_args(|key| match key {
                "TETHYS_UNE_HOME" => new.map(Into::into),
                "CUTEX_HOME" if new.is_some() => Some("/old".into()),
                _ => None,
            });
            let value = new.unwrap_or("");
            assert_eq!(args, ["TETHYS_UNE_HOME", "CUTEX_HOME"].map(|k| std::ffi::OsString::from(format!("--setenv={k}={value}"))));
        }
    }

    #[test]
    fn unmanaged_install_is_blocked() {
        let layout = Layout::at(temp("control-unmanaged"));
        let error = prepare_apply(&layout, &[], &ApplyRequest::default()).unwrap_err();
        let error = error.downcast_ref::<stage::UpgradeError>().unwrap();
        assert_eq!((error.status, error.code, error.details["reason"].as_str()), (409, "upgrade_blocked", Some("unmanaged_install")));
        assert!(prepare_rollback(&layout, &RollbackRequest { dry_run: true, ..Default::default() }).is_err());
        assert_eq!(status_view(&layout)["managed"], false);
        let _ = std::fs::remove_dir_all(&layout.base);
    }

    #[test]
    fn rollback_preview_and_one_way_refusal() {
        let (layout, _keys, root) = staged_setup(MigrationClass::RollbackSafe);
        // Nothing before r239.
        let error = prepare_rollback(&layout, &RollbackRequest { dry_run: true, ..Default::default() }).unwrap_err();
        assert_eq!(error.downcast_ref::<stage::UpgradeError>().unwrap().code, "no_rollback_target");
        crate::upgrade::swap::activate(&layout, "r240").unwrap();
        let (run, preview) = prepare_rollback(&layout, &RollbackRequest { dry_run: true, ..Default::default() }).unwrap();
        assert!(run.is_none());
        assert_eq!((preview["from"].as_str(), preview["to"].as_str()), (Some("r240"), Some("r239")));
        assert_eq!(preview["movedAside"], json!(["runtime/x"]));
        let (run, _) = prepare_rollback(&layout, &RollbackRequest::default()).unwrap();
        let run = run.unwrap();
        assert_eq!((run.kind, run.mode), (RunKind::Rollback, Mode::Reload));
        assert_eq!(run.runtime_change, Some(state::RuntimeChange::None), "no selection backup: the runtime selection stays");
        assert_eq!(runner_executable(&layout, &run), layout.release_executable("r240"));
        std::fs::remove_dir_all(&layout.base).unwrap();
        std::fs::remove_dir_all(&root).unwrap();

        let (layout, _keys, root) = staged_setup(MigrationClass::OneWay);
        crate::upgrade::swap::activate(&layout, "r240").unwrap();
        let error = prepare_rollback(&layout, &RollbackRequest { dry_run: true, ..Default::default() }).unwrap_err();
        assert_eq!(error.downcast_ref::<stage::UpgradeError>().unwrap().details["reason"], "one_way");
        std::fs::remove_dir_all(&layout.base).unwrap();
        std::fs::remove_dir_all(&root).unwrap();
    }
}

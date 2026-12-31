//! Upgrade-only login authorization. The runner already holds the operation
//! lease. Make the pre-stop decision durable before touching either manager.
use super::*;
use crate::store::upgrade::{receipt, STARTUP_BYTES};
use crate::upgrade::state::{Run, State};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Saved {
    stage: Stage,
    schema: String,
    run: String,
    from: String,
    to: String,
    base: PathBuf,
    #[cfg(unix)]
    device: u64,
    #[cfg(unix)]
    inode: u64,
    manager: String,
    dir: PathBuf,
    names: [String; 2],
    enabled: [bool; 2],
    runtime: [bool; 2],
    running: [bool; 2],
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
enum Stage {
    Withdrawing,
    Stopped,
    Starting(String),
}

fn current(layout: &Layout) -> Result<Run> {
    stamp(&layout.upgrade_dir(), true)?;
    stamp(&layout.state_path(), false)?;
    let run = State::try_load(layout)?
        .run
        .context("missing upgrade run")?;
    ensure!(!run.phase.terminal(), "no active upgrade");
    layout::ensure_label(&run.run_id, "run ID")?;
    stamp(&layout.runs_dir(), true)?;
    stamp(&layout.run_dir(&run.run_id), true)?;
    Ok(run)
}

impl Saved {
    fn capture(group: &OwnedGroup, run: &Run) -> Result<Self> {
        ensure!(
            group.observations.len() == 2,
            "missing Unix service evidence"
        );
        ensure!(
            group.record.active_release == run.from_release
                || group.record.active_release == run.to_release,
            "active service version does not belong to the upgrade"
        );
        Ok(Self {
            stage: Stage::Withdrawing,
            schema: "cutex/service-startup/v1".into(),
            run: run.run_id.clone(),
            from: run.from_release.clone(),
            to: run.to_release.clone(),
            base: group.layout.base.clone(),
            dir: group.dir.clone(),
            #[cfg(unix)]
            device: group.files[0].dev,
            #[cfg(unix)]
            inode: group.files[0].ino,
            manager: group.record.service_manager.clone(),
            names: units(&group.names).map(str::to_owned),
            enabled: std::array::from_fn(|i| group.observations[i].enabled),
            runtime: std::array::from_fn(|i| group.observations[i].runtime),
            running: std::array::from_fn(|i| group.observations[i].running),
        })
    }
    fn belongs_to(&self, group: &OwnedGroup) -> Result<()> {
        let mut request = Self::capture(group, &current(&group.layout)?)?;
        request.stage = self.stage.clone();
        request.enabled = self.enabled;
        request.runtime = self.runtime;
        request.running = self.running;
        ensure!(
            request == *self,
            "service startup receipt belongs to another installation or run"
        );
        Ok(())
    }
    fn checkpoint(&mut self, group: &OwnedGroup, stage: Stage) -> Result<()> {
        ensure!(
            *self == Self::read(group, false)?,
            "startup receipt changed during control"
        );
        let path = group.layout.run_dir(&self.run).join("service-startup.json");
        let mut next = self.clone();
        next.stage = stage;
        crate::config::atomic::write_private_pretty_json_atomic(
            &path,
            &next,
            "service startup receipt",
        )?;
        ensure!(
            next == Self::read(group, false)?,
            "startup receipt checkpoint failed"
        );
        *self = next;
        Ok(())
    }
    fn read(group: &OwnedGroup, create: bool) -> Result<Self> {
        let run = current(&group.layout)?;
        let path = group
            .layout
            .run_dir(&run.run_id)
            .join("service-startup.json");
        if create && metadata(&path)?.is_none() {
            ensure!(
                run.phase == crate::upgrade::state::Phase::Stopping
                    && group.record.active_release == run.from_release,
                "cannot reconstruct prior login authorization after switch"
            );
            let before = Self::capture(group, &run)?;
            publish_new(&path, &serde_json::to_string(&before)?)?;
        }
        ensure!(
            stamp(&path, false)?.size <= STARTUP_BYTES as u64,
            "oversized service startup receipt"
        );
        let saved: Self = receipt(&path, STARTUP_BYTES)?;
        saved.belongs_to(group)?;
        Ok(saved)
    }
}

pub(super) fn ensure_quiet(group: &OwnedGroup) -> Result<()> {
    ensure!(
        group
            .observations
            .iter()
            .all(|o| !o.enabled && !o.running && !o.loaded_job),
        "a service restarted or regained login authorization during maintenance"
    );
    Ok(())
}

// Persist only the identity of the verified installation, file stamps and
// startup settings. Unit contents and the effective environment stay local.
#[derive(PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::upgrade) struct Withdrawal {
    record: InstallRecord,
    #[cfg(unix)]
    files: Vec<Stamp>,
    #[cfg(unix)]
    saved: Saved,
    #[cfg(unix)]
    hashes: Vec<String>,
    #[cfg(windows)]
    task: String,
}

#[cfg(windows)]
fn task_hash(layout: &Layout, run: &Run) -> Result<String> {
    let path = layout.run_dir(&run.run_id).join("service-startup.json");
    ensure!(
        stamp(&path, false)?.size <= STARTUP_BYTES as u64,
        "oversized task receipt"
    );
    crate::upgrade::manifest::file_sha256_hex(&path)
}

impl Withdrawal {
    pub(in crate::upgrade) fn capture(group: &OwnedGroup, run: &Run) -> Result<Self> {
        ensure_quiet(group)?;
        ensure!(
            group.record.active_release == run.from_release,
            "wrong stopped release"
        );
        #[cfg(unix)]
        let saved = Saved::read(group, false)?;
        #[cfg(unix)]
        ensure!(saved.stage == Stage::Stopped, "missing initial withdrawal");
        Ok(Self {
            record: group.record.clone(),
            #[cfg(unix)]
            files: group.files.clone(),
            #[cfg(unix)]
            saved,
            #[cfg(unix)]
            hashes: units(&group.names)
                .iter()
                .map(|name| crate::upgrade::manifest::file_sha256_hex(&path_for(&group.dir, name)))
                .collect::<Result<_>>()?,
            #[cfg(windows)]
            task: task_hash(&group.layout, run)?,
        })
    }

    // Before activation no new program, unit, task or startup scope is
    // admissible. Compare the entire original withdrawal, including stamps.
    pub(in crate::upgrade) fn verify_original(
        &self,
        layout: &Layout,
        run: &Run,
        exec: &dyn Exec,
    ) -> Result<OwnedGroup> {
        ensure!(
            layout.verify_install()? == self.record && current(layout)? == *run,
            "installation or run changed before activation"
        );
        #[cfg(windows)]
        crate::upgrade::swap::verify_pre_activation_bin(
            layout,
            &run.from_release,
            &run.to_release,
        )?;
        let group = verify(layout, exec)?;
        verify_stopped(layout, exec)?;
        ensure!(
            Self::capture(&group, run)? == *self,
            "original service withdrawal changed before activation"
        );
        recheck(&group, exec)?;
        Ok(group)
    }

    pub(in crate::upgrade) fn verify_switch(
        &self,
        layout: &Layout,
        run: &Run,
        exec: &dyn Exec,
        restored: Option<&OwnedGroup>,
    ) -> Result<OwnedGroup> {
        let mut expected = self.record.clone();
        ensure!(
            expected.active_release == run.from_release && current(layout)? == *run,
            "wrong predecessor or active run"
        );
        if restored.is_some() {
            expected.previous_release = Some(run.to_release.clone());
        } else {
            expected.previous_release = Some(run.from_release.clone());
            expected.active_release = run.to_release.clone();
        }
        ensure!(
            layout.verify_install()? == expected,
            "installation changed across program switch"
        );
        #[cfg(windows)]
        {
            ensure!(
                task_hash(layout, run)? == self.task,
                "task startup receipt changed"
            );
            let group = verify(layout, exec)?;
            crate::upgrade::supervisor::task::verify_resume(layout, &group.names.task_name, exec)?;
            Ok(group)
        }
        #[cfg(unix)]
        {
            let mut stale = false;
            let group =
                inspect_units(layout, exec, true, restored.is_none().then_some(&mut stale))?;
            ensure!(
                group.record == expected
                    && group.dir == default_dir()?
                    && self.files.len() == 9
                    && self.hashes.len() == 2
                    && group.files[0] == self.files[0]
                    && group.files[6] == self.files[6],
                "service ownership changed across program switch"
            );
            let mut observed = Saved::read(&group, false)?;
            if observed.stage == Stage::Starting(run.to_release.clone()) {
                ensure!(
                    restored.is_none()
                        && group.pending.is_empty()
                        && !stale
                        && group.observations.iter().enumerate().all(|(i, item)| {
                            (!item.running || self.saved.running[i])
                                && (!item.enabled
                                    || (self.saved.enabled[i]
                                        && item.runtime == self.saved.runtime[i]))
                        }),
                    "incomplete service definition during start"
                );
                observed.stage = Stage::Stopped;
            } else {
                ensure_quiet(&group)?;
            }
            ensure!(
                observed == self.saved && self.saved.stage == Stage::Stopped,
                "predecessor withdrawal changed during rollback"
            );
            if let Some(fenced) = restored {
                ensure!(
                    group.files[2..7] == self.files[2..7] && group.files[7..] == fenced.files[7..],
                    "original release or withdrawn units changed during rollback"
                );
            } else {
                let from = ProgramPair::for_release(&run.from_release)?.main_name();
                let to = ProgramPair::for_release(&run.to_release)?.main_name();
                for (i, name) in units(&group.names).into_iter().enumerate() {
                    let path = path_for(&group.dir, name);
                    let text = fs::read_to_string(&path)?;
                    let original = if let Some(old) =
                        rewrite_command(&text, layout, to, from, cfg!(target_os = "macos"))
                    {
                        old
                    } else {
                        ensure!(
                            self.files[7 + i] == group.files[7 + i],
                            "predecessor unit changed"
                        );
                        text
                    };
                    ensure!(
                        crate::upgrade::manifest::sha256_hex(original.as_bytes()) == self.hashes[i]
                            && stamp(&path, false)? == group.files[7 + i],
                        "unit changed since withdrawal"
                    );
                }
            }
            if stale {
                // A failed daemon-reload may leave precisely the old command
                // cached. Reconcile only after proving both units are quiet.
                ensure_quiet(&group)?;
                reload(exec)?;
                ensure!(
                    inspect(layout, exec, true)? == group,
                    "reloaded service identity changed"
                );
            }
            Ok(group)
        }
    }
}

pub(super) fn check(layout: &Layout, exec: &dyn Exec) -> Result<()> {
    // The selected release may already have changed while service definitions
    // still name the verified predecessor. Inspection never rewrites them.
    let group = inspect(layout, exec, true)?;
    if group.record.os != "windows" {
        ensure!(
            group.dir == default_dir()?,
            "cannot attest staged services as stopped"
        );
        ensure!(
            Saved::read(&group, false)?.stage == Stage::Stopped,
            "service withdrawal was not confirmed"
        );
    }
    ensure_quiet(&group)
}

enum Login<'a> {
    Withdraw(&'a mut [bool; 2]),
    Restore,
}

fn authorize(
    group: &OwnedGroup,
    exec: &dyn Exec,
    saved: &Saved,
    mut action: Login<'_>,
) -> Result<OwnedGroup> {
    let restore = matches!(action, Login::Restore);
    let mut before = group.clone();
    for i in if restore { [0, 1] } else { [1, 0] } {
        ensure!(
            *saved == Saved::read(&before, false)?,
            "startup receipt changed during authorization"
        );
        recheck(&before, exec)?;
        let desired = restore && saved.enabled[i];
        let unit = units(&group.names)[i];
        if before.observations[i].enabled == desired {
            ensure!(
                !desired || before.observations[i].runtime == saved.runtime[i],
                "startup scope changed for {unit}"
            );
            continue;
        }
        if group.record.os == "linux" {
            // Linux withdrawal is handled together with stop, never by a
            // second disable here. Do not replace a user's new authorization.
            ensure!(desired, "unexpected service startup authorization");
            if saved.runtime[i] {
                run(exec, "systemctl", &["--user", "--runtime", "enable", unit])?;
            } else {
                run(exec, "systemctl", &["--user", "enable", unit])?;
            }
        } else {
            let target = format!(
                "{}/{}",
                launchd::domain(launchd::current_uid()),
                launchd::label_for_unit(unit)
            );
            if let Login::Withdraw(attempted) = &mut action {
                attempted[i] = true;
            }
            run(
                exec,
                "launchctl",
                &[if desired { "enable" } else { "disable" }, &target],
            )?;
        }
        let after = verify(&group.layout, exec)?;
        let mut expected = before.observations.clone();
        expected[i].enabled = desired;
        expected[i].runtime = desired && saved.runtime[i];
        ensure!(
            before.same_definition(&after) && after.observations == expected,
            "service changed while restoring login authorization"
        );
        before = after;
    }
    Ok(before)
}

/// Compensate only authorization changes made by this withdrawal. A manager
/// error does not prove the command had no effect. Never start a process or
/// bootstrap a job while the stop or writer fence is unconfirmed.
fn restore_withdrawn(
    original: &OwnedGroup,
    exec: &dyn Exec,
    saved: &Saved,
    attempted: [bool; 2],
) -> Result<()> {
    let current = verify(&original.layout, exec)?;
    ensure!(
        original.same_definition(&current) && *saved == Saved::read(&current, false)?,
        "installation or startup receipt changed after failed stop"
    );
    for (i, observed) in current.observations.iter().enumerate() {
        let initial = &original.observations[i];
        ensure!(
            (!observed.running || (initial.running && observed.identity == initial.identity))
                && (!observed.loaded_job || initial.loaded_job),
            "unexpected service writer after failed stop"
        );
        ensure!(
            (observed.enabled == saved.enabled[i] && observed.runtime == saved.runtime[i])
                || (attempted[i]
                    && initial.enabled
                    && saved.enabled[i]
                    && initial.runtime == saved.runtime[i]
                    && !observed.enabled),
            "unexpected login authorization change after failed stop"
        );
    }
    let restored = authorize(&current, exec, saved, Login::Restore)?;
    recheck(&restored, exec)
}

// Keep the exact pre-stop observations and the subset this stop disabled.
// Reading a stopped receipt later cannot prove which rights we withdrew.
pub(in crate::upgrade) struct LoginRestore {
    original: OwnedGroup,
    saved: Saved,
    attempted: [bool; 2],
}

impl LoginRestore {
    pub(in crate::upgrade) fn restore(&self, exec: &dyn Exec) -> Result<()> {
        restore_withdrawn(&self.original, exec, &self.saved, self.attempted)
    }
}

pub(super) fn stop(
    group: &OwnedGroup,
    exec: &dyn Exec,
    confirm: impl FnOnce(Option<LoginRestore>) -> Result<()>,
) -> Result<()> {
    let mut saved = Saved::read(group, true)?;
    if saved.stage == Stage::Stopped {
        ensure_quiet(group)?;
        recheck(group, exec)?;
        return confirm(None);
    }
    if let Stage::Starting(release) = &saved.stage {
        ensure!(
            *release == group.record.active_release,
            "service restart belongs to another release"
        );
        saved.checkpoint(group, Stage::Withdrawing)?;
    }
    // Prepare the legacy KillMode patch first: it legitimately changes the
    // unit stamp and must not mask a later, unrelated definition change.
    let original = prepare_stop(group, exec)?;
    for (i, observed) in original.observations.iter().enumerate() {
        ensure!(
            !observed.enabled || (saved.enabled[i] && saved.runtime[i] == observed.runtime),
            "unexpected login authorization before service stop"
        );
    }
    let mut attempted = [false; 2];
    let result = (|| -> Result<()> {
        let before = if original.record.os == "macos" {
            authorize(&original, exec, &saved, Login::Withdraw(&mut attempted))?
        } else {
            original.clone()
        };
        let stopped = change_prepared(&before, exec, false, true, [false; 2], &mut attempted)?;
        ensure_quiet(&stopped)?;
        saved.belongs_to(&stopped)?;
        recheck(&stopped, exec)?;
        saved.checkpoint(&stopped, Stage::Stopped)?;
        recheck(&stopped, exec)?;
        confirm(attempted.iter().any(|v| *v).then(|| LoginRestore {
            original: original.clone(),
            saved: saved.clone(),
            attempted,
        }))
    })();
    if let Err(error) = result {
        if attempted.iter().any(|v| *v) {
            if let Err(restore) = restore_withdrawn(&original, exec, &saved, attempted) {
                return Err(error.context(format!(
                    "could not restore login authorization after failed stop: {restore:#}"
                )));
            }
        }
        return Err(error);
    }
    Ok(())
}

pub(super) fn start(layout: &Layout, exec: &dyn Exec) -> Result<()> {
    let before = inspect(layout, exec, true)?;
    let mut saved = Saved::read(&before, false)?;
    if let Stage::Starting(release) = &saved.stage {
        ensure!(
            *release == before.record.active_release,
            "service restart belongs to another release"
        );
    }
    if saved.stage == Stage::Stopped || !before.pending.is_empty() {
        ensure_quiet(&before)?;
    }
    let mut group = prepare_start(layout, exec)?;
    saved.belongs_to(&group)?;
    if saved.stage == Stage::Stopped {
        ensure_quiet(&group)?;
    }
    if !matches!(saved.stage, Stage::Starting(_)) {
        saved.checkpoint(&group, Stage::Starting(group.record.active_release.clone()))?;
    }
    if group.record.os == "macos" {
        group = authorize(&group, exec, &saved, Login::Restore)?;
    }
    let started = change(&group, exec, true, false, saved.running)?;
    let restored = authorize(&started, exec, &saved, Login::Restore)?;
    ensure!(
        restored
            .observations
            .iter()
            .enumerate()
            .all(|(i, o)| o.running == saved.running[i]),
        "service runtime differs from its pre-upgrade state"
    );
    saved.belongs_to(&restored)?;
    recheck(&restored, exec)
}

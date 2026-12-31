//! Bridge the external installation lease and the legacy upgrade receipts.
//! The external decision is authoritative. A replay after that point only
//! repairs the old receipts and settlement, never runs a second switch.
use super::*;
use crate::config::atomic::{write_private_bytes_atomic, write_private_pretty_json_atomic};
use crate::config::identity::same_root;
use crate::store::upgrade::{receipt as read_receipt, PREVIOUS_BYTES};
use crate::upgrade::identity::{Checkpoint, Evidence, Lease, Outcome, Step};
use crate::upgrade::service_identity::{OwnedGroup, Withdrawal};
use anyhow::ensure;

pub(crate) struct Transaction {
    lease: Lease,
    current: Option<(Step, String)>,
    stopped: Option<Withdrawal>,
}

fn step(phase: Phase) -> Option<Step> {
    Some(match phase {
        Phase::Queued => Step::Stage,
        Phase::WaitingIdle | Phase::Quiescing => Step::Drain,
        Phase::Stopping => Step::Stop,
        Phase::BackingUp => Step::Snapshot,
        Phase::Swapping => Step::Switch,
        // Starting is the first possible write by the new controller. It
        // remains a write boundary even if the caller fails before ready.
        Phase::Starting | Phase::WaitingReady => Step::Start,
        Phase::PackageRun | Phase::RestoringOnline => Step::Restore,
        Phase::Verifying => Step::Verify,
        Phase::RollingBack => Step::Rollback,
        _ => return None,
    })
}

fn outcome(run: &Run) -> anyhow::Result<Outcome> {
    ensure!(run.phase.terminal(), "missing terminal upgrade decision");
    Ok(match run.phase {
        Phase::NeedsOwner => Outcome::NeedsOwner,
        _ if run.blocks_upgrade() => Outcome::NeedsOwner,
        Phase::Committed => Outcome::Committed,
        Phase::RolledBack => Outcome::RolledBack,
        _ => Outcome::Aborted,
    })
}

pub(in crate::upgrade) fn same_plan(first: &Run, next: &Run) -> bool {
    first.run_id == next.run_id && first.kind == next.kind
        && first.from_release == next.from_release && first.to_release == next.to_release
        && first.mode == next.mode && first.class == next.class && first.created_at == next.created_at
        && first.package_run == next.package_run && first.confirm_one_way == next.confirm_one_way
        && first.max_wait_secs == next.max_wait_secs && first.requested_by == next.requested_by
        && first.native_version == next.native_version && first.previous_native_version == next.previous_native_version
        && [SELECTION_BACKUP_KEY, "runnerSourceSha256", "runnerChannelSha256", "runnerManifestSha256"]
            .iter().all(|key| first.extra.get(*key) == next.extra.get(*key))
}

pub(super) fn current(layout: &Layout, run_id: &str) -> anyhow::Result<Run> {
    let state = State::try_load(layout)?;
    let current = state.run.context("missing upgrade run")?;
    ensure!(current.run_id == run_id, "a different upgrade is active");
    if let Some(file) = state::try_read_run(layout, run_id)? {
        // state.json is replaced before run.json. Only a prefix may lag.
        ensure!(same_plan(&current, &file) && current.timeline.starts_with(&file.timeline)
            && (!file.phase.terminal() || file.phase == current.phase),
            "conflicting upgrade records");
    }
    Ok(current)
}

pub(in crate::upgrade) fn crosses_program_names(run: &Run) -> anyhow::Result<bool> {
    use crate::upgrade::program_pair::ProgramPair;
    Ok(run.kind == RunKind::Apply
        && ProgramPair::for_release(&run.from_release)? != ProgramPair::for_release(&run.to_release)?)
}

fn withdrawal_proof(run: &Run, bytes: &[u8]) -> anyhow::Result<Evidence> {
    // Online restoration requests must come from the same quiesce checkpoint.
    let bound = serde_json::to_vec(&(
        &run.run_id,
        &run.from_release,
        &run.to_release,
        &run.extra,
        manifest::sha256_hex(bytes),
    ))?;
    Ok(Evidence::new("runner", "withdrawal", &manifest::sha256_hex(&bound)))
}

fn backup_proof(dir: &Path) -> anyhow::Result<Evidence> {
    let digest = manifest::file_sha256_hex(&dir.join("home-manifest.json"))?;
    Ok(Evidence::new("runner", "backup", &digest))
}

// NeedsOwner is a durable decision. Neither a new command link nor a
// repeated apply can reopen the transaction. When the active pair itself
// is uncertain, do not suggest executing either stable command.
#[cfg(any(windows, test))]
pub(super) fn windows_switch_notice(run_id: &str, verified_target: bool) -> state::NeedsOwner {
    let (problem, commands) = if verified_target {
        (
            "The Windows supervisor command bin\\cutex.exe does not match the active program. Use only the verified active release executable for status checks.",
            vec!["tethys-une-core upgrade status --json".into(), "tethys-une-core service status".into()],
        )
    } else {
        (
            "The Windows program switch is incomplete. Do not run either bin executable.",
            Vec::new(),
        )
    };
    state::NeedsOwner {
        reason: format!(
            "{problem} Keep the task disabled and services stopped. Run {run_id} is terminal. \
             No CLI command can resume or clear it. Rebuilding a hard link alone will not unlock it. \
             Preserve the current data and upgrade/runs/{run_id}/ privately. Ask a maintainer to verify the signed program pair, \
             task link and pending journal together. To abandon the switch, first safeguard newer data, then have an administrator \
             restore a consistent pre-upgrade system image offline, including the installation, instance data, .tethys-une-registry and scheduled task. \
             The run backup alone is insufficient. Without a full image, leave the records intact for support."
        ),
        commands,
    }
}

#[cfg(test)]
#[test]
fn windows_switch_guidance_only_offers_verified_read_only_diagnostics() {
    for verified in [false, true] {
        let notice = windows_switch_notice("upg-fixture", verified);
        assert!(notice.reason.contains("upgrade/runs/upg-fixture/"));
        assert!(notice.reason.contains("No CLI command"));
        assert!(notice.reason.contains("pre-upgrade system image"));
        if verified {
            assert_eq!(
                notice.commands,
                [
                    "tethys-une-core upgrade status --json",
                    "tethys-une-core service status"
                ]
            );
        } else {
            assert!(notice.commands.is_empty());
        }
    }
}

impl Transaction {
    pub(super) fn new(lease: Lease, layout: &Layout, run: &Run) -> anyhow::Result<Self> {
        lease.verify()?;
        ensure!(lease.run_id() == run.run_id, "wrong upgrade lease");
        ensure!(same_root(lease.install_path().context("unbound installation")?, &layout.base)?, "wrong installation");
        Ok(Self {
            lease,
            current: None,
            stopped: None,
        })
    }

    #[cfg(all(test, target_os = "linux"))]
    pub(in crate::upgrade) fn for_service_test(lease: Lease, layout: &Layout, run: &Run) -> anyhow::Result<Self> {
        Self::new(lease, layout, run)
    }

    pub(crate) fn verify_host(&self, home: &Path, id: &str) -> anyhow::Result<()> {
        self.lease.verify()?;
        ensure!(self.lease.instance_id() == id && same_root(self.lease.data_path(), home)?, "upgrade instance changed");
        Ok(())
    }

    pub(crate) fn remember_stop(&mut self, layout: &Layout, group: &OwnedGroup) -> anyhow::Result<()> {
        let run = current(layout, self.lease.run_id())?;
        if !crosses_program_names(&run)? {
            return Ok(());
        }
        ensure!(
            matches!(self.current, Some((Step::Stop, _))) && self.stopped.is_none() && run.phase == Phase::Stopping,
            "unexpected initial stop"
        );
        let withdrawal = Withdrawal::capture(group, &run)?;
        let bytes = serde_json::to_vec(&withdrawal)?;
        let proof = withdrawal_proof(&run, &bytes)?;
        let path = layout.run_dir(&run.run_id).join("withdrawal.json");
        self.lease.before(Step::Stop, &proof)?;
        write_private_bytes_atomic(&path, &bytes)?;
        ensure!(
            std::fs::read(&path)? == bytes,
            "service withdrawal receipt did not persist"
        );
        self.lease.after(Step::Stop, &proof)?;
        self.stopped = Some(withdrawal);
        Ok(())
    }

    // A failed checkpoint can leave either the recovery intent or its
    // immediate predecessor on disk. Accept exactly those two states.
    pub(crate) fn verify_login_recovery(&self, layout: &Layout, intent: &Run) -> anyhow::Result<()> {
        self.lease.verify()?;
        self.lease.installation_lock()?;
        ensure!(self.lease.decision().is_none(), "upgrade already decided");
        let mut durable = current(layout, self.lease.run_id())?;
        if durable.phase != Phase::RollingBack {
            ensure!(
                durable.error.is_none() && durable.timeline.last().is_some_and(|e| e.phase == durable.phase),
                "inconsistent stop checkpoint"
            );
            durable.timeline.push(intent.timeline.last().context("missing recovery intent")?.clone());
            durable.phase = Phase::RollingBack;
            durable.error = intent.error.clone();
        }
        ensure!(durable == *intent, "upgrade changed after stop");
        Ok(())
    }

    fn verify_switch_lease(&self, layout: &Layout, run: &Run) -> anyhow::Result<()> {
        self.lease.verify()?;
        self.lease.installation_lock()?;
        let binding = self.lease.binding().context("missing upgrade binding")?;
        ensure!(
            binding.origin == crate::config::identity::Origin::Public
                && binding.install.is_some()
                && self.lease.decision().is_none()
                && current(layout, self.lease.run_id())? == *run
                && crosses_program_names(run)?,
            "wrong installation or upgrade transaction"
        );
        Ok(())
    }

    // Reacquisition alone cannot authorize a stop. The external journal must
    // authenticate both the pre-switch service identity and runtime snapshot.
    pub(in crate::upgrade) fn recover_switch(
        &mut self,
        layout: &Layout,
        run: &Run,
        fingerprint: &str,
        exec: &dyn Exec,
        position: SwitchPosition,
    ) -> anyhow::Result<Option<OwnedGroup>> {
        self.verify_switch_lease(layout, run)?;
        let action = format!("{}-{}", run.timeline.len(), run.phase.as_str());
        ensure!(
            self.current.as_ref() == Some(&(step(run.phase).context("missing switch phase")?, action))
                && matches!(run.phase, Phase::Swapping | Phase::Starting | Phase::WaitingReady)
                && run.timeline.last().is_some_and(|e| e.phase == run.phase)
                && self.lease.checkpoint(Step::Snapshot, "runner", "runtime") == Some(Checkpoint::Done)
                && self
                    .lease
                    .matches(Step::Snapshot, &Evidence::new("runner", "runtime", fingerprint)),
            "unconfirmed switch or runtime snapshot changed"
        );
        let dir = layout.run_dir(&run.run_id);
        ensure!(
            crate::upgrade::layout::checked_directory(&layout.runs_dir())?
                && crate::upgrade::layout::checked_directory(&dir)?,
            "invalid runner receipt directory"
        );
        let previous: Option<String> = read_receipt(&dir.join("previous.json"), PREVIOUS_BYTES)?;
        ensure!(
            self.lease.checkpoint(Step::Discover, "runner", "previous") == Some(Checkpoint::Done)
                && self.lease.matches(
                    Step::Discover,
                    &Evidence::new("runner", "previous", &serde_json::to_string(&previous)?)
                ),
            "rollback target changed"
        );
        let backup = dir.join("backup");
        ensure!(
            crate::upgrade::layout::checked_directory(&backup)?
                && run.backup_dir.as_deref().map(Path::new) == Some(backup.as_path()),
            "missing original upgrade backup"
        );
        crate::upgrade::backup::verify_selection(&backup, self.lease.data_path())?;
        ensure!(
            self.lease.checkpoint(Step::Snapshot, "runner", "backup") == Some(Checkpoint::Done)
                && self.lease.matches(Step::Snapshot, &backup_proof(&backup)?),
            "backup manifest changed"
        );
        let path = dir.join("withdrawal.json");
        let meta = std::fs::symlink_metadata(&path)?;
        ensure!(
            meta.is_file() && meta.len() <= 2 * PREVIOUS_BYTES as u64,
            "invalid service withdrawal receipt"
        );
        use std::io::Read;
        let mut bytes = Vec::new();
        std::fs::File::open(&path)?
            .take(2 * PREVIOUS_BYTES as u64 + 1)
            .read_to_end(&mut bytes)?;
        ensure!(
            self.lease.checkpoint(Step::Stop, "runner", "withdrawal") == Some(Checkpoint::Done)
                && self.lease.matches(Step::Stop, &withdrawal_proof(run, &bytes)?),
            "service withdrawal evidence changed"
        );
        let withdrawal: Withdrawal = serde_json::from_slice(&bytes)?;
        let original = match position {
            SwitchPosition::Predecessor => {
                ensure!(run.phase == Phase::Swapping, "predecessor outside swap intent");
                Some(withdrawal.verify_original(layout, run, exec)?)
            }
            SwitchPosition::Target => {
                withdrawal.verify_switch(layout, run, exec, None)?;
                None
            }
        };
        self.stopped = Some(withdrawal);
        Ok(original)
    }

    // Recheck the live rollback intent and the interrupted action under
    // the same lease, both for untouched and partially rebound services.
    fn interrupted_rollback(&self, layout: &Layout) -> anyhow::Result<Run> {
        let run = current(layout, self.lease.run_id())?;
        self.verify_switch_lease(layout, &run)?;
        let action = format!("{}-{}", run.timeline.len(), Phase::RollingBack.as_str());
        let mut history = run.timeline.iter().rev().map(|entry| entry.phase);
        ensure!(
            run.phase == Phase::RollingBack
                && history.next() == Some(Phase::RollingBack)
                && self.current.as_ref() == Some(&(Step::Rollback, action.clone()))
                && self.lease.checkpoint(Step::Rollback, "runner", &action) == Some(Checkpoint::Intent)
                && self
                    .lease
                    .matches(Step::Rollback, &Evidence::new("runner", &action, &run.to_release)),
            "no live rollback after an interrupted service rebind"
        );
        let failed = history.next().context("missing interrupted phase")?;
        let code = run.error.as_ref().context("missing switch failure")?.code.as_str();
        ensure!(
            match failed {
                Phase::Swapping => code == "switch_interrupted",
                Phase::Starting =>
                    matches!(code, "start_failed" | "switch_interrupted") && history.next() == Some(Phase::Swapping),
                _ => false,
            },
            "unexpected interrupted service phase"
        );
        let intent = format!("{}-{}", run.timeline.len() - 1, failed.as_str());
        let step = step(failed).context("missing interrupted intent")?;
        ensure!(
            self.lease.checkpoint(step, "runner", &intent) == Some(Checkpoint::Intent)
                && self
                    .lease
                    .matches(step, &Evidence::new("runner", &intent, &run.to_release)),
            "switch intent changed"
        );
        Ok(run)
    }

    pub(crate) fn verify_original_start(&self, layout: &Layout, exec: &dyn Exec) -> anyhow::Result<OwnedGroup> {
        let run = self.interrupted_rollback(layout)?;
        ensure!(
            run.timeline.iter().rev().nth(1).is_some_and(|entry| entry.phase == Phase::Swapping),
            "missing swap intent before predecessor restart"
        );
        self.stopped
            .as_ref()
            .context("missing original service withdrawal")?
            .verify_original(layout, &run, exec)
    }

    // Entering rollback leaves the failed phase intent open. Only that
    // exact operation can re-establish a fence over predecessor commands.
    #[cfg(unix)]
    pub(crate) fn interrupted_rebind(
        &self,
        layout: &Layout,
        exec: &dyn Exec,
        restored: Option<&OwnedGroup>,
    ) -> anyhow::Result<OwnedGroup> {
        let run = self.interrupted_rollback(layout)?;
        let group = self
            .stopped
            .as_ref()
            .context("missing pre-switch service identity")?
            .verify_switch(layout, &run, exec, restored)?;
        ensure!(restored.is_some() || group.needs_rebind(), "no pending service rebind");
        Ok(group)
    }

    pub(crate) fn snapshot(&mut self, fingerprint: &str) -> anyhow::Result<()> {
        let proof = Evidence::new("runner", "runtime", fingerprint);
        self.lease.before(Step::Snapshot, &proof)?;
        self.lease.after(Step::Snapshot, &proof)?;
        if self.stopped.is_some() {
            let layout = Layout::at(self.lease.install_path().context("missing installation")?);
            let proof = backup_proof(&layout.run_dir(self.lease.run_id()).join("backup"))?;
            self.lease.before(Step::Snapshot, &proof)?;
            self.lease.after(Step::Snapshot, &proof)?;
        }
        Ok(())
    }

    // Reattach only to a phase durably entered for this plan. The private
    // state may lag a done marker, so observing Done never reruns an action.
    pub(super) fn reattach(&mut self, run: &Run) -> anyhow::Result<bool> {
        let Some(phase) = step(run.phase) else { return Ok(false) };
        let action = format!("{}-{}", run.timeline.len(), run.phase.as_str());
        match self.lease.checkpoint(phase, "runner", &action) {
            Some(Checkpoint::Intent) => {
                ensure!(self.lease.matches(phase, &Evidence::new("runner", &action, &run.to_release)),
                    "unexpected runner phase evidence");
                self.current = Some((phase, action));
            }
            Some(Checkpoint::Done) => {}
            None => return Ok(false),
        }
        Ok(true)
    }

    pub(super) fn in_progress(&self) -> bool {
        self.current.is_some()
    }

    fn close_phase(&mut self, run: &Run) -> anyhow::Result<()> {
        if let Some((previous, action)) = self.current.take() {
            self.lease.after(previous, &Evidence::new("runner", &action, run.phase.as_str()))?;
        }
        Ok(())
    }

    pub(crate) fn record(&mut self, layout: &Layout, run: &Run) -> anyhow::Result<()> {
        self.record_with_keys(layout, run, &super::super::keys::trusted_keys())
    }

    pub(super) fn record_with_keys(&mut self, layout: &Layout, run: &Run, keys: &[PublicKey]) -> anyhow::Result<()> {
        self.lease.verify()?;
        ensure!(run.run_id == self.lease.run_id(), "upgrade lease changed");
        if let Some(next) = step(run.phase) {
            let action = format!("{}-{}", run.timeline.len(), run.phase.as_str());
            if self.current.as_ref() != Some(&(next, action.clone())) {
                if run.phase == Phase::RollingBack {
                    // The preceding action failed. Never mark its intent done.
                    self.current = None;
                } else {
                    self.close_phase(run)?;
                }
                self.lease.before(next, &Evidence::new("runner", &action, &run.to_release))?;
                self.current = Some((next, action));
            }
            return state::record_run(layout, run);
        }
        let decision = outcome(run)?;
        if matches!(decision, Outcome::Committed | Outcome::RolledBack) {
            self.close_phase(run)?;
            let selected = if decision == Outcome::Committed { &run.to_release } else { &run.from_release };
            ensure!(&layout.active_release()? == selected, "terminal release does not match the selector");
            super::super::integrity::verify_executable(layout, keys, selected)?;
        }
        // Persist the complete legacy receipt privately before deciding. The
        // journal stores just its digest and can complete either write gap.
        let path = layout.run_dir(&run.run_id).join("terminal.json");
        let bytes = serde_json::to_vec_pretty(run)?;
        let receipt = Evidence::new("runner", "terminal", &manifest::sha256_hex(&bytes));
        write_private_bytes_atomic(&path, &bytes)?;
        ensure!(std::fs::read(&path)? == bytes, "terminal receipt did not persist");
        self.lease.before(Step::Publish, &receipt)?;
        self.lease.after(Step::Publish, &receipt)?;
        self.decide(run, &receipt)?;
        state::record_run(layout, run)
    }

    fn decide(&mut self, run: &Run, receipt: &Evidence) -> anyhow::Result<()> {
        match outcome(run)? {
            Outcome::Committed => self.lease.commit(receipt),
            Outcome::RolledBack => self.lease.finish_rollback(receipt),
            Outcome::NeedsOwner => self.lease.mark_needs_owner(),
            Outcome::Aborted => self.lease.abort(),
        }
    }

    pub(super) fn repair_decision(&mut self, layout: &Layout, active: &Run) -> anyhow::Result<Option<Run>> {
        self.lease.verify()?;
        let Some(checkpoint) = self.lease.checkpoint(Step::Publish, "runner", "terminal") else {
            ensure!(self.lease.decision().is_none(), "missing upgrade decision proof");
            return Ok(None);
        };
        let path = layout.run_dir(&active.run_id).join("terminal.json");
        ensure!(path.symlink_metadata()?.is_file(), "invalid terminal receipt");
        let bytes = std::fs::read(&path)?;
        let receipt = Evidence::new("runner", "terminal", &manifest::sha256_hex(&bytes));
        ensure!(self.lease.matches(Step::Publish, &receipt), "terminal receipt hash mismatch");
        let run: Run = serde_json::from_slice(&bytes)?;
        ensure!(same_plan(active, &run) && run.timeline.starts_with(&active.timeline), "terminal receipt conflict");
        let decision = outcome(&run)?;
        if matches!(decision, Outcome::Committed | Outcome::RolledBack) {
            let expected = if decision == Outcome::Committed { &run.to_release } else { &run.from_release };
            ensure!(&layout.verify_install()?.active_release == expected, "terminal selector changed");
        }
        if let Some(previous) = self.lease.decision() {
            ensure!(previous == decision, "conflicting durable upgrade decision");
        } else {
            if checkpoint == Checkpoint::Intent {
                self.lease.after(Step::Publish, &receipt)?;
            }
            self.decide(&run, &receipt)?;
        }
        state::record_run(layout, &run)?;
        Ok(Some(run))
    }

    pub(super) fn interrupted(&mut self, layout: &Layout, run: Run) -> anyhow::Result<Run> {
        #[cfg(windows)]
        if run.phase == Phase::Swapping {
            let notice = windows_switch_notice(&run.run_id, false);
            return self.interrupted_with_notice(layout, run, notice);
        }
        let notice = state::NeedsOwner {
            reason: format!(
                "interrupted during {}. Inspect the pending operation before resuming",
                run.phase.as_str()
            ),
            commands: vec![
                "tethys-une-core upgrade status".into(),
                "tethys-une-core service status".into(),
            ],
        };
        self.interrupted_with_notice(layout, run, notice)
    }

    pub(super) fn interrupted_with_notice(
        &mut self,
        layout: &Layout,
        mut run: Run,
        notice: state::NeedsOwner,
    ) -> anyhow::Result<Run> {
        ensure!(!run.phase.terminal(), "missing durable terminal proof");
        run.needs_owner = Some(notice);
        run.enter(Phase::NeedsOwner, Some("incomplete operation".into()));
        self.record(layout, &run)?;
        Ok(run)
    }

    pub(in crate::upgrade) fn remember_previous(&mut self, layout: &Layout, run: &Run) -> anyhow::Result<()> {
        let previous = layout.read_install()?.previous_release;
        let receipt = Evidence::new("runner", "previous", &serde_json::to_string(&previous)?);
        let path = layout.run_dir(&run.run_id).join("previous.json");
        if self.lease.checkpoint(Step::Discover, "runner", "previous") == Some(Checkpoint::Done) {
            ensure!(self.lease.matches(Step::Discover, &receipt)
                && read_receipt::<Option<String>>(&path, PREVIOUS_BYTES)? == previous, "previous release changed");
            return Ok(());
        }
        self.lease.before(Step::Discover, &receipt)?;
        write_private_pretty_json_atomic(&path, &previous, "previous release")?;
        ensure!(read_receipt::<Option<String>>(&path, PREVIOUS_BYTES)? == previous,
            "previous release did not persist");
        self.lease.after(Step::Discover, &receipt)
    }

    pub(in crate::upgrade) fn finish(&mut self, layout: &Layout, run: &Run, keys: &[PublicKey]) -> anyhow::Result<()> {
        self.lease.verify()?;
        let decision = outcome(run)?;
        ensure!(self.lease.decision() == Some(decision), "missing durable upgrade decision");
        if decision == Outcome::NeedsOwner {
            return Ok(());
        }
        let pending = self.lease.checkpoint(Step::Finish, "runner", "settle");
        if pending != Some(Checkpoint::Done) {
            let proof = Evidence::new("runner", "settle", run.phase.as_str());
            self.lease.before(Step::Finish, &proof)?;
            if decision == Outcome::RolledBack {
                let path = layout.run_dir(&run.run_id).join("previous.json");
                let previous: Option<String> = read_receipt(&path, PREVIOUS_BYTES)?;
                ensure!(self.lease.matches(Step::Discover, &Evidence::new("runner", "previous",
                    &serde_json::to_string(&previous)?)), "previous release changed");
                restore_rollback_target(layout, run, previous)?;
            } else if decision == Outcome::Committed {
                after_commit(layout, run, keys)?;
            }
            ensure!(active_run(layout, &run.run_id)? == *run, "legacy receipt not settled");
            self.lease.after(Step::Finish, &proof)?;
        }
        self.lease.finish()?;
        if decision == Outcome::Committed && run.kind == RunKind::Apply {
            // A pending receipt may still need its original source for recovery.
            // Finish clears it but holds the installation lock until drop. This
            // cleanup cannot undo a committed upgrade. The next check retries it.
            let _ = self.lease.installation_lock().and_then(|lock| Settings::migrate_locked(layout, lock));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn receipt_repair_must_not_authorize_another_plan() {
        let mut run = Run::new(RunKind::Apply, "0.2.12", "0.3.0", Mode::Full,
            manifest::MigrationClass::RollbackSafe, 60, PackageRun::None);
        let queued = run.clone();
        run.enter(Phase::Starting, None);
        assert_eq!(step(run.phase), Some(Step::Start));
        assert!(outcome(&run).is_err());
        run.enter(Phase::Committed, None);
        assert!(same_plan(&queued, &run));
        assert_eq!(outcome(&run).unwrap(), Outcome::Committed);
        run.extra.insert("pendingOnlineRestoration".into(), json!(["cutex.fixture"]));
        assert_eq!(outcome(&run).unwrap(), Outcome::NeedsOwner);
        run.to_release = "0.3.1".into();
        assert!(!same_plan(&queued, &run));
    }
}

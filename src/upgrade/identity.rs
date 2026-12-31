//! The host's external upgrade journal. The index is a recovery hint, never
//! permission to adopt a directory, a service, or an arbitrary executable.
//! Keep R -> OperationLock -> StateLock ordering, including on handoff.
use super::{
    layout::{valid_label, Layout},
    state::OperationLock,
};
use crate::config::identity::{read_instance_id, Binding, Block, Origin, Root, RunRef, Scope};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};

mod forget;
mod repair;
mod store;
#[cfg(all(test, any(windows, target_os = "linux")))]
pub(super) use forget::forget_with;
pub use forget::{forget_missing, ForgetPlan};
#[cfg(target_os = "linux")]
pub use repair::repair_device;
pub use repair::{repair_default, RepairPlan};
pub(super) mod compat;

type Extra = serde_json::Map<String, serde_json::Value>;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Step {
    Discover,
    Stage,
    Drain,
    Stop,
    Snapshot,
    Switch,
    Start,
    Restore,
    Verify,
    Publish,
    Finish,
    Rollback,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Checkpoint {
    Intent,
    Done,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Outcome {
    Committed,
    RolledBack,
    NeedsOwner,
    Aborted,
}

pub enum Claim {
    Execute(Lease),
    Follow(RunRef),
    Blocked(Block),
}

/// Evidence is a reference to independently checked state. Keep paths,
/// environment, CLI arguments and the actual recovery data out of the index.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Evidence {
    key: String,
    digest: String,
}

fn digest(bytes: impl AsRef<[u8]>) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

impl Evidence {
    pub fn new(object: &str, action: &str, fingerprint: &str) -> Self {
        Self {
            key: Self::key(object, action),
            digest: digest(fingerprint),
        }
    }
    fn key(object: &str, action: &str) -> String {
        digest(format!("{}:{object}{action}", object.len()))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Entry {
    step: Step,
    before: Evidence,
    after: Option<Evidence>,
    #[serde(flatten)]
    extra: Extra,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Pending {
    run: RunRef,
    instance_id: String,
    install_id: Option<String>,
    data_path: PathBuf,
    install_path: Option<PathBuf>,
    data_parent: Root,
    install_parent: Option<Root>,
    install_root: Option<Root>,
    entries: Vec<Entry>,
    outcome: Option<Outcome>,
    verified: Option<Evidence>,
    #[serde(default)]
    uninstall: bool,
    prepared: Option<String>,
    #[serde(flatten)]
    extra: Extra,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Completed {
    run: RunRef,
    outcome: Outcome,
    verified: Option<Evidence>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Index {
    schema_version: u32,
    generation: u64,
    default_binding: Option<Binding>,
    // An approved external legacy slot is not an installation binding.
    // In particular, it must not authorize reinstalling over unmanaged data.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    legacy_data_link: Option<(Root, String)>,
    // Distinguish deletion from a missing or replaced external mount.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retained_parent: Option<Root>,
    pending: Option<Pending>,
    #[serde(default)]
    completed: Vec<Completed>,
    #[serde(flatten)]
    extra: Extra,
}

fn check_run(run: &RunRef) -> Result<()> {
    ensure!(
        !run.run_id.is_empty()
            && run.run_id.len() <= 256
            && !run.run_id.chars().any(char::is_control),
        "invalid operation identifier"
    );
    // Private controllers may use opaque IDs. Never convert these to paths.
    ensure!(
        run.origin == Origin::PrivateKit || valid_label(&run.run_id),
        "invalid public operation identifier"
    );
    ensure!(
        valid_label(&run.to_release)
            && (run.from_release.is_empty() || valid_label(&run.from_release)),
        "invalid release reference"
    );
    Ok(())
}

fn validate_binding(b: &Binding) -> Result<()> {
    ensure!(
        b.scope == Scope::Default
            && b.data.path.is_absolute()
            && crate::management::instance::valid(&b.instance_id)
            && !b.instance_id.starts_with("ci-tmp-"),
        "invalid default binding"
    );
    ensure!(
        b.install_id.as_deref().is_none_or(valid_label)
            && (b.install_id.is_none() || b.install.is_some()),
        "invalid installation identity"
    );
    if let Some(root) = &b.install {
        ensure!(
            root.path.is_absolute() && root.id != b.data.id,
            "invalid installation root"
        );
    }
    Ok(())
}

fn check_binding(b: &Binding) -> Result<()> {
    validate_binding(b)?;
    ensure!(
        Root::open(&b.data.path)? == b.data
            && read_instance_id(&b.data.path)?.as_ref() == Some(&b.instance_id),
        "data identity changed"
    );
    if let Some(root) = &b.install {
        ensure!(
            super::layout::checked_directory(&root.path)? && Root::open(&root.path)? == *root,
            "installation identity changed{}",
            crate::config::identity::DEVICE_HINT
        );
    }
    Ok(())
}

impl Index {
    fn empty() -> Self {
        Self {
            schema_version: 1,
            generation: 0,
            default_binding: None,
            legacy_data_link: None,
            retained_parent: None,
            pending: None,
            completed: vec![],
            extra: Extra::new(),
        }
    }
    fn validate(&self) -> Result<()> {
        if let Some(b) = &self.default_binding {
            validate_binding(b)?;
        }
        if let Some((root, id)) = &self.legacy_data_link {
            ensure!(
                root.path.is_absolute()
                    && crate::management::instance::valid(id)
                    && !id.starts_with("ci-tmp-")
                    && self
                        .default_binding
                        .iter()
                        .chain(self.pending.iter().filter_map(|p| p.run.binding.as_ref()))
                        .all(|b| b.data == *root && b.instance_id == *id),
                "inconsistent legacy data link"
            );
        }
        let mut ids = std::collections::HashSet::new();
        for c in &self.completed {
            check_run(&c.run)?;
            ensure!(
                ids.insert(&c.run.run_id) && c.outcome != Outcome::NeedsOwner,
                "invalid completed operation"
            );
        }
        if let Some(p) = &self.pending {
            check_run(&p.run)?;
            ensure!(
                !ids.contains(&p.run.run_id)
                    && p.data_path.is_absolute()
                    && p.install_path
                        .as_ref()
                        .is_none_or(|path| path.is_absolute()),
                "invalid pending operation"
            );
            ensure!(
                crate::management::instance::valid(&p.instance_id)
                    && !p.instance_id.starts_with("ci-tmp-"),
                "invalid pending identity"
            );
            if let Some(b) = &p.run.binding {
                validate_binding(b)?;
                ensure!(
                    b.instance_id == p.instance_id
                        && b.install == p.install_root
                        && b.install_id == p.install_id,
                    "inconsistent pending binding"
                );
            }
            let mut actions = std::collections::HashSet::new();
            for e in &p.entries {
                ensure!(
                    actions.insert((e.step as u8, &e.before.key))
                        && e.after.as_ref().is_none_or(|post| post.key == e.before.key),
                    "ambiguous journal checkpoint"
                );
            }
            if matches!(p.outcome, Some(Outcome::Committed | Outcome::RolledBack)) {
                ensure!(p.verified.is_some(), "decision lacks evidence");
            }
        }
        Ok(())
    }
}

pub fn projection(user_home: &Path) -> Result<(Option<Binding>, Option<RunRef>)> {
    let index = store::read(user_home)?;
    Ok((index.default_binding, index.pending.map(|p| p.run)))
}

/// Fields drop in declaration order. Release I before R, also on errors.
pub struct Lease {
    lock: Option<(OperationLock, Layout)>,
    registry: store::Guard,
    run_id: String,
    last: Pending,
}

impl Lease {
    pub(super) fn installation_lock(&self) -> Result<&OperationLock> {
        self.lock
            .as_ref()
            .map(|(lock, _)| lock)
            .context("missing installation lock")
    }

    fn pending(&self) -> &Pending {
        self.registry.index.pending.as_ref().unwrap_or(&self.last)
    }
    pub fn verify(&self) -> Result<()> {
        self.registry.verify()?;
        ensure!(
            self.registry
                .index
                .pending
                .as_ref()
                .is_some_and(|p| p.run.run_id == self.run_id),
            "operation is not active"
        );
        let p = self.pending();
        ensure!(
            Root::open(&p.data_parent.path)? == p.data_parent,
            "data parent changed"
        );
        if let Some(parent) = &p.install_parent {
            ensure!(
                Root::open(&parent.path)? == *parent,
                "installation parent changed"
            );
        }
        if let Some(b) = self.binding() {
            check_binding(b)?;
        }
        if let Some((lock, layout)) = &self.lock {
            lock.verify(layout)?;
            ensure!(
                Some(Root::open(&layout.base)?) == self.pending().install_root,
                "installation changed"
            );
        }
        Ok(())
    }
    fn change(&mut self, f: impl FnOnce(&mut Pending) -> Result<()>) -> Result<()> {
        self.verify()?;
        self.registry
            .update(|idx| f(idx.pending.as_mut().context("operation is not active")?))
    }
    pub fn run_id(&self) -> &str {
        &self.run_id
    }
    pub fn data_path(&self) -> &Path {
        &self.pending().data_path
    }
    pub fn install_path(&self) -> Option<&Path> {
        self.pending().install_path.as_deref()
    }
    pub fn binding(&self) -> Option<&Binding> {
        self.pending().run.binding.as_ref()
    }
    pub fn instance_id(&self) -> &str {
        &self.pending().instance_id
    }
    pub fn install_id(&self) -> Option<&str> {
        self.pending().install_id.as_deref()
    }
    pub fn decision(&self) -> Option<Outcome> {
        self.registry
            .index
            .pending
            .as_ref()
            .and_then(|p| p.outcome)
            .or_else(|| {
                self.registry
                    .index
                    .completed
                    .iter()
                    .find(|c| c.run.run_id == self.run_id)
                    .map(|c| c.outcome)
            })
    }
    pub fn checkpoint(&self, step: Step, object: &str, action: &str) -> Option<Checkpoint> {
        let key = Evidence::key(object, action);
        self.registry
            .index
            .pending
            .as_ref()?
            .entries
            .iter()
            .find(|e| e.step == step && e.before.key == key)
            .map(|e| {
                if e.after.is_some() {
                    Checkpoint::Done
                } else {
                    Checkpoint::Intent
                }
            })
    }
    pub fn matches(&self, step: Step, evidence: &Evidence) -> bool {
        self.registry.index.pending.as_ref().is_some_and(|p| {
            p.entries
                .iter()
                .any(|e| e.step == step && e.after.as_ref().unwrap_or(&e.before) == evidence)
        })
    }
    pub fn before(&mut self, step: Step, expected: &Evidence) -> Result<()> {
        self.change(|p| {
            ensure!(
                p.outcome.is_none()
                    || (step == Step::Finish && p.outcome != Some(Outcome::NeedsOwner)),
                "operation already decided"
            );
            if let Some(e) = p
                .entries
                .iter()
                .find(|e| e.step == step && e.before.key == expected.key)
            {
                ensure!(
                    e.before == *expected && e.after.is_none(),
                    "step already completed or precondition changed"
                );
            } else {
                p.entries.push(Entry {
                    step,
                    before: expected.clone(),
                    after: None,
                    extra: Extra::new(),
                });
            }
            Ok(())
        })
    }
    pub fn after(&mut self, step: Step, observed: &Evidence) -> Result<()> {
        self.change(|p| {
            ensure!(
                p.outcome.is_none()
                    || (step == Step::Finish && p.outcome != Some(Outcome::NeedsOwner)),
                "operation already decided"
            );
            let e = p
                .entries
                .iter_mut()
                .find(|e| e.step == step && e.before.key == observed.key)
                .context("missing step intent")?;
            ensure!(
                e.after.as_ref().is_none_or(|post| post == observed),
                "observed step changed"
            );
            e.after = Some(observed.clone());
            Ok(())
        })
    }
    pub fn attach_install(&mut self, layout: &Layout) -> Result<()> {
        self.verify()?;
        let pending = self.pending();
        ensure!(
            pending.outcome.is_none() && pending.install_path.as_deref() == Some(&layout.base),
            "wrong installation"
        );
        let parent = pending
            .install_parent
            .as_ref()
            .context("missing installation anchor")?;
        ensure!(
            Root::open(&parent.path)? == *parent,
            "installation parent changed"
        );
        ensure!(
            super::layout::checked_directory(&layout.base)?,
            "missing installation root"
        );
        let root = Root::open(&layout.base)?;
        ensure!(
            pending.install_root.as_ref().is_none_or(|r| r == &root),
            "installation changed"
        );
        if self.lock.is_some() {
            return Ok(());
        }
        let lock = OperationLock::try_acquire(layout)?.context("installation busy")?;
        self.change(|p| {
            p.install_root = Some(root);
            Ok(())
        })?;
        self.lock = Some((lock, layout.clone()));
        self.verify()
    }
    pub fn bind(&mut self, binding: &Binding) -> Result<()> {
        check_binding(binding)?;
        self.registry.check_writer(binding)?;
        self.change(|p| {
            ensure!(
                p.outcome.is_none()
                    && p.run.origin == binding.origin
                    && p.instance_id == binding.instance_id
                    && p.install_root == binding.install
                    && p.install_id == binding.install_id
                    && Root::open(&p.data_path)? == binding.data
                    && Root::open(&p.data_parent.path)? == p.data_parent
                    && p.run.binding.as_ref().is_none_or(|old| old == binding),
                "binding does not match reservation"
            );
            p.run.binding = Some(binding.clone());
            Ok(())
        })
    }
    fn publish_install_id(&self, binding: &Binding, release: &str) -> Result<()> {
        if binding.origin != Origin::Public {
            return Ok(());
        }
        let (_, layout) = self.lock.as_ref().context("installation lock missing")?;
        let id = binding
            .install_id
            .as_deref()
            .context("installation ID missing")?;
        let mut record = layout.verify_install()?;
        ensure!(record.active_release == release, "wrong active release");
        if let Some(existing) = record.extra.get("installId") {
            ensure!(existing.as_str() == Some(id), "installation ID changed");
        } else {
            record
                .extra
                .insert("installId".into(), serde_json::json!(id));
            self.verify()?;
            layout.write_install(&record)?;
            ensure!(
                layout.read_install()? == record,
                "installation identity readback failed"
            );
        }
        Ok(())
    }
    fn decide(&mut self, outcome: Outcome, verified: Option<&Evidence>) -> Result<()> {
        self.verify()?;
        let p = self.pending();
        if let Some(old) = p.outcome {
            ensure!(
                old == outcome && p.verified.as_ref() == verified,
                "operation already decided"
            );
            return Ok(());
        }
        if outcome == Outcome::Committed {
            ensure!(
                p.entries.iter().all(|e| e.after.is_some()),
                "unconfirmed operation step"
            );
            let binding = p
                .run
                .binding
                .as_ref()
                .context("cannot commit an unbound operation")?;
            check_binding(binding)?;
            self.registry.check_writer(binding)?;
            self.publish_install_id(binding, &p.run.to_release)?;
        }
        if outcome == Outcome::RolledBack {
            let binding = p.run.binding.as_ref().context("missing rollback binding")?;
            check_binding(binding)?;
            self.registry.check_writer(binding)?;
            self.publish_install_id(binding, &p.run.from_release)?;
            ensure!(
                p.entries
                    .iter()
                    .filter(|e| e.step == Step::Rollback)
                    .all(|e| e.after.is_some()),
                "unconfirmed rollback"
            );
        }
        if outcome == Outcome::Aborted {
            ensure!(
                !p.entries
                    .iter()
                    .any(|e| matches!(e.step, Step::Switch | Step::Start | Step::Rollback)),
                "cannot abort after switch intent"
            );
        }
        self.registry.update(|index| {
            let p = index.pending.as_mut().context("missing operation")?;
            if outcome == Outcome::Committed || outcome == Outcome::RolledBack {
                index.default_binding = p.run.binding.clone();
            }
            p.outcome = Some(outcome);
            p.verified = verified.cloned();
            Ok(())
        })
    }
    pub fn commit(&mut self, verified: &Evidence) -> Result<()> {
        self.decide(Outcome::Committed, Some(verified))
    }
    pub fn finish_rollback(&mut self, verified: &Evidence) -> Result<()> {
        self.decide(Outcome::RolledBack, Some(verified))
    }
    pub fn abort(&mut self) -> Result<()> {
        self.decide(Outcome::Aborted, None)
    }
    pub fn mark_needs_owner(&mut self) -> Result<()> {
        self.decide(Outcome::NeedsOwner, None)
    }
    /// Call only after the old Run, history and any authorized restoration are durable.
    pub fn finish(&mut self) -> Result<()> {
        self.verify()?;
        self.last = self.pending().clone();
        self.registry.update(|index| {
            let p = index.pending.take().context("missing operation")?;
            let outcome = p.outcome.context("missing decision")?;
            ensure!(
                outcome != Outcome::NeedsOwner
                    && !p
                        .entries
                        .iter()
                        .any(|e| e.step == Step::Finish && e.after.is_none()),
                "operation cannot finish"
            );
            index.completed.push(Completed {
                run: p.run,
                outcome,
                verified: p.verified,
            });
            Ok(())
        })
    }
}

mod claims;
pub use claims::*;

mod removal;
pub(super) use removal::Removal;

#[cfg(all(test, target_os = "linux"))]
mod tests;
#[cfg(all(test, target_os = "linux"))]
pub(crate) use tests::test_install;

mod daemon;
pub(super) use daemon::manual_install;
pub use daemon::{ensure_daemon_identity, ensure_daemon_identity_with, ensure_supervisor_identity};
